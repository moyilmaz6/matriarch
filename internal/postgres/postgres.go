// Package postgres runs Postgres and its tools.
package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

type Config struct {
	Bin         string
	Share       string
	Data        string
	Socket      string
	Member      cluster.MemberID
	Port        int
	FetchLog    string
	Hold        int64
	Replication time.Duration
	TLS         string
	Password    string
	Settings    func() (map[string]string, string, int64, error)
	Run         string
	Extensions  func() []string
	Folder      func(ctx context.Context) (string, error)
	Major       int
	Old         string
}

const ReplicationUser = "matriarch"

// Works on the local socket only; peer authentication needs the agent to run as the operating system user of the same name.
const (
	superuser   = "postgres"
	maintenance = "postgres"
)

type Postgres struct {
	cfg       Config
	log       *slog.Logger
	access    chan struct{}
	data      chan struct{}
	start     start
	kept      kept
	backup    backup
	segment   atomic.Uint64
	revoked   revoked
	lacking   map[string]bool
	noHistory map[cluster.Term]bool
	foreign   atomic.Uint64
}

type start struct {
	mu       sync.Mutex
	unseen   bool
	since    int64
	exitedAs string
	ran      string
}

func New(cfg Config, log *slog.Logger) *Postgres {
	if cfg.Port == 0 {
		cfg.Port = cluster.PostgresPort
	}
	return &Postgres{cfg: cfg, log: log.With("component", "postgres"), access: make(chan struct{}, 1), data: make(chan struct{}, 1), lacking: map[string]bool{}, noHistory: map[cluster.Term]bool{}}
}

func (p *Postgres) held(ctx context.Context, do func() error) error {
	select {
	case p.data <- struct{}{}:
		defer func() { <-p.data }()
	case <-ctx.Done():
		return ctx.Err()
	}
	return do()
}

func (p *Postgres) Write(ctx context.Context, record cluster.Record) error {
	prefix, payload, err := cluster.Encode(record)
	if err != nil {
		return err
	}
	_, err = p.query(ctx, "SET synchronous_commit = local; SELECT pg_logical_emit_message(true, :'prefix', :'payload');",
		"prefix="+prefix, "payload="+string(payload))
	if err != nil {
		return fmt.Errorf("write %s: %w", prefix, err)
	}
	return nil
}

type command struct {
	name   string
	args   []string
	stdin  string
	stdout io.Writer
	stderr io.Writer
	own    bool
	dir    string
}

func (p *Postgres) query(ctx context.Context, sql string, vars ...string) (string, error) {
	return p.queryIn(ctx, maintenance, sql, vars...)
}

func (p *Postgres) queryIn(ctx context.Context, database, sql string, vars ...string) (string, error) {
	return p.run(ctx, psql(database, sql, vars...))
}

const markSQL = `DO $m$ BEGIN
  IF pg_current_xact_id_if_assigned() IS NOT NULL THEN
    PERFORM pg_logical_emit_message(true, '` + cluster.MarkPrefix + `', '');
  END IF;
END $m$;`

func (p *Postgres) write(ctx context.Context, database string, statements []string, vars ...string) (string, error) {
	c := psql(database, quiet(slices.Concat([]string{"BEGIN;"}, statements, []string{markSQL, "COMMIT;"})...), vars...)
	var warnings bytes.Buffer
	c.stderr = &warnings
	out, err := p.run(ctx, c)
	if err != nil {
		return "", err
	}
	if strings.Contains(warnings.String(), waitCancelled) {
		return "", errors.New("the write is in place on this member but its wait for the majority was cancelled")
	}
	return out, nil
}

// The database goes in a connection string, so a name written like one is still only a name.
func psql(database, sql string, vars ...string) command {
	args := []string{"-X", "-A", "-t", "-q", "-d", connection("dbname", database), "-v", "ON_ERROR_STOP=1"}
	for _, v := range vars {
		args = append(args, "-v", v)
	}
	return command{name: "psql", args: append(args, "-f", "-"), stdin: sql}
}

const sessionSettings = "-c search_path=pg_catalog,pg_temp -c default_transaction_read_only=off -c statement_timeout=0 -c lock_timeout=0 " +
	"-c idle_in_transaction_session_timeout=0 -c transaction_timeout=0 -c idle_session_timeout=0 -c role=none " +
	"-c standard_conforming_strings=on -c client_encoding=UTF8"

func connection(parts ...string) string {
	parts = slices.Concat(parts, []string{"options", sessionSettings})
	var b strings.Builder
	for i := 0; i < len(parts); i += 2 {
		if i > 0 {
			b.WriteByte(' ')
		}
		fmt.Fprintf(&b, "%s='%s'", parts[i], strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(parts[i+1]))
	}
	return b.String()
}

type database struct {
	OID  uint32 `json:"oid"`
	Name string `json:"name"`
	Xmin string `json:"xmin"`
}

const databasesJSON = `SELECT coalesce(json_agg(json_build_object('oid', oid::bigint, 'name', datname, 'xmin', xmin::text) ORDER BY oid), '[]'::json) FROM pg_database WHERE datallowconn`

const databasesSQL = databasesJSON + ";"

func (p *Postgres) databases(ctx context.Context) ([]database, error) {
	out, err := p.query(ctx, databasesSQL)
	if err != nil {
		return nil, err
	}
	var all []database
	if err := json.Unmarshal([]byte(out), &all); err != nil {
		return nil, fmt.Errorf("databases: %w", err)
	}
	return all, nil
}

const templateDatabase = "template1"

func (p *Postgres) followed(ctx context.Context) ([]database, error) {
	all, err := p.databases(ctx)
	return slices.DeleteFunc(all, func(d database) bool { return d.Name == templateDatabase }), err
}

func startingUp(err error) bool {
	return strings.Contains(err.Error(), "starting up") || strings.Contains(err.Error(), "not yet accepting")
}

func (p *Postgres) environ() []string {
	return append(os.Environ(), "LC_ALL=C", "PGDATA="+p.cfg.Data, "PGHOST="+p.cfg.Socket,
		"PGPORT="+strconv.Itoa(p.cfg.Port), "PGUSER="+superuser, "PGDATABASE="+maintenance)
}

func (p *Postgres) run(ctx context.Context, c command) (string, error) {
	cmd := exec.CommandContext(ctx, filepath.Join(p.programs(c.own), c.name), c.args...)
	cmd.Env = p.environ()
	cmd.Dir = c.dir
	cmd.Stdin = strings.NewReader(c.stdin)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if c.stdout != nil {
		cmd.Stdout = c.stdout
	}
	if c.stderr != nil {
		cmd.Stderr = io.MultiWriter(&stderr, c.stderr)
	}
	p.log.Debug("running", "command", c.name)
	if err := cmd.Run(); err != nil {
		return strings.TrimSpace(stdout.String()), fmt.Errorf("%s: %w: %s", c.name, err, strings.TrimSpace(stderr.String()))
	}
	return strings.TrimSpace(stdout.String()), nil
}
