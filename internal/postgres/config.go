package postgres

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/moyilmaz6/matriarch/internal/atomicfile"
	"github.com/moyilmaz6/matriarch/internal/authority"
	"github.com/moyilmaz6/matriarch/internal/cluster"
)

const (
	settingsFile   = "matriarch-settings.conf"
	followFile     = "matriarch-follow.conf"
	ruleFile       = "matriarch-rule.conf"
	standbySignal  = "standby.signal"
	recoverySignal = "recovery.signal"
	hbaFile        = "pg_hba.conf"
	identFile      = "pg_ident.conf"
	lockFile       = "postmaster.pid"
)

var includes = []string{settingsFile, followFile, ruleFile}

const hba = `local    all          postgres                 peer
local    replication  postgres                 peer
hostssl  replication  matriarch  all           cert map=members clientname=DN
hostssl  all          matriarch  all           cert map=members clientname=DN
hostssl  template1    all        all           reject
hostssl  all          postgres   all           reject
hostssl  all          all        all           scram-sha-256
`

// ident maps the subject of every member of the database the member's own certificate in dir belongs to, and no other, to matriarch.
func ident(dir string) (string, error) {
	i, err := authority.ReadDir(dir)
	if err != nil {
		return "", err
	}
	leaf, err := i.Leaf()
	if err != nil {
		return "", err
	}
	members, err := authority.MemberNames(leaf)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("members  \"/%s\"  matriarch\n", strings.ReplaceAll(members, `"`, `""`)), nil
}

func (p *Postgres) fetchLog(ctx context.Context, place string, strict bool, highest cluster.Term) (string, error) {
	size, err := p.SegmentSize(ctx)
	if err != nil {
		return "", err
	}
	args := []string{p.cfg.FetchLog, "-segment", strconv.FormatUint(size, 10)}
	if highest > 0 {
		args = append(args, "-own", strconv.FormatUint(uint64(highest), 10))
	}
	if place != "" {
		args = append(args, "-place", shellJoin([]string{place}))
	}
	if strict {
		args = append(args, "-strict")
	}
	return strings.Join(append(args, "%f", "%p"), " "), nil
}

func (p *Postgres) tlsFile(name string) string { return filepath.Join(p.cfg.TLS, name) }

func (p *Postgres) path(parts ...string) string {
	return filepath.Join(append([]string{p.cfg.Data}, parts...)...)
}

func (p *Postgres) prepare(signal string, control map[string]int64) error {
	// Kubernetes widens the mode of a volume's files by the pod's fsGroup on every mount, and Postgres refuses a data directory that group can write.
	if err := os.Chmod(p.cfg.Data, 0o700); err != nil && !os.IsNotExist(err) {
		return err
	}
	if err := p.put(hba, hbaFile); err != nil {
		return err
	}
	members, err := ident(p.cfg.TLS)
	if err != nil {
		return fmt.Errorf("the member's certificate: %w", err)
	}
	if err := p.put(members, identFile); err != nil {
		return err
	}
	if err := p.matchSettings(control); err != nil {
		return err
	}
	if err := p.keepExtensions(); err != nil {
		return err
	}
	for _, name := range includes {
		if _, err := os.Stat(p.path(name)); os.IsNotExist(err) {
			if err := p.put("", name); err != nil {
				return err
			}
		}
	}
	if err := p.include(); err != nil {
		return err
	}
	for _, name := range []string{recoverySignal, standbySignal} {
		if err := os.Remove(p.path(name)); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	slots, err := filepath.Glob(p.path("pg_replslot", "mtr_*"))
	if err != nil {
		return err
	}
	for _, slot := range slots {
		if err := os.RemoveAll(slot); err != nil {
			return err
		}
	}
	if signal == "" {
		return nil
	}
	return p.put("", signal)
}

func (p *Postgres) include() error {
	conf, err := os.ReadFile(p.path("postgresql.conf"))
	if err != nil {
		return err
	}
	text := string(conf)
	var missing strings.Builder
	for _, name := range includes {
		if !strings.Contains(text, "include_if_exists = '"+name+"'") {
			fmt.Fprintf(&missing, "include_if_exists = '%s'\n", name)
		}
	}
	if missing.Len() == 0 {
		return nil
	}
	if !strings.HasSuffix(text, "\n") {
		text += "\n"
	}
	return p.put(text+missing.String(), "postgresql.conf")
}

func (p *Postgres) resetSettings() error {
	if err := p.put("", followFile); err != nil {
		return err
	}
	if err := p.put("", ruleFile); err != nil {
		return err
	}
	return p.include()
}

func (p *Postgres) setting(file, name, value string) error {
	if err := p.put(name+" = "+quote(value)+"\n", file); err != nil {
		return err
	}
	return p.include()
}

func quote(s string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(s) + "'"
}

func shellJoin(args []string) string {
	quoted := make([]string, len(args))
	for i, a := range args {
		quoted[i] = "'" + strings.ReplaceAll(a, "'", `'\''`) + "'"
	}
	return strings.Join(quoted, " ")
}

func (p *Postgres) put(content string, parts ...string) error {
	return atomicfile.Write(p.path(parts...), strings.NewReader(content), 0o600)
}
