package postgres

import (
	"context"
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

const (
	scramIterations  = 4096
	scramSaltBytes   = 16
	scramMethod      = "SCRAM-SHA-256"
	waitCancelled    = "canceling wait for synchronous replication"
	membersRole      = "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS LOGIN REPLICATION PASSWORD NULL"
	adminRole        = "NOSUPERUSER CREATEROLE NOREPLICATION NOBYPASSRLS LOGIN"
	replicationFiles = "pg_catalog.pg_ls_dir(text, boolean, boolean), pg_catalog.pg_stat_file(text, boolean), " +
		"pg_catalog.pg_read_binary_file(text), pg_catalog.pg_read_binary_file(text, bigint, bigint, boolean)"
)

var noStatementLogging = []string{
	"SET log_statement = 'none';",
	"SET log_min_error_statement = 'panic';",
	"SET log_min_duration_statement = -1;",
	"SET log_min_duration_sample = -1;",
	"SET log_statement_sample_rate = 0;",
	"SET log_transaction_sample_rate = 0;",
	"SET debug_print_parse = off;",
	"SET debug_print_rewritten = off;",
	"SET debug_print_plan = off;",
}

const emitRevoked = `NOT EXISTS (SELECT 1 FROM pg_proc f CROSS JOIN LATERAL aclexplode(coalesce(f.proacl, acldefault('f', f.proowner))) a
  WHERE f.proname = 'pg_logical_emit_message' AND f.pronamespace = 'pg_catalog'::regnamespace AND a.grantee = 0 AND a.privilege_type = 'EXECUTE')`

// rewindGranted holds when the members' role may read the data directory's files, which pg_rewind needs, in the database it runs in.
const rewindGranted = `(SELECT count(*) = 4 FROM pg_proc f
  WHERE f.oid IN ('pg_catalog.pg_ls_dir(text, boolean, boolean)'::regprocedure,
                  'pg_catalog.pg_stat_file(text, boolean)'::regprocedure,
                  'pg_catalog.pg_read_binary_file(text)'::regprocedure,
                  'pg_catalog.pg_read_binary_file(text, bigint, bigint, boolean)'::regprocedure)
    AND EXISTS (SELECT 1 FROM aclexplode(coalesce(f.proacl, acldefault('f', f.proowner))) a
      WHERE a.grantee = (SELECT oid FROM pg_authid WHERE rolname = '` + ReplicationUser + `') AND a.privilege_type = 'EXECUTE'))`

const revokeEmitSQL = `DO $r$ DECLARE f oid; BEGIN
  FOR f IN SELECT oid FROM pg_proc WHERE proname = 'pg_logical_emit_message' AND pronamespace = 'pg_catalog'::regnamespace LOOP
    EXECUTE format('REVOKE EXECUTE ON FUNCTION %s FROM PUBLIC', f::regprocedure);
  END LOOP;
END $r$;`

// closable are the databases a closing closes: every one that takes connections but template1, which only Matriarch reaches.
const closable = `pg_database WHERE datallowconn AND datname <> '` + templateDatabase + `'`

// keptLimits are the connection limits a closing kept, one per database, as mtr.connlimit.
const keptLimits = `pg_database d JOIN pg_db_role_setting s ON s.setdatabase = d.oid AND s.setrole = 0
    CROSS JOIN LATERAL unnest(s.setconfig) AS c(setting) WHERE c.setting LIKE 'mtr.connlimit=%'`

const accessSQL = `SELECT json_build_object(
  'recovery', pg_is_in_recovery(),
  'since', pg_postmaster_start_time()::text,
  'members', (SELECT json_build_object(
      'attributes', NOT rolsuper AND NOT rolcreatedb AND NOT rolcreaterole AND NOT rolbypassrls
        AND rolcanlogin AND rolreplication AND rolpassword IS NULL)
    FROM pg_authid r WHERE r.rolname = :'members'),
  'admin', (SELECT json_build_object(
      'attributes', NOT rolsuper AND rolcreaterole AND NOT rolreplication AND NOT rolbypassrls AND rolcanlogin,
      'createdb', rolcreatedb,
      'taken', EXISTS (SELECT 1 FROM ` + createdbTaken + ` AND s.setrole = r.oid),
      'verifier', rolpassword)
    FROM pg_authid r WHERE r.rolname = :'admin'),
  'closing', EXISTS (SELECT 1 FROM ` + closable + ` AND datconnlimit <> 0),
  'opening', EXISTS (SELECT 1 FROM ` + keptLimits + `),
  'databases', (` + databasesJSON + `));`

type access struct {
	Recovery bool   `json:"recovery"`
	Since    string `json:"since"`
	Members  *struct {
		Attributes bool `json:"attributes"`
	} `json:"members"`
	Admin *struct {
		Attributes bool    `json:"attributes"`
		CreateDB   bool    `json:"createdb"`
		Taken      bool    `json:"taken"`
		Verifier   *string `json:"verifier"`
	} `json:"admin"`
	Closing   bool       `json:"closing"`
	Opening   bool       `json:"opening"`
	Databases []database `json:"databases"`
}

// revoked are the databases, each by its OID and its row's version, where writing a record was found revoked since the postmaster started at since; only a superuser can grant it again.
type revoked struct {
	since string
	in    map[database]bool
}

// Access makes the members' role and admin, its attributes and password, what they should be, writing only what differs; it revokes writing a record in every database, and closes every database but template1 to every login but Matriarch's or opens it again.
func (p *Postgres) Access(ctx context.Context, open bool) error {
	select {
	case p.access <- struct{}{}:
		defer func() { <-p.access }()
	case <-ctx.Done():
		return wrap("access", ctx.Err())
	}
	return wrap("access", p.makeAccess(ctx, open))
}

// clientSessions are the sessions of every login but the superuser's and Matriarch's.
const clientSessions = `pg_stat_activity a JOIN pg_roles r ON r.oid = a.usesysid
      WHERE a.backend_type = 'client backend' AND NOT r.rolsuper AND r.rolname <> '` + ReplicationUser + `'`

// closeSQL keeps the connection limit of each database a closing closes as mtr.connlimit and sets it to 0.
const closeSQL = `DO $c$ DECLARE d record; BEGIN
  FOR d IN SELECT datname, datconnlimit FROM ` + closable + ` AND datconnlimit <> 0 LOOP
    EXECUTE format('ALTER DATABASE %I SET mtr.connlimit = %L', d.datname, d.datconnlimit::text);
    EXECUTE format('ALTER DATABASE %I CONNECTION LIMIT 0', d.datname);
  END LOOP;
END $c$;`

// endSessionsSQL ends the sessions of every login but the superuser's and Matriarch's, once a closing is committed.
const endSessionsSQL = `DO $t$ BEGIN
  FOR i IN 1..200 LOOP
    PERFORM pg_stat_clear_snapshot();
    IF NOT EXISTS (SELECT 1 FROM ` + clientSessions + `) THEN
      RETURN;
    END IF;
    PERFORM pg_terminate_backend(a.pid) FROM ` + clientSessions + `;
    PERFORM pg_sleep(0.05);
  END LOOP;
  RAISE EXCEPTION 'sessions of logins other than Matriarch''s are still open';
END $t$;`

// openSQL gives each database the connection limit its closing kept.
const openSQL = `DO $o$ DECLARE k record; BEGIN
  FOR k IN SELECT d.datname, substr(c.setting, length('mtr.connlimit=') + 1) AS kept FROM ` + keptLimits + ` LOOP
    EXECUTE format('ALTER DATABASE %I CONNECTION LIMIT %s', k.datname, CASE WHEN k.kept ~ '^-?[0-9]{1,9}$' THEN k.kept ELSE '-1' END);
    EXECUTE format('ALTER DATABASE %I RESET mtr.connlimit', k.datname);
  END LOOP;
END $o$;`

// Close closes every database but template1 to every login but Matriarch's in Access's turn and returns the end of the log after it.
func (p *Postgres) Close(ctx context.Context) (cluster.Position, error) {
	select {
	case p.access <- struct{}{}:
		defer func() { <-p.access }()
	case <-ctx.Done():
		return 0, wrap("close", ctx.Err())
	}
	if _, err := p.write(ctx, maintenance, []string{closeSQL}); err != nil {
		return 0, wrap("close", err)
	}
	if _, err := p.query(ctx, endSessionsSQL); err != nil {
		return 0, wrap("close", err)
	}
	out, err := p.query(ctx, "SELECT pg_current_wal_lsn();")
	if err != nil {
		return 0, wrap("close", err)
	}
	at, err := cluster.ParsePosition(out)
	return at, wrap("close", err)
}

func (p *Postgres) makeAccess(ctx context.Context, open bool) error {
	password, err := p.password()
	if err != nil {
		return err
	}
	out, err := p.query(ctx, accessSQL, "members="+ReplicationUser, "admin="+cluster.AdminUser)
	if err != nil {
		return err
	}
	var now access
	if err := json.Unmarshal([]byte(out), &now); err != nil {
		return err
	}
	if now.Recovery {
		return errors.New("not a primary")
	}
	var tx, changed []string
	vars := []string{}
	if now.Members == nil {
		tx = append(tx, "CREATE ROLE "+ReplicationUser+";")
		changed = append(changed, "members' role created")
	}
	if now.Members == nil || !now.Members.Attributes {
		tx = append(tx, "ALTER ROLE "+ReplicationUser+" "+membersRole+";")
		changed = append(changed, "members' role attributes")
	}
	if now.Admin == nil {
		tx = append(tx, "CREATE ROLE "+cluster.AdminUser+";")
		changed = append(changed, "admin created")
	}
	taken := now.Admin != nil && now.Admin.Taken
	if now.Admin == nil || !now.Admin.Attributes || now.Admin.CreateDB == taken {
		createdb := "CREATEDB"
		if taken {
			createdb = "NOCREATEDB"
		}
		tx = append(tx, "ALTER ROLE "+cluster.AdminUser+" "+adminRole+" "+createdb+";")
		changed = append(changed, "admin's attributes")
	}
	if now.Admin == nil || now.Admin.Verifier == nil || !verifies(*now.Admin.Verifier, password) {
		verifier, err := newVerifier(password)
		if err != nil {
			return err
		}
		tx = append(tx, "ALTER ROLE "+cluster.AdminUser+" PASSWORD :'verifier';")
		vars = append(vars, "verifier="+verifier)
		changed = append(changed, "admin's password")
	}
	closing := !open && now.Closing
	if closing {
		tx = append(tx, closeSQL)
		changed = append(changed, "every database closed")
	}
	if len(tx) > 0 {
		if _, err := p.write(ctx, maintenance, tx, vars...); err != nil {
			return err
		}
	}
	if closing {
		if _, err := p.query(ctx, endSessionsSQL); err != nil {
			return err
		}
	}
	revokedIn, err := p.revokeEmit(ctx, now.Since, now.Databases)
	changed = append(changed, revokedIn...)
	if err != nil {
		return err
	}
	if open && now.Opening {
		if _, err := p.write(ctx, maintenance, []string{openSQL}); err != nil {
			return err
		}
		changed = append(changed, "every database opened")
	}
	if len(changed) > 0 {
		p.log.Info("access made what it should be", "changed", changed)
	}
	return nil
}

// revokeEmit revokes writing a record from PUBLIC and grants the members' role the rewind's files in each database where it is not yet found so.
func (p *Postgres) revokeEmit(ctx context.Context, since string, all []database) ([]string, error) {
	if p.revoked.since != since {
		p.revoked = revoked{since: since, in: map[database]bool{}}
	}
	var changed []string
	for _, d := range all {
		if p.revoked.in[d] {
			continue
		}
		out, err := p.queryIn(ctx, d.Name, "SELECT "+emitRevoked+" AND "+rewindGranted+";")
		if err != nil {
			return changed, err
		}
		if out != "t" {
			grant := "GRANT EXECUTE ON FUNCTION " + replicationFiles + " TO " + ReplicationUser + ";"
			if _, err := p.write(ctx, d.Name, []string{revokeEmitSQL, grant}); err != nil {
				return changed, err
			}
			changed = append(changed, "writing a record revoked from PUBLIC and the rewind's files granted in "+d.Name)
		}
		p.revoked.in[d] = true
	}
	return changed, nil
}

func quiet(statements ...string) string {
	session := append([]string{`\set VERBOSITY terse`}, noStatementLogging...)
	return strings.Join(append(session, statements...), "\n") + "\n"
}

func (p *Postgres) password() (string, error) {
	content, err := os.ReadFile(p.cfg.Password)
	if err != nil {
		return "", fmt.Errorf("password file %q: %w", p.cfg.Password, err)
	}
	password := strings.TrimSuffix(string(content), "\n")
	if password == "" {
		return "", fmt.Errorf("password file %q is empty: refused", p.cfg.Password)
	}
	for i := range len(password) {
		if password[i] < 0x20 || password[i] > 0x7e {
			return "", fmt.Errorf("password file %q holds a character that is not printable ASCII: refused", p.cfg.Password)
		}
	}
	return password, nil
}

func verifies(verifier, password string) bool {
	method, rest, _ := strings.Cut(verifier, "$")
	params, keys, _ := strings.Cut(rest, "$")
	count, salt64, _ := strings.Cut(params, ":")
	stored64, server64, _ := strings.Cut(keys, ":")
	iterations, err := strconv.Atoi(count)
	if method != scramMethod || err != nil || iterations != scramIterations {
		return false
	}
	salt, err1 := base64.StdEncoding.DecodeString(salt64)
	stored, err2 := base64.StdEncoding.DecodeString(stored64)
	server, err3 := base64.StdEncoding.DecodeString(server64)
	if err1 != nil || err2 != nil || err3 != nil {
		return false
	}
	wantStored, wantServer, err := scramKeys(password, salt, iterations)
	return err == nil && hmac.Equal(stored, wantStored) && hmac.Equal(server, wantServer)
}

func newVerifier(password string) (string, error) {
	salt := make([]byte, scramSaltBytes)
	if _, err := rand.Read(salt); err != nil {
		return "", err
	}
	stored, server, err := scramKeys(password, salt, scramIterations)
	if err != nil {
		return "", err
	}
	b64 := base64.StdEncoding.EncodeToString
	return fmt.Sprintf("%s$%d:%s$%s:%s", scramMethod, scramIterations, b64(salt), b64(stored), b64(server)), nil
}

func scramKeys(password string, salt []byte, iterations int) (stored, server []byte, err error) {
	salted, err := pbkdf2.Key(sha256.New, password, salt, iterations, sha256.Size)
	if err != nil {
		return nil, nil, err
	}
	clientKey := hmacSHA256(salted, "Client Key")
	storedKey := sha256.Sum256(clientKey)
	return storedKey[:], hmacSHA256(salted, "Server Key"), nil
}

func hmacSHA256(key []byte, message string) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(message))
	return m.Sum(nil)
}
