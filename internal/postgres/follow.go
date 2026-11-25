package postgres

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/moyilmaz6/matriarch/internal/authority"
	"github.com/moyilmaz6/matriarch/internal/cluster"
)

const settleEvery = 25 * time.Millisecond

func (p *Postgres) Follow(ctx context.Context, primary cluster.Upstream) error {
	if err := p.setFollowing(ctx, p.conninfo(primary, "application_name", cluster.ReplicaName(p.cfg.Member))); err != nil {
		return fmt.Errorf("follow %s: %w", primary.Member, err)
	}
	return nil
}

// StopFollowing returns once no receiver is left; the empty primary_conninfo stays until Follow.
func (p *Postgres) StopFollowing(ctx context.Context) error {
	if err := p.setFollowing(ctx, ""); err != nil {
		return fmt.Errorf("stop following: %w", err)
	}
	return nil
}

func (p *Postgres) setFollowing(ctx context.Context, conninfo string) error {
	if err := p.setting(followFile, "primary_conninfo", conninfo); err != nil {
		return err
	}
	up, err := p.running(ctx)
	if err != nil || !up {
		return err
	}
	return p.applied(ctx, "primary_conninfo", conninfo, conninfo == "")
}

func (p *Postgres) conninfo(up cluster.Upstream, extra ...string) string {
	return connection(append([]string{
		"host", up.Address, "port", strconv.Itoa(p.cfg.Port), "user", ReplicationUser, "connect_timeout", "5", "target_session_attrs", "primary",
		"sslmode", "verify-ca", "sslrootcert", p.tlsFile(authority.AuthorityFile), "sslcert", p.tlsFile(authority.CertFile), "sslkey", p.tlsFile(authority.KeyFile),
	}, extra...)...)
}

var hostOf = regexp.MustCompile(`host='((?:[^'\\]|\\.)*)'`)

func followedHost(conninfo string) string {
	m := hostOf.FindStringSubmatch(conninfo)
	if m == nil {
		return ""
	}
	return strings.NewReplacer(`\\`, `\`, `\'`, `'`).Replace(m[1])
}

func (p *Postgres) applied(ctx context.Context, name, want string, noReceiver bool) error {
	if _, err := p.run(ctx, command{name: "pg_ctl", args: []string{"reload", "-D", p.cfg.Data}}); err != nil {
		return err
	}
	for {
		done, err := p.settled(ctx, name, want, noReceiver)
		if err != nil || done {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s not in force: %w", name, ctx.Err())
		case <-time.After(settleEvery):
		}
	}
}

func (p *Postgres) settled(ctx context.Context, name, want string, noReceiver bool) (bool, error) {
	out, err := p.query(ctx, "SELECT current_setting(:'name'), count(*) FROM pg_stat_wal_receiver;", "name="+name)
	if err != nil {
		if startingUp(err) {
			return true, nil
		}
		return false, err
	}
	i := strings.LastIndex(out, "|")
	if i < 0 {
		return false, fmt.Errorf("unexpected answer %q", out)
	}
	shown, receivers := out[:i], out[i+1:]
	return shown == want && (!noReceiver || receivers == "0"), nil
}
