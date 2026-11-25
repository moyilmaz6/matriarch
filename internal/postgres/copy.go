package postgres

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

var sourceLost = []string{
	"connection to server",
	"server closed the connection unexpectedly",
	"could not receive data from server",
	"could not send data to server",
	"no connection to the server",
	"lost synchronization with server",
	"terminating connection",
	"SSL SYSCALL error",
	"SSL error",
	"source server must not be in recovery mode",
}

// Settle stops Postgres and finishes its crash recovery.
func (p *Postgres) Settle(ctx context.Context) error {
	return wrap("settle", p.held(ctx, func() error {
		if err := p.stop(ctx); err != nil {
			return err
		}
		return p.shutDownCleanly(ctx)
	}))
}

// Rewind never starts Postgres and leaves no log file the primary's lineage gives to another number; a lost source, or a context that ended, is a plain error, and anything else pg_rewind refuses is cluster.ErrCannotRewind. Afterwards the member follows nothing until Follow.
func (p *Postgres) Rewind(ctx context.Context, from cluster.Upstream, primary cluster.Lineage) error {
	if err := p.held(ctx, func() error { return p.rewind(ctx, from, primary) }); err != nil {
		return fmt.Errorf("rewind from %s: %w", from.Member, err)
	}
	return nil
}

func (p *Postgres) rewind(ctx context.Context, from cluster.Upstream, primary cluster.Lineage) error {
	if err := p.pgRewind(ctx, from); err != nil {
		return err
	}
	if err := p.resetSettings(); err != nil {
		return err
	}
	l, err := p.layout(ctx)
	if err != nil {
		return err
	}
	return p.keepLineage(l.segment, primary)
}

// DryRewind runs pg_rewind without changing the disk, and fails as Rewind does.
func (p *Postgres) DryRewind(ctx context.Context, from cluster.Upstream) error {
	if err := p.pgRewind(ctx, from, "--dry-run"); err != nil {
		return fmt.Errorf("dry rewind from %s: %w", from.Member, err)
	}
	return nil
}

func (p *Postgres) pgRewind(ctx context.Context, from cluster.Upstream, extra ...string) error {
	source := p.conninfo(from, "dbname", templateDatabase)
	args := append([]string{"--target-pgdata=" + p.cfg.Data, "--source-server=" + source, "--no-ensure-shutdown"}, extra...)
	if _, err := p.run(ctx, command{name: "pg_rewind", args: args}); err != nil {
		if ctx.Err() != nil || exitCode(err) <= 0 || slices.ContainsFunc(sourceLost, func(m string) bool { return strings.Contains(err.Error(), m) }) {
			return err
		}
		return fmt.Errorf("%w: %w", cluster.ErrCannotRewind, err)
	}
	return nil
}

// Clone fills a data directory that has no control file yet; afterwards the member follows nothing until Follow. Its log stream carries no member name, so the commit rule never counts a copy in progress.
func (p *Postgres) Clone(ctx context.Context, from cluster.Upstream) error {
	if err := p.held(ctx, func() error { return p.clone(ctx, from) }); err != nil {
		return fmt.Errorf("clone from %s: %w", from.Member, err)
	}
	return nil
}

func (p *Postgres) clone(ctx context.Context, from cluster.Upstream) error {
	if err := p.emptyData(ctx); err != nil {
		return err
	}
	args := []string{"--pgdata=" + p.cfg.Data, "--wal-method=stream", "--checkpoint=fast", "--no-password", "--dbname=" + p.conninfo(from)}
	if _, err := p.run(ctx, command{name: "pg_basebackup", args: args}); err != nil {
		return err
	}
	return p.resetSettings()
}

func (p *Postgres) shutDownCleanly(ctx context.Context) error {
	state, err := p.controlField(ctx, "Database cluster state")
	if err != nil || strings.HasPrefix(state, "shut down") {
		return err
	}
	for _, signal := range []string{recoverySignal, standbySignal} {
		if err := os.Remove(p.path(signal)); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	control, err := p.control(ctx)
	if err != nil {
		return err
	}
	args := append([]string{"--single", "-D", p.cfg.Data}, p.matriarchs(control)...)
	_, err = p.run(ctx, command{name: "postgres", args: append(args, "template1")})
	return err
}
