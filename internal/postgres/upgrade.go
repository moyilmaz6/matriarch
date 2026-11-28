package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/moyilmaz6/matriarch/internal/atomicfile"
	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// errUnfit says a data directory of the older major cannot be upgraded to the image's; its text names what is missing.
var errUnfit = errors.New("the image cannot take this cluster's databases")

// versionFile names a major, in a data directory as in the older major's programs directory.
const versionFile = "PG_VERSION"

// upgraded is the data directory pg_upgrade writes beside the old one, and replaced the old one once it is set aside.
const (
	upgraded = ".upgraded"
	replaced = ".replaced"
)

// The ports pg_upgrade runs the old and the new server on, on its own socket only.
const (
	oldUpgradePort = 50432
	newUpgradePort = 50433
)

// Ahead starts a placed copy privately as a standby that follows nothing and replays the log of place as it is shipped up to history number highest, named since history numbers skip and Postgres looks for the latest only while they do not; one running up to highest already is left as it is, and one running up to a lower number is restarted up to highest. A disk of the older major is then checked as an upgrade checks it, so a disk built ahead can be upgraded: unfit names what the image lacks.
func (p *Postgres) Ahead(ctx context.Context, place string, highest cluster.Term) (unfit string, err error) {
	err = p.held(ctx, func() error {
		if err := p.ahead(ctx, place, highest); err != nil || !p.Older() {
			return err
		}
		return p.checkUpgrade(ctx)
	})
	if errors.Is(err, errUnfit) {
		return err.Error(), nil
	}
	return "", wrap("replay ahead from "+place, err)
}

// Carries names, on the disk built ahead replaying the log of place up to history number highest as Ahead keeps it, once its replay has passed past, what following cannot carry row by row, in the words the cluster it follows answers with; empty when it carries everything.
func (p *Postgres) Carries(ctx context.Context, place string, highest cluster.Term, past cluster.Position) (why string, err error) {
	if err := p.held(ctx, func() error { return p.ahead(ctx, place, highest) }); err != nil {
		return "", wrap("replay ahead from "+place, err)
	}
	if err := p.replayedPast(ctx, past); err != nil {
		return "", err
	}
	u, err := p.Uncarried(ctx)
	if err != nil {
		return "", err
	}
	var parts []string
	if len(u.NoKey) > 0 {
		parts = append(parts, "tables without a primary key: "+strings.Join(u.NoKey, ", "))
	}
	if len(u.Unlogged) > 0 {
		parts = append(parts, "unlogged tables: "+strings.Join(u.Unlogged, ", "))
	}
	if u.LargeObjects > 0 {
		parts = append(parts, fmt.Sprintf("large objects: %d", u.LargeObjects))
	}
	if len(parts) == 0 {
		return "", nil
	}
	return "cannot be carried row by row: " + strings.Join(parts, "; "), nil
}

func (p *Postgres) replayedPast(ctx context.Context, past cluster.Position) error {
	for {
		out, err := p.query(ctx, "SELECT pg_last_wal_replay_lsn() > :'past'::pg_lsn;", "past="+past.String())
		switch {
		case err == nil && out == "t":
			return nil
		case err != nil && !startingUp(err):
			return fmt.Errorf("replayed past %s: %w", past, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(awaitEvery):
		}
	}
}

// Older is whether the data directory is of the older major whose programs are copied beside the image's.
func (p *Postgres) Older() bool {
	if p.cfg.Old == "" {
		return false
	}
	data, err := os.ReadFile(filepath.Join(p.cfg.Data, versionFile))
	if err != nil {
		return false
	}
	old, err := os.ReadFile(filepath.Join(p.cfg.Old, versionFile))
	return err == nil && strings.TrimSpace(string(data)) == strings.TrimSpace(string(old))
}

// DiskMajor is the major the data directory's PG_VERSION names, zero while it holds none.
func (p *Postgres) DiskMajor() (int, error) {
	data, err := os.ReadFile(filepath.Join(p.cfg.Data, versionFile))
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("%w: %w", cluster.ErrUnreadable, err)
	}
	major, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		return 0, fmt.Errorf("%w: %s holds no major: %w", cluster.ErrUnreadable, versionFile, err)
	}
	return major, nil
}

// programs is where the programs that run on the data directory are: the older major's while the data directory is of it, each a script that sets the library path its program loads from, else the image's.
func (p *Postgres) programs(own bool) string {
	if !own && p.Older() {
		return filepath.Join(p.cfg.Old, "bin")
	}
	return p.cfg.Bin
}

// Upgrade converts the stopped data directory of the older major to the image's with Postgres's pg_upgrade; before anything changes, every extension a database uses must be in the image at a version it can be updated to, and pg_upgrade's own check must pass, else unfit names what is missing.
func (p *Postgres) Upgrade(ctx context.Context) (unfit string, err error) {
	err = p.held(ctx, func() error { return p.upgrade(ctx) })
	if errors.Is(err, errUnfit) {
		return err.Error(), nil
	}
	return "", wrap("upgrade", err)
}

func (p *Postgres) upgrade(ctx context.Context) error {
	if !p.Older() {
		return nil
	}
	next, aside := p.cfg.Data+upgraded, p.cfg.Data+replaced
	if err := os.RemoveAll(aside); err != nil {
		return err
	}
	if err := p.stop(ctx); err != nil {
		return err
	}
	if err := p.startPrivately(ctx, false, "", true, source{}); err != nil {
		return err
	}
	err := p.checkUpgrade(ctx)
	if stopped := p.stop(ctx); err == nil {
		err = stopped
	}
	if err != nil {
		return err
	}
	if out, err := p.pgUpgrade(ctx, next, "--link"); err != nil {
		return fmt.Errorf("pg_upgrade: %s", lastLines(out, err))
	}
	disk := filepath.Dir(p.cfg.Data)
	if err := os.Rename(p.cfg.Data, aside); err != nil {
		return err
	}
	if err := atomicfile.SyncDir(disk); err != nil {
		return err
	}
	if err := os.Rename(next, p.cfg.Data); err != nil {
		return err
	}
	if err := atomicfile.SyncDir(disk); err != nil {
		return err
	}
	p.segment.Store(0)
	return os.RemoveAll(aside)
}

// checkUpgrade runs every check of an upgrade on the running Postgres of the older major, a primary or a standby: every extension a database uses must be in the image at a version it can be updated to, and pg_upgrade's own check, against an empty data directory of the image's made beside it, must pass; errUnfit names what is missing.
func (p *Postgres) checkUpgrade(ctx context.Context) error {
	unfit, err := p.unfitExtensions(ctx)
	switch {
	case err != nil:
		return err
	case len(unfit) > 0:
		return fmt.Errorf("%w: %s", errUnfit, strings.Join(unfit, "; "))
	}
	next := p.cfg.Data + upgraded
	if err := os.RemoveAll(next); err != nil {
		return err
	}
	if _, err := p.run(ctx, command{name: "initdb", own: true, args: append([]string{"--pgdata=" + next}, initdbArgs...)}); err != nil {
		return err
	}
	if out, err := p.pgUpgrade(ctx, next, "--check"); err != nil {
		return fmt.Errorf("%w: pg_upgrade's check: %s", errUnfit, lastLines(out, err))
	}
	return nil
}

// pgUpgrade runs the image's pg_upgrade from the data directory to next, in the disk's own directory, where it writes what it leaves behind.
func (p *Postgres) pgUpgrade(ctx context.Context, next string, mode string) (string, error) {
	disk := filepath.Dir(p.cfg.Data)
	args := []string{mode, "--old-bindir=" + filepath.Join(p.cfg.Old, "bin"), "--new-bindir=" + p.cfg.Bin,
		"--old-datadir=" + p.cfg.Data, "--new-datadir=" + next, "--username=" + superuser, "--socketdir=" + disk,
		"--old-port=" + strconv.Itoa(oldUpgradePort), "--new-port=" + strconv.Itoa(newUpgradePort)}
	return p.run(ctx, command{name: "pg_upgrade", own: true, dir: disk, args: args})
}

func lastLines(out string, err error) string {
	lines := strings.Split(strings.TrimSpace(out), "\n")
	return strings.TrimSpace(strings.Join(lines[max(0, len(lines)-6):], " ") + " " + err.Error())
}

// unfitExtensions names each extension a database uses that the image lacks, or holds at no version it can update the database's from.
func (p *Postgres) unfitExtensions(ctx context.Context) ([]string, error) {
	dbs, err := p.databases(ctx)
	if err != nil {
		return nil, err
	}
	var unfit []string
	for _, db := range dbs {
		out, err := p.queryIn(ctx, db.Name, `SELECT coalesce(json_agg(json_build_object('name', extname, 'version', extversion) ORDER BY extname), '[]'::json) FROM pg_extension;`)
		if err != nil {
			return nil, err
		}
		var used []struct{ Name, Version string }
		if err := json.Unmarshal([]byte(out), &used); err != nil {
			return nil, fmt.Errorf("the extensions of database %s: %w", db.Name, err)
		}
		for _, e := range used {
			if !p.updatable(e.Name, e.Version) {
				unfit = append(unfit, fmt.Sprintf("extension %s %s in database %s", e.Name, e.Version, db.Name))
			}
		}
	}
	return unfit, nil
}

// updatable is whether the image holds the extension and knows the version: a script installs it, updates to it, or updates from it.
func (p *Postgres) updatable(name, version string) bool {
	dir := filepath.Join(p.cfg.Share, "extension")
	if _, err := os.Stat(filepath.Join(dir, name+".control")); err != nil {
		return false
	}
	for _, script := range []string{name + "--" + version + ".sql", name + "--*--" + version + ".sql", name + "--" + version + "--*.sql"} {
		if found, err := filepath.Glob(filepath.Join(dir, script)); err == nil && len(found) > 0 {
			return true
		}
	}
	return false
}
