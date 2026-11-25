package postgres

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/moyilmaz6/matriarch/internal/atomicfile"
	"github.com/moyilmaz6/matriarch/internal/cluster"
)

var controlFile = filepath.Join("global", "pg_control")

// Empty empties the data directory for a fill; it refuses one that holds a log.
func (p *Postgres) Empty(ctx context.Context) error {
	return wrap("empty", p.held(ctx, func() error { return p.emptyData(ctx) }))
}

// Placed makes a filled data directory a stopped standby that follows nothing, writing control, its control file, last.
func (p *Postgres) Placed(ctx context.Context, control []byte) error {
	return wrap("place a copy", p.held(ctx, func() error { return p.placed(ctx, control) }))
}

func (p *Postgres) placed(ctx context.Context, control []byte) error {
	if err := os.MkdirAll(p.path("pg_wal", "archive_status"), 0o700); err != nil {
		return err
	}
	if err := p.resetSettings(); err != nil {
		return err
	}
	if _, err := p.run(ctx, command{name: "initdb", args: []string{"--sync-only", "--pgdata=" + p.cfg.Data}}); err != nil {
		return err
	}
	return atomicfile.Write(p.path(controlFile), bytes.NewReader(control), 0o600)
}

// Replay recovers a placed copy privately with the log of place up to point, taking no history above highest, promotes it onto the next history number and stops it; with hold, the cable's slot is made first, at the copy's own start, so the disk keeps its log from before the fork until the cable has shipped it; where the log raises a setting a standby must match, it starts again with the raised value, Postgres's own refusal otherwise.
func (p *Postgres) Replay(ctx context.Context, place string, highest cluster.Term, point cluster.Point, hold bool) error {
	return wrap("replay from "+place, p.held(ctx, func() error {
		if hold {
			if err := p.holdFrom(ctx, place, highest); err != nil {
				return err
			}
		}
		return p.replay(ctx, place, highest, point)
	}))
}

// holdFrom starts a placed copy privately as a standby paused where its recovery first reaches a consistent state, makes the cable's slot there and stops it; the slot reserves the log from that position, which lies before any fork a replay of the copy promotes at.
func (p *Postgres) holdFrom(ctx context.Context, place string, highest cluster.Term) error {
	if p.cfg.FetchLog == "" {
		return errors.New("no command to fetch log with")
	}
	target, err := targetTimeline(highest)
	if err != nil {
		return err
	}
	fetch, err := p.fetchLog(ctx, place, true, highest)
	if err != nil {
		return err
	}
	settings := []string{"-c", "restore_command=" + fetch, "-c", target, "-c", "recovery_target=immediate", "-c", "recovery_target_action=pause"}
	err = p.untilMatching(ctx, func() error {
		since := p.logSize()
		if err := p.launch(ctx, false, standbySignal, "", "", source{place: place, target: highest}, settings...); err != nil {
			return err
		}
		return p.awaitPaused(ctx, since)
	})
	if err != nil {
		return err
	}
	if _, err := p.query(ctx, reserveSQL, "slot="+cableSlot); err != nil {
		return err
	}
	return p.stop(ctx)
}

func (p *Postgres) awaitPaused(ctx context.Context, since int64) error {
	for {
		if out, err := p.query(ctx, "SELECT pg_get_wal_replay_pause_state();"); err == nil && strings.TrimSpace(out) == "paused" {
			return nil
		}
		up, err := p.running(ctx)
		if err != nil {
			return err
		}
		if !up {
			return p.exited(since)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(awaitEvery):
		}
	}
}

// untilMatching runs start again at each raise of a setting a standby must match that stopped it; any other failure is its own.
func (p *Postgres) untilMatching(ctx context.Context, start func() error) error {
	for {
		before, err := p.control(ctx)
		if err != nil {
			return err
		}
		err = start()
		if err == nil {
			return nil
		}
		if !strings.Contains(err.Error(), insufficientSettings) {
			return err
		}
		after, cerr := p.control(ctx)
		if cerr != nil || !rose(before, after) {
			return err
		}
		p.log.Info("the log raised a setting a standby must match; the replay starts again at it", "settings", after)
	}
}

func (p *Postgres) replay(ctx context.Context, place string, highest cluster.Term, point cluster.Point) error {
	if p.cfg.FetchLog == "" {
		return errors.New("no command to fetch log with")
	}
	target, err := targetTimeline(highest)
	if err != nil {
		return err
	}
	fetch, err := p.fetchLog(ctx, place, true, highest)
	if err != nil {
		return err
	}
	settings := []string{
		"-c", "restore_command=" + fetch,
		"-c", target,
		"-c", "recovery_target_action=promote",
	}
	if point.Until != 0 {
		until := time.UnixMicro(int64(point.Until)).UTC().Format("2006-01-02 15:04:05.999999+00")
		settings = append(settings, "-c", "recovery_target_time="+until)
	}
	switch {
	case point.At != 0:
		settings = append(settings, "-c", "recovery_target_lsn="+point.At.String(), "-c", "recovery_target_inclusive=off")
	case point.Through != 0:
		settings = append(settings, "-c", "recovery_target_lsn="+point.Through.String(), "-c", "recovery_target_inclusive=on")
	}
	err = p.untilMatching(ctx, func() error {
		return p.startPrivately(ctx, false, recoverySignal, true, source{place: place, target: highest}, settings...)
	})
	if err != nil {
		return err
	}
	return p.stop(ctx)
}

// targetTimeline names the highest history a recovery takes, since history numbers skip and Postgres looks for the latest only while they do not.
func targetTimeline(highest cluster.Term) (string, error) {
	if highest == 0 {
		return "", errors.New("no history named to replay up to")
	}
	return "recovery_target_timeline=" + strconv.FormatUint(uint64(highest), 10), nil
}

func (p *Postgres) ahead(ctx context.Context, place string, highest cluster.Term) error {
	target, err := targetTimeline(highest)
	if err != nil {
		return err
	}
	up, err := p.running(ctx)
	if err != nil {
		return err
	}
	if up {
		ceiling, err := p.query(ctx, "SELECT CASE WHEN pg_is_in_recovery() THEN current_setting('recovery_target_timeline') END;")
		if err != nil {
			return err
		}
		if n, err := strconv.ParseUint(ceiling, 10, 32); err != nil || cluster.Term(n) >= highest {
			return nil
		}
		if err := p.stop(ctx); err != nil {
			return err
		}
	}
	if p.cfg.FetchLog == "" {
		return errors.New("no command to fetch log with")
	}
	fetch, err := p.fetchLog(ctx, place, true, highest)
	if err != nil {
		return err
	}
	return p.startPrivately(ctx, false, standbySignal, false, source{place: place, target: highest}, "-c", "restore_command="+fetch, "-c", target)
}

// CatchUp stops the disk built ahead, replays the log of place to point, taking no history above highest, promotes it onto the next history number and stops it.
func (p *Postgres) CatchUp(ctx context.Context, place string, highest cluster.Term, point cluster.Point) error {
	return wrap("catch up from "+place, p.held(ctx, func() error {
		if err := p.stop(ctx); err != nil {
			return err
		}
		return p.replay(ctx, place, highest, point)
	}))
}

// StartForMembers starts the founder's database closed to the application, then listening, so the members follow it from its term start; one that listens already is left as it is.
func (p *Postgres) StartForMembers(ctx context.Context) error {
	return wrap("start for the members", p.held(ctx, func() error {
		if up, err := p.running(ctx); err != nil {
			return err
		} else if up {
			listen, err := p.query(ctx, "SHOW listen_addresses;")
			if err != nil || listen == "*" {
				return err
			}
		}
		if err := p.stop(ctx); err != nil {
			return err
		}
		if err := p.startPrivately(ctx, true, "", true, source{}); err != nil {
			return err
		}
		if err := p.Access(ctx, false); err != nil {
			return err
		}
		if err := p.stop(ctx); err != nil {
			return err
		}
		since := p.logSize()
		if err := p.launch(ctx, true, "", "*", "", source{}); err != nil {
			return err
		}
		return p.await(ctx, true, since)
	}))
}

// insufficientSettings is how Postgres stops a replay at a primary's raise of a setting a standby must match; it keeps the raised values in the control file first.
const insufficientSettings = "recovery aborted because of insufficient parameter settings"

func rose(before, after map[string]int64) bool {
	for name, n := range after {
		if n > before[name] {
			return true
		}
	}
	return false
}

// initdbArgs make every data directory Matriarch creates, and the one an upgrade writes, alike.
var initdbArgs = []string{
	"--username=" + superuser, "--auth=trust", "--no-instructions",
	"--encoding=UTF8", "--locale=C", "--locale-provider=builtin", "--builtin-locale=C.UTF-8",
}

// Create runs initdb on an empty data directory and starts it privately on history number 1.
func (p *Postgres) Create(ctx context.Context) error {
	return wrap("create", p.held(ctx, func() error { return p.create(ctx) }))
}

func (p *Postgres) create(ctx context.Context) error {
	if err := p.emptyData(ctx); err != nil {
		return err
	}
	if _, err := p.run(ctx, command{name: "initdb", args: append([]string{"--pgdata=" + p.cfg.Data}, initdbArgs...)}); err != nil {
		return err
	}
	return p.startPrivately(ctx, true, "", true, source{})
}

// PromotePrivately starts a surviving disk privately as a standby that follows nothing and promotes it onto the next history number.
func (p *Postgres) PromotePrivately(ctx context.Context) error {
	return wrap("promote privately", p.held(ctx, func() error { return p.promotePrivately(ctx) }))
}

func (p *Postgres) promotePrivately(ctx context.Context) error {
	if err := p.stop(ctx); err != nil {
		return err
	}
	if err := p.resetSettings(); err != nil {
		return err
	}
	if err := p.startPrivately(ctx, false, standbySignal, false, source{}); err != nil {
		return err
	}
	since := p.logSize()
	if err := p.signalPromotion(ctx); err != nil {
		return err
	}
	return p.await(ctx, true, since)
}

// StartPrivately starts a founder's unpublished disk again on its own socket only, so an interrupted founding can write its term start; as the primary of a fresh founding it runs the config's settings, not its copy's.
func (p *Postgres) StartPrivately(ctx context.Context) error {
	return wrap("start privately", p.held(ctx, func() error {
		if err := p.stop(ctx); err != nil {
			return err
		}
		return p.startPrivately(ctx, true, "", true, source{})
	}))
}

// Discard stops Postgres and empties the data directory.
func (p *Postgres) Discard(ctx context.Context) error {
	return wrap("discard", p.held(ctx, func() error {
		if err := p.stop(ctx); err != nil {
			return err
		}
		p.segment.Store(0)
		for _, dir := range []string{p.cfg.Data, p.cfg.Data + upgraded, p.cfg.Data + replaced} {
			if err := os.RemoveAll(dir); err != nil {
				return err
			}
		}
		return os.MkdirAll(p.cfg.Data, 0o700)
	}))
}

func (p *Postgres) emptyData(ctx context.Context) error {
	if _, err := os.Stat(p.path(controlFile)); err == nil {
		l, err := p.layout(ctx)
		if err != nil {
			return err
		}
		files, err := p.listWAL(l.segment)
		if err != nil {
			return err
		}
		if len(files.segments) > 0 {
			return errors.New("the data directory holds a log")
		}
	}
	p.segment.Store(0)
	if err := os.RemoveAll(p.cfg.Data); err != nil {
		return err
	}
	return os.MkdirAll(p.cfg.Data, 0o700)
}
