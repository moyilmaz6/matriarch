package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/settings"
)

const (
	pgCtlNotRunning = 3
	pgCtlNoData     = 4
	pgCtlTimeout    = "3600"
	awaitEvery      = 250 * time.Millisecond
)

var errExited = errors.New("postgres exited")

func (p *Postgres) running(ctx context.Context) (bool, error) {
	_, err := p.run(ctx, command{name: "pg_ctl", args: []string{"status", "-D", p.cfg.Data}})
	switch exitCode(err) {
	case 0:
		return true, nil
	case pgCtlNotRunning, pgCtlNoData:
		return false, nil
	}
	return false, err
}

func exitCode(err error) int {
	if err == nil {
		return 0
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return exit.ExitCode()
	}
	return -1
}

// Start returns once the postmaster is launched and can be observed, not once it accepts connections, its log fetched from the folder Folder names; a disk with log of its own takes no history above its own from the store, unless it is a read replica's, which needs no decision of the cluster.
func (p *Postgres) Start(ctx context.Context) error {
	return wrap("start", p.held(ctx, func() error { return p.launchStandby(ctx) }))
}

func (p *Postgres) launchStandby(ctx context.Context) error {
	up, err := p.running(ctx)
	if err != nil || up {
		return err
	}
	var place string
	var fetch []string
	if p.cfg.FetchLog != "" {
		_, _, lineage, err := p.ownLineage(ctx)
		if err != nil {
			return err
		}
		var own cluster.Term
		if len(lineage) > 0 {
			own = lineage[len(lineage)-1].Number
		}
		if place, err = p.cfg.Folder(ctx); err != nil {
			return err
		}
		command, err := p.fetchLog(ctx, place, false, own)
		if err != nil {
			return err
		}
		fetch = []string{"-c", "restore_command=" + command}
	}
	args, err := p.ready(ctx, false, standbySignal, "*", "", source{place: place}, fetch...)
	if err != nil {
		return err
	}
	p.start.mu.Lock()
	defer p.start.mu.Unlock()
	p.failed()
	_, err = p.launched(ctx, args)
	return err
}

// StartPrimary starts one instance's disk without a standby signal, so Postgres finishes its crash recovery and serves as the primary on its own history; it runs the config's settings a standby must match, as a fresh founding does, unless Postgres refused them at the last start.
func (p *Postgres) StartPrimary(ctx context.Context) error {
	return wrap("start as the primary", p.held(ctx, func() error { return p.launchPrimary(ctx) }))
}

func (p *Postgres) launchPrimary(ctx context.Context) error {
	up, err := p.running(ctx)
	if err != nil || up {
		return err
	}
	p.start.mu.Lock()
	run, err := p.primarySettings(p.failed())
	p.start.mu.Unlock()
	if err != nil {
		return fmt.Errorf("prepare settings: %w", err)
	}
	args, err := p.ready(ctx, true, "", "*", run, source{})
	if err != nil {
		return err
	}
	p.start.mu.Lock()
	defer p.start.mu.Unlock()
	launched, err := p.launched(ctx, args)
	if launched {
		p.start.ran = run
	}
	return err
}

// primarySettings is the settings file a restart of one instance runs in place of the one Postgres last accepted: that one with each setting a standby must match at the config's value, so a restart lowers one the config lowered; empty runs the accepted one. Postgres's judgement makes it the accepted file once it runs; one it refused at start, failed with the last launch running it, is not run again until the config changes, and its reason is kept for the report. A disk with no settings file yet gets the config's at launch.
func (p *Postgres) primarySettings(failed bool) (string, error) {
	if _, err := p.putAcceptedBack(); err != nil {
		return "", err
	}
	have, err := os.ReadFile(p.path(settingsFile))
	if os.IsNotExist(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	want, _, err := p.rendered(nil)
	if err != nil {
		return "", err
	}
	all := parsed(string(have))
	for _, s := range parsed(want) {
		if !slices.Contains(settings.Matched, s.Name) {
			continue
		}
		if at := slices.IndexFunc(all, func(h settings.Setting) bool { return h.Name == s.Name }); at >= 0 {
			all[at].Value = s.Value
		} else {
			all = append(all, s)
		}
	}
	slices.SortFunc(all, func(a, b settings.Setting) int { return strings.Compare(a.Name, b.Name) })
	file := render(all)
	p.kept.mu.Lock()
	defer p.kept.mu.Unlock()
	if file != p.kept.atStart {
		p.kept.atStart, p.kept.atStartWhy = "", ""
	}
	if failed && file == p.start.ran && file != string(have) {
		p.kept.atStart, p.kept.atStartWhy = file, p.start.exitedAs
		p.log.Warn("Postgres refused the config's settings at start; it starts on the last it accepted", "why", p.start.exitedAs)
	}
	if file == string(have) || file == p.kept.atStart {
		return "", nil
	}
	return file, nil
}

func (p *Postgres) failed() bool {
	if p.start.unseen {
		p.start.exitedAs = p.exited(p.start.since).Error()
	}
	return p.start.unseen
}

func (p *Postgres) launched(ctx context.Context, args []string) (bool, error) {
	since := p.logSize()
	err := p.spawn(ctx, args)
	if err != nil && !errors.Is(err, errExited) {
		return false, err
	}
	if err != nil {
		p.start.exitedAs = err.Error()
	}
	p.start.unseen, p.start.since = true, since
	return true, err
}

// Exited is why Postgres exited the last time Start launched it and it was never seen running; empty otherwise.
func (p *Postgres) Exited() string {
	p.start.mu.Lock()
	defer p.start.mu.Unlock()
	return p.start.exitedAs
}

func (p *Postgres) seen() {
	p.start.mu.Lock()
	defer p.start.mu.Unlock()
	p.start.unseen, p.start.exitedAs = false, ""
}

func (p *Postgres) launch(ctx context.Context, fresh bool, signal, listen, run string, s source, settings ...string) error {
	args, err := p.ready(ctx, fresh, signal, listen, run, s, settings...)
	if err != nil {
		return err
	}
	return p.spawn(ctx, args)
}

// ready readies the disk for a launch and returns the postmaster's arguments: the settings a standby must match are raised to the disk's own, unless it is fresh, where a primary on a fresh founding runs the config's. A run file is the settings file it runs in place of the accepted one. The disk is left holding a file for every number on its lineage, its log coming from s.
func (p *Postgres) ready(ctx context.Context, fresh bool, signal, listen, run string, s source, settings ...string) ([]string, error) {
	if p.cfg.TLS == "" {
		return nil, errors.New("no certificate directory")
	}
	var control map[string]int64
	if !fresh {
		var err error
		if control, err = p.control(ctx); err != nil {
			return nil, err
		}
	}
	if err := p.prepare(signal, control); err != nil {
		return nil, fmt.Errorf("prepare settings: %w", err)
	}
	if run != "" {
		if err := p.put(run, settingsFile); err != nil {
			return nil, fmt.Errorf("prepare settings: %w", err)
		}
	}
	if err := p.leaveHistories(ctx, s); err != nil {
		return nil, fmt.Errorf("leave the histories of the disk's lineage: %w", err)
	}
	return append(append(p.matriarchs(control), "-c", "listen_addresses="+listen), settings...), nil
}

// spawn runs the postmaster as this process's own child, its output appended to the log, and returns once it can be observed: its lock file names it, or it exited, which is errExited.
func (p *Postgres) spawn(ctx context.Context, settings []string) error {
	since := p.logSize()
	out, err := os.OpenFile(p.logFile(), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer out.Close()
	cmd := exec.Command(filepath.Join(p.programs(false), "postgres"), append([]string{"-D", p.cfg.Data}, settings...)...)
	cmd.Env, cmd.Stdout, cmd.Stderr = p.environ(), out, out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start postgres: %w", err)
	}
	gone := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(gone)
	}()
	named := strconv.Itoa(cmd.Process.Pid) + "\n"
	every := time.NewTicker(awaitEvery)
	defer every.Stop()
	for {
		if lock, err := os.ReadFile(p.path(lockFile)); err == nil && strings.HasPrefix(string(lock), named) {
			return nil
		}
		select {
		case <-gone:
			return p.exited(since)
		case <-ctx.Done():
			return ctx.Err()
		case <-every.C:
		}
	}
}

func (p *Postgres) startPrivately(ctx context.Context, fresh bool, signal string, primary bool, s source, settings ...string) error {
	since := p.logSize()
	if err := p.launch(ctx, fresh, signal, "", "", s, settings...); err != nil {
		return err
	}
	return p.await(ctx, primary, since)
}

// await waits for Postgres to answer, as a primary when asked; a replay it paused while one is awaited is resumed, so Postgres stops on a setting the log raised instead of waiting.
func (p *Postgres) await(ctx context.Context, primary bool, since int64) error {
	for {
		out, err := p.query(ctx, "SELECT CASE WHEN pg_is_in_recovery() THEN pg_get_wal_replay_pause_state() ELSE 'primary' END;")
		if err == nil && (!primary || out == "primary") {
			return nil
		}
		if err == nil && out == "paused" {
			if _, err := p.query(ctx, "SELECT pg_wal_replay_resume();"); err != nil && !startingUp(err) {
				p.log.Warn("a paused replay is not resumed yet", "err", err)
			}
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

func (p *Postgres) logSize() int64 {
	info, err := os.Stat(p.logFile())
	if err != nil {
		return 0
	}
	return info.Size()
}

func (p *Postgres) exited(since int64) error {
	f, err := os.Open(p.logFile())
	if err != nil {
		return fmt.Errorf("%w: %w", errExited, err)
	}
	defer f.Close()
	b, err := io.ReadAll(io.NewSectionReader(f, since, 1<<40))
	if err != nil {
		return fmt.Errorf("%w: %w", errExited, err)
	}
	last := "no fatal message"
	for line := range strings.Lines(string(b)) {
		for _, level := range []string{"FATAL:", "PANIC:"} {
			if i := strings.Index(line, level); i >= 0 {
				last = strings.TrimSpace(line[i:])
			}
		}
	}
	return fmt.Errorf("%w: %s", errExited, last)
}

func (p *Postgres) logFile() string { return filepath.Join(filepath.Dir(p.cfg.Data), "postgres.log") }

func (p *Postgres) Stop(ctx context.Context) error {
	return p.held(ctx, func() error { return p.stop(ctx) })
}

func (p *Postgres) stop(ctx context.Context) error {
	up, err := p.running(ctx)
	if err != nil || !up {
		return wrap("stop", err)
	}
	if _, err = p.run(ctx, command{name: "pg_ctl", args: []string{"stop", "-m", "fast", "-w", "-t", pgCtlTimeout, "-D", p.cfg.Data}}); err != nil {
		return wrap("stop", err)
	}
	p.seen()
	return nil
}

func wrap(what string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", what, err)
}
