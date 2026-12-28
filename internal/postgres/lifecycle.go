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
