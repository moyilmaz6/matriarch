package postgres

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/moyilmaz6/matriarch/internal/settings"
)

const settingsEvery = time.Second

func (p *Postgres) machine() settings.Machine {
	return settings.Machine{Port: p.cfg.Port, Socket: p.cfg.Socket, TLS: p.cfg.TLS, Extensions: p.extensionPath(), Replication: p.cfg.Replication, Hold: p.cfg.Hold, Major: p.cfg.Major}
}

// matriarchs are Matriarch's own settings as the command line of every Postgres it starts, matched by the disk's control file.
func (p *Postgres) matriarchs(control map[string]int64) []string {
	var args []string
	for _, s := range settings.Match(settings.Own(p.machine()), control) {
		if s.Origin == settings.Matriarchs {
			args = append(args, "-c", s.Name+"="+s.Value)
		}
	}
	return args
}

// controlNames are pg_controldata's names of the settings a standby must match, where they differ from Postgres's.
var controlNames = map[string]string{"max_prepared_transactions": "max_prepared_xacts", "max_locks_per_transaction": "max_locks_per_xact"}

// control is the disk's own value of each setting a standby must match, from its control file.
func (p *Postgres) control(ctx context.Context) (map[string]int64, error) {
	fields, err := p.controlData(ctx)
	if err != nil {
		return nil, err
	}
	control := map[string]int64{}
	for _, name := range settings.Matched {
		field := cmp.Or(controlNames[name], name) + " setting"
		n, err := strconv.ParseInt(fields[field], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("pg_controldata: %s: %w", field, err)
		}
		control[name] = n
	}
	return control, nil
}

// rendered is the settings file, the sized settings and yours as the config says now matched by the disk's control file, and the hash of yours.
func (p *Postgres) rendered(control map[string]int64) (file, hash string, err error) {
	if p.cfg.Settings == nil {
		return "", settings.Hash(nil), nil
	}
	yours, cpu, memory, err := p.cfg.Settings()
	if err != nil {
		return "", "", err
	}
	return render(settings.Match(settings.Resolve(yours, cpu, memory, p.machine()), control)), settings.Hash(yours), nil
}

func render(all []settings.Setting) string {
	var b strings.Builder
	for _, s := range all {
		if s.Origin != settings.Matriarchs {
			b.WriteString(s.Name + " = " + quote(s.Value) + "\n")
		}
	}
	return b.String()
}

// parsed is a settings file as render writes it.
func parsed(file string) []settings.Setting {
	var all []settings.Setting
	for line := range strings.Lines(file) {
		name, value, ok := strings.Cut(strings.TrimSpace(line), " = ")
		if ok {
			value = strings.NewReplacer(`\\`, `\`, `''`, `'`).Replace(strings.TrimSuffix(strings.TrimPrefix(value, "'"), "'"))
			all = append(all, settings.Setting{Name: name, Value: value, Origin: settings.Yours})
		}
	}
	return all
}

// acceptedFile keeps the settings file Postgres last accepted while a new one waits for its judgement, so one it never judged does not outlive a crash.
const acceptedFile = "matriarch-settings.accepted"

// matchSettings puts back the settings file Postgres last accepted in place of one it never judged, writes a new disk's first settings file from the config, and raises the settings a standby must match in the file Postgres last accepted to the disk's own; every other change is Postgres's to accept, while it runs.
func (p *Postgres) matchSettings(control map[string]int64) error {
	if _, err := p.putAcceptedBack(); err != nil {
		return err
	}
	have, err := os.ReadFile(p.path(settingsFile))
	if os.IsNotExist(err) {
		file, _, err := p.rendered(control)
		if err != nil {
			return err
		}
		return p.accept(file)
	}
	if err != nil {
		return err
	}
	if matched := render(settings.Match(parsed(string(have)), control)); matched != string(have) {
		return p.accept(matched)
	}
	return nil
}

// accept writes file as the settings file Postgres accepts.
func (p *Postgres) accept(file string) error {
	if err := p.put(file, acceptedFile); err != nil {
		return err
	}
	return p.put(file, settingsFile)
}

// putAcceptedBack puts the settings file Postgres last accepted back in place of another, and says whether it did.
func (p *Postgres) putAcceptedBack() (bool, error) {
	accepted, err := os.ReadFile(p.path(acceptedFile))
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	have, err := os.ReadFile(p.path(settingsFile))
	if err != nil && !os.IsNotExist(err) {
		return false, err
	}
	if err == nil && string(have) == string(accepted) {
		return false, nil
	}
	return true, p.put(string(accepted), settingsFile)
}

// putBackAtStart puts back the settings file Postgres last accepted when the agent starts, for a running Postgres too.
func (p *Postgres) putBackAtStart(ctx context.Context) error {
	back, err := p.putAcceptedBack()
	if err != nil || !back {
		return err
	}
	up, err := p.running(ctx)
	if err != nil || !up {
		return err
	}
	p.log.Info("a settings file Postgres never judged is replaced by the one it last accepted")
	return p.reload(ctx)
}

// kept is how the settings file stands: the hash of the settings Postgres last accepted, the file it accepted and the one it refused, with its reason, and the file a primary start ran that Postgres refused at start, with its reason.
type kept struct {
	mu                  sync.Mutex
	applied, refusedWhy string
	accepted, refused   string
	atStart, atStartWhy string
}

func (k *kept) state() (applied, refusedWhy string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.applied, cmp.Or(k.refusedWhy, k.atStartWhy)
}

// KeepSettings keeps a running Postgres's settings file as the config says until ctx ends: Postgres judges each new file, reloading what it can and leaving the rest for a restart, and a file it refuses is put back to the last it accepted.
func (p *Postgres) KeepSettings(ctx context.Context) error {
	if err := p.held(ctx, func() error { return p.putBackAtStart(ctx) }); err != nil && ctx.Err() == nil {
		p.log.Warn("the settings file Postgres last accepted is not put back yet; it is at the next start", "err", err)
	}
	failed := ""
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(settingsEvery):
		}
		err := p.held(ctx, func() error { return p.keepSettings(ctx) })
		if err != nil && err.Error() != failed && ctx.Err() == nil {
			p.log.Warn("the settings are not kept yet; tried again", "err", err)
		}
		failed = ""
		if err != nil {
			failed = err.Error()
		}
	}
}

func (p *Postgres) keepSettings(ctx context.Context) error {
	if err := p.keepExtensions(); err != nil {
		return err
	}
	up, err := p.running(ctx)
	if err != nil || !up {
		return err
	}
	control, err := p.control(ctx)
	if err != nil {
		return err
	}
	want, hash, err := p.rendered(control)
	if err != nil {
		return err
	}
	have, err := os.ReadFile(p.path(settingsFile))
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	back := string(have)
	if accepted, err := os.ReadFile(p.path(acceptedFile)); err == nil {
		back = string(accepted)
	} else if !os.IsNotExist(err) {
		return err
	}
	p.kept.mu.Lock()
	if want != p.kept.refused {
		p.kept.refused, p.kept.refusedWhy = "", ""
	}
	judged := p.kept.refusedWhy != "" || want == string(have) && want == p.kept.accepted && hash == p.kept.applied
	p.kept.mu.Unlock()
	if judged {
		return nil
	}
	if want != string(have) {
		if err := p.put(back, acceptedFile); err != nil {
			return err
		}
		if err := p.put(want, settingsFile); err != nil {
			return err
		}
		if err := p.reload(ctx); err != nil {
			return errors.Join(err, p.putBack(ctx, back))
		}
	}
	refusal, err := p.judge(ctx)
	if err != nil {
		return errors.Join(err, p.putBack(ctx, back))
	}
	if refusal != "" {
		if err := p.putBack(ctx, back); err != nil {
			return err
		}
		p.log.Warn("Postgres refuses the config's settings; the last it accepted stay", "why", refusal)
	} else if want != back {
		if err := p.put(want, acceptedFile); err != nil {
			return err
		}
	}
	p.kept.mu.Lock()
	defer p.kept.mu.Unlock()
	if refusal != "" {
		p.kept.refused, p.kept.refusedWhy = want, refusal
		return nil
	}
	if want != p.kept.accepted {
		p.log.Info("the settings changed; Postgres accepted them")
	}
	p.kept.accepted, p.kept.applied = want, hash
	return nil
}

func (p *Postgres) reload(ctx context.Context) error {
	_, err := p.run(ctx, command{name: "pg_ctl", args: []string{"reload", "-D", p.cfg.Data}})
	return err
}

// putBack puts the settings file back as it was accepted, unless it is so already.
func (p *Postgres) putBack(ctx context.Context, file string) error {
	have, err := os.ReadFile(p.path(settingsFile))
	if err == nil && string(have) == file {
		return nil
	}
	if err := p.put(file, settingsFile); err != nil {
		return err
	}
	return p.reload(ctx)
}

// judgeSQL reads the settings files as Postgres would apply them, then which settings wait for a restart: reading them marks each setting whose new value waits for one.
const judgeSQL = `SELECT coalesce(json_agg(json_build_object('name', name, 'error', error, 'line', sourceline)), '[]'::json) AS errors
  FROM pg_file_settings WHERE error IS NOT NULL \gset
SELECT json_build_object('errors', :'errors'::json,
  'restart', coalesce((SELECT json_agg(name) FROM pg_settings WHERE pending_restart), '[]'::json));`

// waitsForRestart is how Postgres names a setting taken out of the file that it can drop only at a restart.
var waitsForRestart = regexp.MustCompile(`^parameter "([^"]+)" cannot be changed without restarting the server$`)

// judge is Postgres's reason for refusing the settings files, empty when it accepts them; a setting that waits for a restart is no refusal.
func (p *Postgres) judge(ctx context.Context) (string, error) {
	out, err := p.query(ctx, judgeSQL)
	if err != nil {
		return "", err
	}
	var judged struct {
		Errors []struct {
			Name  *string `json:"name"`
			Error string  `json:"error"`
			Line  int     `json:"line"`
		} `json:"errors"`
		Restart []string `json:"restart"`
	}
	if err := json.Unmarshal([]byte(out), &judged); err != nil {
		return "", fmt.Errorf("judge the settings: %w", err)
	}
	var reasons []string
	for _, e := range judged.Errors {
		name := ""
		if e.Name != nil {
			name = *e.Name
		} else if m := waitsForRestart.FindStringSubmatch(e.Error); m != nil {
			name = m[1]
		}
		switch {
		case name != "" && slices.Contains(judged.Restart, name):
		case e.Name != nil:
			reasons = append(reasons, name+": "+e.Error)
		default:
			reasons = append(reasons, fmt.Sprintf("line %d: %s", e.Line, e.Error))
		}
	}
	return strings.Join(reasons, "; "), nil
}
