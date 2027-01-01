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

func (p *Postgres) matriarchs(control map[string]int64) []string {
	var args []string
	for _, s := range settings.Match(settings.Own(p.machine()), control) {
		if s.Origin == settings.Matriarchs {
			args = append(args, "-c", s.Name+"="+s.Value)
		}
	}
	return args
}

// pg_controldata's names, where they differ from Postgres's.
var controlNames = map[string]string{"max_prepared_transactions": "max_prepared_xacts", "max_locks_per_transaction": "max_locks_per_xact"}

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

const acceptedFile = "matriarch-settings.accepted"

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

// lowerSettings keeps a new primary from starting on what the one it was built from ran, which a reload never lowers.
func (p *Postgres) lowerSettings(control map[string]int64) error {
	if err := p.matchSettings(control); err != nil {
		return err
	}
	have, err := os.ReadFile(p.path(settingsFile))
	if err != nil {
		return err
	}
	file, _, err := p.rendered(control)
	if err != nil {
		return err
	}
	asked := values(parsed(file))
	var all []settings.Setting
	for _, s := range parsed(string(have)) {
		value, ok := asked[s.Name]
		switch {
		case !slices.Contains(settings.Matched, s.Name):
		case !ok:
			continue
		case settings.Above(s.Value, value):
			s.Value = value
		}
		all = append(all, s)
	}
	if lowered := render(all); lowered != string(have) {
		return p.accept(lowered)
	}
	return nil
}

func (p *Postgres) runsAbove(ctx context.Context, control map[string]int64) (bool, error) {
	out, err := p.query(ctx, "SELECT name || ' = ' || quote_literal(setting) FROM pg_settings WHERE name = ANY(:'names'::text[]);", "names={"+strings.Join(settings.Matched, ",")+"}")
	if err != nil {
		return false, err
	}
	file, _, err := p.rendered(control)
	if err != nil {
		return false, err
	}
	asked := values(parsed(file))
	return slices.ContainsFunc(parsed(out), func(s settings.Setting) bool {
		value, ok := asked[s.Name]
		return ok && settings.Above(s.Value, value)
	}), nil
}

func values(all []settings.Setting) map[string]string {
	of := map[string]string{}
	for _, s := range all {
		of[s.Name] = s.Value
	}
	return of
}

func (p *Postgres) accept(file string) error {
	if err := p.put(file, acceptedFile); err != nil {
		return err
	}
	return p.put(file, settingsFile)
}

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

const judgeSQL = `SELECT coalesce(json_agg(json_build_object('name', name, 'error', error, 'line', sourceline)), '[]'::json) AS errors
  FROM pg_file_settings WHERE error IS NOT NULL \gset
SELECT json_build_object('errors', :'errors'::json,
  'restart', coalesce((SELECT json_agg(name) FROM pg_settings WHERE pending_restart), '[]'::json));`

var waitsForRestart = regexp.MustCompile(`^parameter "([^"]+)" cannot be changed without restarting the server$`)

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
