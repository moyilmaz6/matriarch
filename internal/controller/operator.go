package controller

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/moyilmaz6/matriarch/api/v1alpha1"
	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/endpoint"
	"github.com/moyilmaz6/matriarch/internal/authority"
	"github.com/moyilmaz6/matriarch/internal/kube"
	"github.com/moyilmaz6/matriarch/internal/report"
)

// The operator lists the Postgres objects every listEvery, each listing within listWait; a status is written within statusWait.
const (
	listEvery  = 2 * time.Second
	listWait   = 10 * time.Second
	statusWait = 10 * time.Second
)

// Reach makes the Connect of one database from the Secrets the user hands it and the keeper of the controller's own certificate for it.
type Reach func(secrets *Secrets, keeper *authority.Keeper, log *slog.Logger) Connect

// Manager runs one Controller for every Postgres object of its namespaces, every namespace when it names none, and stops it once the object is gone; each runs on its own, so one failing stops no other.
type Manager struct {
	client     *kube.Client
	image      string
	namespaces []string
	listen     string
	reach      Reach
	log        *slog.Logger
	logged     map[string]string

	mu       sync.Mutex
	running  map[string]*database
	stopping map[string]chan struct{}
}

// NewManager is the operator: image is the Matriarch image every database's pods copy the binary from, and listen where it serves the metrics of every database and the status of each.
func NewManager(client *kube.Client, image string, namespaces []string, listen string, reach Reach, log *slog.Logger) *Manager {
	return &Manager{
		client: client, image: image, namespaces: namespaces, listen: listen, reach: reach,
		log: log.With("component", "operator"), logged: map[string]string{},
		running: map[string]*database{}, stopping: map[string]chan struct{}{},
	}
}

// Run lists the Postgres objects every listEvery and serves until ctx ends, then waits for every controller to stop.
func (m *Manager) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	served := make(chan error, 1)
	go func() { served <- m.serve(ctx) }()
	for {
		m.list(ctx)
		select {
		case err := <-served:
			cancel()
			m.wait()
			return err
		case <-ctx.Done():
			m.wait()
			return <-served
		case <-time.After(listEvery):
		}
	}
}

func key(namespace, name string) string { return namespace + "/" + name }

// list starts a controller for each Postgres object that has none, and stops the controller of each that is gone, deleted, or made again under another UID; a namespace that cannot be listed leaves its controllers as they are.
func (m *Manager) list(ctx context.Context) {
	scopes := m.namespaces
	if len(scopes) == 0 {
		scopes = []string{""}
	}
	listed := map[string]v1alpha1.Postgres{}
	reached := map[string]bool{}
	for _, ns := range scopes {
		listCtx, cancel := context.WithTimeout(ctx, listWait)
		items, err := m.client.In(ns).ListPostgres(listCtx)
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				m.logOnce("list "+ns, err.Error(), func() { m.log.Warn("the Postgres objects are not listed", "namespace", ns, "err", err) })
			}
			continue
		}
		delete(m.logged, "list "+ns)
		reached[ns] = true
		for _, p := range items {
			if p.Metadata.DeletionTimestamp == "" {
				listed[key(p.Metadata.Namespace, p.Metadata.Name)] = p
			}
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for k, d := range m.running {
		p, ok := listed[k]
		switch {
		case ok && p.Metadata.UID == d.uid:
			d.set(p)
		case ok || reached[""] || reached[d.namespace]:
			d.cancel()
			m.stopping[k] = d.done
			delete(m.running, k)
			d.log.Info("stopped keeping the database: its Postgres object is gone")
		}
	}
	for k, done := range m.stopping {
		select {
		case <-done:
			delete(m.stopping, k)
		default:
		}
	}
	for k, p := range listed {
		if _, ok := m.running[k]; ok {
			continue
		}
		if _, ok := m.stopping[k]; ok {
			continue
		}
		m.running[k] = m.start(ctx, p)
	}
}

func (m *Manager) logOnce(topic, text string, log func()) {
	if text != m.logged[topic] {
		m.logged[topic] = text
		log()
	}
}

func (m *Manager) start(ctx context.Context, p v1alpha1.Postgres) *database {
	ctx, cancel := context.WithCancel(ctx)
	ns, name := p.Metadata.Namespace, p.Metadata.Name
	d := &database{
		namespace: ns, name: name, uid: p.Metadata.UID, image: m.image,
		kube: m.client.In(ns), log: m.log.With("namespace", ns, "postgres", name),
		cancel: cancel, done: make(chan struct{}), object: p,
	}
	d.log.Info("keeping the database")
	go d.run(ctx, m.reach)
	return d
}

// wait waits for every controller, running or stopping, to stop.
func (m *Manager) wait() {
	m.mu.Lock()
	var done []chan struct{}
	for _, d := range m.running {
		d.cancel()
		done = append(done, d.done)
	}
	done = append(done, slices.Collect(maps.Values(m.stopping))...)
	m.mu.Unlock()
	for _, ch := range done {
		<-ch
	}
}

// databases are the databases kept now, by namespace and name.
func (m *Manager) databases() []*database {
	m.mu.Lock()
	defer m.mu.Unlock()
	all := slices.Collect(maps.Values(m.running))
	slices.SortFunc(all, func(a, b *database) int {
		return cmp.Or(cmp.Compare(a.namespace, b.namespace), cmp.Compare(a.name, b.name))
	})
	return all
}

// serve exposes every database's metrics on endpoint.PathMetrics, labeled with its namespace and name, and each one's status on endpoint.PathStatus/<namespace>/<name>, over plain HTTP, until ctx ends.
func (m *Manager) serve(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+endpoint.PathStatus+"/{namespace}/{name}", func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		d := m.running[key(r.PathValue("namespace"), r.PathValue("name"))]
		m.mu.Unlock()
		if d == nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		now := time.Now()
		if err := report.WriteStatus(w, d.current(now), now); err != nil {
			d.log.Warn("status is not written", "err", err)
		}
	})
	mux.HandleFunc("GET "+endpoint.PathMetrics, func(w http.ResponseWriter, _ *http.Request) {
		now := time.Now()
		var all []report.Labeled
		for _, d := range m.databases() {
			all = append(all, report.Labeled{Labels: []report.Label{{Name: "namespace", Value: d.namespace}, {Name: "name", Value: d.name}}, Report: d.current(now)})
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		if err := report.WriteMetrics(w, all, now); err != nil {
			m.log.Warn("metrics are not written", "err", err)
		}
	})
	server := &http.Server{Addr: m.listen, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		server.Shutdown(shutdown)
	}()
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// database is one Postgres object and the controller that keeps it: the object as last listed, or as its status was last written.
type database struct {
	namespace, name, uid string
	image                string
	kube                 *kube.Client
	log                  *slog.Logger
	cancel               context.CancelFunc
	done                 chan struct{}

	mu         sync.Mutex
	object     v1alpha1.Postgres
	controller *Controller
	// rendered is the fingerprint of the spec last rendered and the generation it was rendered from; refused is the report of a spec refused before the controller ran; logged is the last failure to write the status.
	rendered rendering
	refused  report.Report
	logged   string
}

type rendering struct {
	config     string
	generation int64
}

func (d *database) owner() kube.ObjectRef {
	return kube.ObjectRef{APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.Kind, Name: d.name, Namespace: d.namespace, UID: d.uid}
}

func (d *database) set(p v1alpha1.Postgres) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.object = p
}

// Config is the desired state: the Postgres object's spec as last listed, rendered as the config it describes.
func (d *database) Config(ctx context.Context) ([]byte, error) {
	d.mu.Lock()
	p := d.object
	d.mu.Unlock()
	data, err := p.Config(d.image)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	d.rendered = rendering{config: config.Fingerprint(data), generation: p.Metadata.Generation}
	d.mu.Unlock()
	return data, nil
}

// run starts the controller once the spec can be run, saying until then why it cannot, and runs it until ctx ends; a controller that stops with an error is started again after a wait that doubles up to restartMost.
func (d *database) run(ctx context.Context, reach Reach) {
	defer close(d.done)
	wait := restartFirst
	for {
		cfg, ok := d.runnable(ctx)
		if !ok {
			return
		}
		keeper := new(authority.Keeper)
		c := New(cfg, d, d.kube, reach(NewSecrets(d.kube), keeper, d.log), keeper, d.owner(), d.log)
		c.reported = d.report
		d.mu.Lock()
		d.controller = c
		d.mu.Unlock()
		err := c.Run(ctx)
		if ctx.Err() != nil || err == nil {
			return
		}
		d.log.Error("the controller stopped; it starts again", "err", err, "after", wait)
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		wait = min(2*wait, restartMost)
	}
}

// A controller that stops with an error starts again after restartFirst, then after twice the last wait, at most restartMost.
const (
	restartFirst = time.Second
	restartMost  = time.Minute
)

// runnable is the config of the spec once it can be run, saying until then why it cannot; false once ctx ends.
func (d *database) runnable(ctx context.Context) (config.Config, bool) {
	said := ""
	for {
		data, err := d.Config(ctx)
		var cfg config.Config
		if err == nil {
			cfg, err = config.Parse(data)
		}
		if err == nil {
			err = errors.Join(ValidateHanded(cfg), cfg.ValidateKubernetes())
		}
		if err == nil {
			return cfg, true
		}
		r := refused(time.Now(), config.Fingerprint(data), err.Error())
		d.mu.Lock()
		d.refused = r
		d.mu.Unlock()
		if err.Error() != said {
			said = err.Error()
			d.log.Warn("the spec cannot be run", "err", err)
			tell(ctx, d.kube, d.owner(), report.Event{Warning: true, Reason: ReasonSpecRefused, Message: refusal(said)}, d.log)
		}
		d.report(ctx, r)
		select {
		case <-ctx.Done():
			return config.Config{}, false
		case <-time.After(listEvery):
		}
	}
}

// current is the controller's report as it stands now, else the spec's refusal, else an empty one that is no longer believed.
func (d *database) current(now time.Time) report.Report {
	d.mu.Lock()
	c, r := d.controller, d.refused
	d.mu.Unlock()
	switch {
	case c != nil:
		return c.Current(now)
	case !r.At.IsZero():
		return r
	}
	return report.Stale(report.Report{}, now, 0, report.NoReport)
}

// report writes r into the Postgres object's status when it says something else than the status, or the status was written longer than report.Recent ago; observedGeneration is the generation the report's spec was rendered from. An object that changed since it was listed is written after the next listing.
func (d *database) report(ctx context.Context, r report.Report) {
	at := r.At
	if at.IsZero() {
		at = time.Now()
	}
	d.mu.Lock()
	p := d.object
	generation := p.Status.ObservedGeneration
	if r.Config != "" && r.Config == d.rendered.config {
		generation = d.rendered.generation
	}
	d.mu.Unlock()
	want := v1alpha1.PostgresStatus{
		ObservedGeneration: generation, Answer: r.Answer.String(), Doing: r.Doing, Why: r.Why,
		Question: r.Question, Refusal: r.Refusal, Settled: r.Settled, Config: r.Config, At: at.UTC().Format(time.RFC3339),
	}
	if sameStatus(p.Status, want) {
		return
	}
	p.Status = want
	ctx, cancel := context.WithTimeout(ctx, statusWait)
	defer cancel()
	written, err := d.kube.UpdatePostgresStatus(ctx, p)
	if err != nil {
		if errors.Is(err, kube.ErrConflict) || errors.Is(err, kube.ErrNotFound) || ctx.Err() != nil {
			return
		}
		d.mu.Lock()
		said := d.logged
		d.logged = err.Error()
		d.mu.Unlock()
		if said != err.Error() {
			d.log.Warn("the status is not written", "err", err)
		}
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.logged = ""
	if d.object.Metadata.ResourceVersion == p.Metadata.ResourceVersion {
		d.object = written
	}
}

// sameStatus is whether the status written says what want says, and was written within report.Recent of it.
func sameStatus(have, want v1alpha1.PostgresStatus) bool {
	written, err := time.Parse(time.RFC3339, have.At)
	now, _ := time.Parse(time.RFC3339, want.At)
	have.At, want.At = "", ""
	return err == nil && have == want && now.Sub(written) < report.Recent
}
