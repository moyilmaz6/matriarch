package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/moyilmaz6/matriarch/api/v1alpha1"
	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/internal/authority"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/founding"
	"github.com/moyilmaz6/matriarch/internal/kube"
	"github.com/moyilmaz6/matriarch/internal/rendered"
	"github.com/moyilmaz6/matriarch/internal/report"
	"github.com/moyilmaz6/matriarch/status"
)

type Controller struct {
	cfg      config.Config
	now      config.Config
	desired  Desired
	kube     Kubernetes
	connect  Connect
	keeper   *authority.Keeper
	log      *slog.Logger
	logged   map[string]string
	probes   probes
	runs     map[string]*Cluster
	store    Place
	owner    kube.ObjectRef
	reported func(context.Context, report.Report)

	mu               sync.Mutex
	serving          *Cluster
	refusal, refused string
	storeUnread      bool
	choice           string
	pause            pause
}

type Connect func(cfg func() rendered.Config, running func() cluster.ClusterID) (Members, Place, Cable, error)

func New(cfg config.Config, desired Desired, k Kubernetes, connect Connect, keeper *authority.Keeper, owner kube.ObjectRef, log *slog.Logger) *Controller {
	return &Controller{cfg: cfg, now: cfg, desired: desired, kube: newLabeled(k, cfg.Name, owner), connect: connect, keeper: keeper, owner: owner, log: log.With("component", "controller"), runs: map[string]*Cluster{}}
}

func ValidateHanded(cfg config.Config) error {
	if cfg.New && cfg.Recover.Empty() && len(cfg.Archive.RestoreFrom) > 0 && cfg.Endpoint != "" && cfg.Endpoint != cfg.Name {
		return fmt.Errorf("%w: a restore founds a new endpoint, its own name: it cannot serve the endpoint %s", config.ErrInvalid, cfg.Endpoint)
	}
	return nil
}

type part struct {
	serving      bool
	major        int
	old          string
	next         *rendered.Config
	keeps        cluster.ClusterID
	held, change string
	asks         []string
	note         string
	lost         []cluster.MemberID
	by           string
	before       []cluster.ClusterID
	current      cluster.ClusterID
	count        *counting
	config       string
	settles      bool
	abandoned    map[cluster.ClusterID]cluster.Moment
}

type counting struct {
	folder cluster.ClusterID
	from   cluster.Position
	image  string
}

type objects struct {
	n            int
	name         string
	pods, claims int
	image        string
	one, ran     bool
	cm           *kube.ConfigMap
	last         rendered.Config
}

type marks struct {
	claimed  bool
	folder   cluster.ClusterID
	identity cluster.Identity
	stopped  bool
}

func (m marks) one() (bool, bool) {
	size := m.identity.Membership.Size()
	return size == 1, size > 0
}

// line is which cluster serves, which one its end already names, and every birth the store holds by its cluster's number. Of the chain, last counts the databases up to the newest one that may take writes. Beside is what may take writes too and is no part of the chain.
type line struct {
	serving, named int
	chain          []cluster.Identity
	last           int
	births         map[int]cluster.Identity
	marks          map[string]cluster.Identity
	stopped        map[cluster.ClusterID]bool
	beside         map[int]cluster.ClusterID
}

func (at line) rebuilds() bool {
	return at.last < len(at.chain) && at.chain[len(at.chain)-1].Rebuilds()
}

// removal is why a cluster goes, and which one must be heard serving first when it was being built to come after it.
type removal struct{ why, from string }

type steps struct {
	runs   map[int]rendered.Config
	parts  map[int]part
	remove map[int]removal
}

func (c *Controller) Run(ctx context.Context) error {
	if c.desired == nil || rendered.TimersOf(c.now.Timing).Round <= 0 {
		return errors.New("the controller needs the desired state and a round")
	}
	adopted := false
	for {
		start := time.Now()
		var err error
		if !adopted {
			adoptCtx, cancel := context.WithTimeout(ctx, rendered.TimersOf(c.now.Timing).PlaceWait)
			err = c.adopt(adoptCtx)
			cancel()
			adopted = err == nil
		}
		if adopted {
			err = c.round(ctx)
		}
		if err != nil && ctx.Err() == nil {
			c.logOnce("round", err.Error(), func() { c.log.Warn("round ended", "err", err) })
		}
		if c.reported != nil && ctx.Err() == nil {
			c.reported(ctx, c.Current(time.Now()))
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Until(start.Add(rendered.TimersOf(c.now.Timing).Round))):
		}
	}
}

func (c *Controller) adopt(ctx context.Context) error {
	if c.owner.UID == "" {
		return nil
	}
	owner := ownerReference(c.owner, true)
	for _, r := range kube.Made {
		metas, err := c.kube.ListMeta(ctx, r, kube.Labels{LabelConfig: c.cfg.Name})
		if r == kube.Certificates && errors.Is(err, kube.ErrNotFound) {
			continue
		}
		if err != nil {
			return fmt.Errorf("list %s: %w", r, err)
		}
		for _, m := range metas {
			if !slices.ContainsFunc(m.OwnerReferences, func(ref kube.OwnerReference) bool { return stale(ref, owner) }) {
				continue
			}
			if err := c.kube.SetOwners(ctx, r, m, owners(m.OwnerReferences, owner)); err != nil && !errors.Is(err, kube.ErrNotFound) {
				return fmt.Errorf("take over %s %s: %w", r, m.Name, err)
			}
			c.log.Info("took over an object of an earlier Postgres object of this name", "kind", r.String(), "name", m.Name)
		}
	}
	return nil
}

func (c *Controller) logOnce(topic, text string, log func()) {
	if c.logged == nil {
		c.logged = map[string]string{}
	}
	if text != c.logged[topic] {
		c.logged[topic] = text
		log()
	}
}

func (c *Controller) round(ctx context.Context) (failed error) {
	data, err := c.desired.Config(ctx)
	var u config.Config
	if err == nil {
		u, err = config.Parse(data)
	}
	if err == nil {
		err = errors.Join(ValidateHanded(u), u.ValidateKubernetes())
	}
	fingerprint := config.Fingerprint(data)
	defer func() {
		if errors.Is(failed, cluster.ErrNoCurrent) {
			c.refuse(ctx, fingerprint, failed)
		}
	}()
	if err != nil {
		c.refuse(ctx, fingerprint, err)
		return fmt.Errorf("read the desired state: %w", err)
	}
	observeCtx, cancelObserve := context.WithTimeout(ctx, rendered.TimersOf(c.now.Timing).PlaceWait)
	clusters, err := c.observe(observeCtx)
	cancelObserve()
	if err != nil {
		return err
	}
	if err := immutable(u, clusters); err != nil {
		c.refuse(ctx, fingerprint, err)
		return fmt.Errorf("read the desired state: %w", err)
	}
	before := c.now
	c.now = u
	certCtx, cancelCert := context.WithTimeout(ctx, rendered.TimersOf(c.now.Timing).PlaceWait)
	err = c.keepCertificate(certCtx)
	cancelCert()
	if err != nil && ctx.Err() == nil {
		c.logOnce("certificate", err.Error(), func() { c.log.Warn("the controller's own certificate is not kept yet", "err", err) })
	} else if err == nil {
		delete(c.logged, "certificate")
	}
	if c.store == nil {
		_, store, _, err := c.connect(func() rendered.Config { return rendered.Config{Config: c.now} }, func() cluster.ClusterID { return "" })
		if err != nil {
			return fmt.Errorf("reach the store: %w", err)
		}
		c.store = store
	}
	readCtx, cancel := context.WithTimeout(ctx, rendered.TimersOf(c.now.Timing).PlaceWait)
	defer cancel()
	begun, folders, err := c.store.Folders(readCtx)
	c.mu.Lock()
	c.storeUnread = err != nil
	c.mu.Unlock()
	if err != nil {
		return fmt.Errorf("read the stopped folders: %w", err)
	}
	at := line{serving: 1, stopped: map[cluster.ClusterID]bool{}}
	for id := range folders {
		at.stopped[id] = true
	}
	if !u.Replicas() {
		if err := c.stand(readCtx, u, clusters, &at); err != nil {
			return c.ambiguous(readCtx, u, fingerprint, err)
		}
	}
	c.choose("", "")
	runs, err := restores(u, c.cfg.Name, clusters[1].last, at)
	if err != nil {
		c.now = before
		c.refuse(ctx, fingerprint, err)
		return fmt.Errorf("read the desired state: %w", err)
	}
	c.refuse(ctx, "", nil)
	given := founding.Given{Question: u.Recover.Question, Lost: u.Recover.Lost, By: u.Recover.By}
	r, err := c.recovery(readCtx, u, given, at, time.Now())
	if err != nil {
		c.mu.Lock()
		c.storeUnread = true
		c.mu.Unlock()
		return fmt.Errorf("read what is left of the database: %w", err)
	}
	if r.ended {
		if err := c.stand(readCtx, u, clusters, &at); err != nil {
			return err
		}
	}
	u = runs
	c.now = u
	s := at.serving
	abandoned := at.abandoned(clusters, begun)
	st, err := c.decide(readCtx, u, clusters, at)
	if err != nil {
		return err
	}
	delete(c.logged, "refused")
	running := map[int]*Cluster{}
	for _, n := range slices.Sorted(maps.Keys(st.runs)) {
		if err := c.render(readCtx, clusters[n].cm, st.runs[n]); err != nil {
			return err
		}
		run, err := c.cluster(st.runs[n])
		if err != nil {
			return err
		}
		running[n] = run
	}
	var wg sync.WaitGroup
	current := at.current(u.Name)
	for _, n := range slices.Sorted(maps.Keys(running)) {
		run := running[n]
		cfg := st.runs[n]
		run.part = st.parts[n]
		run.part.config = fingerprint
		run.part.settles = n == s && !at.rebuilds() && settles(u, st, s)
		if n == current {
			run.part.lost, run.part.by = r.lost, given.By
			run.part.current, run.part.before = at.before()
		}
		if n == s {
			run.part.abandoned = abandoned
			run.part.note = r.note
			if r.asks != "" {
				run.part.asks = append(run.part.asks, r.asks)
			}
			c.mu.Lock()
			c.serving = run
			c.mu.Unlock()
		}
		wg.Go(func() {
			if err := run.round(ctx, cfg); err != nil && ctx.Err() == nil {
				run.logOnce("round", err.Error(), func() { run.log.Warn("round ended", "err", err) })
			}
		})
	}
	wg.Wait()
	for _, n := range slices.Sorted(maps.Keys(st.remove)) {
		removeCtx, cancel := context.WithTimeout(ctx, rendered.TimersOf(c.now.Timing).PlaceWait)
		err := c.remove(removeCtx, clusters[n], st.remove[n])
		cancel()
		if err != nil {
			c.logOnce("remove "+clusters[n].name, err.Error(), func() { c.log.Warn("the cluster is not removed yet", "cluster", clusters[n].name, "err", err) })
		}
	}
	return nil
}

func immutable(u config.Config, clusters map[int]objects) error {
	var errs []error
	say := func(err error) {
		if !slices.ContainsFunc(errs, func(e error) bool { return e.Error() == err.Error() }) {
			errs = append(errs, err)
		}
	}
	for _, n := range slices.Sorted(maps.Keys(clusters)) {
		r := clusters[n].last
		if r.Name == "" {
			continue
		}
		if r.Archive.Store != u.Archive.Store {
			say(fmt.Errorf("archive.store cannot change: the database's store is %s", r.Archive.Store))
		}
		if r.Certificates.Issuer != u.Certificates.Issuer {
			say(fmt.Errorf("certificates.issuer cannot change: the database's certificates come from %s %s", r.Certificates.Issuer.Kind, r.Certificates.Issuer.Name))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("%w: %w", config.ErrInvalid, err)
	}
	return nil
}

func (c *Controller) observe(ctx context.Context) (map[int]objects, error) {
	ours := kube.Labels{LabelManagedBy: ManagedBy, LabelComponent: ComponentMember}
	clusters := map[int]objects{}
	at := func(name string) (objects, int, bool) {
		n, ok := number(c.cfg.Name, name)
		o := clusters[n]
		o.n, o.name = n, name
		return o, n, ok
	}
	pods, err := c.kube.ListPods(ctx, ours)
	if err != nil {
		return nil, fmt.Errorf("list pods: %w", err)
	}
	for _, pod := range pods {
		o, n, ok := at(pod.Meta.Labels[LabelCluster])
		if !ok {
			continue
		}
		o.pods++
		if !o.ran && len(pod.Spec.Containers) > 0 {
			o.image, o.one, o.ran = pod.Spec.Containers[0].Image, pod.Meta.Labels[LabelMode] == ModeOne, true
		}
		clusters[n] = o
	}
	claims, err := c.kube.ListClaims(ctx, ours)
	if err != nil {
		return nil, fmt.Errorf("list claims: %w", err)
	}
	for _, claim := range claims {
		if o, n, ok := at(claim.Meta.Labels[LabelCluster]); ok {
			o.claims++
			clusters[n] = o
		}
	}
	cms, err := c.kube.ListConfigMaps(ctx, kube.Labels{LabelManagedBy: ManagedBy})
	if err != nil {
		return nil, fmt.Errorf("list the clusters' configs: %w", err)
	}
	for _, cm := range cms {
		if o, n, ok := at(cm.Meta.Labels[LabelCluster]); ok && cm.Meta.Name == ClusterConfig(o.name) {
			if err := json.Unmarshal([]byte(cm.Data[KeyConfig]), &o.last); err != nil {
				return nil, fmt.Errorf("read the config of %s: %w", o.name, err)
			}
			o.cm = &cm
			clusters[n] = o
		}
	}
	return clusters, nil
}

func number(name, clusterName string) (int, bool) {
	if clusterName == name {
		return 1, true
	}
	tail, ok := strings.CutPrefix(clusterName, name+"-")
	n, err := strconv.Atoi(tail)
	return n, ok && err == nil && n > 1 && config.ClusterName(name, n) == clusterName
}

func (c *Controller) stand(ctx context.Context, u config.Config, clusters map[int]objects, at *line) error {
	w := c.handed(u)
	births, err := c.store.Births(ctx)
	if err != nil {
		return fmt.Errorf("read the births in the store: %w", err)
	}
	at.marks, at.births = births, numbered(w, births, clusters)
	chain, err := c.store.Chain(ctx, w.EndpointName())
	switch {
	case errors.Is(err, cluster.ErrNoCurrent) && len(clusters) == 1:
		at.serving = slices.Collect(maps.Keys(clusters))[0]
		return nil
	case err != nil:
		return err
	case len(chain) == 0:
		return nil
	}
	at.chain = chain
	for at.last = len(chain); at.last > 1; at.last-- {
		id := chain[at.last-1].Cluster
		opened, err := c.store.Opened(ctx, id)
		if err != nil {
			return fmt.Errorf("read whether folder %s may take writes: %w", id, err)
		}
		if opened {
			break
		}
	}
	numbers := make([]int, len(chain))
	for i, b := range chain {
		numbers[i] = at.number(w.Name, b)
	}
	for i, n := range numbers {
		if n > 1 {
			at.births[n] = chain[i]
		}
	}
	at.serving, at.named = numbers[at.last-1], 0
	if named := numbers[len(chain)-1]; named != at.serving {
		at.named = named
	}
	if _, has := clusters[at.named]; !has && at.named > 0 {
		clusters[at.named] = objects{n: at.named, name: config.ClusterName(w.Name, at.named)}
	}
	at.beside = map[int]cluster.ClusterID{}
	for _, b := range births {
		if b.Endpoint != w.EndpointName() || at.stopped[b.Cluster] || at.follows(b.Cluster) {
			continue
		}
		opened, err := c.store.Opened(ctx, b.Cluster)
		if err != nil {
			return fmt.Errorf("read whether folder %s may take writes: %w", b.Cluster, err)
		}
		if opened {
			at.beside[at.number(w.Name, b)] = b.Cluster
		}
	}
	return nil
}

// follows is whether a database is part of the chain.
func (at line) follows(id cluster.ClusterID) bool {
	return slices.ContainsFunc(at.chain, func(b cluster.Identity) bool { return b.Cluster == id })
}

// keeps says why a cluster stays although the config does not run it: something in it may hold writes that nothing came after.
func (at line) keeps(name string, n int) string {
	birth, has := at.births[n]
	switch id := at.beside[n]; {
	case id != "":
		return fmt.Sprintf("%s runs database %s, which took writes, has no end and is not the current one. Its pods and disks stay until you delete them: kubectl delete pods,pvc,configmap -l %s=%s", name, id, LabelCluster, name)
	case has && birth.Empty():
		return fmt.Sprintf("%s has a birth in the storage that cannot be read with this key, so its pods and disks stay", name)
	}
	return ""
}

// abandoned is every build that was given up: born, named by no end, and nothing of it left in Kubernetes. No end will ever name it.
func (at line) abandoned(clusters map[int]objects, begun map[cluster.ClusterID]cluster.Moment) map[cluster.ClusterID]cluster.Moment {
	gone := map[cluster.ClusterID]cluster.Moment{}
	for n, b := range at.births {
		_, runs := clusters[n]
		since, live := begun[b.Cluster]
		if live && !runs && len(at.chain) > 0 && !at.follows(b.Cluster) && at.beside[n] != b.Cluster {
			gone[b.Cluster] = since
		}
	}
	return gone
}

func (at line) number(name string, birth cluster.Identity) int {
	if n, ok := number(name, birth.Name); ok {
		return n
	}
	for n, b := range at.births {
		if b.Cluster == birth.Cluster {
			return n
		}
	}
	return 1
}

func (at line) current(name string) int {
	if len(at.chain) == 0 {
		return at.serving
	}
	return at.number(name, at.chain[len(at.chain)-1])
}

// before is the current database and every one that led to it.
func (at line) before() (current cluster.ClusterID, before []cluster.ClusterID) {
	for _, b := range at.chain {
		if current != "" {
			before = append(before, current)
		}
		current = b.Cluster
	}
	return current, before
}

// numbered finds a birth that does not say its cluster's name by the mark that name gives it.
func numbered(u config.Config, births map[string]cluster.Identity, clusters map[int]objects) map[int]cluster.Identity {
	all, highest := map[int]cluster.Identity{}, 1
	for n := range clusters {
		highest = max(highest, n)
	}
	for _, b := range births {
		if n, ok := number(u.Name, b.Name); ok && n > 1 && b.Endpoint == u.EndpointName() {
			all[n], highest = b, max(highest, n)
		}
	}
	for n := 2; n <= highest+len(births); n++ {
		if b, ok := births[foundingMark(u, n)]; ok {
			all[n] = b
		}
	}
	return all
}

func (c *Controller) handed(u config.Config) config.Config {
	if u.Name == c.cfg.Name {
		return u
	}
	return c.cfg
}

func render(u config.Config, n int, o objects, m marks, from string) rendered.Config {
	r := rendered.Config{Config: u}
	r.Name, r.Endpoint = config.ClusterName(u.Name, n), u.EndpointName()
	r.Members = MembersService(r.Name)
	if u.Replicas() {
		r.Endpoint, r.Members = "", ReplicasService(r.Name)
	}
	r.Recover, r.Timing.RecoverAfter = config.Recover{}, config.Duration{}
	last := o.last
	switch {
	case u.Replicas():
	case o.ran:
		r.Postgres.Image = o.image
	case last.Postgres.Image != "":
		r.Postgres.Image = last.Postgres.Image
	case m.identity.Image != "":
		r.Postgres.Image = m.identity.Image
	}
	if m.identity.TakesOver != "" && m.identity.TakesOver != m.identity.FromCluster {
		r.Change.CountImage = last.Change.CountImage
	}
	one, says := m.one()
	if !says {
		one, says = o.one, o.ran
	}
	if says && one != (u.Instances == 1) {
		r.Instances = 1
		if !one {
			r.Instances = 3
			if o.claims >= 5 {
				r.Instances = 5
			}
		}
	}
	if n == 1 && !last.Recover.Empty() {
		// The pods of v0.2.6 find their database by the lines of its recovery.
		r.New, r.Recover = last.New, last.Recover
		r.Archive.RestoreFrom, r.Archive.RestoreUntil = last.Archive.RestoreFrom, last.Archive.RestoreUntil
	}
	if n > 1 {
		r.New, r.Change.Built = true, true
		r.Archive.RestoreFrom, r.Archive.RestoreUntil = nil, config.Time{}
		if from != "" {
			r.Archive.RestoreFrom = []string{from}
		}
	}
	return r
}

func foundingMark(u config.Config, n int) string {
	return rendered.FoundingMark(render(u, n, objects{}, marks{}, ""))
}

func source(store string, m marks) string {
	if m.identity.FromCluster == "" {
		return ""
	}
	return cluster.Folder(store, m.identity.FromCluster)
}

func mode(instances int) string {
	if instances == 1 {
		return "1"
	}
	return "3 or 5"
}

func (c *Controller) run(name string) *Cluster { return c.runs[name] }

func (c *Controller) marks(ctx context.Context, u config.Config, n int, at line) (marks, error) {
	var m marks
	var err error
	if n > 1 {
		m.identity = at.births[n]
		m.folder, m.claimed = m.identity.Cluster, !m.identity.Empty()
	} else {
		if m.folder = c.running(u.Name); m.folder == "" {
			if m.folder, err = c.store.Folder(ctx); err != nil {
				return marks{}, fmt.Errorf("read which database %s is: %w", u.Name, err)
			}
		}
		if m.folder != "" {
			if m.identity, err = c.store.Identity(ctx, m.folder); err != nil {
				return marks{}, fmt.Errorf("read the identity of folder %s: %w", m.folder, err)
			}
		}
	}
	m.stopped = m.folder != "" && at.stopped[m.folder]
	return m, nil
}

func (c *Controller) decide(ctx context.Context, u config.Config, clusters map[int]objects, at line) (steps, error) {
	st := steps{runs: map[int]rendered.Config{}, parts: map[int]part{}, remove: map[int]removal{}}
	s, stopped := at.serving, at.stopped
	have, ok := clusters[s]
	ms, err := c.marks(ctx, u, s, at)
	if err != nil {
		return st, err
	}
	if !ok || u.Replicas() {
		p := part{serving: true}
		if !u.Replicas() {
			p.major = ms.identity.Major
		}
		st.runs[s], st.parts[s] = render(u, s, have, ms, source(u.Archive.Store, ms)), p
		return st, nil
	}
	if u.Name != c.cfg.Name || u.EndpointName() != c.cfg.EndpointName() || u.Kubernetes.Namespace != c.cfg.Kubernetes.Namespace {
		why := fmt.Sprintf("The config names %s serving %s in %s, not %s serving %s in %s that the controller started with; every cluster of it runs as it was.", u.Name, u.EndpointName(), u.Kubernetes.Namespace, c.cfg.Name, c.cfg.EndpointName(), c.cfg.Kubernetes.Namespace)
		for n, o := range clusters {
			m, err := c.marks(ctx, c.cfg, n, at)
			if err != nil {
				return st, err
			}
			st.runs[n], st.parts[n] = render(c.cfg, n, o, m, source(c.cfg.Archive.Store, m)), part{serving: n == s, major: m.identity.Major, held: why}
		}
		return st, nil
	}
	if at.rebuilds() {
		last := at.chain[at.last-1]
		ms.identity.Membership, ms.identity.Major, ms.identity.Image = last.Membership, last.Major, last.Image
		st.runs[s], st.parts[s] = render(u, s, have, ms, source(u.Archive.Store, ms)), part{serving: true, major: last.Major}
		return st, nil
	}
	rs := render(u, s, have, ms, source(u.Archive.Store, ms))
	serving := part{serving: true, major: ms.identity.Major}
	var held []string
	kind, build := "", ""
	ub := u
	moves := (u.Instances == 1) != (rs.Instances == 1)
	um, uKnown := c.probes.major(u.Postgres.Image)
	pm, pKnown := ms.identity.Major, ms.identity.Major > 0
	if !pKnown {
		pm, pKnown = c.probes.major(rs.Postgres.Image)
	}
	if u.Postgres.Image != rs.Postgres.Image {
		next := rs
		next.Postgres.Image = u.Postgres.Image
		serving.next = &next
		serving.asks = c.probes.check(next.Config).asks()
		switch {
		case len(serving.asks) > 0:
		case !uKnown || !pKnown:
		case um == pm:
			rs.Postgres.Image, serving.next = u.Postgres.Image, nil
		case um < pm:
			kind, build = "back", fmt.Sprintf("postgres.image %s is Postgres %d, older than the %d the cluster runs", u.Postgres.Image, um, pm)
		case rs.Instances == 1 && moves:
			kind, build = "moves", fmt.Sprintf("instances is %d and postgres.image %s is Postgres %d, and the cluster runs %d on Postgres %d; a change of the mode and the major runs as two, the upgrade on the side with 3 or 5, so a new cluster in mode %s moves from it on Postgres %d first, and the upgrade follows", u.Instances, u.Postgres.Image, um, rs.Instances, pm, mode(u.Instances), pm)
			ub.Postgres.Image = rs.Postgres.Image
		case rs.Instances == 1:
			kind, build = "moves", fmt.Sprintf("postgres.image %s is Postgres %d, and the cluster runs %d", u.Postgres.Image, um, pm)
		case moves:
			kind, build = "follows", fmt.Sprintf("instances is %d and postgres.image %s is Postgres %d, and the cluster runs %d on Postgres %d; a change of the mode and the major runs as two, the upgrade on the side with 3 or 5, so a new cluster in mode %s on Postgres %d follows it first, and the move to mode %s follows", u.Instances, u.Postgres.Image, um, rs.Instances, pm, mode(rs.Instances), um, mode(u.Instances))
			ub.Instances = rs.Instances
		default:
			kind, build = "follows", fmt.Sprintf("postgres.image %s is Postgres %d, and the cluster runs %d", u.Postgres.Image, um, pm)
		}
	}
	if moves && kind == "" {
		kind, build = "moves", fmt.Sprintf("instances is %d, and the cluster runs %d; a cluster never changes its mode, so a new one in mode %s moves from it", u.Instances, rs.Instances, mode(u.Instances))
	}
	primary := c.heardOf(rs.Name)
	lowers := kind == "" && len(held) == 0 && rs.Instances != 1 && rs.Postgres.Image == u.Postgres.Image
	if lowers && primary != nil && slices.ContainsFunc(resolved(u, um, primary.Matched), func(s status.Setting) bool { return s.Note != "" }) {
		kind, build = "follows", "a setting every standby matches is lowered below what the primary runs"
	}
	unsafe := c.unsafe(rs.Name)
	if unsafe != "" && build != "" {
		held = append(held, build+"; no new cluster is built: "+unsafe)
	}
	undecided := unsafe != "" || rs.Postgres.Image != u.Postgres.Image && (!uKnown || !pKnown) || lowers && primary == nil
	var back cluster.ClusterID
	if kind == "back" {
		back = ms.identity.FromCluster
		var from cluster.Identity
		if back != "" && stopped[back] {
			if from, err = c.store.Identity(ctx, back); err != nil {
				return st, fmt.Errorf("read the identity of folder %s: %w", back, err)
			}
		}
		var holds cluster.Holds
		anyAbove := slices.ContainsFunc(slices.Collect(maps.Keys(clusters)), func(n int) bool { return n > s })
		if back != "" && stopped[back] && !anyAbove {
			if holds, err = c.store.Holds(ctx, back); err != nil {
				return st, fmt.Errorf("read what folder %s holds: %w", back, err)
			}
		}
		switch {
		case back == "" || !stopped[back] || !anyAbove && !folderKept(holds):
			held = append(held, fmt.Sprintf("postgres.image %s is Postgres %d, older than the %d the cluster runs, and the folder the cluster was founded from is no longer kept, so there is no way back: put postgres.image back to %s.", u.Postgres.Image, um, pm, rs.Postgres.Image))
			kind, build = "", ""
		case from.Major != um:
			held = append(held, fmt.Sprintf("postgres.image %s is Postgres %d, older than the %d the cluster runs, and the folder %s the cluster was founded from holds Postgres %d, so there is no way back to %d: put postgres.image back to %s.", u.Postgres.Image, um, pm, back, from.Major, um, rs.Postgres.Image))
			kind, build = "", ""
		}
	}

	var above []int
	for _, n := range slices.Sorted(maps.Keys(clusters)) {
		keeps := at.keeps(clusters[n].name, n)
		switch {
		case n == s:
		case keeps != "":
			held = append(held, keeps)
		case n < s && !c.servesStill(rs.Name):
		case n < s:
			st.remove[n] = removal{why: fmt.Sprintf("it handed over to %s", rs.Name)}
		default:
			above = append(above, n)
		}
	}
	b, has := 0, len(above) > 0
	if has {
		b = above[0]
		if i := slices.IndexFunc(above, func(n int) bool { return n == at.named || at.named == 0 && c.handedOver(rs.Name, clusters[n].name) }); i >= 0 {
			b = above[i]
		} else if i := slices.IndexFunc(above, func(n int) bool { return clusters[n].cm != nil }); i >= 0 {
			b = above[i]
		}
	}
	for _, n := range above {
		if n != b {
			st.remove[n] = removal{why: "another cluster of the config is built before it", from: rs.Name}
		}
	}
	bname := config.ClusterName(u.Name, b)
	finished := has && (b == at.named || c.handedOver(rs.Name, bname))
	switch {
	case has:
		mb, err := c.marks(ctx, u, b, at)
		if err != nil {
			return st, err
		}
		was := cmp.Or(builtAs(mb, clusters[b].last), kind)
		why := ""
		switch lost := c.strandedOf(bname); {
		case finished:
			serving.change = fmt.Sprintf("%s handed over to %s, which cannot be undone any more: %s is finished whatever the config says", rs.Name, bname, bname)
			if broken := c.broken(rs.Name, bname); broken != "" {
				serving.asks = append(serving.asks, fmt.Sprintf("%s handed over to %s, which cannot open: %s.", rs.Name, bname, broken))
			}
		case undecided:
		case build == "":
			why = "the config no longer asks for a new cluster"
		case was != kind:
			why = "the config asks for another change than the one it was built for"
		case clusters[b].ran && clusters[b].image != ub.Postgres.Image:
			why = fmt.Sprintf("it was built for postgres.image %s, and the config asks for %s", clusters[b].image, ub.Postgres.Image)
		case ms.folder != "" && replaces(mb, clusters[b].last) != "" && replaces(mb, clusters[b].last) != ms.folder:
			why = fmt.Sprintf("it was built to follow %s, and %s is current", replaces(mb, clusters[b].last), ms.folder)
		case c.broken(rs.Name, bname) != "":
			why = "it cannot be finished: " + c.broken(rs.Name, bname)
		case len(lost) > 0:
			why = "it lost " + strings.Join(lost, " and ") + " while it was built"
		}
		if why != "" && c.servesStill(rs.Name) {
			st.remove[b] = removal{why: why, from: rs.Name}
			break
		}
		if why != "" {
			held = append(held, fmt.Sprintf("%s is kept until the primary of %s is heard serving, so it is not removed after a switch it may have taken", bname, rs.Name))
		}
		from := builtFrom(u.Archive.Store, mb, clusters[b].last, ms.folder)
		if from == "" {
			break
		}
		rb, pb := c.building(ub, b, clusters[b], mb, was, from, rs, cmp.Or(mb.identity.TakesOver, ms.folder), pm)
		st.runs[b], st.parts[b] = rb, pb
		_, serving.keeps, _ = cluster.FolderOf(from)
		if refusal := c.refusalOf(rb.Name); refusal != "" && !finished {
			held = append(held, fmt.Sprintf("The cluster %s, built on postgres.image %s, is refused: %s", rb.Name, rb.Postgres.Image, refusal))
		}
	case build != "" && !undecided:
		n, from, why := c.found(ub, clusters, rs, ms, at, kind, back)
		switch {
		case why != "":
			held = append(held, why)
		case n > 0:
			rb, pb := c.building(ub, n, objects{}, marks{}, kind, cluster.Folder(u.Archive.Store, from), rs, ms.folder, pm)
			st.runs[n], st.parts[n] = rb, pb
			serving.keeps = from
			c.say(ctx, rs.Name, report.Event{Reason: "BuildCluster", Message: fmt.Sprintf("Building the cluster %s from %s: %s.", rb.Name, rs.Name, build)})
		}
	}

	if serving.count, err = c.wayBack(ctx, ms, stopped, rs.Change.CountImage); err != nil {
		return st, err
	}
	serving.held = strings.Join(held, " ")
	st.runs[s], st.parts[s] = rs, serving
	return st, nil
}

func builtAs(m marks, last rendered.Config) string {
	from, folders := last.Archive.RestoreFrom, last.Change
	switch {
	case m.identity.Follows:
		return "follows"
	case m.claimed && m.identity.TakesOver == m.identity.FromCluster:
		return "moves"
	case m.claimed:
		return "back"
	case folders.TakesOver != "" && slices.Contains(from, folders.TakesOver):
		return "moves"
	case folders.TakesOver != "":
		return "back"
	case folders.Follows != "":
		return "follows"
	}
	return ""
}

// replaces is the database a build was begun to come after.
func replaces(m marks, last rendered.Config) cluster.ClusterID {
	if m.claimed {
		return cmp.Or(m.identity.TakesOver, m.identity.FromCluster)
	}
	folder := last.Change.TakesOver
	if folder == "" && len(last.Archive.RestoreFrom) > 0 {
		folder = last.Archive.RestoreFrom[0]
	}
	_, id, _ := cluster.FolderOf(folder)
	return id
}

func builtFrom(store string, m marks, last rendered.Config, serving cluster.ClusterID) string {
	switch from := source(store, m); {
	case from != "":
		return from
	case len(last.Archive.RestoreFrom) > 0:
		return last.Archive.RestoreFrom[0]
	case serving != "":
		return cluster.Folder(store, serving)
	}
	return ""
}

func folderKept(h cluster.Holds) bool { return !h.Newest.Empty() }

func (c *Controller) building(u config.Config, n int, o objects, m marks, kind, from string, serving rendered.Config, takes cluster.ClusterID, major int) (rendered.Config, part) {
	r := render(u, n, o, m, from)
	r.Change.FollowsMembers = serving.Members
	p := part{major: m.identity.Major}
	switch kind {
	case "follows":
		r.Change.Follows = serving.Name
	case "moves":
		r.Change.TakesOver = cluster.Folder(u.Archive.Store, takes)
	case "back":
		r.Change.TakesOver, r.Change.CountImage = cluster.Folder(u.Archive.Store, takes), serving.Postgres.Image
	}
	own, known := m.identity.Major, m.claimed
	if !known {
		own, known = c.probes.major(r.Postgres.Image)
	}
	if known && major > 0 && own != major && kind != "back" {
		p.old = serving.Postgres.Image
	}
	return r, p
}

func (c *Controller) wayBack(ctx context.Context, ms marks, stopped map[cluster.ClusterID]bool, image string) (*counting, error) {
	newer := ms.identity.TakesOver
	if newer == "" || newer == ms.identity.FromCluster || !stopped[newer] {
		return nil, nil
	}
	founded, err := c.store.Founded(ctx, newer)
	if err != nil {
		return nil, fmt.Errorf("read the founded marker of folder %s: %w", newer, err)
	}
	return &counting{folder: newer, from: founded.At, image: image}, nil
}

func (c *Controller) handedOver(serving, built string) bool {
	p := c.heardOf(serving)
	return p != nil && p.Number > 0 && p.Follows.Name == built
}

func (c *Controller) servesStill(serving string) bool {
	p := c.heardOf(serving)
	return p != nil && p.Serves
}

func (c *Controller) unsafe(name string) string {
	run := c.run(name)
	if run == nil {
		return ""
	}
	run.watch.mu.Lock()
	defer run.watch.mu.Unlock()
	return run.watch.read.place.Unsafe
}

func (c *Controller) running(name string) cluster.ClusterID {
	if run := c.run(name); run != nil {
		return run.Running()
	}
	return ""
}

func (c *Controller) found(u config.Config, clusters map[int]objects, serving rendered.Config, ms marks, at line, kind string, back cluster.ClusterID) (int, cluster.ClusterID, string) {
	from := back
	if kind != "back" {
		from = ms.folder
	}
	if from == "" || ms.folder == "" {
		return 0, "", ""
	}
	n := 2
	for have := range clusters {
		n = max(n, have+1)
	}
	for born := range at.births {
		n = max(n, born+1)
	}
	rb, _ := c.building(u, n, objects{}, marks{}, kind, cluster.Folder(u.Archive.Store, from), serving, ms.folder, 0)
	if len(rb.Name) > cluster.MaxFollowerName {
		return 0, "", fmt.Sprintf("The next cluster's name %s is longer than the %d characters a following's slot holds; a shorter name in the config fits.", rb.Name, cluster.MaxFollowerName)
	}
	if err := rb.Validate(); err != nil {
		return 0, "", fmt.Sprintf("The next cluster %s cannot be founded: %v.", rb.Name, err)
	}
	return n, from, ""
}

func (c *Controller) heardOf(name string) *cluster.StatusAnswer {
	if run := c.run(name); run != nil {
		return run.heard
	}
	return nil
}

func (c *Controller) refusalOf(name string) string {
	if run := c.run(name); run != nil {
		return run.current(time.Now(), report.NoReport).Refusal
	}
	return ""
}

func (c *Controller) strandedOf(name string) []string {
	if run := c.run(name); run != nil {
		return run.stranded
	}
	return nil
}

func (c *Controller) broken(serving, built string) string {
	if run := c.run(built); run != nil && run.gaveUp != "" {
		return run.gaveUp
	}
	if p := c.heardOf(serving); p != nil && slices.ContainsFunc(p.Followers, func(f cluster.Follower) bool { return f.Name == built && f.Lost }) {
		return fmt.Sprintf("%s no longer holds its slot", serving)
	}
	return ""
}

func (c *Controller) render(ctx context.Context, have *kube.ConfigMap, cfg rendered.Config) error {
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	want := kube.ConfigMap{
		Meta: kube.Meta{Name: ClusterConfig(cfg.Name), Namespace: c.cfg.Kubernetes.Namespace, Labels: kube.Labels{LabelConfig: c.cfg.Name, LabelCluster: cfg.Name, LabelManagedBy: ManagedBy}},
		Data: map[string]string{KeyConfig: string(data)},
	}
	switch {
	case have == nil:
		err = c.kube.CreateConfigMap(ctx, want)
	case have.Data[KeyConfig] != string(data):
		want.Meta.ResourceVersion, want.Meta.Annotations = have.Meta.ResourceVersion, have.Meta.Annotations
		err = c.kube.UpdateConfigMap(ctx, want)
	}
	if err != nil {
		return fmt.Errorf("write the config of %s: %w", cfg.Name, err)
	}
	return nil
}

func (c *Controller) cluster(cfg rendered.Config) (*Cluster, error) {
	if run := c.run(cfg.Name); run != nil {
		return run, nil
	}
	run := newCluster(cfg, nil, c.kube, nil, nil, &c.probes, c.log)
	run.owner = c.owner
	members, places, cab, err := c.connect(run.config, run.Running)
	if err != nil {
		return nil, fmt.Errorf("reach the cluster %s: %w", cfg.Name, err)
	}
	run.members, run.places, run.cable = members, places, cab
	c.runs[cfg.Name] = run
	return run, nil
}

func (c *Controller) remove(ctx context.Context, o objects, r removal) error {
	name, why := o.name, r.why
	ours := kube.Labels{LabelCluster: name, LabelManagedBy: ManagedBy}
	pods, err := c.kube.ListPods(ctx, ours)
	if err != nil {
		return fmt.Errorf("list pods: %w", err)
	}
	if len(pods) > 0 {
		for _, pod := range pods {
			stuck := deletingFor(pod) >= rendered.TimersOf(c.now.Timing).ReplaceAfter
			if pod.Meta.DeletionTimestamp == "" || stuck {
				if err := c.kube.DeletePod(ctx, pod.Meta.Name, pod.Meta.UID, stuck); err != nil {
					return fmt.Errorf("delete pod %s: %w", pod.Meta.Name, err)
				}
			}
		}
		c.logOnce("removing "+name, why, func() {
			c.log.Info("removing a cluster", "cluster", name, "why", why)
			c.say(ctx, name, report.Event{Reason: "RemoveCluster", Message: fmt.Sprintf("Removing the cluster %s: %s.", name, why)})
		})
		return nil
	}
	if o.pods > 0 {
		return nil
	}
	if r.from != "" && !c.servesStill(r.from) {
		return fmt.Errorf("%s is not heard serving, so it may have handed over to this cluster", r.from)
	}
	claims, err := c.kube.ListClaims(ctx, ours)
	if err != nil {
		return fmt.Errorf("list claims: %w", err)
	}
	for _, claim := range claims {
		if claim.Meta.DeletionTimestamp == "" {
			if err := c.kube.DeleteClaim(ctx, claim.Meta.Name, claim.Meta.UID); err != nil {
				return fmt.Errorf("delete claim %s: %w", claim.Meta.Name, err)
			}
		}
	}
	if len(claims) > 0 {
		return nil
	}
	services, err := c.kube.ListServices(ctx, ours)
	if err != nil {
		return fmt.Errorf("list services: %w", err)
	}
	for _, s := range services {
		if err := c.kube.DeleteService(ctx, s.Meta.Name); err != nil {
			return fmt.Errorf("delete service %s: %w", s.Meta.Name, err)
		}
	}
	if err := c.deleteCertificates(ctx, name); err != nil {
		return err
	}
	secrets, err := c.kube.ListSecrets(ctx, ours)
	if err != nil {
		return fmt.Errorf("list secrets: %w", err)
	}
	for _, s := range secrets {
		if err := c.kube.DeleteSecret(ctx, s.Meta.Name); err != nil {
			return fmt.Errorf("delete secret %s: %w", s.Meta.Name, err)
		}
	}
	if err := c.kube.DeleteBudget(ctx, Budget(name)); err != nil {
		return fmt.Errorf("delete budget %s: %w", Budget(name), err)
	}
	if o.cm != nil {
		if err := c.kube.DeleteConfigMap(ctx, o.cm.Meta.Name, o.cm.Meta.UID); err != nil {
			return fmt.Errorf("delete configmap %s: %w", o.cm.Meta.Name, err)
		}
	}
	delete(c.runs, name)
	c.log.Info("removed a cluster", "cluster", name, "why", why)
	c.say(ctx, name, report.Event{Reason: "RemoveCluster", Message: fmt.Sprintf("Removed the cluster %s: %s.", name, why)})
	return nil
}

func deletingFor(pod kube.Pod) time.Duration {
	at, err := time.Parse(time.RFC3339, pod.Meta.DeletionTimestamp)
	if err != nil {
		return 0
	}
	return time.Since(at)
}

func (c *Controller) say(ctx context.Context, name string, event report.Event) {
	c.mu.Lock()
	run := cmp.Or(c.serving, c.run(name))
	c.mu.Unlock()
	if run != nil {
		run.say(ctx, event)
	}
}

func (c *Controller) refuse(ctx context.Context, fingerprint string, err error) {
	why := ""
	if err != nil {
		why = err.Error()
	}
	c.mu.Lock()
	c.refusal, c.refused = why, fingerprint
	c.mu.Unlock()
	if why != "" {
		c.logOnce("refused", why, func() {
			tell(ctx, c.kube, c.owner, report.Event{Warning: true, Reason: ReasonSpecRefused, Message: refusal(why)}, c.log)
		})
	}
}

func (c *Controller) Current(now time.Time) report.Report {
	c.mu.Lock()
	run, why, fingerprint, choice, unread, unknown := c.serving, c.refusal, c.refused, c.choice, c.storeUnread, report.NoReport
	if unread {
		unknown = storeUnread
	}
	c.mu.Unlock()
	switch {
	case choice != "":
		return report.Make(report.Round{At: now, Config: fingerprint, Question: choice})
	case why != "":
		return refused(now, fingerprint, why)
	case run == nil:
		return report.Stale(report.Report{}, now, 0, unknown)
	}
	r := run.current(now, unknown)
	if unread && r.Question != "" {
		r.Why = storeUnread
	}
	return r
}

const ReasonSpecRefused = "SpecRefused"

func refusal(why string) string { return "The spec cannot be run: " + v1alpha1.SpecRefusal(why) + "." }

func refused(now time.Time, fingerprint, why string) report.Report {
	return report.Make(report.Round{At: now, Config: fingerprint, Refusal: refusal(why)})
}

func settles(u config.Config, st steps, s int) bool {
	rs, p := st.runs[s], st.parts[s]
	return len(st.runs) == 1 && len(st.remove) == 0 && p.next == nil && p.change == "" && p.held == "" && len(p.asks) == 0 &&
		rs.Postgres.Image == u.Postgres.Image && (u.Replicas() || rs.Instances == u.Instances)
}
