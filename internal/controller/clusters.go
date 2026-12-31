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
	"github.com/moyilmaz6/matriarch/endpoint"
	"github.com/moyilmaz6/matriarch/internal/authority"
	"github.com/moyilmaz6/matriarch/internal/cluster"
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
}

type Connect func(cfg func() rendered.Config, running func() cluster.ClusterID) (Members, Place, Cable, error)

func New(cfg config.Config, desired Desired, k Kubernetes, connect Connect, keeper *authority.Keeper, owner kube.ObjectRef, log *slog.Logger) *Controller {
	return &Controller{cfg: cfg, now: cfg, desired: desired, kube: newLabeled(k, cfg.Name, owner), connect: connect, keeper: keeper, owner: owner, log: log.With("component", "controller"), runs: map[string]*Cluster{}}
}

func ValidateHanded(cfg config.Config) error {
	if cfg.New && len(cfg.Archive.RestoreFrom) > 0 && cfg.Endpoint != "" && cfg.Endpoint != cfg.Name {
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
	count        *counting
	config       string
	settles      bool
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
	before       rendered.Config
}

type marks struct {
	claimed  bool
	folder   cluster.ClusterID
	identity cluster.Identity
	stopped  bool

	recovered cluster.ClusterID
	first     cluster.Identity
	ended     bool
	tookOver  bool
}

func (m marks) one() (bool, bool) {
	size := m.identity.Membership.Size()
	return size == 1, size > 0
}

type link struct {
	marks
	handedTo cluster.ClusterID
	founded  bool
	took     bool
}

type removal struct {
	why    string
	folder cluster.ClusterID
	unless cluster.ClusterID
}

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

func (c *Controller) round(ctx context.Context) error {
	judged := c.takeJudged()
	data, err := c.desired.Config(ctx)
	var u config.Config
	if err == nil {
		u, err = config.Parse(data)
	}
	if err == nil {
		err = errors.Join(ValidateHanded(u), u.ValidateKubernetes())
	}
	fingerprint := config.Fingerprint(data)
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
	if len(u.Recover.Lost) == 0 {
		for _, o := range clusters {
			if err := c.countFrom(ctx, o, ""); err != nil {
				return err
			}
		}
	}
	if err := immutable(u, c.cfg.Name, clusters); err != nil {
		c.refuse(ctx, fingerprint, err)
		return fmt.Errorf("read the desired state: %w", err)
	}
	c.refuse(ctx, "", nil)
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
	_, folders, err := c.store.Folders(readCtx)
	c.mu.Lock()
	c.storeUnread = err != nil
	c.mu.Unlock()
	if err != nil {
		return fmt.Errorf("read the stopped folders: %w", err)
	}
	stopped := map[cluster.ClusterID]bool{}
	for id := range folders {
		stopped[id] = true
	}
	s, err := c.servingNumber(readCtx, u, clusters, stopped)
	if err != nil {
		return err
	}
	ms, err := c.marks(readCtx, u, s, stopped)
	if err != nil {
		return err
	}
	d, err := c.declaration(readCtx, u, clusters[s], ms, judged[config.ClusterName(u.Name, s)], time.Now())
	if err != nil {
		return err
	}
	serving := clusters[s]
	switch {
	case d.goes:
		clusters[s] = handsOver(serving)
	case d.back:
		clusters[s] = takesBack(serving, time.Now())
	}
	switch first := clusters[1].last; {
	case s == 1:
		u = d.runs
	case d.goes:
		clusters[s] = recovers(clusters[s], ms.folder, u.Recover, u.Archive.RestoreFrom)
		fallthrough
	default:
		if first.Name != "" {
			u = withLines(u, first)
		}
	}
	c.now = u
	if err := c.builtAbove(readCtx, u, clusters, s, stopped); err != nil {
		return err
	}
	st, err := c.decide(readCtx, u, clusters, s, stopped)
	if err != nil {
		return err
	}
	runs := map[int]*Cluster{}
	for _, n := range slices.Sorted(maps.Keys(st.runs)) {
		if err := c.render(readCtx, clusters[n].cm, st.runs[n]); err != nil {
			return err
		}
		run, err := c.cluster(st.runs[n])
		if err != nil {
			return err
		}
		runs[n] = run
	}
	var wg sync.WaitGroup
	for _, n := range slices.Sorted(maps.Keys(runs)) {
		run := runs[n]
		cfg := st.runs[n]
		run.part = st.parts[n]
		run.part.config = fingerprint
		run.part.settles = n == s && d.asks == "" && settles(u, st, s)
		if n == s {
			run.waiting, run.cutsOff = d.waiting, d.cutsOff
			if d.asks != "" {
				run.part.asks = append(run.part.asks, d.asks)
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

func immutable(u config.Config, name string, clusters map[int]objects) error {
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
		declares := !sameSet(u.Recover.Lost, r.Recover.Lost)
		if n == 1 && u.Name == name && !u.Replicas() && !r.Change.Built.Is && !declares && rendered.FoundingMark(r) != foundingMark(u, 1) {
			say(errors.New("archive.restoreFrom, archive.restoreUntil and recover are the lines the running cluster was founded under: they stay as they are, and change only to declare a recovery in recover.lost or to cancel one, which puts them all back as they were"))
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
			if before := cm.Meta.Annotations[AnnotationBeforeRecover]; before != "" {
				if err := json.Unmarshal([]byte(before), &o.before); err != nil {
					return nil, fmt.Errorf("read the config of %s from before its recovery: %w", o.name, err)
				}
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

func (c *Controller) servingNumber(ctx context.Context, u config.Config, clusters map[int]objects, stopped map[cluster.ClusterID]bool) (int, error) {
	alias, err := c.kube.GetService(ctx, endpoint.WriteService(c.cfg.EndpointName()))
	switch {
	case errors.Is(err, kube.ErrNotFound):
	case err != nil:
		return 0, fmt.Errorf("get service %s: %w", endpoint.WriteService(c.cfg.EndpointName()), err)
	case alias.Spec.Type == "ExternalName":
		for n := range clusters {
			if alias.Spec.ExternalName == WritersName(config.ClusterName(c.cfg.Name, n), c.cfg.Kubernetes.Namespace) {
				return n, nil
			}
		}
	}
	if u.Replicas() {
		return 1, nil
	}
	links, err := c.links(ctx, c.handed(u), 1, stopped)
	if err != nil {
		return 0, err
	}
	return serves(links), nil
}

func (c *Controller) handed(u config.Config) config.Config {
	if u.Name == c.cfg.Name {
		return u
	}
	return c.cfg
}

func (c *Controller) builtAbove(ctx context.Context, u config.Config, clusters map[int]objects, s int, stopped map[cluster.ClusterID]bool) error {
	if u.Replicas() || slices.ContainsFunc(slices.Collect(maps.Keys(clusters)), func(n int) bool { return n > s }) {
		return nil
	}
	w := c.handed(u)
	links, err := c.links(ctx, w, s+1, stopped)
	if err != nil {
		return err
	}
	for n, l := range links {
		if !l.claimed || l.stopped {
			continue
		}
		if l.identity.Follows {
			identity, err := c.store.Identity(ctx, l.folder)
			if err != nil {
				return fmt.Errorf("read the identity of folder %s: %w", l.folder, err)
			}
			if identity.Empty() {
				continue
			}
		}
		clusters[n] = objects{n: n, name: config.ClusterName(w.Name, n)}
	}
	return nil
}

func (c *Controller) links(ctx context.Context, u config.Config, from int, stopped map[cluster.ClusterID]bool) (map[int]link, error) {
	links := map[int]link{}
	for n := from; ; n++ {
		m, err := c.marks(ctx, u, n, stopped)
		if err != nil {
			return nil, err
		}
		if n > 1 && !m.claimed {
			return links, nil
		}
		l := link{marks: m}
		if m.folder != "" {
			if m.stopped {
				marker, err := c.store.Stopped(ctx, m.folder)
				if err != nil {
					return nil, fmt.Errorf("read whether folder %s is stopped: %w", m.folder, err)
				}
				l.handedTo = marker.HandedTo
			}
			founded, err := c.store.Founded(ctx, m.folder)
			if err != nil {
				return nil, fmt.Errorf("read the founded marker of folder %s: %w", m.folder, err)
			}
			l.founded = !founded.Empty() || m.recovered != ""
			if l.took, err = c.took(ctx, m.first, stopped); err != nil {
				return nil, err
			}
		}
		links[n] = l
	}
}

func (c *Controller) took(ctx context.Context, claim cluster.Identity, stopped map[cluster.ClusterID]bool) (bool, error) {
	if claim.TakesOver != "" {
		return stopped[claim.TakesOver], nil
	}
	if claim.FromCluster == "" || !stopped[claim.FromCluster] {
		return false, nil
	}
	marker, err := c.store.Stopped(ctx, claim.FromCluster)
	if err != nil {
		return false, fmt.Errorf("read whether folder %s is stopped: %w", claim.FromCluster, err)
	}
	return marker.HandedTo == claim.Cluster, nil
}

func serves(links map[int]link) int {
	numbers := slices.Sorted(maps.Keys(links))
	at := 0
	for _, n := range numbers {
		if links[n].claimed {
			at = n
			break
		}
	}
	if at == 0 {
		return 1
	}
	for links[at].stopped {
		var takers []int
		for _, n := range numbers {
			if n > at && links[n].claimed && links[n].first.TakesOver == links[at].folder {
				takers = append(takers, n)
			}
		}
		if len(takers) == 0 {
			for _, n := range numbers {
				if n > at && links[n].claimed && links[at].handedTo != "" && links[n].first.Cluster == links[at].handedTo {
					takers = append(takers, n)
				}
			}
		}
		if i := slices.IndexFunc(numbers, func(n int) bool { return n > at && links[n].took && links[n].founded }); len(takers) == 0 && i >= 0 {
			takers = append(takers, numbers[i])
		}
		if len(takers) != 1 || !links[takers[0]].founded {
			return at
		}
		at = takers[0]
	}
	return at
}

func render(u config.Config, n int, o objects, m marks, from string) rendered.Config {
	r := rendered.Config{Config: u}
	r.Name, r.Endpoint = config.ClusterName(u.Name, n), u.EndpointName()
	r.Members = MembersService(r.Name)
	if u.Replicas() {
		r.Endpoint, r.Members = "", ReplicasService(r.Name)
	}
	r.Timing.RecoverAfter = config.Duration{}
	last := o.last
	switch {
	case u.Replicas():
	case o.ran:
		r.Postgres.Image = o.image
	case last.Postgres.Image != "":
		r.Postgres.Image = last.Postgres.Image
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
	if n > 1 {
		r.New, r.Recover, r.Change.Built = true, config.Recover{}, rendered.Built{Is: true}
		r.Archive.RestoreFrom, r.Archive.RestoreUntil = nil, config.Time{}
		if from != "" {
			r.Archive.RestoreFrom = []string{from}
		}
		switch recovered := last.Change.Built.Recovered; {
		case recovered != "" && recovered == string(m.folder):
			r.New, r.Recover, r.Archive.RestoreFrom, r.Change.Built = false, last.Recover, last.Archive.RestoreFrom, last.Change.Built
		case m.recovered != "":
			r.New, r.Change.Built.Recovered = false, string(m.recovered)
			r.Recover = config.Recover{By: cmp.Or(last.Recover.By, "an earlier declaration")}
			for _, id := range m.identity.Declared {
				r.Recover.Lost = append(r.Recover.Lost, string(id))
			}
		}
	}
	return r
}

func foundingMark(u config.Config, n int) string {
	return rendered.FoundingMark(render(u, n, objects{}, marks{}, ""))
}

func recoveryMark(u config.Config, n int, folder cluster.ClusterID) string {
	r := render(u, n, objects{}, marks{}, "")
	r.Change.Built.Recovered = string(folder)
	return rendered.FoundingMark(r)
}

func recovers(o objects, folder cluster.ClusterID, recover config.Recover, from []string) objects {
	o.last.Recover, o.last.Archive.RestoreFrom, o.last.Change.Built = recover, from, rendered.Built{Is: true, Recovered: string(folder)}
	return o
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

func (c *Controller) marks(ctx context.Context, u config.Config, n int, stopped map[cluster.ClusterID]bool) (marks, error) {
	claim, err := c.store.Claimed(ctx, foundingMark(u, n))
	if err != nil {
		return marks{}, fmt.Errorf("read the founding claim of %s: %w", config.ClusterName(u.Name, n), err)
	}
	m := marks{claimed: !claim.Empty(), folder: claim.Cluster, identity: claim, first: claim, ended: stopped[claim.Cluster], tookOver: stopped[claim.TakesOver]}
	for n > 1 && m.folder != "" {
		recovery, err := c.store.Claimed(ctx, recoveryMark(u, n, m.folder))
		if err != nil {
			return marks{}, fmt.Errorf("read the founding claim of the recovery of %s: %w", config.ClusterName(u.Name, n), err)
		}
		if recovery.Empty() {
			break
		}
		m.recovered, m.folder, m.identity = m.folder, recovery.Cluster, recovery
	}
	if running := c.running(config.ClusterName(u.Name, n)); n == 1 && running != "" && running != claim.Cluster {
		if m.identity, err = c.store.Identity(ctx, running); err != nil {
			return marks{}, fmt.Errorf("read the identity of folder %s: %w", running, err)
		}
		m.folder = running
	}
	m.stopped = m.folder != "" && stopped[m.folder]
	return m, nil
}

func (c *Controller) decide(ctx context.Context, u config.Config, clusters map[int]objects, s int, stopped map[cluster.ClusterID]bool) (steps, error) {
	st := steps{runs: map[int]rendered.Config{}, parts: map[int]part{}, remove: map[int]removal{}}
	have, ok := clusters[s]
	ms, err := c.marks(ctx, u, s, stopped)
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
			m, err := c.marks(ctx, c.cfg, n, stopped)
			if err != nil {
				return st, err
			}
			st.runs[n], st.parts[n] = render(c.cfg, n, o, m, source(c.cfg.Archive.Store, m)), part{serving: n == s, major: m.identity.Major, held: why}
		}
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
	undecided := rs.Postgres.Image != u.Postgres.Image && (!uKnown || !pKnown) || lowers && primary == nil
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

	above := slices.Sorted(maps.Keys(maps.Collect(func(yield func(int, objects) bool) {
		for n, o := range clusters {
			if n > s && !yield(n, o) {
				return
			}
		}
	})))
	for _, n := range above[min(1, len(above)):] {
		m, err := c.marks(ctx, u, n, stopped)
		if err != nil {
			return st, err
		}
		st.remove[n] = removal{why: "another cluster of the config is built before it", folder: m.folder, unless: ms.folder}
	}
	b, has := 0, len(above) > 0
	var mb marks
	if has {
		b = above[0]
		if mb, err = c.marks(ctx, u, b, stopped); err != nil {
			return st, err
		}
	}
	bname := config.ClusterName(u.Name, b)
	takenOver := has && mb.claimed && mb.identity.TakesOver != "" && mb.identity.TakesOver == ms.folder
	finished := has && (ms.stopped || takenOver || c.handedOver(rs.Name, bname))
	if finished {
		switch last := clusters[b].last.Change; {
		case mb.claimed && mb.identity.Follows:
			kind = "follows"
		case mb.claimed && mb.identity.TakesOver == mb.identity.FromCluster:
			kind = "moves"
		case mb.claimed:
			kind = "back"
		case last.Follows != "":
			kind = "follows"
		case last.TakesOver == source(u.Archive.Store, mb):
			kind = "moves"
		default:
			kind = "back"
		}
		serving.change = fmt.Sprintf("%s stopped at the change to %s, which cannot be undone any more: %s is finished whatever the config says", rs.Name, bname, bname)
		if takenOver && !ms.stopped {
			serving.change = fmt.Sprintf("%s claimed to take %s over, which stops at it and cannot be undone any more: %s is finished whatever the config says", bname, rs.Name, bname)
		}
	}
	going := func(why string) {
		st.remove[b] = removal{why: why, folder: mb.folder, unless: ms.folder}
	}
	switch {
	case finished:
		from := source(u.Archive.Store, mb)
		rb, pb := c.building(ub, b, clusters[b], mb, kind, from, rs, cmp.Or(mb.identity.TakesOver, ms.folder), mb.identity.Major != pm)
		st.runs[b], st.parts[b] = rb, pb
		serving.keeps = mb.identity.FromCluster
	case undecided:
	case has && kind == "follows" && !c.servesStill(rs.Name):
		held = append(held, fmt.Sprintf("%s is kept until the primary of %s is heard serving, so it is not removed after a switch it may have taken", bname, rs.Name))
	case has && build == "":
		going("the config no longer asks for a new cluster")
	case has && clusters[b].ran && clusters[b].image != ub.Postgres.Image:
		going(fmt.Sprintf("it was built for postgres.image %s, and the config asks for %s", clusters[b].image, ub.Postgres.Image))
	case has && kind == "follows" && c.broken(rs.Name, bname) != "":
		going("its following is broken: " + c.broken(rs.Name, bname))
	case has:
		from, keeps := source(u.Archive.Store, mb), mb.identity.FromCluster
		switch {
		case from != "":
		case kind == "back":
			from, keeps = cluster.Folder(u.Archive.Store, back), back
		case ms.folder != "":
			from, keeps = cluster.Folder(u.Archive.Store, ms.folder), ms.folder
		}
		if from == "" || kind != "follows" && ms.folder == "" {
			break
		}
		rb, pb := c.building(ub, b, clusters[b], mb, kind, from, rs, ms.folder, upgrades(ub, u, uKnown, um, pm))
		st.runs[b], st.parts[b] = rb, pb
		serving.keeps = keeps
		if refusal := c.refusalOf(rb.Name); refusal != "" {
			held = append(held, fmt.Sprintf("The cluster %s, built on postgres.image %s, is refused: %s", rb.Name, rb.Postgres.Image, refusal))
		}
	case build != "":
		n, from, why, err := c.found(ctx, ub, clusters, rs, ms, kind, back)
		switch {
		case err != nil:
			return st, err
		case why != "":
			held = append(held, why)
		case n > 0:
			b, has = n, true
			rb, pb := c.building(ub, n, objects{}, marks{}, kind, cluster.Folder(u.Archive.Store, from), rs, ms.folder, upgrades(ub, u, uKnown, um, pm))
			st.runs[n], st.parts[n] = rb, pb
			serving.keeps = from
			c.say(ctx, rs.Name, report.Event{Reason: "BuildCluster", Message: fmt.Sprintf("Building the cluster %s from %s: %s.", rb.Name, rs.Name, build)})
		}
	}
	rs.Change.Stop = ms.stopped || takenOver

	if serving.count, err = c.wayBack(ctx, ms, stopped, rs.Change.CountImage); err != nil {
		return st, err
	}
	for n, o := range clusters {
		if n >= s {
			continue
		}
		m, err := c.marks(ctx, u, n, stopped)
		if err != nil {
			return st, err
		}
		if m.stopped {
			st.remove[n] = removal{why: fmt.Sprintf("its folder is stopped at the change to %s", rs.Name), folder: m.folder}
			continue
		}
		r := render(u, n, o, m, source(u.Archive.Store, m))
		r.Change.Stop = true
		st.runs[n], st.parts[n] = r, part{major: m.identity.Major}
	}
	serving.held = strings.Join(held, " ")
	st.runs[s], st.parts[s] = rs, serving
	return st, nil
}

func folderKept(h cluster.Holds) bool { return !h.Newest.Empty() }

func (c *Controller) building(u config.Config, n int, o objects, m marks, kind, from string, serving rendered.Config, takes cluster.ClusterID, majors bool) (rendered.Config, part) {
	r := render(u, n, o, m, from)
	p := part{major: m.identity.Major}
	switch kind {
	case "follows":
		r.Change.Follows, r.Change.FollowsMembers = serving.Name, serving.Members
	case "moves":
		r.Change.TakesOver = cluster.Folder(u.Archive.Store, takes)
	case "back":
		r.Change.TakesOver, r.Change.CountImage = cluster.Folder(u.Archive.Store, takes), serving.Postgres.Image
	}
	if majors && kind != "back" {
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

func upgrades(ub, u config.Config, uKnown bool, um, pm int) bool {
	return uKnown && um != pm && ub.Postgres.Image == u.Postgres.Image
}

func (c *Controller) handedOver(serving, built string) bool {
	p := c.heardOf(serving)
	return p != nil && p.Number > 0 && p.Follows.Name == built
}

func (c *Controller) servesStill(serving string) bool {
	p := c.heardOf(serving)
	return p != nil && p.Follows == (cluster.Follows{})
}

func (c *Controller) running(name string) cluster.ClusterID {
	if run := c.run(name); run != nil {
		return run.Running()
	}
	return ""
}

func (c *Controller) found(ctx context.Context, u config.Config, clusters map[int]objects, serving rendered.Config, ms marks, kind string, back cluster.ClusterID) (int, cluster.ClusterID, string, error) {
	from := back
	if kind != "back" {
		from = ms.folder
	}
	if from == "" || ms.folder == "" {
		return 0, "", "", nil
	}
	n, err := c.nextNumber(ctx, u, clusters)
	if err != nil {
		return 0, "", "", err
	}
	rb, _ := c.building(u, n, objects{}, marks{}, kind, cluster.Folder(u.Archive.Store, from), serving, ms.folder, false)
	if len(rb.Name) > cluster.MaxFollowerName {
		return 0, "", fmt.Sprintf("The next cluster's name %s is longer than the %d characters a following's slot holds; a shorter name in the config fits.", rb.Name, cluster.MaxFollowerName), nil
	}
	if err := rb.Validate(); err != nil {
		return 0, "", fmt.Sprintf("The next cluster %s cannot be founded: %v.", rb.Name, err), nil
	}
	return n, from, "", nil
}

func (c *Controller) nextNumber(ctx context.Context, u config.Config, clusters map[int]objects) (int, error) {
	n := 2
	if len(clusters) > 0 {
		n = max(n, slices.Max(slices.Collect(maps.Keys(clusters)))+1)
	}
	for ; len(config.ClusterName(u.Name, n)) <= cluster.MaxFollowerName; n++ {
		claim, err := c.store.Claimed(ctx, foundingMark(u, n))
		if err != nil {
			return 0, fmt.Errorf("read the founding claim of %s: %w", config.ClusterName(u.Name, n), err)
		}
		if claim.Empty() {
			return n, nil
		}
	}
	return n, nil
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

func (c *Controller) broken(serving, built string) string {
	if p := c.heardOf(built); p != nil && p.Broken != "" {
		return p.Broken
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
			if pod.Meta.DeletionTimestamp == "" {
				if err := c.kube.DeletePod(ctx, pod.Meta.Name, pod.Meta.UID, false); err != nil {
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
	if err := c.stopFolder(ctx, r); err != nil {
		return err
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

func (c *Controller) stopFolder(ctx context.Context, r removal) error {
	if r.folder == "" {
		return nil
	}
	if r.unless != "" {
		stopped, err := c.store.Stopped(ctx, r.unless)
		if err != nil {
			return fmt.Errorf("read whether folder %s is stopped: %w", r.unless, err)
		}
		if stopped.Cluster != "" {
			return fmt.Errorf("folder %s stopped, so the cluster built from it is finished", r.unless)
		}
	}
	holds, err := c.store.Holds(ctx, r.folder)
	if err != nil {
		return fmt.Errorf("read what folder %s holds: %w", r.folder, err)
	}
	if err := c.store.Stop(ctx, cluster.Stopped{Cluster: r.folder, History: holds.Shipped}); err != nil && !errors.Is(err, cluster.ErrTaken) {
		return err
	}
	return nil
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
	said := c.refusal
	c.refusal, c.refused = why, fingerprint
	c.mu.Unlock()
	if why != "" && why != said {
		tell(ctx, c.kube, c.owner, report.Event{Warning: true, Reason: ReasonSpecRefused, Message: refusal(why)}, c.log)
	}
}

func (c *Controller) Current(now time.Time) report.Report {
	c.mu.Lock()
	run, why, fingerprint, unknown := c.serving, c.refusal, c.refused, report.NoReport
	if c.storeUnread {
		unknown = storeUnread
	}
	c.mu.Unlock()
	switch {
	case why != "":
		return refused(now, fingerprint, why)
	case run == nil:
		return report.Stale(report.Report{}, now, 0, unknown)
	}
	return run.current(now, unknown)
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
