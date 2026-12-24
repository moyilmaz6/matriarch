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

// Controller runs every live cluster of one config: the one the endpoint's names are an alias of, which serves; the one built from it while the config asks for what only a new cluster can run; and an old one, until its folder holds its "stopped here" marker and it is removed. After a restart it knows only what Kubernetes and the store hold: the alias, else the founding claims and markers, which say the serving cluster and the one built from it; each cluster's pods and claims by its label; each cluster's ConfigMap is the render its pods mount, and the controller's own word on a cluster's part in a change.
type Controller struct {
	cfg     config.Config
	now     config.Config
	desired Desired
	kube    Kubernetes
	connect Connect
	keeper  *authority.Keeper
	log     *slog.Logger
	logged  map[string]string
	probes  probes
	runs    map[string]*Cluster
	// store reads the founding claims and markers of every cluster of the config.
	store Place
	// owner is the Postgres object the config is rendered from; reported takes the report after every round.
	owner    kube.ObjectRef
	reported func(context.Context, report.Report)

	mu      sync.Mutex
	serving *Cluster
	// refusal is why the desired state of the last round cannot be run, and refused the fingerprint of that state; empty when it can.
	refusal, refused string
	// storeUnread is that the last round could not read the store.
	storeUnread bool
}

// Connect reaches one cluster of the config: its members, and its place and cable, which read the cluster's config of the round at each use and the cluster its members run.
type Connect func(cfg func() rendered.Config, running func() cluster.ClusterID) (Members, Place, Cable, error)

// New is the controller of one database: owner is its Postgres object, and keeper holds the controller's own certificate for that database alone.
func New(cfg config.Config, desired Desired, k Kubernetes, connect Connect, keeper *authority.Keeper, owner kube.ObjectRef, log *slog.Logger) *Controller {
	return &Controller{cfg: cfg, now: cfg, desired: desired, kube: newLabeled(k, cfg.Name, owner), connect: connect, keeper: keeper, owner: owner, log: log.With("component", "controller"), runs: map[string]*Cluster{}}
}

// ValidateHanded is what a config handed over needs on top of Validate.
func ValidateHanded(cfg config.Config) error {
	if cfg.New && len(cfg.Archive.RestoreFrom) > 0 && cfg.Endpoint != "" && cfg.Endpoint != cfg.Name {
		return fmt.Errorf("%w: a restore founds a new endpoint, its own name: it cannot serve the endpoint %s", config.ErrInvalid, cfg.Endpoint)
	}
	return nil
}

// part is a cluster's part in the config's changes, decided each round: whether it serves the endpoint; the Postgres major its claim records, zero while it has none and for a replica install; the image of the older major its founder upgrades from; the config whose image the next cluster would run; the folder the cluster built from it is founded from, which the store keeps; why the change the config asks for is held; the change under way; and for the way back, the count of the commits it gave up; config is the fingerprint of the config handed over the round was decided from; settles is whether the round asks nothing of the config's clusters but this one serving as rendered.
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

// counting is the way back's count of the commits it gave up: the newer folder it took over, which stopped, where that folder's term start begins, and the newer cluster's image, which reads its log.
type counting struct {
	folder cluster.ClusterID
	from   cluster.Position
	image  string
}

// objects is one cluster of the config as Kubernetes shows it: its member pods and claims under its label, the image and the mode one of its pods runs, and its ConfigMap with the config it last had.
type objects struct {
	n            int
	name         string
	pods, claims int
	image        string
	one, ran     bool
	cm           *kube.ConfigMap
	last         rendered.Config
}

// marks is one cluster of the config as the store shows it: its folder, which the founding claim under its founding mark names, else the first cluster's members run; that folder's identity marker; and whether the folder holds its "stopped here" marker.
type marks struct {
	claimed  bool
	folder   cluster.ClusterID
	identity cluster.Identity
	stopped  bool
}

// one is whether the cluster's folder is of one instance, and whether its identity says.
func (m marks) one() (bool, bool) {
	size := m.identity.Membership.Size()
	return size == 1, size > 0
}

// link is a cluster's marks and where its folder's chain goes on: the cluster its "stopped here" marker hands the folder to, and whether the folder holds its founded marker.
type link struct {
	marks
	handedTo cluster.ClusterID
	founded  bool
}

// removal is why a cluster that goes is removed, its folder, and the folder whose "stopped here" marker, written meanwhile, keeps it: a cluster built from one that stopped is finished, never removed.
type removal struct {
	why    string
	folder cluster.ClusterID
	unless cluster.ClusterID
}

// steps are what a round asks of the config's clusters: the config each one runs this round, its part, and each one that goes.
type steps struct {
	runs   map[int]rendered.Config
	parts  map[int]part
	remove map[int]removal
}

// Run converges Kubernetes on the desired state, one change a round in each cluster of the config, and hands each round's report to reported.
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

// adopt makes the Postgres object the owner of every object of the config that names an earlier Postgres object of its name, deleted and made again, so Kubernetes does not delete them with the earlier one; it runs before the first round.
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

// round reads the config handed over, Kubernetes and the store's markers, and runs a round of each cluster the config keeps; a store or Kubernetes that cannot be read holds the round, so nothing is decided on what is not known.
func (c *Controller) round(ctx context.Context) error {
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
		run.part.settles = n == s && settles(u, st, s)
		if n == s {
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

// immutable is why u cannot run over the clusters of the config named name as their ConfigMaps last rendered them: the store and the issuer never change, and the first cluster's founding lines, under which it was founded, change only to declare a new recovery; a founding mark changed any other way would found a cluster again.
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
		declares := len(u.Recover.Lost) > 0 && !sameSet(u.Recover.Lost, r.Recover.Lost)
		if n == 1 && u.Name == name && !u.Replicas() && !r.Change.Built && !declares && rendered.FoundingMark(r) != foundingMark(u, 1) {
			say(errors.New("archive.restoreFrom, archive.restoreUntil and recover are the lines the running cluster was founded under: they stay as they are, and change only to declare a new recovery in recover.lost"))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("%w: %w", config.ErrInvalid, err)
	}
	return nil
}

// observe is the config's clusters by their number, as their member pods and claims, and their ConfigMaps, show them.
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

// number is which cluster of the config named name the cluster's name is.
func number(name, clusterName string) (int, bool) {
	if clusterName == name {
		return 1, true
	}
	tail, ok := strings.CutPrefix(clusterName, name+"-")
	n, err := strconv.Atoi(tail)
	return n, ok && err == nil && n > 1 && config.ClusterName(name, n) == clusterName
}

// servingNumber is the cluster the endpoint's write name is an alias of, else the one the founding claims and markers say serves.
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

// handed is the config whose clusters the controller runs: the one handed over while it names the config's own, else the one the controller started with.
func (c *Controller) handed(u config.Config) config.Config {
	if u.Name == c.cfg.Name {
		return u
	}
	return c.cfg
}

// builtAbove adds to clusters each cluster above s that the store holds a claim for and whose folder is not stopped, a follower's only once its folder holds an identity marker, while Kubernetes shows none above s.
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

// links reads the marks of clusters from, from+1 and on, to the first from the second on that holds no founding claim, and of each folder its "stopped here" marker's hand-over and whether it holds its founded marker.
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
			l.founded = !founded.Empty()
		}
		links[n] = l
	}
}

// serves is the serving cluster the marks say: from the lowest claimed one, on to the cluster that took its folder over, or the follower its marker hands it to, while its folder is stopped and the taker's folder is founded; with two takers of one folder it stays.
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
			if n > at && links[n].claimed && links[n].identity.TakesOver == links[at].folder {
				takers = append(takers, n)
			}
		}
		if len(takers) == 0 {
			for _, n := range numbers {
				if n > at && links[n].claimed && links[at].handedTo != "" && links[n].folder == links[at].handedTo {
					takers = append(takers, n)
				}
			}
		}
		if len(takers) != 1 || !links[takers[0]].founded {
			return at
		}
		at = takers[0]
	}
	return at
}

// render is the config of cluster n: the config's lines under the cluster's name, serving the config's endpoint, on the image its pods run, else the one it was last rendered with (a replica install runs the config's image), and in its folder's mode, which never changes. The first cluster takes the config's founding lines; a later one is built, founded from the folder from. A way back keeps the image that counts the commits it gave up, as last rendered, while its claim takes over a folder other than its source.
func render(u config.Config, n int, o objects, m marks, from string) rendered.Config {
	r := rendered.Config{Config: u}
	r.Name, r.Endpoint = config.ClusterName(u.Name, n), u.EndpointName()
	r.Members = MembersService(r.Name)
	if u.Replicas() {
		r.Endpoint, r.Members = "", ReplicasService(r.Name)
	}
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
		r.New, r.Recover, r.Change.Built = true, config.Recover{}, true
		r.Archive.RestoreFrom, r.Archive.RestoreUntil = nil, config.Time{}
		if from != "" {
			r.Archive.RestoreFrom = []string{from}
		}
	}
	return r
}

// foundingMark is the founding mark of cluster n: the config's founding lines for the first, the name and store alone for every one the controller builds.
func foundingMark(u config.Config, n int) string {
	return rendered.FoundingMark(render(u, n, objects{}, marks{}, ""))
}

// source is the folder a cluster was founded from, as its founding claim names it; empty while none does.
func source(store string, m marks) string {
	if m.identity.FromCluster == "" {
		return ""
	}
	return cluster.Folder(store, m.identity.FromCluster)
}

// mode names a config's mode by its instances.
func mode(instances int) string {
	if instances == 1 {
		return "1"
	}
	return "3 or 5"
}

func (c *Controller) run(name string) *Cluster { return c.runs[name] }

// marks reads cluster n's founding claim and its folder's markers; the first cluster's folder is the one its members run when the claim under the config's founding lines names another.
func (c *Controller) marks(ctx context.Context, u config.Config, n int, stopped map[cluster.ClusterID]bool) (marks, error) {
	claim, err := c.store.Claimed(ctx, foundingMark(u, n))
	if err != nil {
		return marks{}, fmt.Errorf("read the founding claim of %s: %w", config.ClusterName(u.Name, n), err)
	}
	m := marks{claimed: !claim.Empty(), folder: claim.Cluster, identity: claim}
	if running := c.running(config.ClusterName(u.Name, n)); n == 1 && running != "" && running != claim.Cluster {
		if m.identity, err = c.store.Identity(ctx, running); err != nil {
			return marks{}, fmt.Errorf("read the identity of folder %s: %w", running, err)
		}
		m.folder = running
	}
	m.stopped = m.folder != "" && stopped[m.folder]
	return m, nil
}

// decide decides the round. The serving cluster takes every change it can run itself. A higher major with 3 or 5, or a matched setting lowered below what its primary runs, is run by a cluster built to follow it; a change of mode, or a higher major with one instance, by a cluster that moves from its folder, built ahead and taking it over; a change of the mode and the major runs as two, the upgrade on the side with 3 or 5. A lower major goes back by moving from the folder it was upgraded from, taking the serving folder over, while that folder is kept and holds that major; the way back counts the commits it gave up. A claim that takes the serving folder over stops it. Once the serving cluster handed the endpoint over, its folder is taken over or stopped, the cluster built from it is finished whatever the config says. An old cluster stops and runs until its folder is stopped; a cluster that is no longer asked for, or whose following broke, is removed and the next one built.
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

// folderKept is whether a stopped folder is kept: a copy counts in it.
func folderKept(h cluster.Holds) bool { return !h.Newest.Empty() }

// building is the config and the part of cluster n, built from the serving one: it follows it, or moves from its folder or goes back to the folder it was founded from, from, taking over the serving cluster's folder takes; its founder upgrades from the serving cluster's image when the majors differ on the way forward.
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

// wayBack is the count of the commits the serving cluster gave up when it went back: its claim takes over a folder other than the one it was founded from, once that folder stopped; the count reads that folder's log from its term start on image, the newer cluster's as the way back was rendered with it; nil for every other cluster.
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

// upgrades is whether the founder of the cluster built on ub upgrades from the major the serving cluster runs.
func upgrades(ub, u config.Config, uKnown bool, um, pm int) bool {
	return uKnown && um != pm && ub.Postgres.Image == u.Postgres.Image
}

// handedOver is whether the primary of the serving cluster says it handed the endpoint to the built one.
func (c *Controller) handedOver(serving, built string) bool {
	p := c.heardOf(serving)
	return p != nil && p.Number > 0 && p.Follows.Name == built
}

// servesStill is whether the primary of the serving cluster is heard and has handed the endpoint to none.
func (c *Controller) servesStill(serving string) bool {
	p := c.heardOf(serving)
	return p != nil && p.Follows == (cluster.Follows{})
}

// running is the cluster the members of the cluster run, empty while none is known.
func (c *Controller) running(name string) cluster.ClusterID {
	if run := c.run(name); run != nil {
		return run.Running()
	}
	return ""
}

// found is the number of the next cluster and the folder it is founded from: the serving cluster's own, or on the way back the folder it was founded from; zero while the serving cluster's folder is not known yet, and why when it cannot be founded.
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

// nextNumber is the first number past every cluster of the config under whose founding mark the store holds no founding claim: a cluster removed while it was built keeps its claim, so its name is never founded again.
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

// heardOf is the primary the cluster's last round heard, nil when none.
func (c *Controller) heardOf(name string) *cluster.StatusAnswer {
	if run := c.run(name); run != nil {
		return run.heard
	}
	return nil
}

// refusalOf is what the cluster's last report refuses.
func (c *Controller) refusalOf(name string) string {
	if run := c.run(name); run != nil {
		return run.current(time.Now(), report.NoReport).Refusal
	}
	return ""
}

// broken is why the following of the cluster built from the serving one is broken: its primary says so, or the serving primary no longer holds its slot.
func (c *Controller) broken(serving, built string) string {
	if p := c.heardOf(built); p != nil && p.Broken != "" {
		return p.Broken
	}
	if p := c.heardOf(serving); p != nil && slices.ContainsFunc(p.Followers, func(f cluster.Follower) bool { return f.Name == built && f.Lost }) {
		return fmt.Sprintf("%s no longer holds its slot", serving)
	}
	return ""
}

// render writes the cluster's config into its ConfigMap, which its pods mount, when it is missing or another.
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
		want.Meta.ResourceVersion = have.Meta.ResourceVersion
		err = c.kube.UpdateConfigMap(ctx, want)
	}
	if err != nil && !errors.Is(err, kube.ErrConflict) {
		return fmt.Errorf("write the config of %s: %w", cfg.Name, err)
	}
	return nil
}

// cluster is the controller's run of the cluster, made at its first round.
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

// remove takes one cluster of the config away, a step a round: its pods; once none is left, the "stopped here" marker of its folder where it has one without it, at what the store holds; then its claims; then its Services, Certificates, Secrets and budget; and its ConfigMap last, which ends it.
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

// stopFolder writes the "stopped here" marker of the removed cluster's folder at what the store holds, once no pod of it runs; a folder stopped already, or none, is left as it is, and so is one whose source stopped meanwhile: the cluster built from it is finished then.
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

// say tells an event of the config's cluster through the run of the serving one, else of the cluster itself.
func (c *Controller) say(ctx context.Context, name string, event report.Event) {
	c.mu.Lock()
	run := cmp.Or(c.serving, c.run(name))
	c.mu.Unlock()
	if run != nil {
		run.say(ctx, event)
	}
}

// refuse keeps why the desired state of the round, of fingerprint, cannot be run, and says it once; a nil err clears it.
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

// Current is the serving cluster's latest report as it stands now, or the refusal of a desired state that cannot be run; before its first round, an empty one that is no longer believed.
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

// ReasonSpecRefused is the event of a spec that cannot be run.
const ReasonSpecRefused = "SpecRefused"

// refusal says why a spec cannot be run, in the spec's own field names.
func refusal(why string) string { return "The spec cannot be run: " + v1alpha1.SpecRefusal(why) + "." }

// refused is the report of a desired state of fingerprint that cannot be run, and why.
func refused(now time.Time, fingerprint, why string) report.Report {
	return report.Make(report.Round{At: now, Config: fingerprint, Refusal: refusal(why)})
}

// settles is whether the round asks nothing of the config's clusters but the serving one, running the config's image and instances as rendered, with no change under way, held or asked.
func settles(u config.Config, st steps, s int) bool {
	rs, p := st.runs[s], st.parts[s]
	return len(st.runs) == 1 && len(st.remove) == 0 && p.next == nil && p.change == "" && p.held == "" && len(p.asks) == 0 &&
		rs.Postgres.Image == u.Postgres.Image && (u.Replicas() || rs.Instances == u.Instances)
}
