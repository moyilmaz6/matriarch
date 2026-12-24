// Package controller is the operator: for each Postgres object it reads what Kubernetes, the members and the store say, and makes the one change housekeeping decides on.
package controller

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/endpoint"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/founding"
	"github.com/moyilmaz6/matriarch/internal/housekeeping"
	"github.com/moyilmaz6/matriarch/internal/kube"
	"github.com/moyilmaz6/matriarch/internal/rendered"
	"github.com/moyilmaz6/matriarch/internal/report"
	"github.com/moyilmaz6/matriarch/internal/settings"
	"github.com/moyilmaz6/matriarch/status"
)

var ErrNoYes = errors.New("the cluster did not say yes")

// Members reaches one cluster's members.
type Members interface {
	Resolve(ctx context.Context) []string
	Ask(ctx context.Context, to []string, message cluster.Message) []cluster.Answer
}

// Kubernetes is every call the controller makes to its database's namespace; kube.Client satisfies it.
type Kubernetes interface {
	ListPods(ctx context.Context, selector kube.Labels) ([]kube.Pod, error)
	CreatePod(ctx context.Context, pod kube.Pod) error
	DeletePod(ctx context.Context, name, uid string, now bool) error
	UpdatePod(ctx context.Context, read, want kube.Meta) error
	ListClaims(ctx context.Context, selector kube.Labels) ([]kube.Claim, error)
	CreateClaim(ctx context.Context, claim kube.Claim) error
	UpdateClaim(ctx context.Context, read, want kube.Meta) error
	DeleteClaim(ctx context.Context, name, uid string) error
	ListServices(ctx context.Context, selector kube.Labels) ([]kube.Service, error)
	GetService(ctx context.Context, name string) (kube.Service, error)
	CreateService(ctx context.Context, service kube.Service) error
	UpdateService(ctx context.Context, service kube.Service) error
	ListSecrets(ctx context.Context, selector kube.Labels) ([]kube.Secret, error)
	GetSecret(ctx context.Context, name string) (kube.Secret, error)
	CreateSecret(ctx context.Context, secret kube.Secret) error
	UpdateSecret(ctx context.Context, secret kube.Secret) error
	DeleteService(ctx context.Context, name string) error
	DeleteSecret(ctx context.Context, name string) error
	ListConfigMaps(ctx context.Context, selector kube.Labels) ([]kube.ConfigMap, error)
	CreateConfigMap(ctx context.Context, configMap kube.ConfigMap) error
	UpdateConfigMap(ctx context.Context, configMap kube.ConfigMap) error
	DeleteConfigMap(ctx context.Context, name, uid string) error
	GetBudget(ctx context.Context, name string) (kube.PodDisruptionBudget, error)
	DeleteBudget(ctx context.Context, name string) error
	CreateBudget(ctx context.Context, budget kube.PodDisruptionBudget) error
	UpdateBudget(ctx context.Context, budget kube.PodDisruptionBudget) error
	CreateEvent(ctx context.Context, event kube.Event) error
	GetCertificate(ctx context.Context, name string) (kube.Certificate, error)
	CreateCertificate(ctx context.Context, certificate kube.Certificate) error
	UpdateCertificate(ctx context.Context, certificate kube.Certificate) error
	DeleteCertificate(ctx context.Context, name string) error
	ListMeta(ctx context.Context, r kube.Resource, selector kube.Labels) ([]kube.Meta, error)
	SetOwners(ctx context.Context, r kube.Resource, read kube.Meta, owners []kube.OwnerReference) error
}

type Place interface {
	State(ctx context.Context) (cluster.PlaceState, error)
	Sources(ctx context.Context, until cluster.Moment) ([]cluster.Source, error)
	KeepLoss(ctx context.Context, body []byte) (wrote bool, err error)
	Reseal(ctx context.Context) error
	// Folders is every live folder of the store, and every stopped one with the store's own time of its stop.
	Folders(ctx context.Context) (live []cluster.ClusterID, stopped map[cluster.ClusterID]cluster.Moment, err error)
	// Folder is the cluster whose folder is the cluster's own: the running one, else the one the founding claim under its config's mark names; empty while none is.
	Folder(ctx context.Context) (cluster.ClusterID, error)
	Holds(ctx context.Context, id cluster.ClusterID) (cluster.Holds, error)
	// Identity reads the identity marker of folder id: the folder it was founded from among it.
	Identity(ctx context.Context, id cluster.ClusterID) (cluster.Identity, error)
	// Founded reads the founded marker of folder id; zero while it has none.
	Founded(ctx context.Context, id cluster.ClusterID) (cluster.Founded, error)
	// Stop writes the folder's "stopped here" marker once; cluster.ErrTaken when another is there.
	Stop(ctx context.Context, s cluster.Stopped) error
	// Stopped reads the folder's "stopped here" marker; zero while it has none.
	Stopped(ctx context.Context, id cluster.ClusterID) (cluster.Stopped, error)
	// Claimed reads the founding claim under mark; zero while none is there.
	Claimed(ctx context.Context, mark string) (cluster.Identity, error)
}

type Cable interface {
	Delete(ctx context.Context) error
	// DeleteFolders deletes the data of each stopped folder whose keep has run out since its stop: its copies, log, packs, proofs and filings, every copy's manifest first so none counts once its deletion began; its markers, history files and fences stay.
	DeleteFolders(ctx context.Context, stopped map[cluster.ClusterID]cluster.Moment) error
	Reseal(ctx context.Context) error
	OldKeys(ctx context.Context) (first string, old []string, err error)
	Sealing() (first string, with []string, err error)
}

type badDay struct {
	outcome   founding.Outcome
	question  founding.Question
	exiting   []exit
	gone      []cluster.MemberID
	silent    []cluster.MemberID
	declared  []founding.Declaration
	place     cluster.PlaceState
	placeRead bool
}

// exit is a member whose Postgres exits at every start, and Postgres's reason.
type exit struct {
	member cluster.MemberID
	why    string
}

// Desired is where the controller reads the config handed over every round: the Postgres object's spec, rendered.
type Desired interface {
	Config(ctx context.Context) ([]byte, error)
}

// Cluster is one cluster of the config, kept by the controller one change a round; cfg is its config as the controller first ran it, now its config of the round.
type Cluster struct {
	cfg     rendered.Config
	now     atomic.Pointer[rendered.Config]
	members Members
	kube    Kubernetes
	places  Place
	cable   Cable
	log     *slog.Logger
	logged  map[string]string
	seen    seen
	reports reporting
	watch   watch
	probes  *probes
	part    part
	// heard is the primary the last round heard, nil when none.
	heard *cluster.StatusAnswer
	// counted is how the way back's count of the commits it gave up stands, as the last round saw its pod; given is its answer, kept once read, for the folder it counted.
	counted string
	given   map[cluster.ClusterID]cluster.GivenUp
	// owner is the Postgres object: every event of the config's clusters is about it.
	owner kube.ObjectRef
}

type disk struct {
	claim, uid string
	slot       int
}

// seen is what the round's observe read, kept for act.
type seen struct {
	cfg rendered.Config
	// endpointCA is the authority certificate the application verifies the endpoint against: a member's Secret's, in a replica install its read replicas' Secret's.
	endpointCA []byte
	appSecret  kube.Secret
	// password is the admin password in the config's Secret, empty when it cannot be used.
	password string
	// holdings are the round's holders' Certificates and Secrets, by the Certificate's name.
	holdings      map[string]holding
	pods          [housekeeping.Slots]kube.Pod
	replicaPods   [cluster.MaxReplicas]kube.Pod
	claims        [housekeeping.Slots]kube.Claim
	replicaClaims [cluster.MaxReplicas]kube.Claim
	strays        map[string]kube.Claim
	// disks is every member claim; slot is -1 for one kept outside every slot.
	disks    []disk
	cutOff   map[string]bool
	services map[string]kube.Service
	secrets  map[string]kube.Secret
	budget   kube.PodDisruptionBudget
	// evictable is the member count the budget lets Kubernetes evict one of.
	evictable int
	marks     map[string]*marking
	noPods    error
	image     imageCheck
	// probes are the probe pods of the round by name; probe is the config the next probe pod answers for.
	probes map[string]kube.Pod
	probe  config.Config
	// scratchPod and scratchClaim are the scratch proof's, empty when there is none.
	scratchPod   kube.Pod
	scratchClaim kube.Claim
}

// marking is a claim as read and the annotations the round's timers want on it.
type marking struct{ read, want kube.Meta }

func (s *seen) claim(slot int, replica bool) kube.Claim {
	if replica {
		return s.replicaClaims[slot]
	}
	return s.claims[slot]
}

func (s *seen) pod(slot int, replica bool) kube.Pod {
	if replica {
		return s.replicaPods[slot]
	}
	return s.pods[slot]
}

// watch is what the controller keeps between rounds: the last moment a primary of each cluster was known, and the place, read off the round.
type watch struct {
	lastPrimary map[cluster.ClusterID]time.Time

	mu          sync.Mutex
	reading     bool
	deleting    bool
	deleteErr   error
	resealErr   error
	oldKeys     []string
	asked       *asked
	acts        uint64
	want        string
	wantSources bool
	running     cluster.ClusterID
	read        placeRead
	err         error
	// scratchSeen is the last round that saw the scratch proof's pod or claim; a proof is due again only on a place read begun after it.
	scratchSeen time.Time
}

// asked is one round's answers, the Standing of every slot that has a pod, nil for a silent one, and how many rounds had begun to act before they were asked.
type asked struct {
	standing []*cluster.StatusAnswer
	acts     uint64
}

type placeRead struct {
	places      string
	began, at   time.Time
	place       cluster.PlaceState
	sources     []cluster.Source
	withSources bool
}

func newCluster(cfg rendered.Config, members Members, kube Kubernetes, places Place, cable Cable, probes *probes, log *slog.Logger) *Cluster {
	c := &Cluster{cfg: cfg, members: members, kube: kube, places: places, cable: cable, probes: probes, log: log.With("component", "controller", "cluster", cfg.Name)}
	c.now.Store(&cfg)
	return c
}

// config is the cluster's config of the round, read by its place and cable at each use.
func (c *Cluster) config() rendered.Config { return *c.now.Load() }

// timers are those of the config read last, else of the one the controller started with.
func (c *Cluster) timers() rendered.Timers {
	if c.seen.cfg.Name == "" {
		return rendered.TimersOf(c.cfg.Timing)
	}
	return rendered.TimersOf(c.seen.cfg.Timing)
}

// roundDeadline is how many rounds one round may take: one primaryLost.
const roundDeadline = 4

// round makes the one change of the round that the cluster's config asks for.
func (c *Cluster) round(ctx context.Context, desired rendered.Config) error {
	c.now.Store(&desired)
	defer c.readPlace(ctx)
	c.logDelete()
	roundCtx, cancel := context.WithTimeout(ctx, roundDeadline*c.timers().Round)
	defer cancel()
	k, day, err := c.observe(roundCtx, desired)
	c.watch.mu.Lock()
	c.watch.asked = nil
	if err == nil {
		c.watch.asked = &asked{standing: standing(k), acts: c.watch.acts}
	}
	c.watch.mu.Unlock()
	if err != nil {
		return err
	}
	c.heard = housekeeping.Look(k).Primary
	change := housekeeping.Decide(k)
	c.reports.mu.Lock()
	last := c.reports.latest
	c.reports.mu.Unlock()
	for _, event := range report.Say(last, c.report(k, change, day)) {
		c.say(roundCtx, event)
	}
	if wait, ok := change.(housekeeping.Wait); ok {
		c.logOnce("round", wait.Why, func() { c.log.Info("waiting", "why", wait.Why) })
	} else {
		c.watch.mu.Lock()
		c.watch.acts++
		c.watch.mu.Unlock()
		err = c.act(roundCtx, k, change)
	}
	c.keepMarks(roundCtx)
	if err := c.countGivenUp(roundCtx); err != nil {
		c.logOnce("count", err.Error(), func() { c.log.Warn("the commits the way back gave up are not counted yet", "err", err) })
	}
	lossCtx, cancelLoss := context.WithTimeout(ctx, c.timers().PlaceWait)
	defer cancelLoss()
	if err := c.keepLoss(lossCtx, k); err != nil {
		c.logOnce("loss", err.Error(), func() { c.log.Warn("the loss report is not kept yet", "err", err) })
	}
	return err
}

// countGivenUp runs the way back's count pod, of the newer cluster's image, until its answer is kept, and says the answer once it arrives; a pod lost or deleted before is made again. The pod stays with its answer as long as the cluster runs.
func (c *Cluster) countGivenUp(ctx context.Context) error {
	ask := c.part.count
	if ask == nil {
		c.counted = ""
		return nil
	}
	if given, ok := c.given[ask.folder]; ok {
		c.counted = gaveUp(given, ask.folder)
		return nil
	}
	pods, err := c.kube.ListPods(ctx, Selector(c.cfg.Name, ComponentCount))
	if err != nil {
		return fmt.Errorf("list count pods: %w", err)
	}
	name := CountPodName(c.cfg.Name)
	i := slices.IndexFunc(pods, func(pod kube.Pod) bool { return pod.Meta.Name == name })
	switch {
	case i >= 0:
		pod := pods[i]
		given, failed := podAnswer[cluster.GivenUp](pod, ComponentCount)
		ended := pod.Status.Phase == "Failed" || pod.Status.Phase == "Succeeded"
		switch {
		case given != nil:
			c.given = map[cluster.ClusterID]cluster.GivenUp{ask.folder: *given}
			c.counted = gaveUp(*given, ask.folder)
			c.say(ctx, report.Event{Reason: report.ReasonGivenUp, Message: fmt.Sprintf("Counted on %s: %s.", c.cfg.Name, c.counted)})
		case ended && pod.Meta.DeletionTimestamp == "":
			c.counted = fmt.Sprintf("counting the commits given up of %s: the count pod ended without an answer and is made again", ask.folder)
			if err := c.kube.DeletePod(ctx, pod.Meta.Name, pod.Meta.UID, false); err != nil {
				return fmt.Errorf("delete the count pod: %w", err)
			}
		case failed != "":
			c.counted = fmt.Sprintf("counting the commits given up of %s: %s", ask.folder, failed)
		default:
			c.counted = fmt.Sprintf("counting the commits given up of %s", ask.folder)
		}
		return nil
	case ask.image == "":
		c.counted = fmt.Sprintf("the commits given up of %s are not counted: the image of the cluster that wrote them is no longer known", ask.folder)
		return nil
	}
	holds, err := c.places.Holds(ctx, ask.folder)
	if err != nil {
		return fmt.Errorf("read what folder %s holds: %w", ask.folder, err)
	}
	if !folderKept(holds) {
		c.counted = fmt.Sprintf("the commits given up of %s are not counted: its folder is no longer kept", ask.folder)
		return nil
	}
	c.counted = fmt.Sprintf("counting the commits given up of %s", ask.folder)
	if err := c.kube.CreatePod(ctx, countPod(c.seen.cfg.Config, ask)); err != nil && !errors.Is(err, kube.ErrConflict) {
		return fmt.Errorf("create the count pod: %w", err)
	}
	return nil
}

// gaveUp says how many commits of folder the way back gave up, and when the first was made.
func gaveUp(given cluster.GivenUp, folder cluster.ClusterID) string {
	said := fmt.Sprintf("the way back gave up %d commits of %s", given.Commits, folder)
	if given.Commits > 0 {
		said += fmt.Sprintf(", the first at %s", time.UnixMicro(int64(given.From)).UTC().Format(time.RFC3339))
	}
	return said
}

// countPod counts, on the newer cluster's image, the commits of a stopped folder the way back gave up, and ends with them in its termination message; it restarts only on failure, at Kubernetes' back-off, and has no certificate and no account token.
func countPod(cfg config.Config, ask *counting) kube.Pod {
	no := false
	mode := SecretMode
	labels := Selector(cfg.Name, ComponentCount)
	labels[LabelManagedBy] = ManagedBy
	resources := fixed(probeCPU, probeMemory)
	mounts := []kube.VolumeMount{
		{Name: "bin", MountPath: BinDir},
		{Name: "data", MountPath: DataDir},
		{Name: "config", MountPath: ConfigDir, ReadOnly: true},
	}
	volumes := []kube.Volume{
		{Name: "bin", EmptyDir: &struct{}{}},
		{Name: "data", EmptyDir: &struct{}{}},
		{Name: "config", ConfigMap: &kube.ConfigMapVolume{Name: ClusterConfig(cfg.Name)}},
	}
	if cfg.Archive.Credentials != "" {
		mounts = append(mounts, kube.VolumeMount{Name: "credentials", MountPath: CredentialsDir, ReadOnly: true})
		volumes = append(volumes, kube.Volume{Name: "credentials", Secret: &kube.SecretVolume{SecretName: cfg.Archive.Credentials, DefaultMode: &mode}})
	}
	keyMounts, keyVolumes, keyFlags := sealing(cfg)
	mounts, volumes = append(mounts, keyMounts...), append(volumes, keyVolumes...)
	command := append([]string{Binary, CommandCount, flag(FlagConfig), ConfigFile, flag(FlagFolder), cluster.Folder(cfg.Archive.Store, ask.folder), flag(FlagFrom), ask.from.String(), flag(FlagData), DataDir, flag(FlagCredentials), CredentialsDir}, keyFlags...)
	return kube.Pod{
		TypeMeta: kube.TypeMeta{APIVersion: "v1", Kind: "Pod"},
		Meta:     kube.Meta{Name: CountPodName(cfg.Name), Namespace: cfg.Kubernetes.Namespace, Labels: labels},
		Spec: kube.PodSpec{
			ServiceAccountName:           cfg.Kubernetes.ServiceAccountName,
			AutomountServiceAccountToken: &no, EnableServiceLinks: &no,
			RestartPolicy:   "OnFailure",
			SecurityContext: restricted(PostgresUID),
			InitContainers:  []kube.Container{copyBinary(cfg, resources)},
			Containers: []kube.Container{{
				Name: ComponentCount, Image: ask.image,
				Command:         command,
				VolumeMounts:    mounts,
				Resources:       resources,
				SecurityContext: unprivileged(),
			}},
			Volumes: volumes,
		},
	}
}

// logDelete says once what stopped the last deletion from the store, and the last sealing again under a new key.
func (c *Cluster) logDelete() {
	c.watch.mu.Lock()
	err, resealErr := c.watch.deleteErr, c.watch.resealErr
	c.watch.mu.Unlock()
	if err != nil {
		c.logOnce("delete", err.Error(), func() { c.log.Warn("the store is not cleared yet", "err", err) })
	}
	if resealErr != nil {
		c.logOnce("reseal", resealErr.Error(), func() { c.log.Warn("the store is not sealed again under the new key yet", "err", resealErr) })
	}
}

func (c *Cluster) logOnce(topic, text string, log func()) {
	if c.logged == nil {
		c.logged = map[string]string{}
	}
	if text != c.logged[topic] {
		c.logged[topic] = text
		log()
	}
}

func (c *Cluster) observe(ctx context.Context, desired rendered.Config) (housekeeping.Knowledge, badDay, error) {
	var k housekeeping.Knowledge
	var day badDay
	if desired.Replicas() != c.cfg.Replicas() {
		return k, day, errors.New("the config and the one the controller started with differ in whether they make a replica install")
	}
	k.Members, k.Replicas = desired.Instances, desired.Replica.Instances
	k.Follows = desired.Change.Follows != ""
	for _, lost := range desired.Recover.Lost {
		k.Declared = append(k.Declared, cluster.MemberID(lost))
		day.declared = append(day.declared, founding.Declaration{Member: cluster.MemberID(lost), By: desired.Recover.By})
	}
	c.seen = seen{cfg: desired, cutOff: map[string]bool{}, strays: map[string]kube.Claim{}}
	member, replica := Selector(c.cfg.Name, ComponentMember), Selector(c.cfg.Name, ComponentReplica)
	pods, err := c.kube.ListPods(ctx, member)
	if err != nil {
		return k, day, fmt.Errorf("list pods: %w", err)
	}
	claims, err := c.kube.ListClaims(ctx, member)
	if err != nil {
		return k, day, fmt.Errorf("list claims: %w", err)
	}
	replicaPods, err := c.kube.ListPods(ctx, replica)
	if err != nil {
		return k, day, fmt.Errorf("list replica pods: %w", err)
	}
	replicaClaims, err := c.kube.ListClaims(ctx, replica)
	if err != nil {
		return k, day, fmt.Errorf("list replica claims: %w", err)
	}
	if err := c.observeScratch(ctx, &k); err != nil {
		return k, day, err
	}
	ours := kube.Labels{LabelManagedBy: ManagedBy}
	services, err := c.kube.ListServices(ctx, ours)
	if err != nil {
		return k, day, fmt.Errorf("list services: %w", err)
	}
	c.seen.services = map[string]kube.Service{}
	for _, s := range services {
		c.seen.services[s.Meta.Name] = s
	}
	secrets, err := c.kube.ListSecrets(ctx, ours)
	if err != nil {
		return k, day, fmt.Errorf("list secrets: %w", err)
	}
	c.seen.secrets = map[string]kube.Secret{}
	for _, s := range secrets {
		c.seen.secrets[s.Meta.Name] = s
	}
	made := map[string]*bool{
		MembersService(c.cfg.Name):  &k.Shared.MembersService,
		ReplicasService(c.cfg.Name): &k.Shared.ReplicasService,
		WritersService(c.cfg.Name):  &k.Shared.WritersService,
		ReadersService(c.cfg.Name):  &k.Shared.ReadersService,
	}
	for _, want := range sharedServices(c.cfg.Config) {
		have, found, err := c.service(ctx, &k, want.Meta.Name)
		if err != nil {
			return k, day, err
		}
		*made[want.Meta.Name] = found && sameService(have.Spec, want.Spec)
	}
	if k.Endpoint, err = c.observeEndpoint(ctx, &k); err != nil {
		return k, day, err
	}

	for _, pod := range pods {
		if slot, ok := slotOf(pod.Meta, housekeeping.Slots); ok {
			c.seen.pods[slot] = pod
		}
	}
	mounted := map[string]bool{}
	for _, pod := range replicaPods {
		mounted[dataClaim(pod)] = true
		if slot, ok := slotOf(pod.Meta, cluster.MaxReplicas); ok {
			c.seen.replicaPods[slot] = pod
		}
	}
	byAge := func(a, b kube.Claim) int {
		return cmp.Or(cmp.Compare(a.Meta.CreationTimestamp, b.Meta.CreationTimestamp), cmp.Compare(a.Meta.Name, b.Meta.Name))
	}
	slices.SortFunc(claims, byAge)
	slices.SortFunc(replicaClaims, byAge)
	keptClaims := map[string]bool{}
	for _, claim := range claims {
		if claim.Meta.DeletionTimestamp != "" {
			if slot, ok := slotOf(claim.Meta, housekeeping.Slots); ok {
				k.Slots[slot].Going = true
			}
			continue
		}
		slot, ok := slotOf(claim.Meta, housekeeping.Slots)
		if isKept(claim) {
			keptClaims[claim.Meta.Name], ok = true, false
			_, c.seen.cutOff[claim.Meta.Name] = claim.Meta.Annotations[AnnotationCutOff]
		}
		if !ok {
			slot = -1
		}
		c.seen.disks = append(c.seen.disks, disk{claim: claim.Meta.Name, uid: claim.Meta.UID, slot: slot})
	}
	seat(claims, c.seen.pods[:], c.seen.claims[:])
	for _, stray := range seat(replicaClaims, c.seen.replicaPods[:], c.seen.replicaClaims[:]) {
		if !mounted[stray.Meta.Name] {
			c.seen.strays[stray.Meta.Name] = stray
			k.StrayReplicas = append(k.StrayReplicas, stray.Meta.Name)
		}
	}
	for i, claim := range c.seen.claims {
		seatClaim(&k.Slots[i], claim)
	}
	for i, claim := range c.seen.replicaClaims {
		seatClaim(&k.ReplicaSlots[i], claim)
	}
	for i, pod := range c.seen.pods {
		if pod.Meta.UID != "" {
			k.Slots[i].Pod = observedPod(pod, desired.Kubernetes.SpreadOver, keptClaims)
		}
	}
	for i, pod := range c.seen.replicaPods {
		if pod.Meta.UID != "" {
			k.ReplicaSlots[i].Pod = observedPod(pod, desired.Kubernetes.SpreadOver, nil)
		}
	}
	if err := c.shapeSlots(ctx, &k); err != nil {
		return k, day, err
	}
	if err := c.observeSecrets(ctx, &k); err != nil {
		return k, day, err
	}
	c.ask(ctx, &k)
	if !c.cfg.Replicas() {
		if k.Shared.Budget, err = c.observeBudget(ctx, &k); err != nil {
			return k, day, err
		}
	}
	c.settingsSlots(&k)
	c.judgeDay(&k, &day, time.Now())
	c.observeFollowers(&k)
	return k, day, nil
}

// observeScratch finds the scratch proof's pod and claim by their name.
func (c *Cluster) observeScratch(ctx context.Context, k *housekeeping.Knowledge) error {
	scratch, name := Selector(c.cfg.Name, ComponentScratch), ScratchPodName(c.cfg.Name)
	pods, err := c.kube.ListPods(ctx, scratch)
	if err != nil {
		return fmt.Errorf("list scratch pods: %w", err)
	}
	claims, err := c.kube.ListClaims(ctx, scratch)
	if err != nil {
		return fmt.Errorf("list scratch claims: %w", err)
	}
	for _, pod := range pods {
		if pod.Meta.Name == name {
			c.seen.scratchPod = pod
		}
	}
	for _, claim := range claims {
		if claim.Meta.Name == name {
			c.seen.scratchClaim = claim
		}
	}
	pod, claim := c.seen.scratchPod, c.seen.scratchClaim
	k.Scratch.Exists = pod.Meta.UID != "" || claim.Meta.UID != ""
	finished := pod.Meta.UID != "" && pod.Meta.DeletionTimestamp == "" && (pod.Status.Phase == "Succeeded" || pod.Status.Phase == "Failed")
	alone := claim.Meta.UID != "" && claim.Meta.DeletionTimestamp == "" && (pod.Meta.UID == "" || pod.Meta.DeletionTimestamp != "")
	k.Scratch.Done = finished || alone
	return nil
}

// seat puts in each slot the claim its pod mounts, else the oldest, the claims sorted oldest first; it returns the claims left outside every slot.
func seat(claims []kube.Claim, pods []kube.Pod, seated []kube.Claim) []kube.Claim {
	open := func(claim kube.Claim) (int, bool) {
		slot, ok := slotOf(claim.Meta, len(seated))
		return slot, ok && claim.Meta.DeletionTimestamp == "" && !isKept(claim) && seated[slot].Meta.Name == ""
	}
	for _, mountedOnly := range []bool{true, false} {
		for _, claim := range claims {
			if slot, ok := open(claim); ok && (!mountedOnly || dataClaim(pods[slot]) == claim.Meta.Name) {
				seated[slot] = claim
			}
		}
	}
	var left []kube.Claim
	for _, claim := range claims {
		slot, ok := slotOf(claim.Meta, len(seated))
		if claim.Meta.DeletionTimestamp == "" && !isKept(claim) && (!ok || seated[slot].Meta.Name != claim.Meta.Name) {
			left = append(left, claim)
		}
	}
	return left
}

func seatClaim(s *housekeeping.Slot, claim kube.Claim) {
	if claim.Meta.Name == "" {
		return
	}
	s.Disk, s.Member = claim.Meta.Name, cluster.MemberID(claim.Meta.Annotations[AnnotationMember])
	s.Lost = claim.Status.Phase == "Lost"
	s.Leaving = claim.Meta.Labels[LabelLeaving] == Leaving
	if made, err := time.Parse(time.RFC3339, claim.Meta.CreationTimestamp); err == nil {
		s.DiskMade = cluster.Moment(made.UnixMicro())
	}
}

func observedPod(pod kube.Pod, spreadOver string, keptClaims map[string]bool) housekeeping.Pod {
	observed := housekeeping.Pod{
		Exists:   true,
		UID:      pod.Meta.UID,
		Ready:    slices.ContainsFunc(pod.Status.Conditions, func(c kube.PodCondition) bool { return c.Type == "Ready" && c.Status == "True" }),
		Deleting: pod.Meta.DeletionTimestamp != "",
		Ended:    pod.Status.Phase == "Failed" || pod.Status.Phase == "Succeeded",
		Leaving:  pod.Meta.Labels[LabelLeaving] == Leaving,
		Domain:   domainOf(pod, spreadOver),
		Unplaced: unplaced(pod),
		Kept:     keptClaims[dataClaim(pod)],
		Shape:    pod.Meta.Annotations[AnnotationShape],
	}
	observed.Started, observed.Waiting = postgresState(pod)
	return observed
}

// service is the Service of the name Matriarch manages; one Kubernetes has without Matriarch's label joins k.Foreign.
func (c *Cluster) service(ctx context.Context, k *housekeeping.Knowledge, name string) (kube.Service, bool, error) {
	if s, ok := c.seen.services[name]; ok {
		return s, true, nil
	}
	s, err := c.kube.GetService(ctx, name)
	return kube.Service{}, false, notOurs(k, "Service", name, s.Meta, err)
}

// secret is the Secret of the name Matriarch manages; one Kubernetes has without Matriarch's label joins k.Foreign.
func (c *Cluster) secret(ctx context.Context, k *housekeeping.Knowledge, name string) (kube.Secret, bool, error) {
	if s, ok := c.seen.secrets[name]; ok {
		return s, true, nil
	}
	s, err := c.kube.GetSecret(ctx, name)
	if err == nil && s.Meta.Labels[LabelManagedBy] == ManagedBy {
		// A Secret of Matriarch's copied in from another config's namespace, as a region's application Secret is, is kept as this config's own.
		return s, true, nil
	}
	return kube.Secret{}, false, notOurs(k, "Secret", name, s.Meta, err)
}

// notOurs notes an object read by its name that does not carry Matriarch's label; one that does was made since the list and is seen next round.
func notOurs(k *housekeeping.Knowledge, kind, name string, meta kube.Meta, err error) error {
	switch {
	case errors.Is(err, kube.ErrNotFound):
		return nil
	case err != nil:
		return fmt.Errorf("get %s %s: %w", kind, name, err)
	case meta.Labels[LabelManagedBy] != ManagedBy:
		k.Foreign = append(k.Foreign, kind+" "+name)
	}
	return nil
}

// sameService is whether the Service routes as wanted: its selector, its ports and its traffic distribution.
func sameService(have, want kube.ServiceSpec) bool {
	port := func(p kube.Port) kube.Port {
		return kube.Port{Name: p.Name, Port: p.Port, TargetPort: cmp.Or(p.TargetPort, p.Port)}
	}
	return maps.Equal(have.Selector, want.Selector) && have.TrafficDistribution == want.TrafficDistribution &&
		have.PublishNotReadyAddresses == want.PublishNotReadyAddresses &&
		slices.EqualFunc(have.Ports, want.Ports, func(a, b kube.Port) bool { return port(a) == port(b) })
}

func (c *Cluster) observeBudget(ctx context.Context, k *housekeeping.Knowledge) (bool, error) {
	c.seen.evictable = evictable(*k)
	want := budget(c.cfg.Config, c.seen.evictable)
	have, err := c.kube.GetBudget(ctx, want.Meta.Name)
	if err != nil || have.Meta.Labels[LabelManagedBy] != ManagedBy {
		return false, notOurs(k, "PodDisruptionBudget", want.Meta.Name, have.Meta, err)
	}
	c.seen.budget = have
	return sameBudget(have.Spec, want.Spec), nil
}

// evictable is the larger of the member pods there are and the members there should be: the membership's, or the config's while no member answers.
func evictable(k housekeeping.Knowledge) int {
	pods := 0
	for _, s := range k.Slots {
		if s.Pod.Exists {
			pods++
		}
	}
	members := k.Members
	if v := housekeeping.Look(k); v.Known() {
		members = v.Membership.Size()
	}
	return max(pods, members)
}

func sameBudget(have, want kube.BudgetSpec) bool {
	return len(have.MaxUnavailable) == 0 && bytes.Equal(have.MinAvailable, want.MinAvailable) && maps.Equal(have.Selector.MatchLabels, want.Selector.MatchLabels) && len(have.Selector.MatchExpressions) == 0
}

// observeFollowers reads what the primary says of the followings, each gone once its cluster's members Service is.
func (c *Cluster) observeFollowers(k *housekeeping.Knowledge) {
	primary := housekeeping.Look(*k).Primary
	if primary == nil {
		return
	}
	k.Serves = primary.Serves
	k.Follows = k.Follows || primary.Follows != (cluster.Follows{})
	exists := func(name string) bool {
		_, ok := c.seen.services[MembersService(name)]
		return ok
	}
	if name := primary.Follows.Name; name != "" {
		k.FollowsGone = !exists(name)
	}
	for _, f := range primary.Followers {
		k.Followers = append(k.Followers, housekeeping.Follower{Slot: f.Slot, Name: f.Name, Gone: !exists(f.Name)})
	}
}

func postgresState(pod kube.Pod) (started bool, waiting string) {
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name != "postgres" {
			continue
		}
		started = status.RestartCount > 0 || status.State.Running != nil || status.State.Terminated != nil || status.LastState != (kube.ContainerState{})
		if w := status.State.Waiting; w != nil {
			waiting = strings.TrimSuffix(w.Reason+": "+w.Message, ": ")
		}
	}
	return started, waiting
}

// shapeSlots gives each slot with a disk the shape the round's config asks for; a config that is invalid, or whose image is not checked clean, asks for none, so no pod is made and none is old.
func (c *Cluster) shapeSlots(ctx context.Context, k *housekeeping.Knowledge) error {
	cfg := c.seen.cfg
	c.seen.noPods = cfg.ValidateKubernetes()
	if c.seen.noPods == nil {
		if err := c.observeProbe(ctx, k, cfg.Config); err != nil {
			return err
		}
		c.seen.noPods = c.seen.image.refuses()
	}
	if err := c.seen.noPods; err != nil {
		c.logOnce("shape", err.Error(), func() { c.log.Warn("no pod is made or rolled by this config", "err", err) })
	} else {
		delete(c.logged, "shape")
	}
	for i, s := range k.Slots {
		switch {
		case s.Disk == "":
		case c.seen.noPods != nil:
			k.Slots[i].Shape = s.Pod.Shape
		default:
			k.Slots[i].Shape = memberPod(cfg.Config, i, s.Disk, false, "").Meta.Annotations[AnnotationShape]
		}
	}
	for i, s := range k.ReplicaSlots {
		switch {
		case s.Disk == "":
		case c.seen.noPods != nil:
			k.ReplicaSlots[i].Shape = s.Pod.Shape
		default:
			k.ReplicaSlots[i].Shape = replicaPod(cfg.Config, i, s.Disk).Meta.Annotations[AnnotationShape]
		}
	}
	return nil
}

// settingsSlots gives each slot the hash of the config's settings its agent must report applied, and names by it each slot whose Postgres says the config's settings wait for a restart, so the roll restarts it; a slot whose agent still reports other settings waits, neither rolled nor in the config's settings. A config that makes no pods rolls none.
func (c *Cluster) settingsSlots(k *housekeeping.Knowledge) {
	if c.seen.noPods != nil {
		return
	}
	hash := settings.Hash(c.seen.cfg.Postgres.Settings)
	for _, slots := range [][]housekeeping.Slot{k.Slots[:], k.ReplicaSlots[:]} {
		for i := range slots {
			slots[i].Settings = hash
			if a := slots[i].Standing; a != nil && len(a.Restart) > 0 && a.Settings == hash {
				slots[i].Restart = hash
			}
		}
	}
	if a := k.Slots[0].Standing; k.Members == 1 && a != nil && a.SettingsRefused == "" && slices.ContainsFunc(resolved(c.seen.cfg.Config, c.major(), a.Matched), func(s status.Setting) bool { return s.Note != "" }) {
		k.Slots[0].Restart = hash
	}
}

// isKept is whether the claim was cut off or set aside: it is outside every slot, whatever its labels say.
func isKept(claim kube.Claim) bool {
	_, cutOff := claim.Meta.Annotations[AnnotationCutOff]
	_, setAside := claim.Meta.Annotations[AnnotationSetAside]
	return cutOff || setAside
}

// judgeDay reads the round's answers over time, timed by the annotations on the claims: who is silent, whether the cluster is whole, how a declared recovery stands, and the bad day's question.
func (c *Cluster) judgeDay(k *housekeeping.Knowledge, day *badDay, now time.Time) {
	if c.cfg.Replicas() {
		unheard := k.UnheardReplicas()
		for i := range k.ReplicaSlots {
			if c.past(c.seen.replicaClaims[i], AnnotationSilentSince, slices.Contains(unheard, i), now) {
				k.SilentReplicas = append(k.SilentReplicas, i)
			}
		}
		k.Whole = k.ServingReplicas() >= k.Replicas
		return
	}
	w := &c.watch
	w.mu.Lock()
	read, readErr, running := w.read, w.err, w.running
	w.mu.Unlock()
	switch heard := housekeeping.Look(housekeeping.Knowledge{Slots: k.Slots}).Cluster; {
	case len(k.Declared) > 0:
		running = ""
	case heard != "":
		running = heard
	}
	places := placesOf(c.seen.cfg, running)
	if readErr != nil {
		c.logOnce("place", readErr.Error(), func() { c.log.Warn("the place is not read", "err", readErr) })
	}
	placeKnown := read.places == places && !read.at.IsZero()
	if placeKnown {
		id := read.place.Identity
		day.place, day.placeRead = read.place, true
		day.place.Reachable = read.place.Reachable && now.Sub(read.at) <= report.Recent
		k.Recovery.Claimed = !id.Empty()
		k.Recovery.Founded = founding.Done(read.place)
		k.Recovery.Cluster = id.Cluster
		k.Recovery.From = id.FromCluster
		var restoresFrom []cluster.Source
		if len(k.Declared) > 0 {
			restoresFrom = read.sources
		}
		k.Clusters = id.Clusters(restoresFrom)
		k.Founded = id.Membership
	}
	v := housekeeping.Look(*k)
	unheard, unadmitted := v.Unheard(), v.UnheardUnadmitted()
	unanswered := map[cluster.MemberID]bool{}
	for i, s := range k.Slots {
		claim := c.seen.claims[i]
		member := s.Disk != "" && s.Standing == nil && slices.Contains(unheard, s.Member)
		joining := slices.Contains(unadmitted, i)
		if c.past(claim, AnnotationSilentSince, member || joining, now) {
			if joining {
				k.SilentUnadmitted = append(k.SilentUnadmitted, i)
			} else if !slices.Contains(k.Silent, s.Member) {
				k.Silent = append(k.Silent, s.Member)
			}
		}
		if c.past(claim, AnnotationUnansweredSince, s.Disk != "" && s.Member != "" && s.Standing == nil, now) {
			unanswered[s.Member] = true
		}
	}
	if p := v.Primary; p != nil {
		if w.lastPrimary == nil {
			w.lastPrimary = map[cluster.ClusterID]time.Time{}
		}
		w.lastPrimary[p.Status.Cluster] = now
		if slot := slices.IndexFunc(k.Slots[:], func(s housekeeping.Slot) bool { return s.Standing == p }); slot >= 0 {
			claim := c.seen.claims[slot]
			if at, of := primaryAt(claim); of != p.Status.Cluster || now.Sub(at) >= report.Recent {
				c.mark(claim, AnnotationPrimaryAt, now.UTC().Format(time.RFC3339)+" "+string(p.Status.Cluster))
			}
		}
	}
	day.silent = k.Silent

	identity := v.Cluster
	if placeKnown {
		identity = read.place.Identity.Cluster
	}
	k.Whole = whole(*k, v, identity)
	if k.Members == 1 {
		c.judgeScratch(k, read, placeKnown, places, running, now)
		return
	}
	if k.Whole && len(k.Silent) == 0 {
		k.Rebuild = rebuildDue(*k, v, rendered.TimersOf(c.seen.cfg.Timing).RebuildEvery, now)
	}

	serving, answering := v.Serving(), v.Answered()
	members := v.Membership
	allLost := !v.Known() && answering && placeKnown && k.Recovery.Founded && everyDiskLost(*k)
	if allLost {
		members = lastKnown(*k, read.place.Identity.Membership)
	}
	for _, id := range members.Members() {
		if v.Gone(id) {
			day.gone = append(day.gone, id)
		}
	}
	missing := answering && members.Size() > 0 && len(slices.DeleteFunc(members.Members(), func(id cluster.MemberID) bool { return !slices.Contains(serving, id) })) < members.Majority()
	w.mu.Lock()
	w.want, w.wantSources, w.running = places, len(k.Declared) > 0 || missing, running
	w.mu.Unlock()
	if !missing || !placeKnown || !read.withSources {
		return
	}
	sources := append(slices.Clone(read.sources), v.Sources()...)
	recovered := cmp.Or(identity, v.Cluster)
	if len(k.Declared) > 0 && k.Recovery.Claimed {
		recovered = k.Recovery.From
	}
	var folder string
	if recovered != "" {
		folder = cluster.Folder(c.seen.cfg.Archive.Store, recovered)
	}
	day.outcome = founding.Recover(founding.BadDay{
		Membership: members, Declared: day.declared, Serving: serving, Sources: sources, Folder: folder, RestoreFrom: c.seen.cfg.Archive.RestoreFrom,
	})
	if k.Recovery.Goes = day.outcome.Verdict == founding.Proceed; k.Recovery.Goes {
		k.Recovery.Source = day.outcome.Source.Member
	}
	if day.outcome.Verdict != founding.Ask {
		return
	}
	q := founding.Question{Source: day.outcome.Question.Source, LastKnown: allLost, Folder: folder}
	var exiting []exit
	for _, id := range members.Members() {
		switch at := slices.IndexFunc(k.Slots[:], func(s housekeeping.Slot) bool { return s.Standing != nil && s.Standing.Status.Member == id }); {
		case slices.Contains(serving, id):
		case v.Gone(id):
			q.Gone = append(q.Gone, id)
		case v.Unreadable(id):
			q.Unreadable = append(q.Unreadable, id)
		case at >= 0 && k.Slots[at].Standing.Status.Exited != "":
			exiting = append(exiting, exit{member: id, why: k.Slots[at].Standing.Status.Exited})
		case unanswered[id]:
			q.Silent = append(q.Silent, id)
			if slices.ContainsFunc(k.Slots[:], func(s housekeeping.Slot) bool { return s.Member == id && s.Pod.Exists && !s.Pod.Ended }) {
				q.Unconfirmed = append(q.Unconfirmed, id)
			}
		default:
			return
		}
	}
	day.question, day.exiting = q, exiting
}

// past is whether the claim's timer has run for the replacement time.
func (c *Cluster) past(claim kube.Claim, key string, running bool, now time.Time) bool {
	since := c.timed(claim, key, running, now)
	return running && now.Sub(since) >= rendered.TimersOf(c.seen.cfg.Timing).ReplaceAfter
}

// timed is when the claim says the timer started, now when it does not; the claim's annotation is kept to match, and taken off once the timer stops.
func (c *Cluster) timed(claim kube.Claim, key string, running bool, now time.Time) time.Time {
	if !running {
		c.mark(claim, key, "")
		return now
	}
	at, err := time.Parse(time.RFC3339, claim.Meta.Annotations[key])
	if err != nil || at.After(now) {
		at = now
	}
	c.mark(claim, key, at.UTC().Format(time.RFC3339))
	return at
}

// primaryAt is the moment the claim says its member was last known primary, and of which cluster.
func primaryAt(claim kube.Claim) (time.Time, cluster.ClusterID) {
	at, of, _ := strings.Cut(claim.Meta.Annotations[AnnotationPrimaryAt], " ")
	parsed, err := time.Parse(time.RFC3339, at)
	if err != nil {
		return time.Time{}, ""
	}
	return parsed, cluster.ClusterID(of)
}

// mark sets the claim's annotation to value, or takes it off for an empty value, when the round is done.
func (c *Cluster) mark(claim kube.Claim, key, value string) {
	if claim.Meta.Name == "" || claim.Meta.Annotations[key] == value {
		return
	}
	if c.seen.marks == nil {
		c.seen.marks = map[string]*marking{}
	}
	m := c.seen.marks[claim.Meta.Name]
	if m == nil {
		m = &marking{read: claim.Meta, want: annotated(claim.Meta, key, value)}
		c.seen.marks[claim.Meta.Name] = m
	}
	m.want.Annotations[key] = value
	if value == "" {
		delete(m.want.Annotations, key)
	}
}

// keepMarks writes the round's timers on the claims; a claim the change touched is written next round.
func (c *Cluster) keepMarks(ctx context.Context) {
	for _, m := range c.seen.marks {
		if err := c.kube.UpdateClaim(ctx, m.read, m.want); err != nil && !errors.Is(err, kube.ErrConflict) && !errors.Is(err, kube.ErrNotFound) {
			c.logOnce("marks", err.Error(), func() { c.log.Warn("the timers are not written on the claims", "err", err) })
		}
	}
}

// whole is the primary's view that the newest membership is the cluster's, of Members members, each claimed by an answering slot and, the primary aside, streaming from it.
func whole(k housekeeping.Knowledge, v housekeeping.View, identity cluster.ClusterID) bool {
	p := v.Primary
	if p == nil || v.Cluster != identity || v.Membership.Size() != k.Members || !v.Membership.Contains(p.Status.Member) {
		return false
	}
	for _, id := range v.Membership.Members() {
		if !v.Claimed(id) || id != p.Status.Member && !slices.Contains(p.Streaming, id) {
			return false
		}
	}
	return true
}

// judgeScratch gives one instance no bad day; its scratch proof is due while it serves, every rebuildEvery since its folder's last proof, or since its disk was made.
func (c *Cluster) judgeScratch(k *housekeeping.Knowledge, read placeRead, placeKnown bool, places string, running cluster.ClusterID, now time.Time) {
	w := &c.watch
	w.mu.Lock()
	w.want, w.wantSources, w.running = places, false, running
	if k.Scratch.Exists {
		w.scratchSeen = now
	}
	seen := w.scratchSeen
	w.mu.Unlock()
	since := provenAt(read.place.Holds.Proven)
	if made := provenAt(k.Slots[0].DiskMade); made.After(since) {
		since = made
	}
	k.Scratch.Due = k.Whole && placeKnown && running != "" && read.began.After(seen) && !read.place.Holds.Newest.Empty() && now.Sub(since) >= rendered.TimersOf(c.seen.cfg.Timing).RebuildEvery
}

// rebuildDue is the standby on the oldest disk when every member's disk was made at least every ago, else none.
func rebuildDue(k housekeeping.Knowledge, v housekeeping.View, every time.Duration, now time.Time) cluster.MemberID {
	due := cluster.Moment(now.Add(-every).UnixMicro())
	var oldest cluster.MemberID
	var made cluster.Moment
	for _, s := range k.Slots {
		a := s.Standing
		if a == nil || !v.Membership.Contains(a.Status.Member) {
			continue
		}
		if s.DiskMade == 0 || s.DiskMade > due {
			return ""
		}
		if a.Status.Member != v.Primary.Status.Member && (oldest == "" || s.DiskMade < made) {
			oldest, made = a.Status.Member, s.DiskMade
		}
	}
	return oldest
}

func everyDiskLost(k housekeeping.Knowledge) bool {
	return !slices.ContainsFunc(k.Slots[:], func(s housekeeping.Slot) bool {
		a := s.Standing
		return a != nil && (a.Status.Cluster != "" || a.Status.Marked || a.Status.Unreadable)
	})
}

// lastKnown is the members last known when every disk is lost: the place's founding membership and the notes of the slots that do not answer as their note.
func lastKnown(k housekeeping.Knowledge, founded cluster.Membership) cluster.Membership {
	ids := founded.Members()
	for _, s := range k.Slots {
		if s.Member != "" && (s.Standing == nil || s.Standing.Status.Member != s.Member) && !slices.Contains(ids, s.Member) {
			ids = append(ids, s.Member)
		}
	}
	members, err := cluster.NewMembership(ids...)
	if err != nil {
		return founded
	}
	return members
}

// placesOf names what the place reads: the store, the cluster the members run, the founding mark and the folders to restore from.
func placesOf(cfg rendered.Config, running cluster.ClusterID) string {
	return strings.Join(append([]string{cfg.Archive.Store, string(running), rendered.FoundingMark(cfg)}, cfg.Archive.RestoreFrom...), " ")
}

// Running is the cluster the members run as a round last heard them, the newest answer's, empty while a recovery is declared: the cluster whose folder the place reads unless the founding claim names it or a founding from it.
func (c *Cluster) Running() cluster.ClusterID {
	c.watch.mu.Lock()
	defer c.watch.mu.Unlock()
	return c.watch.running
}

// readPlace reads the place off the round, every round with the sources while a bad day may need them, else about twice within report.Recent; only the cluster that serves the endpoint clears the store.
func (c *Cluster) readPlace(ctx context.Context) {
	w := &c.watch
	w.mu.Lock()
	recent := w.err == nil && w.read.places == w.want && time.Since(w.read.at) < report.Recent/2
	if w.reading || w.want == "" || recent && !w.wantSources {
		w.mu.Unlock()
		return
	}
	w.reading = true
	places, withSources, began := w.want, w.wantSources, time.Now()
	w.mu.Unlock()
	wait := c.timers().PlaceWait
	parent, serving, keeps := ctx, c.part.serving, c.part.keeps
	go func() {
		ctx, cancel := context.WithTimeout(ctx, wait)
		defer cancel()
		state, err := c.places.State(ctx)
		var sources []cluster.Source
		if err == nil && withSources {
			sources, err = c.places.Sources(ctx, 0)
		}
		w.mu.Lock()
		defer w.mu.Unlock()
		w.reading, w.err = false, err
		if err == nil {
			w.read = placeRead{places: places, began: began, at: time.Now(), place: state, sources: sources, withSources: withSources}
		}
		if err == nil && serving && founding.Done(state) && !w.deleting {
			w.deleting = true
			go c.deleteFromStore(parent, state.Identity.Cluster, keeps)
		}
	}()
}

// deleteFromStore is the one deletion in flight, off the round: what the cluster's own folder no longer needs, then every stopped folder whose keep has run out but its own and the one a cluster built from it is founded from. After it, while the key file holds more than one key and every standing agent answered that it seals with the first, the markers, history files, fences and first segments are sealed again under it and the keys no object needs any more are read. A failure, a round that acted since the answers, or another live folder in the store, whose cluster's writes this controller never hears of, leaves no key free.
func (c *Cluster) deleteFromStore(ctx context.Context, own, keeps cluster.ClusterID) {
	err := c.cable.Delete(ctx)
	live, stopped, foldersErr := c.places.Folders(ctx)
	if err == nil {
		err = foldersErr
	}
	if err == nil {
		delete(stopped, own)
		delete(stopped, keeps)
		err = c.cable.DeleteFolders(ctx, stopped)
	}
	alone := foldersErr == nil && !slices.ContainsFunc(live, func(id cluster.ClusterID) bool { return id != own })
	c.watch.mu.Lock()
	answers := c.watch.asked
	c.watch.mu.Unlock()
	old, resealErr := c.reseal(ctx, answers)
	c.watch.mu.Lock()
	defer c.watch.mu.Unlock()
	if resealErr != nil || answers == nil || answers.acts != c.watch.acts || !alone {
		old = nil
	}
	c.watch.deleting, c.watch.deleteErr, c.watch.resealErr, c.watch.oldKeys = false, err, resealErr, old
}

func (c *Cluster) reseal(ctx context.Context, answers *asked) ([]string, error) {
	if answers == nil {
		return nil, nil
	}
	first, _, err := c.cable.Sealing()
	if err != nil {
		return nil, err
	}
	if !allSealWith(first, answers.standing) {
		return nil, nil
	}
	if err := c.places.Reseal(ctx); err != nil {
		return nil, err
	}
	if err := c.cable.Reseal(ctx); err != nil {
		return nil, err
	}
	first, unused, err := c.cable.OldKeys(ctx)
	if err != nil {
		return nil, err
	}
	return freeKeys(first, unused, answers.standing), nil
}

// freeKeys are the unused keys of a listing taken after the answers that no agent may still seal with: every agent answered with the listing's first key, and none holds the key in a write in flight.
func freeKeys(first string, unused []string, standing []*cluster.StatusAnswer) []string {
	if !allSealWith(first, standing) {
		return nil
	}
	return slices.DeleteFunc(slices.Clone(unused), func(id string) bool {
		return slices.ContainsFunc(standing, func(a *cluster.StatusAnswer) bool { return slices.Contains(a.SealingWith, id) })
	})
}

// allSealWith is whether every standing agent answered, with first as its first key: each opens it.
func allSealWith(first string, standing []*cluster.StatusAnswer) bool {
	return !slices.ContainsFunc(standing, func(a *cluster.StatusAnswer) bool { return a == nil || a.FirstKey != first })
}

// standing is the answer of every slot that has a pod, nil for a silent one.
func standing(k housekeeping.Knowledge) []*cluster.StatusAnswer {
	var answers []*cluster.StatusAnswer
	for _, s := range append(k.Slots[:], k.ReplicaSlots[:]...) {
		if s.Pod.Exists {
			answers = append(answers, s.Standing)
		}
	}
	return answers
}

func unplaced(pod kube.Pod) string {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == "PodScheduled" && condition.Status == "False" && condition.Reason == "Unschedulable" {
			return condition.Message
		}
	}
	return ""
}

func dataClaim(pod kube.Pod) string {
	for _, volume := range pod.Spec.Volumes {
		if volume.Name == "data" && volume.PersistentVolumeClaim != nil {
			return volume.PersistentVolumeClaim.ClaimName
		}
	}
	return ""
}

// getSecret reads a Secret that is not Matriarch's, the application's own password.
func (c *Cluster) getSecret(ctx context.Context, name string) (secret kube.Secret, found bool, err error) {
	secret, err = c.kube.GetSecret(ctx, name)
	if errors.Is(err, kube.ErrNotFound) {
		return secret, false, nil
	}
	if err != nil {
		return secret, false, fmt.Errorf("get secret %s: %w", name, err)
	}
	return secret, true, nil
}

// foundingMark is the config's founding mark while it asks for a founding, else empty; the application's Secret carries it in AnnotationFounding. A cluster the controller builds from the one that serves keeps the endpoint's Secrets: it has none.
func (c *Cluster) foundingMark() string {
	cfg := c.seen.cfg
	if cfg.Change.Built || !cfg.New && len(cfg.Recover.Lost) == 0 {
		return ""
	}
	return rendered.FoundingMark(cfg)
}

// claimRuns is whether the founding claim under the config's founding mark names the running cluster, as the place was last read; the founding it marks is then the one that runs.
func (c *Cluster) claimRuns() bool {
	w := &c.watch
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.running != "" && w.read.places == placesOf(c.seen.cfg, w.running) && w.read.place.Claimed == w.running
}

// judge says how a shared Secret stands against the founding the config asks for; an empty mark judges none Stale.
func judge(found bool, secret kube.Secret, mark string) housekeeping.Secret {
	switch {
	case !found:
		return housekeeping.Missing
	case mark != "" && secret.Meta.Annotations[AnnotationFounding] != mark:
		return housekeeping.Stale
	}
	return housekeeping.Made
}

// observeEndpoint is Elsewhere as soon as one of the endpoint's names is not an alias of this cluster's own, else Here when none is missing; a replica install's write name that points at another name than the config's home write name counts as missing.
func (c *Cluster) observeEndpoint(ctx context.Context, k *housekeeping.Knowledge) (housekeeping.Endpoint, error) {
	missing := false
	for _, a := range aliases(c.seen.cfg.Config) {
		service, found, err := c.service(ctx, k, a.service)
		if err != nil {
			return housekeeping.EndpointNowhere, err
		}
		if !found {
			missing = true
			continue
		}
		if service.Spec.Type != "ExternalName" || service.Spec.ExternalName != a.target {
			if c.cfg.Replicas() && a.service == endpoint.WriteService(c.cfg.EndpointName()) && service.Spec.Type == "ExternalName" {
				missing = true
				continue
			}
			return housekeeping.EndpointElsewhere, nil
		}
	}
	if missing {
		return housekeeping.EndpointNowhere, nil
	}
	return housekeeping.EndpointHere, nil
}

// ask puts each slot's own agent's answer, asked at the slot's name, into its Standing.
func (c *Cluster) ask(ctx context.Context, k *housekeeping.Knowledge) {
	var wg sync.WaitGroup
	for i := range k.Slots {
		if k.Slots[i].Pod.Exists {
			wg.Go(func() { k.Slots[i].Standing = c.askSlot(ctx, i, false) })
		}
	}
	for i := range k.ReplicaSlots {
		if k.ReplicaSlots[i].Pod.Exists {
			wg.Go(func() { k.ReplicaSlots[i].Standing = c.askSlot(ctx, i, true) })
		}
	}
	wg.Wait()
}

// askSlot asks the slot's own agent, at the slot's name, how it stands; nil when it is silent.
func (c *Cluster) askSlot(ctx context.Context, slot int, replica bool) *cluster.StatusAnswer {
	name := SlotName(c.cfg.Name, c.cfg.Kubernetes.Namespace, slot)
	if replica {
		name = ReplicaName(c.cfg.Name, c.cfg.Kubernetes.Namespace, slot)
	}
	ctx, cancel := context.WithTimeout(ctx, c.timers().Round)
	defer cancel()
	for _, answer := range c.members.Ask(ctx, []string{name}, cluster.StatusRequest{}) {
		if status, ok := answer.(cluster.StatusAnswer); ok {
			return &status
		}
	}
	return nil
}

func slotOf(meta kube.Meta, limit int) (int, bool) {
	slot, err := strconv.Atoi(meta.Labels[LabelSlot])
	return slot, err == nil && slot >= 0 && slot < limit
}

// act carries out one change; a Take goes through take and nothing else. An object that exists already is what the change wanted: the next round sees it.
func (c *Cluster) act(ctx context.Context, k housekeeping.Knowledge, change housekeeping.Change) error {
	var err error
	switch change := change.(type) {
	case housekeeping.CreateShared:
		err = c.createShared(ctx)
	case housekeeping.PointEndpoint:
		err = c.pointEndpoint(ctx)
	case housekeeping.MakeApp:
		err = c.makeApp(ctx)
	case housekeeping.IssueReplicaCertificate:
		err = c.certify(ctx, ReplicaKeySecret(c.cfg.Name))
	case housekeeping.Issue:
		err = c.issue(ctx, change)
	case housekeeping.SetLeaving:
		err = c.setLeaving(ctx, change)
	case housekeeping.CreateDisk:
		nonce := make([]byte, 4)
		if _, err = rand.Read(nonce); err == nil {
			claim := memberClaim
			if change.Replica {
				claim = replicaClaim
			}
			err = c.kube.CreateClaim(ctx, claim(c.seen.cfg.Config, change.Slot, hex.EncodeToString(nonce)))
		}
	case housekeeping.CreatePod:
		if err = c.seen.noPods; err == nil && change.Replica {
			err = c.kube.CreatePod(ctx, replicaPod(c.seen.cfg.Config, change.Slot, change.Disk))
		} else if err == nil {
			leaving := c.seen.claims[change.Slot].Meta.Labels[LabelLeaving] == Leaving
			err = c.kube.CreatePod(ctx, memberPod(c.seen.cfg.Config, change.Slot, change.Disk, leaving, c.part.old))
		}
	case housekeeping.DeletePod:
		pod := c.seen.pod(change.Slot, change.Replica)
		err = c.kube.DeletePod(ctx, pod.Meta.Name, pod.Meta.UID, c.seen.cutOff[dataClaim(pod)] && !stopped(instance(k, change.Slot, change.Replica).Pod))
	case housekeeping.CutOff:
		by, pod := c.seen.cfg.Recover.By, k.Slots[change.Slot].Pod
		if !stopped(pod) {
			by += "; " + notStopped
		}
		err = c.keep(ctx, change.Slot, AnnotationCutOff, by, !stopped(pod))
	case housekeeping.SetAside:
		s := k.Slots[change.Slot]
		member := s.Member
		if s.Standing != nil {
			member = s.Standing.Status.Member
		}
		err = c.keep(ctx, change.Slot, AnnotationSetAside, fmt.Sprintf("%s: %s", member, change.Why), false)
	case housekeeping.NoteMember:
		claim := c.seen.claim(change.Slot, change.Replica)
		err = c.kube.UpdateClaim(ctx, claim.Meta, annotated(claim.Meta, AnnotationMember, string(change.Member)))
	case housekeeping.EraseUnadmitted:
		err = c.eraseUnadmitted(ctx, k, change)
	case housekeeping.EraseStray:
		stray, ok := c.seen.strays[change.Disk]
		if !ok {
			return fmt.Errorf("not erasing %s: it is no stray of this round", change.Disk)
		}
		err = c.kube.DeleteClaim(ctx, stray.Meta.Name, stray.Meta.UID)
	case housekeeping.CreateProbe:
		err = c.kube.CreatePod(ctx, probePod(c.seen.probe, probeHash(c.seen.probe)))
	case housekeeping.DeleteProbe:
		pod, ok := c.seen.probes[change.Pod]
		if !ok {
			return fmt.Errorf("not deleting %s: it is no probe pod of this round", change.Pod)
		}
		err = c.kube.DeletePod(ctx, pod.Meta.Name, pod.Meta.UID, false)
	case housekeeping.EraseLost:
		claim := c.seen.claims[change.Slot]
		if claim.Status.Phase != "Lost" || c.seen.pods[change.Slot].Meta.UID != "" {
			return fmt.Errorf("not erasing %s: it is no lost claim without a pod this round", claim.Meta.Name)
		}
		err = c.kube.DeleteClaim(ctx, claim.Meta.Name, claim.Meta.UID)
	case housekeeping.CreateScratch:
		if err = c.seen.noPods; err == nil && c.seen.scratchClaim.Meta.UID == "" {
			err = c.kube.CreateClaim(ctx, scratchClaim(c.seen.cfg.Config, c.seen.claims[0]))
		}
		if running := c.Running(); err == nil && running == "" {
			err = errors.New("not proving: no running cluster is heard")
		} else if err == nil {
			err = c.kube.CreatePod(ctx, scratchPod(c.seen.cfg.Config, cluster.Folder(c.seen.cfg.Archive.Store, running)))
		}
	case housekeeping.DeleteScratch:
		if pod := c.seen.scratchPod; pod.Meta.UID != "" && pod.Meta.DeletionTimestamp == "" {
			err = c.kube.DeletePod(ctx, pod.Meta.Name, pod.Meta.UID, false)
		}
		if claim := c.seen.scratchClaim; err == nil && claim.Meta.UID != "" && claim.Meta.DeletionTimestamp == "" {
			err = c.kube.DeleteClaim(ctx, claim.Meta.Name, claim.Meta.UID)
		}
	case housekeeping.Take:
		if err := c.take(ctx, change.Act, func(ctx context.Context) error { return c.takeAway(ctx, change) }); err != nil {
			return err
		}
	default:
		return fmt.Errorf("change %T is not built", change)
	}
	if err != nil && !errors.Is(err, kube.ErrConflict) {
		return fmt.Errorf("%T: %w", change, err)
	}
	if err == nil {
		clear(c.logged)
		c.log.Info("changed", "change", fmt.Sprintf("%T", change), "detail", fmt.Sprintf("%+v", change))
		c.say(ctx, c.event(k, change))
	}
	return nil
}

func instance(k housekeeping.Knowledge, slot int, replica bool) housekeeping.Slot {
	if replica {
		return k.ReplicaSlots[slot]
	}
	return k.Slots[slot]
}

// notStopped marks a cut-off whose pod Kubernetes had not reported ended or gone.
const notStopped = "pod not confirmed stopped"

func stopped(pod housekeeping.Pod) bool { return !pod.Exists || pod.Ended }

func (c *Cluster) event(k housekeeping.Knowledge, change housekeeping.Change) report.Event {
	doing, why := describe(change)
	e := report.Event{
		Reason:  strings.TrimPrefix(fmt.Sprintf("%T", change), "housekeeping."),
		Message: cmp.Or(strings.TrimSuffix(doing+": "+why, ": "), fmt.Sprintf("%+v", change)),
	}
	switch change := change.(type) {
	case housekeeping.CutOff:
		e.Warning, e.Reason = true, report.ReasonCutOff
		if !stopped(k.Slots[change.Slot].Pod) {
			e.Message += "; " + notStopped
		}
	case housekeeping.SetAside:
		e.Reason = report.ReasonSetAside
	case housekeeping.SetLeaving:
		e.Reason = report.ReasonLeaving
		member, cause := leavingCause(k, change.Slot)
		if change.Leaving {
			e.Message = fmt.Sprintf("Marked %s in slot %d as leaving: %s.", member, change.Slot, cause)
		} else {
			e.Message = fmt.Sprintf("Took the leaving mark off %s in slot %d: it leads, and the primary never leaves.", member, change.Slot)
		}
	case housekeeping.EraseUnadmitted:
		what := "joining member"
		if change.Replica {
			what = "read replica"
		}
		e.Reason, e.Message = report.ReasonErased, fmt.Sprintf("Erased the disk of %s %s in %s: %s.", what, cmp.Or(string(change.Member), "unknown"), housekeeping.SlotWord(change.Slot, change.Replica), change.Why)
	case housekeeping.EraseStray:
		e.Reason, e.Message = report.ReasonErased, fmt.Sprintf("Erased the read replica disk %s: it is outside every slot.", change.Disk)
	case housekeeping.PointEndpoint:
		if k.Endpoint == housekeeping.EndpointElsewhere {
			e.Reason, e.Message = report.ReasonEndpointMoved, fmt.Sprintf("Pointed the endpoint %s's names at this cluster: it serves.", c.cfg.EndpointName())
		}
	case housekeeping.Take:
		switch {
		case change.Act.Kind == cluster.EraseDisk:
			e.Reason = report.ReasonErased
		case change.Act.Kind == cluster.HandOver:
			e.Reason, e.Message = report.ReasonHandedOver, fmt.Sprintf("Asked for a handover to %s in slot %d.", change.Act.Member, slotOfMember(k, change.Act.Member))
		case change.Act.Kind == cluster.Unfollow:
			name, _ := cluster.ParseFollowerSlot(change.Act.Follower)
			e.Reason, e.Message = report.ReasonUnfollowed, fmt.Sprintf("Ended the following of %s: it is deleted.", name)
		case change.Act.Kind == cluster.StopMember:
			e.Reason, e.Message = report.ReasonRolled, fmt.Sprintf("Stopped %s in slot %d to restart it in the config's shape.", change.Act.Member, change.Slot)
		case change.Act.Kind == cluster.RemoveMember && change.Slot >= 0:
			e.Reason, e.Message = report.ReasonSetAside, fmt.Sprintf("%s; the disk of slot %d is set aside", e.Message, change.Slot)
		}
	}
	return e
}

func leavingCause(k housekeeping.Knowledge, slot int) (cluster.MemberID, string) {
	s := k.Slots[slot]
	member := s.Member
	if s.Standing != nil {
		member = s.Standing.Status.Member
	}
	switch {
	case s.Standing != nil && s.Standing.Status.NeedsReplacing:
		return member, "it asks to be replaced"
	case s.Standing != nil && s.Standing.Status.Exited != "":
		return member, "its Postgres exits at every start: " + s.Standing.Status.Exited
	case slices.Contains(k.Silent, member):
		return member, "it has been silent past the replacement time"
	case member != "" && member == k.Rebuild:
		return member, "its disk is the oldest and a standby is rebuilt from the archive on schedule"
	}
	return member, fmt.Sprintf("the cluster has more members than the %d it is set to", k.Members)
}

// annotated is the metadata as read with one annotation set.
func annotated(meta kube.Meta, key, value string) kube.Meta {
	meta.Labels = maps.Clone(meta.Labels)
	meta.Annotations = maps.Clone(meta.Annotations)
	if meta.Annotations == nil {
		meta.Annotations = map[string]string{}
	}
	meta.Annotations[key] = value
	return meta
}

// keep takes the slot's claim out of every slot with the annotation, then deletes the slot's pod, by force only when asked; the claim goes first, so a crash between leaves a kept pod, which DeletePod clears.
func (c *Cluster) keep(ctx context.Context, slot int, annotation, value string, force bool) error {
	claim := c.seen.claims[slot]
	want := annotated(claim.Meta, annotation, value)
	delete(want.Labels, LabelSlot)
	if err := c.kube.UpdateClaim(ctx, claim.Meta, want); err != nil {
		return fmt.Errorf("keep claim %s: %w", claim.Meta.Name, err)
	}
	if pod := c.seen.pods[slot]; pod.Meta.UID != "" {
		if err := c.kube.DeletePod(ctx, pod.Meta.Name, pod.Meta.UID, force); err != nil {
			return fmt.Errorf("delete pod: %w", err)
		}
	}
	return nil
}

func (c *Cluster) endpointLabels() kube.Labels {
	return kube.Labels{LabelEndpoint: c.cfg.EndpointName(), LabelManagedBy: ManagedBy}
}

func (c *Cluster) clusterLabels() kube.Labels {
	return kube.Labels{LabelCluster: c.cfg.Name, LabelManagedBy: ManagedBy}
}

// put creates a Secret that was missing and updates one that was read; a conflict is for the next round.
func (c *Cluster) put(ctx context.Context, name string, labels kube.Labels, existing kube.Secret, data map[string][]byte, mark string) error {
	meta := kube.Meta{Name: name, Namespace: c.cfg.Kubernetes.Namespace, Labels: labels}
	if mark != "" {
		meta.Annotations = map[string]string{AnnotationFounding: mark}
	}
	secret := kube.Secret{Meta: meta, Type: "Opaque", Data: data}
	if existing.Meta.ResourceVersion == "" {
		return c.kube.CreateSecret(ctx, secret)
	}
	secret.Meta.ResourceVersion = existing.Meta.ResourceVersion
	return c.kube.UpdateSecret(ctx, secret)
}

// setLeaving labels the claim and then the pod, which may not exist; taking the mark off does the reverse, so a crash between leaves the claim's mark, which the next round settles.
func (c *Cluster) setLeaving(ctx context.Context, change housekeeping.SetLeaving) error {
	claim, pod := c.seen.claims[change.Slot], c.seen.pods[change.Slot]
	updates := []func() error{
		func() error {
			want := claim.Meta
			want.Labels = withLeaving(claim.Meta.Labels, change.Leaving)
			return c.kube.UpdateClaim(ctx, claim.Meta, want)
		},
		func() error {
			if pod.Meta.UID == "" {
				return nil
			}
			want := pod.Meta
			want.Labels = withLeaving(pod.Meta.Labels, change.Leaving)
			return c.kube.UpdatePod(ctx, pod.Meta, want)
		},
	}
	if !change.Leaving {
		slices.Reverse(updates)
	}
	for _, update := range updates {
		if err := update(); err != nil {
			return err
		}
	}
	return nil
}

func withLeaving(labels kube.Labels, leaving bool) kube.Labels {
	labels = maps.Clone(labels)
	if labels == nil {
		labels = kube.Labels{}
	}
	if leaving {
		labels[LabelLeaving] = Leaving
	} else {
		delete(labels, LabelLeaving)
	}
	return labels
}

// domainOf is the pod's value of the label the config spreads over, or its node's name for hosts; empty while the pod is not placed.
func domainOf(pod kube.Pod, spreadOver string) string {
	if spreadOver == "kubernetes.io/hostname" {
		return pod.Spec.NodeName
	}
	return pod.Meta.Labels[spreadOver]
}

// slotOfMember is the slot whose agent answers as the member, else the one whose claim notes it, -1 for none.
func slotOfMember(k housekeeping.Knowledge, member cluster.MemberID) int {
	return slices.IndexFunc(k.Slots[:], func(s housekeeping.Slot) bool {
		return s.Disk != "" && s.Standing != nil && s.Standing.Status.Member == member || s.Standing == nil && s.Member == member
	})
}

// sharedServices are the install's Services: its instances' own and their two doors.
func sharedServices(cfg config.Config) []kube.Service {
	if cfg.Replicas() {
		return []kube.Service{replicasService(cfg), readersService(cfg)}
	}
	return []kube.Service{membersService(cfg), writersService(cfg), readersService(cfg)}
}

// createShared makes each shared object that is missing and updates each of Matriarch's that is not as the config asks; a replica install has no disruption budget.
func (c *Cluster) createShared(ctx context.Context) error {
	for _, want := range sharedServices(c.cfg.Config) {
		have, ok := c.seen.services[want.Meta.Name]
		var err error
		switch {
		case !ok:
			err = c.kube.CreateService(ctx, want)
		case !sameService(have.Spec, want.Spec):
			want.Meta.ResourceVersion, want.Spec.ClusterIP = have.Meta.ResourceVersion, have.Spec.ClusterIP
			err = c.kube.UpdateService(ctx, want)
		}
		if err != nil {
			return err
		}
	}
	if c.cfg.Replicas() {
		return nil
	}
	want, have := budget(c.cfg.Config, c.seen.evictable), c.seen.budget
	switch {
	case have.Meta.ResourceVersion == "":
		return c.kube.CreateBudget(ctx, want)
	case !sameBudget(have.Spec, want.Spec):
		want.Meta.ResourceVersion = have.Meta.ResourceVersion
		return c.kube.UpdateBudget(ctx, want)
	}
	return nil
}

// pointEndpoint creates each of the endpoint's names that is missing and points each that points elsewhere at this cluster's own name.
func (c *Cluster) pointEndpoint(ctx context.Context) error {
	for _, a := range aliases(c.seen.cfg.Config) {
		want := endpointService(c.cfg.Config, a)
		have, ok := c.seen.services[a.service]
		var err error
		switch {
		case !ok:
			err = c.kube.CreateService(ctx, want)
		case have.Spec.Type != want.Spec.Type || have.Spec.ExternalName != want.Spec.ExternalName:
			want.Meta.ResourceVersion = have.Meta.ResourceVersion
			err = c.kube.UpdateService(ctx, want)
		}
		if err != nil && !errors.Is(err, kube.ErrConflict) {
			return err
		}
	}
	return nil
}

// takeAway does what the yes was for, asking the slot's agent again first; a take with no slot has nothing to do in Kubernetes.
func (c *Cluster) takeAway(ctx context.Context, take housekeeping.Take) error {
	if take.Slot < 0 {
		return nil
	}
	switch onYes(take, c.askSlot(ctx, take.Slot, false)) {
	case eraseSlot:
		return c.erase(ctx, take.Slot, false, take.Disk, false)
	case setSlotAside:
		return c.keep(ctx, take.Slot, AnnotationSetAside, fmt.Sprintf("%s: its slot is needed for the next disk", take.Act.Member), false)
	case stopSlot:
		return c.stop(ctx, take)
	}
	return fmt.Errorf("not taking slot %d: its agent does not answer as %s", take.Slot, take.Act.Member)
}

type slotAct uint8

const (
	refuseSlot slotAct = iota
	eraseSlot
	setSlotAside
	stopSlot
)

// onYes is what a take does with its slot by what the slot's agent answers right after the yes: an erase only while the slot answers as the member, a set-aside or a stop unless another identity answers.
func onYes(take housekeeping.Take, now *cluster.StatusAnswer) slotAct {
	member := take.Act.Member
	switch take.Act.Kind {
	case cluster.EraseDisk:
		if holds(now, member) {
			return eraseSlot
		}
	case cluster.RemoveMember:
		if now == nil || holds(now, member) {
			return setSlotAside
		}
	case cluster.StopMember:
		if now == nil || holds(now, member) {
			return stopSlot
		}
	}
	return refuseSlot
}

// stop deletes the slot's pod with the ordinary grace, so the member's agent stops its Postgres; the next round makes the pod again.
func (c *Cluster) stop(ctx context.Context, take housekeeping.Take) error {
	pod := c.seen.pods[take.Slot]
	if pod.Meta.UID == "" {
		return nil
	}
	if err := c.kube.DeletePod(ctx, pod.Meta.Name, pod.Meta.UID, false); err != nil {
		return fmt.Errorf("delete pod: %w", err)
	}
	return nil
}

// erase deletes the slot's pod and then its claim, both by UID; it refuses unless the claim is the one decided for, mounted by a pod that is not being deleted. Unanswered is a disk the membership never held whose agent does not answer: its pod goes by force, also one Kubernetes cannot finish deleting.
func (c *Cluster) erase(ctx context.Context, slot int, replica bool, disk string, unanswered bool) error {
	claim, pod, where := c.seen.claim(slot, replica), c.seen.pod(slot, replica), housekeeping.SlotWord(slot, replica)
	switch {
	case disk == "" || claim.Meta.Name != disk:
		return fmt.Errorf("not erasing %s: it holds claim %s, not %s", where, claim.Meta.Name, disk)
	case pod.Meta.UID != "" && dataClaim(pod) != disk:
		return fmt.Errorf("not erasing %s: its pod mounts %s, not %s", where, dataClaim(pod), disk)
	case pod.Meta.DeletionTimestamp != "" && !unanswered:
		return fmt.Errorf("not erasing %s: its pod is being deleted", where)
	}
	if pod.Meta.UID != "" {
		if err := c.kube.DeletePod(ctx, pod.Meta.Name, pod.Meta.UID, unanswered); err != nil {
			return fmt.Errorf("delete pod: %w", err)
		}
	}
	if err := c.kube.DeleteClaim(ctx, claim.Meta.Name, claim.Meta.UID); err != nil {
		return fmt.Errorf("delete claim: %w", err)
	}
	return nil
}

// eraseUnadmitted asks the slot again and goes on only while it still holds no member of the membership, then erases it.
func (c *Cluster) eraseUnadmitted(ctx context.Context, k housekeeping.Knowledge, change housekeeping.EraseUnadmitted) error {
	now := c.askSlot(ctx, change.Slot, change.Replica)
	if !unadmittedStill(change, now, housekeeping.Look(k).Membership) {
		return fmt.Errorf("not erasing %s: its agent answers as %s", housekeeping.SlotWord(change.Slot, change.Replica), now.Status.Member)
	}
	return c.erase(ctx, change.Slot, change.Replica, c.seen.claim(change.Slot, change.Replica).Meta.Name, now == nil)
}

// unadmittedStill is whether the slot's fresh answer allows the erase: none, or one of no member the membership holds or removed that is the one the decision saw, or any when it saw none.
func unadmittedStill(change housekeeping.EraseUnadmitted, now *cluster.StatusAnswer, membership cluster.Membership) bool {
	if now == nil {
		return true
	}
	id := now.Status.Member
	return !membership.Contains(id) && !membership.Removed(id) && (change.Member == "" || id == change.Member)
}

func holds(status *cluster.StatusAnswer, member cluster.MemberID) bool {
	return status != nil && status.Status.Member == member
}

// Take does one taking-away only on a yes from the highest term answering, asked of the members within wait right before acting; "not yet" means ask again later.
func Take(ctx context.Context, members Members, wait time.Duration, act cluster.Act) (cluster.YesAnswer, error) {
	askCtx, cancel := context.WithTimeout(ctx, wait)
	answers := members.Ask(askCtx, members.Resolve(askCtx), cluster.YesRequest{Act: act})
	cancel()
	var top cluster.Term
	var yes *cluster.YesAnswer
	for _, answer := range answers {
		a, ok := answer.(cluster.YesAnswer)
		if !ok {
			continue
		}
		top = max(top, a.Term)
		if a.Yes && a.Act == act && (yes == nil || a.Term > yes.Term) {
			yes = &a
		}
	}
	if yes == nil || yes.Term < top {
		return cluster.YesAnswer{}, fmt.Errorf("%+v: %w", act, ErrNoYes)
	}
	return *yes, nil
}

func (c *Cluster) take(ctx context.Context, act cluster.Act, do func(context.Context) error) error {
	yes, err := Take(ctx, c.members, c.timers().Round, act)
	if err != nil {
		return err
	}
	clear(c.logged)
	c.log.Info("taking away", "act", act, "yes_from", yes.From, "term", yes.Term)
	return do(ctx)
}
