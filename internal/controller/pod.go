package controller

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/endpoint"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/kube"
)

// memberPod is a member's pod; old is the image of the older major the founder of a cluster being built upgrades from, which is not part of its shape, so the cluster does not roll once it serves.
func memberPod(cfg config.Config, slot int, claim string, leaving bool, old string) kube.Pod {
	return instancePod(cfg, slot, claim, leaving, false, old)
}

func replicaPod(cfg config.Config, slot int, claim string) kube.Pod {
	return instancePod(cfg, slot, claim, false, true, "")
}

// instancePod shares one process namespace, so the pod's first process reaps what a killed postmaster leaves; a pod made for a leaving claim is born leaving and does not count in the spread.
func instancePod(cfg config.Config, slot int, claim string, leaving, replica bool, old string) kube.Pod {
	no, yes := false, true
	mode := SecretMode
	grace := int64(30)
	component, name, host, subdomain := ComponentMember, PodName(cfg.Name, slot), SlotHost(slot), MembersService(cfg.Name)
	if replica {
		component, name, host, subdomain = ComponentReplica, ReplicaPodName(cfg.Name, slot), ReplicaHost(slot), ReplicasService(cfg.Name)
	}
	counted := Selector(cfg.Name, component)
	resources := fixed(cfg.Postgres.CPU, cfg.Postgres.Memory.String())
	labels := Selector(cfg.Name, component)
	labels[LabelManagedBy] = ManagedBy
	labels[LabelSlot] = strconv.Itoa(slot)
	labels[LabelMode] = ModeMany
	if cfg.Instances == 1 {
		labels[LabelMode] = ModeOne
	}
	if leaving {
		labels[LabelLeaving] = Leaving
	}
	spread := kube.LabelSelector{
		MatchLabels:      counted,
		MatchExpressions: []kube.LabelSelectorRequirement{{Key: LabelLeaving, Operator: "DoesNotExist"}},
	}
	mounts := []kube.VolumeMount{
		{Name: "bin", MountPath: BinDir},
		{Name: "data", MountPath: DataDir},
		{Name: "config", MountPath: ConfigDir, ReadOnly: true},
		{Name: "tls", MountPath: TLSDir, ReadOnly: true},
		{Name: "app", MountPath: endpoint.AppDir, ReadOnly: true},
		{Name: "run", MountPath: RunDir},
	}
	volumes := []kube.Volume{
		{Name: "bin", EmptyDir: &struct{}{}},
		{Name: "run", EmptyDir: &struct{}{}},
		{Name: "data", PersistentVolumeClaim: &kube.ClaimVolume{ClaimName: claim}},
		{Name: "config", ConfigMap: &kube.ConfigMapVolume{Name: ClusterConfig(cfg.Name)}},
		{Name: "tls", Secret: &kube.SecretVolume{SecretName: HolderSecret(cfg.Name, host), DefaultMode: &mode}},
		{Name: "app", Secret: &kube.SecretVolume{SecretName: endpoint.AppSecret(cfg.EndpointName()), DefaultMode: &mode}},
	}
	if cfg.Archive.Credentials != "" {
		mounts = append(mounts, kube.VolumeMount{Name: "credentials", MountPath: CredentialsDir, ReadOnly: true})
		volumes = append(volumes, kube.Volume{Name: "credentials", Secret: &kube.SecretVolume{SecretName: cfg.Archive.Credentials, DefaultMode: &mode}})
	}
	keyMounts, keyVolumes, keyFlags := sealing(cfg)
	mounts, volumes = append(mounts, keyMounts...), append(volumes, keyVolumes...)
	command := []string{Binary, CommandAgent,
		flag(FlagConfig), ConfigFile, flag(FlagData), DataDir,
		flag(FlagAddress), "$(POD_IP)",
		flag(FlagTLS), TLSDir, flag(FlagPassword), PasswordFile}
	command = append(command, keyFlags...)
	if replica {
		mounts = append(mounts, kube.VolumeMount{Name: "replica-certificate", MountPath: ReplicaCertificateDir, ReadOnly: true})
		volumes = append(volumes, kube.Volume{Name: "replica-certificate", Secret: &kube.SecretVolume{SecretName: ReplicaKeySecret(cfg.Name), DefaultMode: &mode}})
		command = append(command, flag(FlagReplicaCertificate), ReplicaCertificateDir)
	}
	spec := kube.PodSpec{
		Hostname: host, Subdomain: subdomain, ServiceAccountName: cfg.Kubernetes.ServiceAccountName,
		AutomountServiceAccountToken: &no, EnableServiceLinks: &no, ShareProcessNamespace: &yes,
		RestartPolicy: "Always", TerminationGracePeriodSeconds: &grace,
		SecurityContext: restricted(PostgresUID),
		InitContainers:  []kube.Container{copyBinary(cfg, resources)},
		Containers: []kube.Container{{
			Name: "postgres", Image: cfg.Postgres.Image,
			Command: command,
			Env:     []kube.EnvVar{{Name: "POD_IP", ValueFrom: &kube.EnvVarSource{FieldRef: &kube.FieldRef{FieldPath: "status.podIP"}}}},
			Ports: []kube.Port{
				{Name: "postgres", ContainerPort: cluster.PostgresPort},
				{Name: "peers", ContainerPort: cluster.PeersPort},
				{Name: "ready", ContainerPort: cluster.ReadyPort},
			},
			VolumeMounts:    mounts,
			ReadinessProbe:  &kube.Probe{HTTPGet: &kube.HTTPGetAction{Path: PathReady, Port: cluster.ReadyPort}, PeriodSeconds: 2, TimeoutSeconds: 2, FailureThreshold: 2},
			Resources:       resources,
			SecurityContext: unprivileged(),
		}},
		Volumes: volumes,
		TopologySpreadConstraints: []kube.TopologySpreadConstraint{
			{MaxSkew: 1, TopologyKey: cfg.Kubernetes.SpreadOver, WhenUnsatisfiable: "DoNotSchedule", LabelSelector: spread},
			{MaxSkew: 1, TopologyKey: "kubernetes.io/hostname", WhenUnsatisfiable: "ScheduleAnyway", LabelSelector: spread},
		},
	}
	shape := shapeOf(spec, labels, cfg)
	if old != "" {
		main := &spec.Containers[0]
		mount := kube.VolumeMount{Name: "old", MountPath: OldDir}
		main.VolumeMounts = append(slices.Clone(main.VolumeMounts), mount)
		spec.Volumes = append(slices.Clone(spec.Volumes), kube.Volume{Name: "old", EmptyDir: &struct{}{}})
		spec.InitContainers = append(slices.Clone(spec.InitContainers), copyOld(old, resources, mount))
	}
	return kube.Pod{
		TypeMeta: kube.TypeMeta{APIVersion: "v1", Kind: "Pod"},
		Meta: kube.Meta{
			Name: name, Namespace: cfg.Kubernetes.Namespace, Labels: labels,
			Annotations: map[string]string{AnnotationShape: shape},
		},
		Spec: spec,
	}
}

// copyOld copies the older major's programs, its share and pkglib directories, the libraries the programs and pkglib's own libraries load beyond the C library's own, and its major into OldDir, from its own image, where the programs keep the paths they find their files by; each program runs through a script in OldDir/bin that loads from those libraries alone.
func copyOld(image string, resources *kube.Resources, mount kube.VolumeMount) kube.Container {
	script := `set -e
bin=$(pg_config --bindir)
pkglib=$(pg_config --pkglibdir)
cp -a --parents "$bin" "$(pg_config --sharedir)" "$pkglib" "$0"
mkdir "$0/bin" "$0/lib"
for program in "$bin"/*; do
  printf '#!/bin/sh\nexport LD_LIBRARY_PATH=%s\nexec %s "$@"\n' "$0/lib" "$0$program" > "$0/bin/${program##*/}"
  chmod 755 "$0/bin/${program##*/}"
done
{ ldd "$bin"/* 2>/dev/null; find "$pkglib" -name '*.so' -exec ldd {} + 2>/dev/null; } | awk '$3 ~ /^\// {print $3}' | sort -u | grep -v -e '/libc\.so' -e '/ld-linux' -e '/libm\.so' -e '/libpthread\.so' -e '/libdl\.so' -e '/librt\.so' | xargs -r cp -L -t "$0/lib"
pg_config --version | sed 's/^[^0-9]*\([0-9]*\).*/\1/' > "$0/PG_VERSION"`
	return kube.Container{
		Name: "old", Image: image,
		Command:         []string{"sh", "-c", script, OldDir},
		VolumeMounts:    []kube.VolumeMount{mount},
		Resources:       resources,
		SecurityContext: unprivileged(),
	}
}

// copyBinary copies Matriarch's binary into the pod's bin volume, so it runs in any Postgres image.
func copyBinary(cfg config.Config, resources *kube.Resources) kube.Container {
	return kube.Container{
		Name: "copy", Image: cfg.Kubernetes.Image,
		Command:         []string{ImageBinary, CommandCopy, flag(FlagTo), Binary},
		VolumeMounts:    []kube.VolumeMount{{Name: "bin", MountPath: BinDir}},
		Resources:       resources,
		SecurityContext: unprivileged(),
	}
}

// The probe pod runs once and briefly, so it asks for little whatever the members get.
const (
	probeCPU    = "100m"
	probeMemory = "128Mi"
)

// probePod runs the config's Postgres image once to say what the image knows of the config; it has no disk, no Secret and no account token.
func probePod(cfg config.Config, hash string) kube.Pod {
	no := false
	labels := Selector(cfg.Name, ComponentProbe)
	labels[LabelManagedBy] = ManagedBy
	command := []string{Binary, CommandProbe}
	if names := slices.Sorted(maps.Keys(cfg.Postgres.Settings)); len(names) > 0 {
		command = append(command, flag(FlagSettings), strings.Join(names, ","))
	}
	if len(cfg.Postgres.Extensions) > 0 {
		command = append(command, flag(FlagExtensions), strings.Join(cfg.Postgres.Extensions, ","))
	}
	resources := fixed(probeCPU, probeMemory)
	return kube.Pod{
		TypeMeta: kube.TypeMeta{APIVersion: "v1", Kind: "Pod"},
		Meta:     kube.Meta{Name: ProbePodName(cfg.Name, hash), Namespace: cfg.Kubernetes.Namespace, Labels: labels, Annotations: map[string]string{AnnotationProbe: hash}},
		Spec: kube.PodSpec{
			AutomountServiceAccountToken: &no, EnableServiceLinks: &no,
			RestartPolicy:   "Never",
			SecurityContext: restricted(PostgresUID),
			InitContainers:  []kube.Container{copyBinary(cfg, resources)},
			Containers: []kube.Container{{
				Name: ComponentProbe, Image: cfg.Postgres.Image,
				Command:         command,
				VolumeMounts:    []kube.VolumeMount{{Name: "bin", MountPath: BinDir}},
				Resources:       resources,
				SecurityContext: unprivileged(),
			}},
			Volumes: []kube.Volume{{Name: "bin", EmptyDir: &struct{}{}}},
		},
	}
}

// scratchPod proves the newest copy in folder once on the scratch claim and ends; it restarts only on failure, at Kubernetes' back-off, and has no certificate and no account token.
func scratchPod(cfg config.Config, folder string) kube.Pod {
	no := false
	mode := SecretMode
	labels := Selector(cfg.Name, ComponentScratch)
	labels[LabelManagedBy] = ManagedBy
	resources := fixed(cfg.Postgres.CPU, cfg.Postgres.Memory.String())
	mounts := []kube.VolumeMount{
		{Name: "bin", MountPath: BinDir},
		{Name: "data", MountPath: DataDir},
		{Name: "config", MountPath: ConfigDir, ReadOnly: true},
	}
	volumes := []kube.Volume{
		{Name: "bin", EmptyDir: &struct{}{}},
		{Name: "data", PersistentVolumeClaim: &kube.ClaimVolume{ClaimName: ScratchPodName(cfg.Name)}},
		{Name: "config", ConfigMap: &kube.ConfigMapVolume{Name: ClusterConfig(cfg.Name)}},
	}
	if cfg.Archive.Credentials != "" {
		mounts = append(mounts, kube.VolumeMount{Name: "credentials", MountPath: CredentialsDir, ReadOnly: true})
		volumes = append(volumes, kube.Volume{Name: "credentials", Secret: &kube.SecretVolume{SecretName: cfg.Archive.Credentials, DefaultMode: &mode}})
	}
	keyMounts, keyVolumes, keyFlags := sealing(cfg)
	mounts, volumes = append(mounts, keyMounts...), append(volumes, keyVolumes...)
	command := append([]string{Binary, CommandProve, flag(FlagConfig), ConfigFile, flag(FlagPlace), folder, flag(FlagData), DataDir, flag(FlagCredentials), CredentialsDir}, keyFlags...)
	return kube.Pod{
		TypeMeta: kube.TypeMeta{APIVersion: "v1", Kind: "Pod"},
		Meta:     kube.Meta{Name: ScratchPodName(cfg.Name), Namespace: cfg.Kubernetes.Namespace, Labels: labels},
		Spec: kube.PodSpec{
			ServiceAccountName:           cfg.Kubernetes.ServiceAccountName,
			AutomountServiceAccountToken: &no, EnableServiceLinks: &no,
			RestartPolicy:   "OnFailure",
			SecurityContext: restricted(PostgresUID),
			InitContainers:  []kube.Container{copyBinary(cfg, resources)},
			Containers: []kube.Container{{
				Name: ComponentScratch, Image: cfg.Postgres.Image,
				Command:         command,
				VolumeMounts:    mounts,
				Resources:       resources,
				SecurityContext: unprivileged(),
			}},
			Volumes: volumes,
		},
	}
}

// shapeOf is the first 16 hex characters of the SHA-256 of what a change must roll: the pod's spec and labels, the leaving mark aside, and the settings its agent reads once at start: primaryLost, from which its timers follow, the pace of copies, the holding of the log and how long copies are kept.
func shapeOf(spec kube.PodSpec, labels kube.Labels, cfg config.Config) string {
	steady := maps.Clone(labels)
	delete(steady, LabelLeaving)
	body, err := json.Marshal(struct {
		Spec        kube.PodSpec
		Labels      kube.Labels
		PrimaryLost config.Duration
		CopyEvery   config.Duration
		Hold        config.Size
		Keep        config.Duration
	}{spec, steady, cfg.Timing.PrimaryLost, cfg.Archive.CopyEvery, cfg.Archive.Hold, cfg.Archive.Keep})
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])[:16]
}

// sealing mounts the key Secret, and the store's authority Secret when the config names one, and gives the flags that hand their files in.
func sealing(cfg config.Config) ([]kube.VolumeMount, []kube.Volume, []string) {
	mode := SecretMode
	mounts := []kube.VolumeMount{{Name: "archive-key", MountPath: ArchiveKeyDir, ReadOnly: true}}
	volumes := []kube.Volume{{Name: "archive-key", Secret: &kube.SecretVolume{SecretName: cfg.Archive.Key, DefaultMode: &mode}}}
	flags := []string{flag(FlagArchiveKey), ArchiveKeyFile}
	if cfg.Archive.Authority != "" {
		mounts = append(mounts, kube.VolumeMount{Name: "store-authority", MountPath: StoreAuthorityDir, ReadOnly: true})
		volumes = append(volumes, kube.Volume{Name: "store-authority", Secret: &kube.SecretVolume{SecretName: cfg.Archive.Authority, DefaultMode: &mode}})
		flags = append(flags, flag(FlagStoreAuthority), StoreAuthorityFile)
	}
	return mounts, volumes, flags
}

// fixed requests exactly what it limits, so Kubernetes gives the pod Guaranteed and evicts it last.
func fixed(cpu, memory string) *kube.Resources {
	amounts := map[string]string{"cpu": cpu, "memory": memory}
	return &kube.Resources{Requests: amounts, Limits: maps.Clone(amounts)}
}

// restricted and unprivileged meet the Pod Security "restricted" profile; uid is also the group, so mounted Secrets are readable.
func restricted(uid int64) *kube.PodSecurityContext {
	yes := true
	return &kube.PodSecurityContext{RunAsUser: &uid, RunAsGroup: &uid, FSGroup: &uid, RunAsNonRoot: &yes, SeccompProfile: &kube.SeccompProfile{Type: "RuntimeDefault"}}
}

func unprivileged() *kube.SecurityContext {
	no := false
	return &kube.SecurityContext{AllowPrivilegeEscalation: &no, Capabilities: &kube.Capabilities{Drop: []string{"ALL"}}}
}

func memberClaim(cfg config.Config, slot int, nonce string) kube.Claim {
	return instanceClaim(cfg, ComponentMember, slot, nonce)
}

func replicaClaim(cfg config.Config, slot int, nonce string) kube.Claim {
	return instanceClaim(cfg, ComponentReplica, slot, nonce)
}

// instanceClaim has no owner, so Kubernetes never takes it away by itself.
func instanceClaim(cfg config.Config, component string, slot int, nonce string) kube.Claim {
	labels := Selector(cfg.Name, component)
	labels[LabelManagedBy] = ManagedBy
	labels[LabelSlot] = strconv.Itoa(slot)
	var class *string
	if cfg.Postgres.StorageClass != "" {
		class = &cfg.Postgres.StorageClass
	}
	return kube.Claim{
		TypeMeta: kube.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"},
		Meta:     kube.Meta{Name: ClaimName(cfg.Name, nonce), Namespace: cfg.Kubernetes.Namespace, Labels: labels},
		Spec: kube.ClaimSpec{
			AccessModes: []string{"ReadWriteOnce"}, StorageClassName: class,
			Resources: kube.Resources{Requests: map[string]string{"storage": cfg.Postgres.Storage.String()}},
		},
	}
}

// scratchClaim is the scratch proof's disk, outside every slot, of the size the instance's claim asks now, which a grown disk raised.
func scratchClaim(cfg config.Config, instance kube.Claim) kube.Claim {
	claim := instanceClaim(cfg, ComponentScratch, 0, "")
	claim.Meta.Name = ScratchPodName(cfg.Name)
	delete(claim.Meta.Labels, LabelSlot)
	if size := instance.Spec.Resources.Requests["storage"]; size != "" {
		claim.Spec.Resources.Requests["storage"] = size
	}
	return claim
}

func membersService(cfg config.Config) kube.Service {
	return headlessService(cfg, MembersService(cfg.Name), ComponentMember)
}

func replicasService(cfg config.Config) kube.Service {
	return headlessService(cfg, ReplicasService(cfg.Name), ComponentReplica)
}

func headlessService(cfg config.Config, name, component string) kube.Service {
	return kube.Service{
		TypeMeta: kube.TypeMeta{APIVersion: "v1", Kind: "Service"},
		Meta:     kube.Meta{Name: name, Namespace: cfg.Kubernetes.Namespace, Labels: kube.Labels{LabelCluster: cfg.Name, LabelManagedBy: ManagedBy}},
		Spec: kube.ServiceSpec{
			ClusterIP: "None", PublishNotReadyAddresses: true,
			Selector: Selector(cfg.Name, component),
			Ports:    []kube.Port{{Name: "postgres", Port: cluster.PostgresPort}, {Name: "peers", Port: cluster.PeersPort}},
		},
	}
}

// writersService reaches every member's write door, which forwards to the primary; a replica install has none. readersService reaches every instance's read door: the members', or a replica install's read replicas'.
func writersService(cfg config.Config) kube.Service {
	return doorService(cfg, WritersService(cfg.Name), cluster.WritePort, "PreferSameZone", Selector(cfg.Name, ComponentMember))
}

func readersService(cfg config.Config) kube.Service {
	return doorService(cfg, ReadersService(cfg.Name), cluster.ReadPort, "", Selector(cfg.Name, instances(cfg)))
}

func instances(cfg config.Config) string {
	if cfg.Replicas() {
		return ComponentReplica
	}
	return ComponentMember
}

func doorService(cfg config.Config, name string, door int32, distribution string, selector kube.Labels) kube.Service {
	return kube.Service{
		TypeMeta: kube.TypeMeta{APIVersion: "v1", Kind: "Service"},
		Meta:     kube.Meta{Name: name, Namespace: cfg.Kubernetes.Namespace, Labels: kube.Labels{LabelCluster: cfg.Name, LabelManagedBy: ManagedBy}},
		Spec: kube.ServiceSpec{
			Selector:            selector,
			Ports:               []kube.Port{{Name: "postgres", Port: cluster.PostgresPort, TargetPort: door}},
			TrafficDistribution: distribution,
		},
	}
}

type alias struct{ service, target string }

// aliases are the endpoint's two names, each pointing at this cluster's own name; in a replica install the write name points at the home region's write name.
func aliases(cfg config.Config) []alias {
	endpointName, ns := cfg.EndpointName(), cfg.Kubernetes.Namespace
	write := WritersName(cfg.Name, ns)
	if cfg.Replicas() {
		write = cfg.Replica.WriteName
	}
	return []alias{{endpoint.WriteService(endpointName), write}, {endpoint.ReadService(endpointName), ReadersName(cfg.Name, ns)}}
}

// endpointService carries the endpoint's label and no cluster label, so a cluster's deletion by its label leaves it.
func endpointService(cfg config.Config, a alias) kube.Service {
	return kube.Service{
		TypeMeta: kube.TypeMeta{APIVersion: "v1", Kind: "Service"},
		Meta:     kube.Meta{Name: a.service, Namespace: cfg.Kubernetes.Namespace, Labels: kube.Labels{LabelEndpoint: cfg.EndpointName(), LabelManagedBy: ManagedBy}},
		Spec:     kube.ServiceSpec{Type: "ExternalName", ExternalName: a.target},
	}
}

// budget lets Kubernetes evict one of members at a time; the controller's own deletes do not go through it. It counts by minAvailable, since Kubernetes resolves maxUnavailable only for pods whose owner has a scale subresource.
func budget(cfg config.Config, members int) kube.PodDisruptionBudget {
	return kube.PodDisruptionBudget{
		TypeMeta: kube.TypeMeta{APIVersion: "policy/v1", Kind: "PodDisruptionBudget"},
		Meta:     kube.Meta{Name: Budget(cfg.Name), Namespace: cfg.Kubernetes.Namespace, Labels: kube.Labels{LabelCluster: cfg.Name, LabelManagedBy: ManagedBy}},
		Spec:     kube.BudgetSpec{MinAvailable: json.RawMessage(strconv.Itoa(members - 1)), Selector: kube.LabelSelector{MatchLabels: Selector(cfg.Name, ComponentMember)}},
	}
}
