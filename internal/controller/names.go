package controller

import (
	"fmt"
	"net/url"

	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/endpoint"
	"github.com/moyilmaz6/matriarch/internal/authority"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/kube"
)

// Object names, all in the cluster's namespace. The cluster's own are derived from its name, the endpoint's from the endpoint's; ClusterConfig a cluster's config as the controller renders it for its pods.
func MembersService(name string) string       { return name + "-members" }
func WritersService(name string) string       { return name + "-writers" }
func ReadersService(name string) string       { return name + "-readers" }
func ClusterConfig(name string) string        { return name + "-cluster" }
func HolderSecret(name, holder string) string { return name + "-cert-" + holder }
func PodName(name string, slot int) string    { return fmt.Sprintf("%s-slot-%d", name, slot) }
func Budget(name string) string               { return name + "-members" }

// ProbePodName names the probe of one image and settings by the first 8 characters of their hash.
func ProbePodName(name, hash string) string { return name + "-probe-" + hash[:min(len(hash), 8)] }

func ReplicasService(name string) string { return name + "-replicas" }

// ReplicaKeySecret is where a replica install keeps its one replica key, made by its controller, and the certificate the home cluster gave for it.
func ReplicaKeySecret(name string) string { return name + "-replica-key" }

// OwnAuthority is the Secret of the authority the install signs with: its endpoint's, or a replica install's own, which the home cluster never trusts.
func OwnAuthority(cfg config.Config) string {
	if cfg.Replicas() {
		return AuthoritySecret(cfg.Name)
	}
	return AuthoritySecret(cfg.EndpointName())
}
func ReplicaPodName(name string, slot int) string {
	return fmt.Sprintf("%s-replica-%d", name, slot)
}

// ScratchPodName names the scratch proof of one instance: its pod and its claim.
func ScratchPodName(name string) string { return name + "-scratch" }

// CountPodName names the count of the commits the way back of the cluster gave up.
func CountPodName(name string) string { return name + "-count" }

func AuthoritySecret(endpoint string) string { return endpoint + "-authority" }

// ClaimName names a disk claim by a random nonce the controller mints; it is never the member identity, which the disk mints itself.
func ClaimName(name, nonce string) string { return name + "-disk-" + nonce }

// SlotHost is a pod's hostname; with the members Service as its subdomain the slot's name is SlotName.
func SlotHost(slot int) string { return fmt.Sprintf("slot-%d", slot) }

// SlotName is the slot's stable name: it resolves to the pod in the slot, ready or not, and does not resolve while the slot is empty.
func SlotName(name, namespace string, slot int) string {
	return fmt.Sprintf("%s.%s.%s.svc.%s", SlotHost(slot), MembersService(name), namespace, endpoint.ClusterDomain)
}

// ReplicaHost is a read replica pod's hostname; with the replicas Service as its subdomain the replica's name is ReplicaName.
func ReplicaHost(slot int) string { return fmt.Sprintf("replica-%d", slot) }

// ReplicaName is the read replica's stable name: it resolves to the pod in the slot, ready or not.
func ReplicaName(name, namespace string, slot int) string {
	return fmt.Sprintf("%s.%s.%s.svc.%s", ReplicaHost(slot), ReplicasService(name), namespace, endpoint.ClusterDomain)
}

// WritersName is the cluster's own name for its write door, the one the endpoint's write name points at.
func WritersName(name, namespace string) string {
	return fmt.Sprintf("%s.%s.svc.%s", WritersService(name), namespace, endpoint.ClusterDomain)
}

// ReadersName is the cluster's own name for its read door, the one the endpoint's read name points at.
func ReadersName(name, namespace string) string {
	return fmt.Sprintf("%s.%s.svc.%s", ReadersService(name), namespace, endpoint.ClusterDomain)
}

// SlotHolder is who a slot's certificate names: its host, serving under the slot's own name and the endpoint's write and read names, full and short.
func SlotHolder(cfg config.Config, slot int) authority.Holder {
	return authority.Holder{Name: SlotHost(slot), DNS: append([]string{SlotName(cfg.Name, cfg.Kubernetes.Namespace, slot)}, endpointNames(cfg)...)}
}

// ReplicaHolder is who a read replica's certificate names: its host, serving under its own name and its region's write and read names, full and short.
func ReplicaHolder(cfg config.Config, slot int) authority.Holder {
	return authority.Holder{Name: ReplicaHost(slot), DNS: append([]string{ReplicaName(cfg.Name, cfg.Kubernetes.Namespace, slot)}, endpointNames(cfg)...)}
}

// ReplicaCertificateHolder is who a replica install's certificate names: a read replica of the endpoint, serving under the short read name its region's application resolves, and never connecting.
func ReplicaCertificateHolder(endpointName string) authority.Holder {
	return authority.Holder{Name: cluster.ReplicaCertificate, DNS: []string{endpoint.ReadService(endpointName)}, ServesOnly: true}
}

// endpointNames are the endpoint's write and read names in the namespace, and the short names a client in the namespace resolves.
func endpointNames(cfg config.Config) []string {
	endpointName, ns := cfg.EndpointName(), cfg.Kubernetes.Namespace
	return []string{endpoint.WriteName(endpointName, ns), endpoint.ReadName(endpointName, ns), endpoint.WriteService(endpointName), endpoint.ReadService(endpointName)}
}

// ControllerHolder is only the common name of the controller's certificate, kept in memory; the controller has no Secret.
const ControllerHolder = "controller"

// ConnectionStrings are the application's write string, which names the endpoint's short write name and asks for the writable member, and its read string, which names the short read name; a short name resolves in the client's own namespace, so the same strings serve every region. The password is percent-encoded as userinfo.
func ConnectionStrings(cfg config.Config, password string) (write, read string) {
	user := url.UserPassword(cluster.AdminUser, password).String()
	root := "&sslmode=verify-full&sslrootcert=" + endpoint.AppDir + "/" + endpoint.KeyAuthorityCert
	write = fmt.Sprintf("postgresql://%s@%s:%d/%s?target_session_attrs=read-write&connect_timeout=2%s", user, endpoint.WriteService(cfg.EndpointName()), cluster.PostgresPort, cluster.AdminDatabase, root)
	read = fmt.Sprintf("postgresql://%s@%s:%d/%s?connect_timeout=2%s", user, endpoint.ReadService(cfg.EndpointName()), cluster.PostgresPort, cluster.AdminDatabase, root)
	return write, read
}

// Labels and annotations on every object the controller makes.
const (
	LabelManagedBy = "app.kubernetes.io/managed-by"
	ManagedBy      = "matriarch"
	LabelCluster   = "matriarch.io/cluster"
	// LabelConfig marks every object the controller makes with the name of the config it runs.
	LabelConfig = "matriarch.io/config"
	// LabelEndpoint marks the endpoint's objects, which carry no cluster label, so a cluster's deletion by its label leaves them.
	LabelEndpoint  = "matriarch.io/endpoint"
	LabelComponent = "matriarch.io/component"
	LabelSlot      = "matriarch.io/slot"
	// LabelMode marks a member pod with its cluster's mode, which never changes: ModeOne for one instance, ModeMany for 3 or 5.
	LabelMode = "matriarch.io/mode"
	ModeOne   = "one-instance"
	ModeMany  = "three-or-five"
	// LabelLeaving marks a slot's claim, and its pod, as leaving: the disk is on its way out and does not count in the spread.
	LabelLeaving = "matriarch.io/leaving"
	Leaving      = "true"

	ComponentMember     = "member"
	ComponentReplica    = "replica"
	ComponentController = "controller"
	ComponentProbe      = "probe"
	ComponentScratch    = "scratch"
	ComponentCount      = "count"

	// AnnotationCutOff marks a disk kept after its member was declared gone: who declared it.
	AnnotationCutOff = "matriarch.io/cut-off"
	// AnnotationSetAside marks a disk kept outside every slot without a declaration of its own: its member and why.
	AnnotationSetAside = "matriarch.io/set-aside"
	// AnnotationMember notes on a slot's claim the member the controller last heard in it.
	AnnotationMember = "matriarch.io/member"
	// AnnotationShape marks a pod with the shape of the spec it was made from.
	AnnotationShape = "matriarch.io/shape"
	// AnnotationFounding marks a Secret with the founding it was made for.
	AnnotationFounding = "matriarch.io/founding"
	// AnnotationSilentSince marks a slot's claim with when its disk was first unheard: no answer and not reported by the primary.
	AnnotationSilentSince = "matriarch.io/silent-since"
	// AnnotationUnansweredSince marks a slot's claim with when its noted member first did not answer.
	AnnotationUnansweredSince = "matriarch.io/unanswered-since"
	// AnnotationProbe marks a probe pod with the full hash of what it answers for; its name carries only the first characters.
	AnnotationProbe = "matriarch.io/probe"
	// AnnotationPrimaryAt marks the primary's claim with the last moment, to report.Recent, it was known primary, and its cluster.
	AnnotationPrimaryAt = "matriarch.io/primary-at"
)

func Selector(cluster, component string) kube.Labels {
	return kube.Labels{LabelCluster: cluster, LabelComponent: component}
}

// Secret keys. A holder's Secret and the authority's carry authority's file names, so a mounted Secret is a holder's directory; the authority's certificate sits in every holder's Secret and in the application's.
const (
	KeyAuthorityKey = authority.AuthorityKey
	KeyCert         = authority.CertFile
	KeyKey          = authority.KeyFile

	KeyConfig = "config.json"
)

// SecretMode is the mode of the files of a mounted Secret: the owner and the pod's group read.
const SecretMode int32 = 0o440

// Paths inside a member's pod.
const (
	ImageBinary = "/matriarch"
	BinDir      = "/opt/matriarch"
	Binary      = BinDir + "/matriarch"
	ConfigDir   = "/etc/matriarch/config"
	ConfigFile  = ConfigDir + "/" + KeyConfig
	TLSDir      = "/etc/matriarch/tls"
	// ReplicaCertificateDir is where a read replica mounts its install's replica key and the certificate the home cluster gave for it, its Postgres's own.
	ReplicaCertificateDir = "/etc/matriarch/replica-certificate"
	PasswordFile          = endpoint.AppDir + "/" + endpoint.KeyPassword
	// CredentialsDir is the one fixed path where a member and the controller mount the archive's credentials Secret.
	CredentialsDir = "/etc/matriarch/credentials"
	RunDir         = "/run/matriarch"
	// OldDir is where a founder that upgrades finds the older major's programs, copied from that major's image.
	OldDir  = "/opt/old"
	DataDir = "/var/lib/matriarch"
	// TerminationLog is where Kubernetes reads a container's termination message.
	TerminationLog = "/dev/termination-log"
)

// The controller's readiness path, the user every member pod runs as, the stock image's postgres, and the controller's.
const (
	PathReady     = "/ready"
	PostgresUID   = 999
	ControllerUID = 65532
)

// Command names and the flags the pods pass; cmd/matriarch parses exactly these.
const (
	CommandAgent      = "agent"
	CommandController = "controller"
	CommandInstall    = "install"
	CommandIssue      = "issue"
	CommandTake       = "take"
	CommandFetchLog   = "fetch-log"
	CommandCopy       = "copy"
	CommandProbe      = "probe"
	CommandProve      = "prove"
	CommandCount      = "count"

	FlagConfig             = "config"
	FlagData               = "data"
	FlagAddress            = "address"
	FlagTLS                = "tls"
	FlagReplicaCertificate = "replica-certificate"
	FlagPassword           = "password"
	FlagCredentials        = "credentials"
	FlagFile               = "file"
	FlagTo                 = "to"
	FlagSettings           = "settings"
	FlagExtensions         = "extensions"
	FlagPlace              = "place"
	FlagFolder             = "folder"
	FlagFrom               = "from"
)

func flag(name string) string { return "-" + name }

// The key file that seals all the store holds and the store's own certificate authority: each a Secret mounted at one fixed path in a member's pod and the controller's, and the flag that names its file.
const (
	KeyArchiveKey      = "key"
	KeyStoreAuthority  = "ca.crt"
	ArchiveKeyDir      = "/etc/matriarch/archive-key"
	ArchiveKeyFile     = ArchiveKeyDir + "/" + KeyArchiveKey
	StoreAuthorityDir  = "/etc/matriarch/store-authority"
	StoreAuthorityFile = StoreAuthorityDir + "/" + KeyStoreAuthority
	FlagArchiveKey     = "archive-key"
	FlagStoreAuthority = "store-authority"
)
