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

func MembersService(name string) string       { return name + "-members" }
func WritersService(name string) string       { return name + "-writers" }
func ReadersService(name string) string       { return name + "-readers" }
func ClusterConfig(name string) string        { return name + "-cluster" }
func HolderSecret(name, holder string) string { return name + "-cert-" + holder }
func PodName(name string, slot int) string    { return fmt.Sprintf("%s-slot-%d", name, slot) }
func Budget(name string) string               { return name + "-members" }

func ProbePodName(name, hash string) string { return name + "-probe-" + hash[:min(len(hash), 8)] }

func ReplicasService(name string) string { return name + "-replicas" }

func ReplicaKeySecret(name string) string { return name + "-replica-key" }

func ReplicaPodName(name string, slot int) string {
	return fmt.Sprintf("%s-replica-%d", name, slot)
}

func ScratchPodName(name string) string { return name + "-scratch" }

func CountPodName(name string) string { return name + "-count" }

func ClaimName(name, nonce string) string { return name + "-disk-" + nonce }

func SlotHost(slot int) string { return fmt.Sprintf("slot-%d", slot) }

func SlotName(name, namespace string, slot int) string {
	return fmt.Sprintf("%s.%s.%s.svc.%s", SlotHost(slot), MembersService(name), namespace, endpoint.ClusterDomain)
}

func ReplicaHost(slot int) string { return fmt.Sprintf("replica-%d", slot) }

func ReplicaName(name, namespace string, slot int) string {
	return fmt.Sprintf("%s.%s.%s.svc.%s", ReplicaHost(slot), ReplicasService(name), namespace, endpoint.ClusterDomain)
}

func ServiceName(service, namespace string) string {
	return fmt.Sprintf("%s.%s.svc.%s", service, namespace, endpoint.ClusterDomain)
}

func WritersName(name, namespace string) string {
	return fmt.Sprintf("%s.%s.svc.%s", WritersService(name), namespace, endpoint.ClusterDomain)
}

func ReadersName(name, namespace string) string {
	return fmt.Sprintf("%s.%s.svc.%s", ReadersService(name), namespace, endpoint.ClusterDomain)
}

func SlotHolder(cfg config.Config, slot int) authority.Holder {
	return authority.Holder{Name: SlotHost(slot), DNS: append([]string{SlotName(cfg.Name, cfg.Kubernetes.Namespace, slot)}, endpointNames(cfg)...)}
}

func ReplicaHolder(cfg config.Config, slot int) authority.Holder {
	return authority.Holder{Name: ReplicaHost(slot), DNS: append([]string{ReplicaName(cfg.Name, cfg.Kubernetes.Namespace, slot)}, endpointNames(cfg)...)}
}

func ReplicaCertificateHolder(endpointName string) authority.Holder {
	return authority.Holder{Name: cluster.ReplicaCertificate, DNS: []string{endpoint.ReadService(endpointName)}, ServesOnly: true}
}

func endpointNames(cfg config.Config) []string {
	endpointName, ns := cfg.EndpointName(), cfg.Kubernetes.Namespace
	return []string{endpoint.WriteName(endpointName, ns), endpoint.ReadName(endpointName, ns), endpoint.WriteService(endpointName), endpoint.ReadService(endpointName)}
}

const ControllerHolder = "controller"

func ConnectionStrings(cfg config.Config, password string) (write, read string) {
	user := url.UserPassword(cluster.AdminUser, password).String()
	root := "&sslmode=verify-full&sslrootcert=" + endpoint.AppDir + "/" + endpoint.KeyAuthorityCert
	write = fmt.Sprintf("postgresql://%s@%s:%d/%s?target_session_attrs=read-write&connect_timeout=2%s", user, endpoint.WriteService(cfg.EndpointName()), cluster.PostgresPort, cluster.AdminDatabase, root)
	read = fmt.Sprintf("postgresql://%s@%s:%d/%s?connect_timeout=2%s", user, endpoint.ReadService(cfg.EndpointName()), cluster.PostgresPort, cluster.AdminDatabase, root)
	return write, read
}

const (
	LabelManagedBy = "app.kubernetes.io/managed-by"
	ManagedBy      = "matriarch"
	LabelCluster   = "matriarch.io/cluster"
	LabelConfig    = "matriarch.io/config"
	LabelEndpoint  = "matriarch.io/endpoint"
	LabelComponent = "matriarch.io/component"
	LabelSlot      = "matriarch.io/slot"
	LabelMode      = "matriarch.io/mode"
	ModeOne        = "one-instance"
	ModeMany       = "three-or-five"
	LabelLeaving   = "matriarch.io/leaving"
	Leaving        = "true"

	ComponentMember  = "member"
	ComponentReplica = "replica"
	ComponentProbe   = "probe"
	ComponentScratch = "scratch"
	ComponentCount   = "count"

	AnnotationCutOff          = "matriarch.io/cut-off"
	AnnotationSetAside        = "matriarch.io/set-aside"
	AnnotationMember          = "matriarch.io/member"
	AnnotationShape           = "matriarch.io/shape"
	AnnotationCountsFrom      = "matriarch.io/recover-counts-from"
	AnnotationBeforeRecover   = "matriarch.io/before-recover"
	AnnotationFounding        = "matriarch.io/founding"
	AnnotationSilentSince     = "matriarch.io/silent-since"
	AnnotationUnansweredSince = "matriarch.io/unanswered-since"
	AnnotationProbe           = "matriarch.io/probe"
	AnnotationPrimaryAt       = "matriarch.io/primary-at"
)

func Selector(cluster, component string) kube.Labels {
	return kube.Labels{LabelCluster: cluster, LabelComponent: component}
}

const (
	KeyCert = authority.CertFile
	KeyKey  = authority.KeyFile

	KeyConfig = "config.json"
)

const SecretMode int32 = 0o440

const (
	ImageBinary           = "/matriarch"
	BinDir                = "/opt/matriarch"
	Binary                = BinDir + "/matriarch"
	ConfigDir             = "/etc/matriarch/config"
	ConfigFile            = ConfigDir + "/" + KeyConfig
	TLSDir                = "/etc/matriarch/tls"
	ReplicaCertificateDir = "/etc/matriarch/replica-certificate"
	PasswordFile          = endpoint.AppDir + "/" + endpoint.KeyPassword
	CredentialsDir        = "/etc/matriarch/credentials"
	RunDir                = "/run/matriarch"
	OldDir                = "/opt/old"
	DataDir               = "/var/lib/matriarch"
	TerminationLog        = "/dev/termination-log"
)

const (
	PathReady   = "/ready"
	PostgresUID = 999
)

const (
	CommandOperator = "operator"
	CommandVersion  = "version"
	CommandAgent    = "agent"
	CommandTake     = "take"
	CommandFetchLog = "fetch-log"
	CommandCopy     = "copy"
	CommandProbe    = "probe"
	CommandProve    = "prove"
	CommandCount    = "count"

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
	FlagImage              = "image"
	FlagNamespaces         = "namespaces"
	FlagListen             = "listen"
)

func flag(name string) string { return "-" + name }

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
