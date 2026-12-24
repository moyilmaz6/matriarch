// Package v1alpha1 is the Postgres custom resource: what a user asks for in its spec, and what the operator answers in its status.
package v1alpha1

// The resource's group, version and names.
const (
	Group      = "matriarch.moyilmaz.com"
	Version    = "v1alpha1"
	APIVersion = Group + "/" + Version
	Kind       = "Postgres"
	Plural     = "postgreses"
	Singular   = "postgres"
	Short      = "pg"
)

// Postgres is one database: its members, its endpoint and its backups, described once and kept by the operator.
type Postgres struct {
	APIVersion string         `json:"apiVersion,omitempty"`
	Kind       string         `json:"kind,omitempty"`
	Metadata   ObjectMeta     `json:"metadata"`
	Spec       PostgresSpec   `json:"spec"`
	Status     PostgresStatus `json:"status,omitzero"`
}

// ObjectMeta carries the fields of Kubernetes' object metadata the operator reads.
type ObjectMeta struct {
	Name              string            `json:"name,omitempty"`
	Namespace         string            `json:"namespace,omitempty"`
	UID               string            `json:"uid,omitempty"`
	ResourceVersion   string            `json:"resourceVersion,omitempty"`
	Generation        int64             `json:"generation,omitempty"`
	Labels            map[string]string `json:"labels,omitempty"`
	Annotations       map[string]string `json:"annotations,omitempty"`
	CreationTimestamp string            `json:"creationTimestamp,omitempty"`
	DeletionTimestamp string            `json:"deletionTimestamp,omitempty"`
}

// PostgresSpec is the desired state; a field left empty takes the default of config.Default. Sizes are written like 10Gi and durations like 24h.
type PostgresSpec struct {
	Image        string            `json:"image,omitempty"`
	Instances    int               `json:"instances,omitempty"`
	Storage      string            `json:"storage,omitempty"`
	StorageClass string            `json:"storageClass,omitempty"`
	CPU          string            `json:"cpu,omitempty"`
	Memory       string            `json:"memory,omitempty"`
	Settings     map[string]string `json:"settings,omitempty"`
	Extensions   []string          `json:"extensions,omitempty"`
	// Password names the Secret whose key "password" is the admin password.
	Password   string  `json:"password"`
	Issuer     Issuer  `json:"issuer"`
	Backup     Backup  `json:"backup"`
	Reads      Reads   `json:"reads,omitzero"`
	Timing     Timing  `json:"timing,omitzero"`
	SpreadOver string  `json:"spreadOver,omitempty"`
	Endpoint   string  `json:"endpoint,omitempty"`
	Restore    Restore `json:"restore,omitzero"`
	Recover    Recover `json:"recover,omitzero"`
	Replica    Replica `json:"replica,omitzero"`
	// ServiceAccountName is the ServiceAccount the pods that reach the store run as; Matriarch does not make it.
	ServiceAccountName string `json:"serviceAccountName,omitempty"`
}

// Issuer is the cert-manager issuer every certificate of the database comes from; Kind is Issuer or ClusterIssuer, Issuer when empty.
type Issuer struct {
	Name string `json:"name"`
	Kind string `json:"kind,omitempty"`
}

// Backup: Credentials, optional, names the Secret of AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and AWS_SESSION_TOKEN, without which the pods and the operator reach the store as their own identity; Key the Secret whose key "key" seals all the store holds, Authority the Secret whose ca.crt a store behind a private authority is checked against.
type Backup struct {
	Store       string `json:"store"`
	Credentials string `json:"credentials,omitempty"`
	Key         string `json:"key"`
	Authority   string `json:"authority,omitempty"`
	CopyEvery   string `json:"copyEvery,omitempty"`
	Keep        string `json:"keep,omitempty"`
	Hold        string `json:"hold,omitempty"`
}

type Reads struct {
	MaxLag string `json:"maxLag,omitempty"`
}

type Timing struct {
	PrimaryLost  string `json:"primaryLost,omitempty"`
	ReplaceAfter string `json:"replaceAfter,omitempty"`
	RebuildEvery string `json:"rebuildEvery,omitempty"`
}

// Restore founds the database from folders of a store, <store>/<cluster id>, going back to Until, an RFC 3339 moment, when it is set.
type Restore struct {
	From  []string `json:"from,omitempty"`
	Until string   `json:"until,omitempty"`
}

// Recover declares the members that are gone for good after a majority of disks is lost, and who says so.
type Recover struct {
	Lost []string `json:"lost,omitempty"`
	By   string   `json:"by,omitempty"`
}

// Replica makes the database read replicas of the home endpoint Endpoint; WriteName is the home region's write name as this region reaches it.
type Replica struct {
	Endpoint  string `json:"endpoint,omitempty"`
	WriteName string `json:"writeName,omitempty"`
	Instances int    `json:"instances,omitempty"`
}

// PostgresStatus is the serving cluster's report as the operator last wrote it; Answer is one of the status package's answers and Config the fingerprint of the spec the report was decided from.
type PostgresStatus struct {
	ObservedGeneration int64  `json:"observedGeneration,omitempty"`
	Answer             string `json:"answer,omitempty"`
	Doing              string `json:"doing,omitempty"`
	Why                string `json:"why,omitempty"`
	Question           string `json:"question,omitempty"`
	Refusal            string `json:"refusal,omitempty"`
	Settled            bool   `json:"settled,omitempty"`
	Config             string `json:"config,omitempty"`
	At                 string `json:"at,omitempty"`
}
