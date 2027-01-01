// Package v1alpha1 is the Postgres custom resource.
package v1alpha1

const (
	Group      = "matriarch.moyilmaz.com"
	Version    = "v1alpha1"
	APIVersion = Group + "/" + Version
	Kind       = "Postgres"
	Plural     = "postgreses"
	Singular   = "postgres"
	Short      = "pg"
)

// Postgres is one database.
type Postgres struct {
	APIVersion string         `json:"apiVersion,omitempty"`
	Kind       string         `json:"kind,omitempty"`
	Metadata   ObjectMeta     `json:"metadata"`
	Spec       PostgresSpec   `json:"spec"`
	Status     PostgresStatus `json:"status,omitzero"`
}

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

// PostgresSpec is the desired state; an empty field takes its default. Sizes are written like 10Gi and durations like 24h.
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
	// ServiceAccountName is the ServiceAccount of the pods that reach the store; Matriarch does not create it.
	ServiceAccountName string `json:"serviceAccountName,omitempty"`
}

// Issuer is a cert-manager issuer; Kind is Issuer, the default, or ClusterIssuer.
type Issuer struct {
	Name string `json:"name"`
	Kind string `json:"kind,omitempty"`
}

// Backup: Credentials, Key and Authority name Secrets; without Credentials the pods and the operator reach the store as their own identity.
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
	RecoverAfter string `json:"recoverAfter,omitempty"`
}

// Restore: From are folders, <store>/<cluster id>; Until is an RFC 3339 time.
type Restore struct {
	From  []string `json:"from,omitempty"`
	Until string   `json:"until,omitempty"`
}

// Recover answers the question in the status: Question is its code, Lost the machines it names, and By who answers.
type Recover struct {
	Question string   `json:"question,omitempty"`
	Lost     []string `json:"lost,omitempty"`
	By       string   `json:"by,omitempty"`
}

// Replica makes the database read replicas of the home region's Endpoint; WriteName is the home write name as this region reaches it.
type Replica struct {
	Endpoint  string `json:"endpoint,omitempty"`
	WriteName string `json:"writeName,omitempty"`
	Instances int    `json:"instances,omitempty"`
}

// PostgresStatus is the last report; Answer is one of the status package's answers and Config the spec's fingerprint.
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
