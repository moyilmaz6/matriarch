package v1alpha1

import "encoding/json"

// Config is the spec as the config JSON config.Parse reads; empty fields are left out and take their defaults.
func (p Postgres) Config(image string) ([]byte, error) {
	s := p.Spec
	kind := s.Issuer.Kind
	if kind == "" {
		kind = "Issuer"
	}
	c := configJSON{
		Name:      p.Metadata.Name,
		Endpoint:  s.Endpoint,
		New:       s.Replica.Instances <= 0,
		Instances: s.Instances,
		Recover:   recoverJSON{Question: s.Recover.Question, Lost: s.Recover.Lost, By: s.Recover.By},
		Postgres: postgresJSON{
			Image: s.Image, Storage: s.Storage, StorageClass: s.StorageClass, CPU: s.CPU, Memory: s.Memory,
			Settings: s.Settings, Extensions: s.Extensions,
		},
		Archive: archiveJSON{
			Store: s.Backup.Store, RestoreFrom: s.Restore.From, RestoreUntil: s.Restore.Until,
			CopyEvery: s.Backup.CopyEvery, Keep: s.Backup.Keep, Hold: s.Backup.Hold,
			Credentials: s.Backup.Credentials, Key: s.Backup.Key, Authority: s.Backup.Authority,
		},
		Reads:        readsJSON{MaxLag: s.Reads.MaxLag},
		Replica:      replicaJSON{Instances: s.Replica.Instances, Endpoint: s.Replica.Endpoint, WriteName: s.Replica.WriteName},
		Timing:       timingJSON{PrimaryLost: s.Timing.PrimaryLost, ReplaceAfter: s.Timing.ReplaceAfter, RebuildEvery: s.Timing.RebuildEvery, RecoverAfter: s.Timing.RecoverAfter},
		App:          appJSON{PasswordSecret: s.Password},
		Certificates: certificatesJSON{Issuer: issuerJSON{Name: s.Issuer.Name, Kind: kind}},
		Kubernetes:   kubernetesJSON{Namespace: p.Metadata.Namespace, Image: image, SpreadOver: s.SpreadOver, ServiceAccountName: s.ServiceAccountName},
	}
	return json.Marshal(c)
}

type configJSON struct {
	Name         string           `json:"name"`
	Endpoint     string           `json:"endpoint,omitempty"`
	New          bool             `json:"new"`
	Instances    int              `json:"instances,omitempty"`
	Recover      recoverJSON      `json:"recover"`
	Postgres     postgresJSON     `json:"postgres"`
	Archive      archiveJSON      `json:"archive"`
	Reads        readsJSON        `json:"reads"`
	Replica      replicaJSON      `json:"replica"`
	Timing       timingJSON       `json:"timing"`
	App          appJSON          `json:"app"`
	Certificates certificatesJSON `json:"certificates"`
	Kubernetes   kubernetesJSON   `json:"kubernetes"`
}

type recoverJSON struct {
	Question string   `json:"question,omitempty"`
	Lost     []string `json:"lost,omitempty"`
	By       string   `json:"by,omitempty"`
}

type postgresJSON struct {
	Image        string            `json:"image,omitempty"`
	Storage      string            `json:"storage,omitempty"`
	StorageClass string            `json:"storageClass,omitempty"`
	CPU          string            `json:"cpu,omitempty"`
	Memory       string            `json:"memory,omitempty"`
	Settings     map[string]string `json:"settings,omitempty"`
	Extensions   []string          `json:"extensions,omitempty"`
}

type archiveJSON struct {
	Store        string   `json:"store,omitempty"`
	RestoreFrom  []string `json:"restoreFrom,omitempty"`
	RestoreUntil string   `json:"restoreUntil,omitempty"`
	CopyEvery    string   `json:"copyEvery,omitempty"`
	Keep         string   `json:"keep,omitempty"`
	Hold         string   `json:"hold,omitempty"`
	Credentials  string   `json:"credentials,omitempty"`
	Key          string   `json:"key,omitempty"`
	Authority    string   `json:"authority,omitempty"`
}

type readsJSON struct {
	MaxLag string `json:"maxLag,omitempty"`
}

type replicaJSON struct {
	Instances int    `json:"instances,omitempty"`
	Endpoint  string `json:"endpoint,omitempty"`
	WriteName string `json:"writeName,omitempty"`
}

type timingJSON struct {
	PrimaryLost  string `json:"primaryLost,omitempty"`
	ReplaceAfter string `json:"replaceAfter,omitempty"`
	RebuildEvery string `json:"rebuildEvery,omitempty"`
	RecoverAfter string `json:"recoverAfter,omitempty"`
}

type appJSON struct {
	PasswordSecret string `json:"passwordSecret,omitempty"`
}

type certificatesJSON struct {
	Issuer issuerJSON `json:"issuer"`
}

type issuerJSON struct {
	Name string `json:"name,omitempty"`
	Kind string `json:"kind,omitempty"`
}

type kubernetesJSON struct {
	Namespace          string `json:"namespace,omitempty"`
	Image              string `json:"image,omitempty"`
	SpreadOver         string `json:"spreadOver,omitempty"`
	ServiceAccountName string `json:"serviceAccountName,omitempty"`
}
