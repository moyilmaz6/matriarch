// Package config is the desired state of one database, as a Postgres object's spec holds it, with its defaults and what it refuses.
package config

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/settings"
)

var ErrInvalid = errors.New("invalid config")

// maxName leaves room for the longest name made from it inside one DNS label.
const (
	maxName   = 40
	minMemory = 256 << 20
)

var (
	nameShape      = regexp.MustCompile(`^[a-z]([a-z0-9-]{0,38}[a-z0-9])?$`)
	subdomainShape = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`)
	cpuShape       = regexp.MustCompile(`^([1-9][0-9]*m|[1-9][0-9]*(\.[0-9]+)?|0\.[0-9]*[1-9][0-9]*)$`)
)

// Config is the one desired state of a cluster. Everything not set takes its strict default. Name is for people, names and labels; the cluster's identity is minted by its founding and lives in its place and its log, never here.
type Config struct {
	Name string `json:"name"`
	// Endpoint names the endpoint the cluster serves; empty means its own name.
	Endpoint     string       `json:"endpoint"`
	New          bool         `json:"new"`
	Instances    int          `json:"instances"`
	Recover      Recover      `json:"recover"`
	Postgres     Postgres     `json:"postgres"`
	Archive      Archive      `json:"archive"`
	Reads        Reads        `json:"reads"`
	Replica      Replica      `json:"replica"`
	Timing       Timing       `json:"timing"`
	App          App          `json:"app"`
	Certificates Certificates `json:"certificates"`
	Kubernetes   Kubernetes   `json:"kubernetes"`
}

// Recover declares the members a human states are gone after a majority of disks is lost, and who says so; it asks for a recovery founding.
type Recover struct {
	Lost []string `json:"lost"`
	By   string   `json:"by"`
}

type Postgres struct {
	Image        string `json:"image"`
	Storage      Size   `json:"storage"`
	StorageClass string `json:"storageClass"`
	// CPU and Memory are what every member gets, as both its request and its limit.
	CPU      string            `json:"cpu"`
	Memory   Size              `json:"memory"`
	Settings map[string]string `json:"settings"`
	// Extensions are the extensions Postgres does not trust that admin may install.
	Extensions []string `json:"extensions"`
}

// Timing holds the three timings that are settings; every other timer follows from PrimaryLost in rendered.TimersOf.
type Timing struct {
	PrimaryLost  Duration `json:"primaryLost"`
	ReplaceAfter Duration `json:"replaceAfter"`
	RebuildEvery Duration `json:"rebuildEvery"`
}

const (
	MinPrimaryLost  = 2 * time.Second
	MaxPrimaryLost  = 30 * time.Second
	MinReplaceAfter = 30 * time.Second
	MaxReplaceAfter = 24 * time.Hour
	MinRebuildEvery = 30 * time.Second
	MaxRebuildEvery = 90 * 24 * time.Hour
)

// App: PasswordSecret names the Secret whose key "password" is the admin password.
type App struct {
	PasswordSecret string `json:"passwordSecret"`
}

// Certificates: Issuer is the cert-manager issuer every certificate of the cluster comes from.
type Certificates struct {
	Issuer Issuer `json:"issuer"`
}

// Issuer names a cert-manager issuer; Kind is IssuerKind or ClusterIssuerKind.
type Issuer struct {
	Name string `json:"name"`
	Kind string `json:"kind"`
}

const (
	IssuerKind        = "Issuer"
	ClusterIssuerKind = "ClusterIssuer"
)

// Kubernetes is where the controller places the cluster; only the controller needs it.
type Kubernetes struct {
	Namespace string `json:"namespace"`
	Image     string `json:"image"`
	// SpreadOver is the node label the members spread over.
	SpreadOver string `json:"spreadOver"`
	// ServiceAccountName is the ServiceAccount the pods that reach the store run as, their own identity there when no credentials Secret is named; Matriarch does not make it.
	ServiceAccountName string `json:"serviceAccountName"`
}

type Archive struct {
	Store        string   `json:"store"`
	RestoreFrom  []string `json:"restoreFrom"`
	RestoreUntil Time     `json:"restoreUntil"`
	CopyEvery    Duration `json:"copyEvery"`
	Keep         Duration `json:"keep"`
	Hold         Size     `json:"hold"`
	// Credentials names the Secret whose AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and AWS_SESSION_TOKEN reach every pod as files in a mounted directory, read when they are used.
	Credentials string `json:"credentials"`
	// Key names the Secret whose key file seals all the store holds; Authority names the Secret whose ca.crt a store behind a private certificate authority is checked against.
	Key       string `json:"key"`
	Authority string `json:"authority"`
}

// Reads: MaxLag is how far behind an instance may judge itself and still serve reads.
type Reads struct {
	MaxLag Duration `json:"maxLag"`
}

// Replica makes the config a replica install: Instances read replicas of the home endpoint Endpoint, which replay its log from the store; WriteName is the home region's write name as this region reaches it, which this region's write name points at.
type Replica struct {
	Instances int    `json:"instances"`
	Endpoint  string `json:"endpoint"`
	WriteName string `json:"writeName"`
}

// Replicas is whether the config is a replica install.
func (c Config) Replicas() bool { return c.Replica.Instances > 0 }

type Duration struct{ time.Duration }

func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(d.String()) }

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	parsed, err := time.ParseDuration(s)
	d.Duration = parsed
	return err
}

// Time is a moment written in RFC 3339, with fractions of a second when needed; zero when unset.
type Time struct{ time.Time }

func (t Time) MarshalJSON() ([]byte, error) { return json.Marshal(t.Format(time.RFC3339Nano)) }

func (t *Time) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	parsed, err := time.Parse(time.RFC3339Nano, s)
	t.Time = parsed
	return err
}

// Size is an amount of bytes written like 10Gi, in Ki, Mi, Gi or Ti.
type Size struct{ Bytes int64 }

var units = []struct {
	suffix string
	bytes  int64
}{{"Ki", 1 << 10}, {"Mi", 1 << 20}, {"Gi", 1 << 30}, {"Ti", 1 << 40}}

func ParseSize(s string) (Size, error) {
	for _, u := range units {
		if n, ok := strings.CutSuffix(s, u.suffix); ok {
			v, err := strconv.ParseInt(n, 10, 64)
			if err != nil || v <= 0 || v > math.MaxInt64/u.bytes {
				return Size{}, fmt.Errorf("size %q: a positive whole number of %s", s, u.suffix)
			}
			return Size{v * u.bytes}, nil
		}
	}
	return Size{}, fmt.Errorf("size %q: use Ki, Mi, Gi or Ti", s)
}

func (s Size) String() string {
	for i := len(units) - 1; i >= 0; i-- {
		if s.Bytes%units[i].bytes == 0 {
			return strconv.FormatInt(s.Bytes/units[i].bytes, 10) + units[i].suffix
		}
	}
	return strconv.FormatInt(s.Bytes, 10)
}

func (s Size) MarshalJSON() ([]byte, error) { return json.Marshal(s.String()) }

func (s *Size) UnmarshalJSON(b []byte) error {
	var text string
	if err := json.Unmarshal(b, &text); err != nil {
		return err
	}
	parsed, err := ParseSize(text)
	*s = parsed
	return err
}

// numbered is the longest ending ClusterName gives a name, which every name leaves room for.
const numbered = "-99"

// ClusterName names the config's cluster n: the first is the config's own name, every later one the name with its number.
func ClusterName(name string, n int) string {
	if n <= 1 {
		return name
	}
	return name + "-" + strconv.Itoa(n)
}

// EndpointName is the endpoint the cluster serves: the application's names, password and authority; a replica install serves the home endpoint in its region.
func (c Config) EndpointName() string {
	if c.Replicas() {
		return c.Replica.Endpoint
	}
	if c.Endpoint != "" {
		return c.Endpoint
	}
	return c.Name
}

// DefaultImage is the official Postgres image the members run in, pinned.
const DefaultImage = "postgres:19.0"

func Default() Config {
	return Config{
		Instances: 3,
		Postgres:  Postgres{Image: DefaultImage, Storage: Size{10 << 30}, CPU: "1", Memory: Size{2 << 30}},
		Archive: Archive{
			CopyEvery: Duration{24 * time.Hour},
			Keep:      Duration{7 * 24 * time.Hour},
			Hold:      Size{3 << 30},
		},
		Reads:        Reads{MaxLag: Duration{10 * time.Second}},
		Timing:       Timing{PrimaryLost: Duration{4 * time.Second}, ReplaceAfter: Duration{30 * time.Minute}, RebuildEvery: Duration{7 * 24 * time.Hour}},
		Certificates: Certificates{Issuer: Issuer{Kind: IssuerKind}},
		Kubernetes:   Kubernetes{SpreadOver: "topology.kubernetes.io/zone"},
	}
}

// Parse reads a config over the defaults and refuses unknown fields.
func Parse(data []byte) (Config, error) {
	c := Default()
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return Config{}, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	return c, c.Validate()
}

func (c Config) Validate() error {
	var errs []error
	if !nameShape.MatchString(c.Name) {
		errs = append(errs, fmt.Errorf("name is a DNS label of at most %d characters, not %q", maxName, c.Name))
	}
	if c.Endpoint != "" && !nameShape.MatchString(c.Endpoint) {
		errs = append(errs, fmt.Errorf("endpoint is a DNS label of at most %d characters, not %q", maxName, c.Endpoint))
	}
	if !cpuShape.MatchString(c.Postgres.CPU) {
		errs = append(errs, fmt.Errorf("postgres.cpu is a number of cores like 2 or 500m, not %q", c.Postgres.CPU))
	}
	if c.Postgres.Memory.Bytes < minMemory {
		errs = append(errs, fmt.Errorf("postgres.memory is at least %d bytes, not %d", minMemory, c.Postgres.Memory.Bytes))
	}
	errs = append(errs, settings.Refuse(c.Postgres.Settings)...)
	errs = append(errs, refuseExtensions(c.Postgres.Extensions)...)
	if c.Instances != 1 && c.Instances != 3 && c.Instances != 5 {
		errs = append(errs, fmt.Errorf("instances is 1, or 3 or 5, not %d", c.Instances))
	}
	if c.Instances == 1 && len(c.Recover.Lost) > 0 {
		errs = append(errs, errors.New("one instance has no bad day: instances 1 cannot go with recover"))
	}
	if len(c.Name)+len(numbered) > cluster.MaxFollowerName {
		errs = append(errs, fmt.Errorf("name is at most %d characters, so a following's slot holds the name of each cluster a change founds, the name with %q, not %d", cluster.MaxFollowerName-len(numbered), numbered, len(c.Name)))
	}
	if c.Archive.Store == "" {
		errs = append(errs, errors.New("archive.store is required"))
	}
	if c.Archive.Key == "" {
		errs = append(errs, errors.New("archive.key names the Secret that holds the key file; without a key Matriarch does not start"))
	}
	if c.App.PasswordSecret == "" {
		errs = append(errs, errors.New("app.passwordSecret names the Secret that holds the admin password; Matriarch makes none"))
	}
	if c.Certificates.Issuer.Name == "" {
		errs = append(errs, errors.New("certificates.issuer.name names the cert-manager issuer the certificates come from; Matriarch makes none"))
	}
	if k := c.Certificates.Issuer.Kind; k != IssuerKind && k != ClusterIssuerKind {
		errs = append(errs, fmt.Errorf("certificates.issuer.kind is %s or %s, not %q", IssuerKind, ClusterIssuerKind, k))
	}
	for _, from := range c.Archive.RestoreFrom {
		if !folderShape(from) {
			errs = append(errs, fmt.Errorf("archive.restoreFrom names folders, a store's URL and a cluster's identity: <store>/<cluster id>, not %q", from))
		}
	}
	if !c.Archive.RestoreUntil.IsZero() && (!c.New || len(c.Archive.RestoreFrom) == 0) {
		errs = append(errs, errors.New("archive.restoreUntil goes back in time into a new cluster: it needs new and archive.restoreFrom"))
	}
	if p := c.Timing.PrimaryLost.Duration; p < MinPrimaryLost || p > MaxPrimaryLost {
		errs = append(errs, fmt.Errorf("timing.primaryLost is from %s to %s, not %s", MinPrimaryLost, MaxPrimaryLost, c.Timing.PrimaryLost))
	}
	if r := c.Timing.ReplaceAfter.Duration; r < MinReplaceAfter || r > MaxReplaceAfter {
		errs = append(errs, fmt.Errorf("timing.replaceAfter is from %s to %s, not %s", MinReplaceAfter, MaxReplaceAfter, c.Timing.ReplaceAfter))
	}
	if r := c.Timing.RebuildEvery.Duration; r < MinRebuildEvery || r > MaxRebuildEvery {
		errs = append(errs, fmt.Errorf("timing.rebuildEvery is from %s to %s, not %s", MinRebuildEvery, MaxRebuildEvery, c.Timing.RebuildEvery))
	}
	if len(c.Recover.Lost) > 0 && c.Recover.By == "" {
		errs = append(errs, errors.New("recover.by says who declares the lost members"))
	}
	if slices.Contains(c.Recover.Lost, "") || len(slices.Compact(slices.Sorted(slices.Values(c.Recover.Lost)))) != len(c.Recover.Lost) {
		errs = append(errs, errors.New("recover.lost names each member once"))
	}
	if len(c.Recover.Lost) > 0 && c.New {
		errs = append(errs, errors.New("recover.lost recovers a cluster that exists: it cannot go with new"))
	}
	if c.Reads.MaxLag.Duration <= 0 {
		errs = append(errs, fmt.Errorf("reads.maxLag is above zero, not %s", c.Reads.MaxLag))
	}
	if c.Replicas() {
		errs = append(errs, c.validateReplica()...)
	} else if c.Replica != (Replica{}) {
		errs = append(errs, errors.New("replica.endpoint and replica.writeName go with replica.instances, which makes a replica install"))
	}
	if c.Instances != 1 && c.Archive.Hold.Bytes >= c.Postgres.Storage.Bytes/2 {
		errs = append(errs, fmt.Errorf("archive.hold is under half of postgres.storage, not %s of %s", c.Archive.Hold, c.Postgres.Storage))
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	return nil
}

// folderShape is a store's URL, http(s)://host[:port]/bucket[/prefix], with a cluster's identity as its last path element.
func folderShape(place string) bool {
	store, _, ok := cluster.FolderOf(place)
	if !ok {
		return false
	}
	u, err := url.Parse(store)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" && strings.Trim(u.Path, "/") != ""
}

// extensionShape is an extension's name as Postgres takes it, which also names its control file.
var extensionShape = regexp.MustCompile(`^[A-Za-z0-9_]+(-[A-Za-z0-9_]+)*$`)

func refuseExtensions(names []string) []error {
	var errs []error
	for i, name := range names {
		switch {
		case !extensionShape.MatchString(name):
			errs = append(errs, fmt.Errorf("postgres.extensions: %q is not an extension's name", name))
		case slices.Contains(names[:i], name):
			errs = append(errs, fmt.Errorf("postgres.extensions: %s is listed more than once", name))
		}
	}
	return errs
}

func (c Config) validateReplica() []error {
	var errs []error
	if c.Endpoint != "" {
		errs = append(errs, errors.New("a replica install names the endpoint it serves in replica.endpoint, not in endpoint"))
	}
	if e := c.Replica.Endpoint; !nameShape.MatchString(e) {
		errs = append(errs, fmt.Errorf("a replica install needs replica.endpoint, the home endpoint's name, which it serves in its own region: a DNS label of at most %d characters, not %q", maxName, e))
	}
	switch w := c.Replica.WriteName; w {
	case "":
		errs = append(errs, errors.New("a replica install needs replica.writeName, the home region's write name as this region reaches it"))
	case c.Replica.Endpoint, c.Replica.Endpoint + "-read":
		errs = append(errs, fmt.Errorf("replica.writeName is the home region's write name, not %s, which is this region's own and would point at itself", w))
	}
	if n := c.Replica.Instances; n < 1 || n > cluster.MaxReplicas {
		errs = append(errs, fmt.Errorf("replica.instances is from 1 to %d, not %d", cluster.MaxReplicas, n))
	}
	if c.New || len(c.Recover.Lost) > 0 {
		errs = append(errs, errors.New("a replica install founds nothing: it cannot go with new or recover"))
	}
	return errs
}

// SpreadLabels are the node labels the members may spread over.
var SpreadLabels = []string{"topology.kubernetes.io/zone", "topology.kubernetes.io/region", "kubernetes.io/hostname"}

// ValidateKubernetes is what the controller needs on top of Validate: kubernetes.namespace, kubernetes.image, kubernetes.spreadOver and kubernetes.serviceAccountName.
func (c Config) ValidateKubernetes() error {
	var errs []error
	if c.Kubernetes.Namespace == "" {
		errs = append(errs, errors.New("kubernetes.namespace is required"))
	}
	if c.Kubernetes.Image == "" {
		errs = append(errs, errors.New("kubernetes.image is required"))
	}
	if !slices.Contains(SpreadLabels, c.Kubernetes.SpreadOver) {
		errs = append(errs, fmt.Errorf("kubernetes.spreadOver is one of %s, not %q", strings.Join(SpreadLabels, ", "), c.Kubernetes.SpreadOver))
	}
	if name := c.Kubernetes.ServiceAccountName; name != "" && (len(name) > 253 || !subdomainShape.MatchString(name)) {
		errs = append(errs, fmt.Errorf("kubernetes.serviceAccountName is a DNS-1123 subdomain of at most 253 characters, not %q", name))
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	return nil
}

// Fingerprint names a config by its bytes as handed over: the hex SHA-256 the status reports as config.
func Fingerprint(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
