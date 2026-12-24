// Package cable carries data between Postgres and the store: it ships the log (WAL), takes copies (base backups), fills empty disks from them and deletes what no kept copy needs. It decides nothing for the cluster.
package cable

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/s3"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

// Config gives the store, its credentials and the keys, read at each use, the roots an https store is checked against (nil for the binary's own), and Data, the data directory a copy is read from; Folder is the cluster whose folder in the store is its own, empty while none is, Self files notes and proofs, Identity and Founded read a folder's markers for the writer, CopyEvery paces the writer's copies, and Keep is how long a copy is kept, and a stopped folder from its stop.
type Config struct {
	Store       func() string
	Folder      func(ctx context.Context) (cluster.ClusterID, error)
	Data        string
	Credentials aws.CredentialsProvider
	Keys        func() (seal.Keys, error)
	Roots       func() *x509.CertPool
	Self        cluster.MemberID
	Identity    func(ctx context.Context, id cluster.ClusterID) (cluster.Identity, error)
	Founded     func(ctx context.Context, id cluster.ClusterID) (cluster.Founded, error)
	CopyEvery   time.Duration
	Keep        time.Duration
}

// Postgres is the half of the cable that runs Postgres's own tools.
type Postgres interface {
	SegmentSize(ctx context.Context) (uint64, error)
	// Flushed is how far the log is on this disk; nothing past it is shipped, whatever the fact says.
	Flushed(ctx context.Context) (cluster.Position, error)
	// LogBytes is the log of history number from from to to, which lie in one segment; it is fs.ErrNotExist once Postgres let it go.
	LogBytes(ctx context.Context, number cluster.Term, from, to cluster.Position) ([]byte, error)
	History(ctx context.Context, number cluster.Term) ([]byte, error)
	Release(ctx context.Context, upTo cluster.Position) error
	BeginBackup(ctx context.Context) (Backup, error)
	EndBackup(ctx context.Context) (BackupEnd, error)
	Empty(ctx context.Context) error
	Placed(ctx context.Context, control []byte) error
	Replay(ctx context.Context, place string, highest cluster.Term, point cluster.Point, hold bool) error
	Discard(ctx context.Context) error
}

// Backup is what Postgres says when a backup begins: the log position it starts at and the system it belongs to.
type Backup struct {
	Start  cluster.Position
	System uint64
}

// BackupEnd is what Postgres says when a backup ends: the history number and position its log ends at, and the backup label.
type BackupEnd struct {
	Term  cluster.Term
	End   cluster.Position
	Label []byte
}

// BadPage is a page whose checksum failed while a copy was read; it is reported and filed as the copy's note.
type BadPage struct {
	Copy, Path string
	Block      uint64
	Why        string
}

const (
	BlockSize = 256 << 10
	PackSize  = 32 << 20

	shipEvery = time.Second
	copyRetry = time.Minute
	fetchers  = 16
	uploads   = 4
	maxRange  = 16 << 20
)

var (
	ErrNotInPlace = errors.New("not in the place")
	ErrDiffers    = errors.New("the place holds other bytes under that name")
	// ErrBadCopy is what a fill wraps when the copy itself is at fault: a block does not match its manifest.
	ErrBadCopy     = errors.New("the copy itself is bad")
	ErrNoChecksums = errors.New("the disk keeps no data checksums, so a copy cannot check its pages")
	ErrTablespaces = errors.New("the disk holds tablespaces, which a copy does not carry")
	ErrStopped     = errors.New("the folder's cluster stopped for good")
)

// stoppedMarker is the name of a folder's "stopped here" marker, which the cluster writes and the cable only sees listed.
const stoppedMarker = "stopped.json"

// Cable carries data between the cluster and the store; s3.ErrUnreachable surfaces as cluster.ErrUnreachable.
type Cable struct {
	cfg       Config
	pg        Postgres
	log       *slog.Logger
	manifests manifests
	sealers   sealers
	inFlight  inFlight
	stopped   stopped
	supersede supersession
}

func New(cfg Config, pg Postgres, log *slog.Logger) *Cable {
	return &Cable{
		cfg: cfg, pg: pg, log: log.With("component", "cable"),
		manifests: manifests{read: map[string]named{}}, sealers: sealers{read: map[string]seal.KeyID{}},
		inFlight: inFlight{writes: map[seal.KeyID]int{}},
	}
}

// store is the client of a store, whose keys are relative to its path.
func (c *Cable) store(store string) (*seal.Store, error) {
	p, err := s3.ParsePlace(store)
	if err != nil {
		return nil, err
	}
	return seal.New(s3.New(p, c.cfg.Credentials, roots(c.cfg.Roots)), c.cfg.Keys), nil
}

// client is the client of a folder's place, <store>/<cluster id>: every key is inside the folder, and sealed by its name in the store.
func (c *Cable) client(place string) (*seal.Store, error) {
	store, id, ok := cluster.FolderOf(place)
	if !ok {
		return nil, fmt.Errorf("place %q: want <store>/<cluster id>", place)
	}
	client, err := c.store(store)
	if err != nil {
		return nil, err
	}
	return client.In(string(id)), nil
}

// place is the folder's place given, the cluster's own folder when empty; with no folder its own yet, the store holds no copy for it.
func (c *Cable) place(ctx context.Context, place string) (string, error) {
	if place != "" {
		return place, nil
	}
	id, err := c.cfg.Folder(ctx)
	if err != nil {
		return "", failed(err)
	}
	if id == "" {
		return "", fmt.Errorf("the cluster has no folder in %s yet: %w", c.cfg.Store(), cluster.ErrNoCopy)
	}
	return cluster.Folder(c.cfg.Store(), id), nil
}

func failed(err error) error {
	if errors.Is(err, s3.ErrUnreachable) && !errors.Is(err, cluster.ErrUnreachable) {
		return fmt.Errorf("%w: %w", cluster.ErrUnreachable, err)
	}
	return err
}

func notInPlace(err error) error {
	if errors.Is(err, s3.ErrNotFound) {
		return fmt.Errorf("%w: %w", ErrNotInPlace, err)
	}
	return err
}

// unopened is an object the keys do not open: altered, not sealed, or sealed with a key the key file does not hold.
func unopened(err error) bool {
	return errors.Is(err, seal.ErrTampered) || errors.Is(err, seal.ErrNotOurKey)
}

func moment(t time.Time) cluster.Moment { return cluster.Moment(t.UnixMicro()) }

// roots is the pool an https store is checked against now: nil, the binary's own, when none is given.
func roots(of func() *x509.CertPool) *x509.CertPool {
	if of == nil {
		return nil
	}
	return of()
}
