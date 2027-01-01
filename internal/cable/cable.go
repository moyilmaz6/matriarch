// Package cable carries data between Postgres and the store.
package cable

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/s3"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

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

type Postgres interface {
	SegmentSize(ctx context.Context) (uint64, error)
	Flushed(ctx context.Context) (cluster.Position, error)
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

type Backup struct {
	Start  cluster.Position
	System uint64
}

type BackupEnd struct {
	Term  cluster.Term
	End   cluster.Position
	Label []byte
}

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
	ErrNotInPlace  = errors.New("not in the place")
	ErrDiffers     = errors.New("the place holds other bytes under that name")
	ErrBadCopy     = errors.New("the copy itself is bad")
	ErrNoChecksums = errors.New("the disk keeps no data checksums, so a copy cannot check its pages")
	ErrTablespaces = errors.New("the disk holds tablespaces, which a copy does not carry")
	ErrStopped     = errors.New("the folder's cluster stopped for good")
)

const (
	stoppedMarker = "stopped.json"
	openedMarker  = "opened.json"
)

type Cable struct {
	cfg       Config
	pg        Postgres
	log       *slog.Logger
	manifests manifests
	sealers   sealers
	inFlight  inFlight
	stopped   stopped
	supersede supersession
	now       chan struct{}
	ahead     atomic.Pointer[base]
}

func New(cfg Config, pg Postgres, log *slog.Logger) *Cable {
	return &Cable{
		cfg: cfg, pg: pg, log: log.With("component", "cable"),
		manifests: manifests{read: map[string]named{}}, sealers: sealers{read: map[string]seal.KeyID{}},
		now:      make(chan struct{}, 1),
		inFlight: inFlight{writes: map[seal.KeyID]int{}},
	}
}

func (c *Cable) store(store string) (*seal.Store, error) {
	p, err := s3.ParsePlace(store)
	if err != nil {
		return nil, err
	}
	return seal.New(s3.New(p, c.cfg.Credentials, roots(c.cfg.Roots)), c.cfg.Keys), nil
}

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

func unopened(err error) bool {
	return errors.Is(err, seal.ErrTampered) || errors.Is(err, seal.ErrNotOurKey)
}

func moment(t time.Time) cluster.Moment { return cluster.Moment(t.UnixMicro()) }

func roots(of func() *x509.CertPool) *x509.CertPool {
	if of == nil {
		return nil
	}
	return of()
}
