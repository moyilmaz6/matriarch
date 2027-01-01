// Package place reads and writes the markers a cluster keeps in its folder of the store.
package place

import (
	"bytes"
	"cmp"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/moyilmaz6/matriarch/internal/chain"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/s3"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

var (
	ErrOtherCluster = errors.New("the place belongs to another cluster")
	errRewrites     = errors.New("nothing new is made in it")
)

const (
	foundingsDir = "foundings/"
	identityKey  = "identity.json"
	foundedKey   = "founded.json"
	lossKey      = "loss.json"
	openedKey    = "opened.json"
	stoppedKey   = "stopped.json"
	nextKey      = "next.json"
	namesDir     = "names/"
	onceKey      = "written-once"
)

type Config struct {
	Places      func() Places
	Running     func() cluster.ClusterID
	Credentials aws.CredentialsProvider
	Keys        func() (seal.Keys, error)
	Roots       func() *x509.CertPool
	Major       int
}

type Places struct {
	Store       string
	RestoreFrom []string
	Mark        string
	Name        string
	Endpoint    string
	Built       bool
	Image       string
}

type Listing interface {
	Holds(ctx context.Context, place string, until cluster.Moment) (cluster.Holds, error)
	History(ctx context.Context, place string, number cluster.Term) ([]byte, error)
}

type Place struct {
	cfg     Config
	listing Listing
	log     *slog.Logger

	mu     sync.Mutex
	said   map[string]bool
	proven bool
}

func New(cfg Config, listing Listing, log *slog.Logger) *Place {
	return &Place{cfg: cfg, listing: listing, log: log.With("component", "place"), said: map[string]bool{}}
}

func (p *Place) warnOnce(key, msg string, args ...any) {
	p.mu.Lock()
	said := p.said[key]
	p.said[key] = true
	p.mu.Unlock()
	if !said {
		p.log.Warn(msg, args...)
	}
}

func (p *Place) client(store string) (*seal.Store, error) {
	parsed, err := s3.ParsePlace(store)
	if err != nil {
		return nil, err
	}
	return seal.New(s3.New(parsed, p.cfg.Credentials, p.roots()), p.cfg.Keys), nil
}

func (p *Place) folder(place string) (*seal.Store, cluster.ClusterID, error) {
	store, id, ok := cluster.FolderOf(place)
	if !ok {
		return nil, "", fmt.Errorf("place %q: want <store>/<cluster id>", place)
	}
	c, err := p.client(store)
	if err != nil {
		return nil, "", err
	}
	return c.In(string(id)), id, nil
}

func failed(err error) error {
	if errors.Is(err, s3.ErrUnreachable) && !errors.Is(err, cluster.ErrUnreachable) {
		return fmt.Errorf("%w: %w", cluster.ErrUnreachable, err)
	}
	return err
}

func claimKey(mark string) string { return foundingsDir + mark + ".json" }

// Read is everything the records of the store say, each read once.
func (p *Place) Read(ctx context.Context) (chain.Records, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return chain.Records{}, err
	}
	r := chain.Records{Of: map[cluster.ClusterID]chain.Record{}}
	if r.Births, r.Shut, err = p.claims(ctx, c); err != nil {
		return r, err
	}
	if r.Names, err = p.names(ctx, c); err != nil {
		return r, err
	}
	var mu sync.Mutex
	var reads sync.WaitGroup
	var read func(id cluster.ClusterID)
	read = func(id cluster.ClusterID) {
		mu.Lock()
		defer mu.Unlock()
		if _, has := r.Of[id]; has || id == "" {
			return
		}
		r.Of[id] = chain.Record{}
		reads.Go(func() {
			of := record(ctx, c, id)
			mu.Lock()
			r.Of[id] = of
			mu.Unlock()
			read(of.End.HandedTo)
		})
	}
	read(p.running())
	for _, b := range r.Births {
		read(b.Cluster)
	}
	reads.Wait()
	return r, nil
}

func record(ctx context.Context, c *seal.Store, id cluster.ClusterID) chain.Record {
	folder := c.In(string(id))
	var of chain.Record
	var opened cluster.Opened
	var next cluster.Stopped
	var errs [5]error
	of.Birth, errs[0] = readJSON[cluster.Identity](ctx, folder, identityKey)
	of.Founded, errs[1] = readJSON[cluster.Founded](ctx, folder, foundedKey)
	opened, errs[2] = readJSON[cluster.Opened](ctx, folder, openedKey)
	of.End, errs[3] = readJSON[cluster.Stopped](ctx, folder, stoppedKey)
	next, errs[4] = readJSON[cluster.Stopped](ctx, folder, nextKey)
	if errors.Is(errs[3], seal.ErrNotOurKey) || errors.Is(errs[3], seal.ErrTampered) {
		of.End.Cluster = id
	}
	of.Opened, of.Next, of.Err = opened.Cluster != "", next.HandedTo, failed(errors.Join(errs[:]...))
	return of
}

func (p *Place) running() cluster.ClusterID {
	if p.cfg.Running == nil {
		return ""
	}
	return p.cfg.Running()
}

// own is the line that ends in the cluster's own database, and the database its claim names.
func (p *Place) own(r chain.Records) (line []cluster.Identity, claimed cluster.ClusterID, err error) {
	places, running := p.cfg.Places(), p.running()
	claim, made := r.Births[places.Mark]
	if made && claim.Empty() && running == "" {
		return nil, "", r.Shut
	}
	if claim.FromCluster == running {
		running = ""
	}
	line, err = r.Own(chain.Named{Endpoint: places.Endpoint, Name: places.Name, Built: places.Built, Claimed: claim.Cluster, Has: running})
	return line, claim.Cluster, err
}

func last(line []cluster.Identity) cluster.ClusterID {
	if len(line) == 0 {
		return ""
	}
	return line[len(line)-1].Cluster
}

func (p *Place) Folder(ctx context.Context) (cluster.ClusterID, error) {
	r, err := p.Read(ctx)
	if err != nil {
		return "", err
	}
	line, _, err := p.own(r)
	return last(line), failed(err)
}

func (p *Place) Identity(ctx context.Context, id cluster.ClusterID) (cluster.Identity, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return cluster.Identity{}, err
	}
	identity, err := readJSON[cluster.Identity](ctx, c.In(string(id)), identityKey)
	return identity, failed(err)
}

func (p *Place) Founded(ctx context.Context, id cluster.ClusterID) (cluster.Founded, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return cluster.Founded{}, err
	}
	f, err := readJSON[cluster.Founded](ctx, c.In(string(id)), foundedKey)
	return f, failed(err)
}

func (p *Place) proveWrittenOnce(ctx context.Context) error {
	p.mu.Lock()
	proven := p.proven
	p.mu.Unlock()
	if proven {
		return nil
	}
	store := p.cfg.Places().Store
	c, err := p.client(store)
	if err != nil {
		return err
	}
	for range 2 {
		switch err := c.PutRaw(ctx, onceKey, []byte(onceKey), s3.IfAbsent); {
		case errors.Is(err, s3.ErrExists):
			p.mu.Lock()
			p.proven = true
			p.mu.Unlock()
			return nil
		case err != nil:
			return fmt.Errorf("check that the storage never writes a file twice: %w", failed(err))
		}
	}
	return fmt.Errorf("%w: the storage at %s lets a file that is already there be written again, so nothing kept in it is safe. Use storage that supports conditional writes (If-None-Match)", errRewrites, store)
}

func (p *Place) State(ctx context.Context) (cluster.PlaceState, error) {
	unsafe := p.proveWrittenOnce(ctx)
	r, err := p.Read(ctx)
	var line []cluster.Identity
	var claimed cluster.ClusterID
	if err == nil {
		line, claimed, err = p.own(r)
	}
	id := last(line)
	if err != nil || id == "" {
		switch {
		case errors.Is(unsafe, errRewrites):
			return cluster.PlaceState{Refused: unsafe.Error()}, nil
		case unsafe != nil:
			return cluster.PlaceState{}, unsafe
		}
	}
	switch err = cmp.Or(err, r.Of[id].Err); {
	case errors.Is(err, seal.ErrNotOurKey):
		return cluster.PlaceState{Refused: fmt.Sprintf("the store was not founded with this key: %v", err)}, nil
	case err != nil:
		return cluster.PlaceState{}, failed(err)
	case id == "":
		return cluster.PlaceState{Reachable: true}, nil
	}
	state := r.State(line)
	state.Claimed = claimed
	if state.Holds, err = p.Holds(ctx, id); err != nil {
		return cluster.PlaceState{}, err
	}
	switch {
	case !errors.Is(unsafe, errRewrites):
	case state.Founded.Empty():
		return cluster.PlaceState{Refused: unsafe.Error()}, nil
	default:
		state.Unsafe = unsafe.Error()
	}
	return state, nil
}

// Stored is what the store holds of everything a rebuild can start from.
func (p *Place) Stored(ctx context.Context, left cluster.Left) ([]cluster.Source, error) {
	var sources []cluster.Source
	for _, from := range left.From {
		s, lineage, err := p.source(ctx, cluster.Folder(p.cfg.Places().Store, from.Cluster), 0)
		if err != nil {
			return nil, failed(fmt.Errorf("source %s: %w", from.Cluster, err))
		}
		s.Reach, _ = left.Holds(s.Cluster, s.History, lineage)
		sources = append(sources, s)
	}
	return sources, nil
}

func (p *Place) Sources(ctx context.Context, until cluster.Moment) ([]cluster.Source, error) {
	places := p.cfg.Places()
	r, err := p.Read(ctx)
	if err != nil {
		return nil, err
	}
	line, _, err := p.own(r)
	if err = cmp.Or(err, r.Of[last(line)].Err); err != nil {
		return nil, failed(fmt.Errorf("the cluster's own folder in %s: %w", places.Store, err))
	}
	var own string
	if len(line) > 0 {
		if rebuild := r.State(line).Rebuild; !rebuild.Empty() {
			return p.Stored(ctx, rebuild.Left)
		}
		own = cluster.Folder(places.Store, last(line))
	}
	var all []string
	for _, place := range append([]string{own}, places.RestoreFrom...) {
		if place != "" && !slices.Contains(all, place) {
			all = append(all, place)
		}
	}
	var sources []cluster.Source
	for _, place := range all {
		s, _, err := p.source(ctx, place, until)
		if err != nil {
			if place != own && ctx.Err() == nil {
				p.log.Warn("a folder to restore from cannot be read and is left out", "place", place, "err", err)
				continue
			}
			return nil, failed(fmt.Errorf("source %s: %w", place, err))
		}
		sources = append(sources, s)
	}
	slices.SortStableFunc(sources, func(x, y cluster.Source) int { return y.History.Compare(x.History) })
	return sources, nil
}

func (p *Place) source(ctx context.Context, place string, until cluster.Moment) (cluster.Source, cluster.Lineage, error) {
	c, _, err := p.folder(place)
	if err != nil {
		return cluster.Source{}, nil, err
	}
	id, err := readJSON[cluster.Identity](ctx, c, identityKey)
	if err != nil {
		return cluster.Source{}, nil, err
	}
	holds, err := p.listing.Holds(ctx, place, until)
	if err != nil {
		return cluster.Source{}, nil, err
	}
	stopped, err := readJSON[cluster.Stopped](ctx, c, stoppedKey)
	if err != nil {
		return cluster.Source{}, nil, err
	}
	return cluster.Source{
		Place: place, Cluster: id.Cluster, History: holds.Shipped,
		Last: holds.Last, ShippedAt: holds.ShippedAt, Copy: holds.Newest, Gap: holds.Gap, Stopped: stopped, Major: id.Major,
	}, holds.Lineage, nil
}

func (p *Place) Claimed(ctx context.Context, mark string) (cluster.Identity, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return cluster.Identity{}, err
	}
	id, err := readJSON[cluster.Identity](ctx, c, claimKey(mark))
	return id, failed(err)
}

func (p *Place) Claim(ctx context.Context, id cluster.Identity) error {
	if err := p.proveWrittenOnce(ctx); err != nil {
		return err
	}
	id.Major, id.Image = p.cfg.Major, p.cfg.Places().Image
	mark := p.cfg.Places().Mark
	if id.Rebuilds() {
		mark = string(id.Cluster)
	}
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return err
	}
	err = writeOnce(ctx, c, claimKey(mark), id)
	if errors.Is(err, s3.ErrExists) {
		held, err := readJSON[cluster.Identity](ctx, c, claimKey(mark))
		if err != nil {
			return failed(err)
		}
		r, err := p.Read(ctx)
		if err = cmp.Or(err, r.Of[held.Cluster].Err); err != nil {
			return err
		}
		if !r.Over(held.Cluster) {
			if err := writeOnce(ctx, c.In(string(held.Cluster)), identityKey, held); err != nil && !errors.Is(err, s3.ErrExists) {
				return failed(err)
			}
		}
		return fmt.Errorf("claim %s: %w", claimKey(mark), cluster.ErrTaken)
	}
	if err != nil {
		return failed(err)
	}
	err = writeOnce(ctx, c.In(string(id.Cluster)), identityKey, id)
	if errors.Is(err, s3.ErrExists) {
		return fmt.Errorf("claim %s: %w", id.Cluster, cluster.ErrTaken)
	}
	return failed(err)
}

func (p *Place) Found(ctx context.Context, f cluster.Founded) error {
	r, err := p.Read(ctx)
	if err != nil {
		return err
	}
	line, _, err := p.own(r)
	if err != nil {
		return failed(err)
	}
	if last(line) != f.Cluster {
		return fmt.Errorf("found: the founding claim names cluster %q, not %q: %w", last(line), f.Cluster, ErrOtherCluster)
	}
	if !r.Of[f.Cluster].Birth.Follows {
		if err := p.Open(ctx, cluster.Opened{Cluster: f.Cluster}); err != nil {
			return err
		}
	}
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return err
	}
	err = writeOnce(ctx, c.In(string(f.Cluster)), foundedKey, f)
	if errors.Is(err, s3.ErrExists) {
		return fmt.Errorf("found %s: %w", f.Cluster, cluster.ErrTaken)
	}
	return failed(err)
}

func (p *Place) Opened(ctx context.Context, id cluster.ClusterID) (bool, error) {
	r, err := p.Read(ctx)
	return r.Opened(id), cmp.Or(err, r.Of[id].Err)
}

// Open writes that a database may take writes. It refuses while the one before it has no end, or one that names another.
func (p *Place) Open(ctx context.Context, o cluster.Opened) error {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return err
	}
	birth, err := p.Identity(ctx, o.Cluster)
	if err != nil {
		return err
	}
	if old := birth.After(); old != "" {
		end, err := p.Stopped(ctx, old)
		switch {
		case err != nil:
			return err
		case end.Empty():
			return fmt.Errorf("%s has no end yet", old)
		case end.HandedTo != "" && end.HandedTo != o.Cluster:
			return fmt.Errorf("the end of %s names %s, not this cluster", old, end.HandedTo)
		}
	}
	return failed(writeOnce(ctx, c.In(string(o.Cluster)), openedKey, o))
}

func (p *Place) Holds(ctx context.Context, id cluster.ClusterID) (cluster.Holds, error) {
	holds, err := p.listing.Holds(ctx, cluster.Folder(p.cfg.Places().Store, id), 0)
	return holds, failed(err)
}

func (p *Place) Stopped(ctx context.Context, id cluster.ClusterID) (cluster.Stopped, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return cluster.Stopped{}, err
	}
	stopped, err := readJSON[cluster.Stopped](ctx, c.In(string(id)), stoppedKey)
	return stopped, failed(err)
}

func (p *Place) Stop(ctx context.Context, s cluster.Stopped) error {
	if err := p.proveWrittenOnce(ctx); err != nil {
		return err
	}
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return err
	}
	err = writeOnce(ctx, c.In(string(s.Cluster)), stoppedKey, s)
	if errors.Is(err, s3.ErrExists) {
		return fmt.Errorf("stop %s: %w", s.Cluster, cluster.ErrTaken)
	}
	return failed(err)
}

func (p *Place) KeepLoss(ctx context.Context, body []byte) (wrote bool, err error) {
	id, err := p.Folder(ctx)
	if err != nil {
		return false, err
	}
	if id == "" {
		return false, errors.New("keep the loss report: the cluster has no folder yet")
	}
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return false, err
	}
	switch err := putOnce(ctx, c.In(string(id)), lossKey, body); {
	case errors.Is(err, s3.ErrExists):
		return false, nil
	case err != nil:
		return false, failed(fmt.Errorf("keep the loss report: %w", err))
	}
	return true, nil
}

func (p *Place) claims(ctx context.Context, c *seal.Store) (births map[string]cluster.Identity, shut, err error) {
	objects, err := c.List(ctx, foundingsDir)
	if err != nil {
		return nil, nil, failed(fmt.Errorf("list %s: %w", foundingsDir, err))
	}
	births = map[string]cluster.Identity{}
	for _, o := range objects {
		if !strings.HasSuffix(o.Key, ".json") {
			continue
		}
		id, err := readJSON[cluster.Identity](ctx, c, o.Key)
		switch {
		case errors.Is(err, seal.ErrNotOurKey), errors.Is(err, seal.ErrTampered):
			p.warnOnce(o.Key, "a founding claim does not open and is left out", "key", o.Key, "err", err)
			shut, id = errors.Join(shut, err), cluster.Identity{}
		case err != nil:
			return nil, nil, failed(err)
		}
		births[strings.TrimSuffix(strings.TrimPrefix(o.Key, foundingsDir), ".json")] = id
	}
	return births, shut, nil
}

// Folders is when each database without an end was born, and when each of the others ended.
func (p *Place) Folders(ctx context.Context) (live, stopped map[cluster.ClusterID]cluster.Moment, err error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return nil, nil, err
	}
	births, _, err := p.claims(ctx, c)
	if err != nil {
		return nil, nil, err
	}
	live, stopped = map[cluster.ClusterID]cluster.Moment{}, map[cluster.ClusterID]cluster.Moment{}
	for _, id := range births {
		if id.Empty() {
			continue
		}
		folder := c.In(string(id.Cluster))
		stop, err := listed(ctx, folder, stoppedKey)
		if err != nil {
			return nil, nil, err
		}
		if stop.Key != "" {
			stopped[id.Cluster] = cluster.Moment(stop.Modified.UnixMicro())
			continue
		}
		identity, err := listed(ctx, folder, identityKey)
		if err != nil {
			return nil, nil, err
		}
		if identity.Key != "" {
			live[id.Cluster] = cluster.Moment(identity.Modified.UnixMicro())
		}
	}
	return live, stopped, nil
}

func listed(ctx context.Context, folder *seal.Store, key string) (s3.Object, error) {
	objects, err := folder.List(ctx, key)
	if err != nil {
		return s3.Object{}, failed(fmt.Errorf("list %s: %w", folder.Name(key), err))
	}
	for _, o := range objects {
		if o.Key == key {
			return o, nil
		}
	}
	return s3.Object{}, nil
}

// Chain is every database of a name, and the last one is the current one.
func (p *Place) Chain(ctx context.Context, name string) ([]cluster.Identity, error) {
	r, err := p.Read(ctx)
	if err != nil {
		return nil, err
	}
	return r.Current(name)
}

func (p *Place) Reseal(ctx context.Context) error {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return err
	}
	keys, err := c.Keys()
	if err != nil || len(keys.IDs()) < 2 {
		return err
	}
	r, err := p.Read(ctx)
	if err != nil {
		return err
	}
	var markers []string
	for mark := range r.Births {
		markers = append(markers, claimKey(mark))
	}
	for name := range r.Names {
		markers = append(markers, nameKey(name))
	}
	for id := range r.Of {
		for _, key := range []string{identityKey, foundedKey, openedKey, lossKey, stoppedKey, nextKey} {
			markers = append(markers, string(id)+"/"+key)
		}
	}
	for _, key := range markers {
		resealed, err := c.Reseal(ctx, key)
		if errors.Is(err, s3.ErrNotFound) {
			continue
		}
		if err != nil {
			return failed(err)
		}
		if resealed {
			p.log.Info("a marker is sealed again under the new key", "key", key)
		}
	}
	return nil
}

func readJSON[T any](ctx context.Context, c *seal.Store, key string) (T, error) {
	var doc T
	body, _, err := c.Get(ctx, key)
	if errors.Is(err, s3.ErrNotFound) {
		return doc, nil
	}
	if err != nil {
		return doc, err
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return doc, fmt.Errorf("read %s: %w", key, err)
	}
	return doc, nil
}

func writeOnce(ctx context.Context, c *seal.Store, key string, doc any) error {
	b, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	return putOnce(ctx, c, key, b)
}

func putOnce(ctx context.Context, c *seal.Store, key string, body []byte) error {
	err := c.Put(ctx, key, body, s3.IfAbsent)
	if !errors.Is(err, s3.ErrExists) {
		return err
	}
	held, _, readErr := c.Get(ctx, key)
	if readErr != nil {
		return errors.Join(err, readErr)
	}
	if bytes.Equal(held, body) {
		return nil
	}
	return err
}

func (p *Place) roots() *x509.CertPool {
	if p.cfg.Roots == nil {
		return nil
	}
	return p.cfg.Roots()
}
