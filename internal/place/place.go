// Package place reads and writes the markers a cluster keeps in its folder of the store.
package place

import (
	"bytes"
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

// own is the cluster's own database; line holds every one before it and ends in it, where finding it took the ends.
type own struct {
	id, claimed cluster.ClusterID
	line        []cluster.Identity
}

func (p *Place) own(ctx context.Context) (*seal.Store, own, error) {
	places := p.cfg.Places()
	c, err := p.client(places.Store)
	if err != nil {
		return nil, own{}, err
	}
	var running cluster.ClusterID
	if p.cfg.Running != nil {
		running = p.cfg.Running()
	}
	claim, err := readJSON[cluster.Identity](ctx, c, claimKey(places.Mark))
	switch {
	case running != "" && (errors.Is(err, seal.ErrNotOurKey) || errors.Is(err, seal.ErrTampered)):
		return c, own{id: running}, nil
	case err != nil:
		return c, own{}, err
	}
	o := own{id: claim.Cluster, claimed: claim.Cluster}
	if running != "" && claim.FromCluster != running {
		o.id = running
	}
	if o.id != "" {
		end, err := readJSON[cluster.Stopped](ctx, c.In(string(o.id)), stoppedKey)
		if err != nil || end.Empty() {
			return c, o, err
		}
	}
	if places.Endpoint == "" {
		return c, o, nil
	}
	lines, shut, err := p.lines(ctx, c, places.Endpoint)
	if err != nil {
		return c, own{}, err
	}
	var found, over [][]cluster.Identity
	for _, l := range lines {
		if l.err != nil && !errors.Is(l.err, cluster.ErrNoCurrent) {
			return c, own{}, l.err
		}
		switch at := places.last(l.walked, o.claimed); {
		case at == 0:
		case errors.Is(l.err, chain.ErrOver):
			over = append(over, l.walked[:at])
		default:
			found = append(found, l.walked[:at])
		}
	}
	if i := slices.IndexFunc(slices.Concat(found, over), func(line []cluster.Identity) bool { return holds(line, o.id) }); i >= 0 {
		o.line = slices.Concat(found, over)[i]
	} else if o.id == "" && len(found) > 0 {
		if o.line, err = p.pick(ctx, c, places.Endpoint, found); err != nil {
			return c, own{}, err
		}
	}
	if len(o.line) > 0 {
		o.id = o.line[len(o.line)-1].Cluster
	}
	if o.id == "" {
		return c, o, shut
	}
	return c, o, nil
}

func holds(line []cluster.Identity, id cluster.ClusterID) bool {
	return slices.ContainsFunc(line, func(b cluster.Identity) bool { return b.Cluster == id })
}

// pick is the one line of a name, or the one a person said it is.
func (p *Place) pick(ctx context.Context, c *seal.Store, name string, lines [][]cluster.Identity) ([]cluster.Identity, error) {
	if len(lines) == 1 {
		return lines[0], nil
	}
	a := &cluster.Ambiguous{Name: name}
	for _, line := range lines {
		a.Could = append(a.Could, line[len(line)-1].Cluster)
	}
	slices.Sort(a.Could)
	id, err := p.chosen(ctx, c, a)
	if err != nil {
		return nil, err
	}
	for _, line := range lines {
		if holds(line, id) {
			return line, nil
		}
	}
	return nil, a
}

// last counts the databases of a walk up to the last one that runs under the cluster's own name.
func (p Places) last(walked []cluster.Identity, claimed cluster.ClusterID) int {
	last := 0
	for i, b := range walked {
		first, unnamed := i == 0 && !p.Built, b.Name == "" && b.Rebuilds() && last == i && i > 0
		if first || unnamed || b.Name == p.Name || b.Cluster == claimed {
			last = i + 1
		}
	}
	return last
}

func (p *Place) Folder(ctx context.Context) (cluster.ClusterID, error) {
	_, o, err := p.own(ctx)
	return o.id, failed(err)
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
	c, o, err := p.own(ctx)
	if err != nil || o.id == "" {
		switch {
		case errors.Is(unsafe, errRewrites):
			return cluster.PlaceState{Refused: unsafe.Error()}, nil
		case unsafe != nil:
			return cluster.PlaceState{}, unsafe
		}
	}
	switch {
	case errors.Is(err, seal.ErrNotOurKey):
		return refused(err), nil
	case err != nil:
		return cluster.PlaceState{}, failed(err)
	case o.id == "":
		return cluster.PlaceState{Reachable: true}, nil
	}
	state, err := p.read(ctx, c, o.id)
	if err == nil && state.Refused == "" {
		state.Claimed = o.claimed
		state.Rebuild, err = p.rebuild(ctx, c, o, state.Identity, state.Founded)
	}
	switch {
	case err != nil:
		return cluster.PlaceState{}, err
	case !errors.Is(unsafe, errRewrites):
	case state.Founded.Empty():
		return cluster.PlaceState{Refused: unsafe.Error()}, nil
	default:
		state.Unsafe = unsafe.Error()
	}
	return state, nil
}

// rebuild is the rebuild that the cluster's own database still is, if an answer named it.
func (p *Place) rebuild(ctx context.Context, c *seal.Store, o own, birth cluster.Identity, founded cluster.Founded) (cluster.Rebuild, error) {
	if !founded.Empty() || birth.Born() && !birth.Rebuilds() {
		return cluster.Rebuild{}, nil
	}
	if len(o.line) == 0 {
		lines, _, err := p.lines(ctx, c, p.cfg.Places().Endpoint)
		if err != nil {
			return cluster.Rebuild{}, err
		}
		for _, l := range lines {
			if i := slices.IndexFunc(l.walked, func(b cluster.Identity) bool { return b.Cluster == o.id }); i >= 0 {
				o.line = l.walked[:i+1]
			}
		}
	}
	if len(o.line) < 2 {
		return cluster.Rebuild{}, nil
	}
	before := o.line[:len(o.line)-1]
	after := before[len(before)-1].Cluster
	end, err := readJSON[cluster.Stopped](ctx, c.In(string(after)), stoppedKey)
	if err != nil || end.Answer.Empty() {
		return cluster.Rebuild{}, failed(err)
	}
	left, err := p.left(ctx, before)
	left.Lost = append(left.Lost, end.Answer.Lost...)
	return cluster.Rebuild{Cluster: o.id, After: after, Answer: end.Answer, Left: left}, err
}

func (p *Place) left(ctx context.Context, before []cluster.Identity) (cluster.Left, error) {
	left, err := chain.Left(before, func(id cluster.ClusterID) (bool, error) { return p.Opened(ctx, id) })
	if err != nil {
		return left, err
	}
	i := slices.IndexFunc(before, func(b cluster.Identity) bool { return b.Cluster == left.Last.Cluster })
	if i >= 0 && i+1 < len(before) && before[i+1].Follows {
		end, err := p.Stopped(ctx, left.Last.Cluster)
		left.Half = cluster.Half{Cluster: end.HandedTo, History: end.History}
		return left, err
	}
	return left, nil
}

// Reach is the last database of a line, what a rebuild of it would start from, and what the store holds of that.
func (p *Place) Reach(ctx context.Context, line []cluster.Identity) (state cluster.PlaceState, left cluster.Left, sources []cluster.Source, err error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return state, left, nil, err
	}
	id := line[len(line)-1].Cluster
	if state, err = p.markers(ctx, c, id); err != nil {
		return state, left, nil, err
	}
	if state.Rebuild, err = p.rebuild(ctx, c, own{id: id, line: line}, state.Identity, state.Founded); err != nil {
		return state, left, nil, err
	}
	if left, err = p.left(ctx, line); err != nil {
		return state, left, nil, err
	}
	sources, err = p.sourcesOf(ctx, left)
	return state, left, sources, err
}

func (p *Place) sourcesOf(ctx context.Context, left cluster.Left) ([]cluster.Source, error) {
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

func (p *Place) read(ctx context.Context, c *seal.Store, id cluster.ClusterID) (cluster.PlaceState, error) {
	state, err := p.markers(ctx, c, id)
	if err != nil || state.Refused != "" {
		return state, err
	}
	if state.Holds, err = p.listing.Holds(ctx, cluster.Folder(p.cfg.Places().Store, id), 0); err != nil {
		return cluster.PlaceState{}, failed(err)
	}
	return state, nil
}

func (p *Place) markers(ctx context.Context, c *seal.Store, id cluster.ClusterID) (cluster.PlaceState, error) {
	folder := c.In(string(id))
	state := cluster.PlaceState{Reachable: true}
	var err error
	state.Identity, err = readJSON[cluster.Identity](ctx, folder, identityKey)
	if errors.Is(err, seal.ErrNotOurKey) {
		return refused(err), nil
	}
	if err != nil {
		return cluster.PlaceState{}, failed(err)
	}
	if state.Founded, err = readJSON[cluster.Founded](ctx, folder, foundedKey); err != nil {
		return cluster.PlaceState{}, failed(err)
	}
	if state.Stopped, err = readJSON[cluster.Stopped](ctx, folder, stoppedKey); err != nil {
		return cluster.PlaceState{}, failed(err)
	}
	return state, nil
}

func refused(err error) cluster.PlaceState {
	return cluster.PlaceState{Refused: fmt.Sprintf("the store was not founded with this key: %v", err)}
}

func (p *Place) Sources(ctx context.Context, until cluster.Moment) ([]cluster.Source, error) {
	places := p.cfg.Places()
	c, o, err := p.own(ctx)
	if err != nil {
		return nil, failed(fmt.Errorf("the cluster's own folder in %s: %w", places.Store, err))
	}
	if o.id != "" {
		state, err := p.markers(ctx, c, o.id)
		if err != nil {
			return nil, err
		}
		switch rebuild, err := p.rebuild(ctx, c, o, state.Identity, state.Founded); {
		case err != nil:
			return nil, err
		case !rebuild.Empty():
			return p.sourcesOf(ctx, rebuild.Left)
		}
	}
	var own string
	if o.id != "" {
		own = cluster.Folder(places.Store, o.id)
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
		ended, err := p.ended(ctx, c, held.Cluster)
		if err != nil {
			return err
		}
		if !ended {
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

func (p *Place) ended(ctx context.Context, c *seal.Store, id cluster.ClusterID) (bool, error) {
	stopped, err := readJSON[cluster.Stopped](ctx, c.In(string(id)), stoppedKey)
	if err != nil || !stopped.Empty() {
		return err == nil, failed(err)
	}
	_, ids, _, err := p.claims(ctx, c)
	return slices.ContainsFunc(ids, func(i cluster.Identity) bool { return i.FromCluster == id || i.TakesOver == id }), err
}

func (p *Place) Found(ctx context.Context, f cluster.Founded) error {
	c, o, err := p.own(ctx)
	if err != nil {
		return failed(err)
	}
	if o.id != f.Cluster {
		return fmt.Errorf("found: the founding claim names cluster %q, not %q: %w", o.id, f.Cluster, ErrOtherCluster)
	}
	birth, err := p.Identity(ctx, f.Cluster)
	if err != nil {
		return err
	}
	if !birth.Follows {
		if err := p.Open(ctx, cluster.Opened{Cluster: f.Cluster}); err != nil {
			return err
		}
	}
	err = writeOnce(ctx, c.In(string(f.Cluster)), foundedKey, f)
	if errors.Is(err, s3.ErrExists) {
		return fmt.Errorf("found %s: %w", f.Cluster, cluster.ErrTaken)
	}
	return failed(err)
}

func (p *Place) Opened(ctx context.Context, id cluster.ClusterID) (bool, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return false, err
	}
	opened, err := readJSON[cluster.Opened](ctx, c.In(string(id)), openedKey)
	if err != nil || opened.Cluster != "" {
		return err == nil, failed(err)
	}
	return p.openedBefore(ctx, c, id)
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
	c, o, err := p.own(ctx)
	if err != nil {
		return false, failed(err)
	}
	if o.id == "" {
		return false, errors.New("keep the loss report: the cluster has no folder yet")
	}
	switch err := putOnce(ctx, c.In(string(o.id)), lossKey, body); {
	case errors.Is(err, s3.ErrExists):
		return false, nil
	case err != nil:
		return false, failed(fmt.Errorf("keep the loss report: %w", err))
	}
	return true, nil
}

func (p *Place) claims(ctx context.Context, c *seal.Store) (marks map[string]cluster.Identity, ids []cluster.Identity, shut, err error) {
	objects, err := c.List(ctx, foundingsDir)
	if err != nil {
		return nil, nil, nil, failed(fmt.Errorf("list %s: %w", foundingsDir, err))
	}
	marks = map[string]cluster.Identity{}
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
			return nil, nil, nil, failed(err)
		}
		marks[strings.TrimSuffix(strings.TrimPrefix(o.Key, foundingsDir), ".json")] = id
		if !id.Empty() && !slices.ContainsFunc(ids, func(x cluster.Identity) bool { return x.Cluster == id.Cluster }) {
			ids = append(ids, id)
		}
	}
	return marks, ids, shut, nil
}

// Folders is when each database without an end was born, and when each of the others ended.
func (p *Place) Folders(ctx context.Context) (live, stopped map[cluster.ClusterID]cluster.Moment, err error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return nil, nil, err
	}
	_, ids, _, err := p.claims(ctx, c)
	if err != nil {
		return nil, nil, err
	}
	live, stopped = map[cluster.ClusterID]cluster.Moment{}, map[cluster.ClusterID]cluster.Moment{}
	for _, id := range ids {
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

// Births is every birth the store holds, by the mark it was claimed under. One that the key does not open is empty.
func (p *Place) Births(ctx context.Context) (map[string]cluster.Identity, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return nil, err
	}
	births, _, _, err := p.claims(ctx, c)
	return births, err
}

func (p *Place) Chain(ctx context.Context, name string) ([]cluster.Identity, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return nil, err
	}
	lines, shut, err := p.lines(ctx, c, name)
	if err != nil {
		return nil, err
	}
	var current [][]cluster.Identity
	var over error
	for _, l := range lines {
		switch {
		case errors.Is(l.err, chain.ErrOver):
			over = l.err
		case l.err != nil:
			return nil, errors.Join(l.err, shut)
		default:
			current = append(current, l.walked)
		}
	}
	if len(current) == 0 {
		return nil, errors.Join(over, shut)
	}
	return p.pick(ctx, c, name, current)
}

type line struct {
	walked []cluster.Identity
	err    error
}

// lines are the databases of a name, one line from each of its first births. shut says what the store holds and the key does not open.
func (p *Place) lines(ctx context.Context, c *seal.Store, name string) (lines []line, shut, err error) {
	_, births, shut, err := p.claims(ctx, c)
	if err != nil {
		return nil, nil, err
	}
	firsts, err := p.firsts(ctx, c, name, births)
	for _, first := range firsts {
		walked, err := chain.Walk(first, births, p.endOf(ctx, c, births))
		lines = append(lines, line{walked, err})
	}
	return lines, shut, err
}

// firsts are the births of a name that came after no other database and got their first copy.
func (p *Place) firsts(ctx context.Context, c *seal.Store, name string, births []cluster.Identity) ([]cluster.Identity, error) {
	var firsts []cluster.Identity
	for _, b := range births {
		if b.Endpoint != name || b.TakesOver != "" || b.Follows {
			continue
		}
		founded, err := p.founded(ctx, c, b.Cluster)
		if err != nil {
			return nil, err
		}
		if founded {
			firsts = append(firsts, b)
		}
	}
	return firsts, nil
}

func (p *Place) founded(ctx context.Context, c *seal.Store, id cluster.ClusterID) (bool, error) {
	f, err := readJSON[cluster.Founded](ctx, c.In(string(id)), foundedKey)
	return !f.Empty(), failed(err)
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
	marks, ids, _, err := p.claims(ctx, c)
	if err != nil {
		return err
	}
	var markers []string
	for mark := range marks {
		markers = append(markers, claimKey(mark))
	}
	names, err := c.List(ctx, namesDir)
	if err != nil {
		return failed(fmt.Errorf("list %s: %w", namesDir, err))
	}
	for _, o := range names {
		markers = append(markers, o.Key)
	}
	for i := 0; i < len(ids); i++ {
		id := ids[i].Cluster
		for _, key := range []string{identityKey, foundedKey, openedKey, lossKey, stoppedKey, nextKey} {
			markers = append(markers, string(id)+"/"+key)
		}
		end, err := p.Stopped(ctx, id)
		if err != nil {
			return err
		}
		if end.HandedTo != "" && !holds(ids, end.HandedTo) {
			ids = append(ids, cluster.Identity{Cluster: end.HandedTo})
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
