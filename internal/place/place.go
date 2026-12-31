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
	errRewrites     = errors.New("the database does not run")
)

const (
	foundingsDir = "foundings/"
	identityKey  = "identity.json"
	foundedKey   = "founded.json"
	lossKey      = "loss.json"
	stoppedKey   = "stopped.json"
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

func (p *Place) own(ctx context.Context) (c *seal.Store, id cluster.ClusterID, by seal.KeyID, claimed cluster.ClusterID, err error) {
	places := p.cfg.Places()
	c, err = p.client(places.Store)
	if err != nil {
		return nil, "", seal.KeyID{}, "", err
	}
	var running cluster.ClusterID
	if p.cfg.Running != nil {
		running = p.cfg.Running()
	}
	claim, by, err := readJSON[cluster.Identity](ctx, c, claimKey(places.Mark))
	switch {
	case running == "":
		return c, claim.Cluster, by, claim.Cluster, err
	case err != nil && !errors.Is(err, seal.ErrNotOurKey) && !errors.Is(err, seal.ErrTampered):
		return c, "", by, "", err
	case err == nil && (claim.Cluster == running || claim.FromCluster == running):
		return c, claim.Cluster, by, claim.Cluster, nil
	case err != nil || !claim.Empty():
		p.warnOnce(string(running)+" "+claimKey(places.Mark), "the founding claim under the config's founding lines is not the running cluster's; its own folder is used",
			"claim", claimKey(places.Mark), "names", claim.Cluster, "running", running, "err", err)
	}
	if err != nil {
		claim = cluster.Identity{}
	}
	return c, running, seal.KeyID{}, claim.Cluster, nil
}

func (p *Place) Folder(ctx context.Context) (cluster.ClusterID, error) {
	_, id, _, _, err := p.own(ctx)
	return id, failed(err)
}

func (p *Place) Identity(ctx context.Context, id cluster.ClusterID) (cluster.Identity, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return cluster.Identity{}, err
	}
	identity, _, err := readJSON[cluster.Identity](ctx, c.In(string(id)), identityKey)
	return identity, failed(err)
}

func (p *Place) Founded(ctx context.Context, id cluster.ClusterID) (cluster.Founded, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return cluster.Founded{}, err
	}
	f, _, err := readJSON[cluster.Founded](ctx, c.In(string(id)), foundedKey)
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
	switch err := p.proveWrittenOnce(ctx); {
	case errors.Is(err, errRewrites):
		return cluster.PlaceState{Refused: err.Error()}, nil
	case err != nil:
		return cluster.PlaceState{}, err
	}
	c, id, by, claimed, err := p.own(ctx)
	switch {
	case errors.Is(err, seal.ErrNotOurKey):
		return refused(by), nil
	case err != nil:
		return cluster.PlaceState{}, failed(err)
	case id == "":
		switch by, other, err := p.otherKey(ctx, c); {
		case err != nil:
			return cluster.PlaceState{}, failed(err)
		case other:
			return refused(by), nil
		}
		return cluster.PlaceState{Reachable: true}, nil
	}
	state, err := p.read(ctx, c, id)
	if err == nil && state.Refused == "" {
		state.Claimed = claimed
	}
	return state, err
}

func (p *Place) otherKey(ctx context.Context, c *seal.Store) (seal.KeyID, bool, error) {
	keys, err := c.Keys()
	if err != nil {
		return seal.KeyID{}, false, err
	}
	objects, err := c.List(ctx, foundingsDir)
	if err != nil {
		return seal.KeyID{}, false, fmt.Errorf("list %s: %w", foundingsDir, err)
	}
	for _, o := range objects {
		by, err := c.KeyOf(ctx, o.Key)
		if errors.Is(err, s3.ErrNotFound) {
			continue
		}
		if err != nil {
			return seal.KeyID{}, false, err
		}
		if !slices.Contains(keys.IDs(), by) {
			return by, true, nil
		}
	}
	return seal.KeyID{}, false, nil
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
	var (
		by  seal.KeyID
		err error
	)
	state.Identity, by, err = readJSON[cluster.Identity](ctx, folder, identityKey)
	if errors.Is(err, seal.ErrNotOurKey) {
		return refused(by), nil
	}
	if err != nil {
		return cluster.PlaceState{}, failed(err)
	}
	if state.Founded, _, err = readJSON[cluster.Founded](ctx, folder, foundedKey); err != nil {
		return cluster.PlaceState{}, failed(err)
	}
	if state.Stopped, _, err = readJSON[cluster.Stopped](ctx, folder, stoppedKey); err != nil {
		return cluster.PlaceState{}, failed(err)
	}
	return state, nil
}

func refused(by seal.KeyID) cluster.PlaceState {
	return cluster.PlaceState{Refused: fmt.Sprintf("the store was not founded with this key: it is sealed with key %s", by)}
}

func (p *Place) Sources(ctx context.Context, until cluster.Moment) ([]cluster.Source, error) {
	places := p.cfg.Places()
	_, id, _, _, err := p.own(ctx)
	if err != nil {
		return nil, failed(fmt.Errorf("the cluster's own folder in %s: %w", places.Store, err))
	}
	var own string
	if id != "" {
		own = cluster.Folder(places.Store, id)
	}
	var all []string
	for _, place := range append([]string{own}, places.RestoreFrom...) {
		if place != "" && !slices.Contains(all, place) {
			all = append(all, place)
		}
	}
	var sources []cluster.Source
	for _, place := range all {
		s, err := p.source(ctx, place, until)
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

func (p *Place) source(ctx context.Context, place string, until cluster.Moment) (cluster.Source, error) {
	c, _, err := p.folder(place)
	if err != nil {
		return cluster.Source{}, err
	}
	id, _, err := readJSON[cluster.Identity](ctx, c, identityKey)
	if err != nil {
		return cluster.Source{}, err
	}
	holds, err := p.listing.Holds(ctx, place, until)
	if err != nil {
		return cluster.Source{}, err
	}
	stopped, _, err := readJSON[cluster.Stopped](ctx, c, stoppedKey)
	if err != nil {
		return cluster.Source{}, err
	}
	return cluster.Source{
		Place: place, Cluster: id.Cluster, History: holds.Shipped,
		Last: holds.Last, ShippedAt: holds.ShippedAt, Copy: holds.Newest, Gap: holds.Gap, Stopped: stopped, Major: id.Major,
	}, nil
}

func (p *Place) Claimed(ctx context.Context, mark string) (cluster.Identity, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return cluster.Identity{}, err
	}
	id, _, err := readJSON[cluster.Identity](ctx, c, claimKey(mark))
	return id, failed(err)
}

func (p *Place) Claim(ctx context.Context, id cluster.Identity) error {
	id.Major = p.cfg.Major
	mark := p.cfg.Places().Mark
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return err
	}
	err = writeOnce(ctx, c, claimKey(mark), id)
	if errors.Is(err, s3.ErrExists) {
		held, _, err := readJSON[cluster.Identity](ctx, c, claimKey(mark))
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
	stopped, _, err := readJSON[cluster.Stopped](ctx, c.In(string(id)), stoppedKey)
	if err != nil || !stopped.Empty() {
		return err == nil, failed(err)
	}
	_, ids, _, err := p.claims(ctx, c)
	return slices.ContainsFunc(ids, func(i cluster.Identity) bool { return i.FromCluster == id || i.TakesOver == id }), err
}

func (p *Place) Found(ctx context.Context, f cluster.Founded, stops cluster.ClusterID) error {
	c, id, _, _, err := p.own(ctx)
	if err != nil {
		return failed(err)
	}
	if id != f.Cluster {
		return fmt.Errorf("found: the founding claim names cluster %q, not %q: %w", id, f.Cluster, ErrOtherCluster)
	}
	if stops != "" {
		holds, err := p.Holds(ctx, stops)
		if err != nil {
			return err
		}
		if err := p.Stop(ctx, cluster.Stopped{Cluster: stops, History: holds.Shipped}); err != nil && !errors.Is(err, cluster.ErrTaken) {
			return err
		}
	}
	err = writeOnce(ctx, c.In(string(f.Cluster)), foundedKey, f)
	if errors.Is(err, s3.ErrExists) {
		return fmt.Errorf("found %s: %w", f.Cluster, cluster.ErrTaken)
	}
	return failed(err)
}

func (p *Place) Holds(ctx context.Context, id cluster.ClusterID) (cluster.Holds, error) {
	holds, err := p.listing.Holds(ctx, cluster.Folder(p.cfg.Places().Store, id), 0)
	return holds, failed(err)
}

func (p *Place) Stopped(ctx context.Context, id cluster.ClusterID) (cluster.Stopped, error) {
	if err := p.proveWrittenOnce(ctx); err != nil {
		return cluster.Stopped{}, err
	}
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return cluster.Stopped{}, err
	}
	stopped, _, err := readJSON[cluster.Stopped](ctx, c.In(string(id)), stoppedKey)
	return stopped, failed(err)
}

func (p *Place) Stop(ctx context.Context, s cluster.Stopped) error {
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
	c, id, _, _, err := p.own(ctx)
	if err != nil {
		return false, failed(err)
	}
	if id == "" {
		return false, errors.New("keep the loss report: the cluster has no folder yet")
	}
	switch err := putOnce(ctx, c.In(string(id)), lossKey, body); {
	case errors.Is(err, s3.ErrExists):
		return false, nil
	case err != nil:
		return false, failed(fmt.Errorf("keep the loss report: %w", err))
	}
	return true, nil
}

func (p *Place) claims(ctx context.Context, c *seal.Store) (keys []string, ids []cluster.Identity, shut []string, err error) {
	objects, err := c.List(ctx, foundingsDir)
	if err != nil {
		return nil, nil, nil, failed(fmt.Errorf("list %s: %w", foundingsDir, err))
	}
	for _, o := range objects {
		if !strings.HasSuffix(o.Key, ".json") {
			continue
		}
		id, _, err := readJSON[cluster.Identity](ctx, c, o.Key)
		switch {
		case errors.Is(err, seal.ErrNotOurKey), errors.Is(err, seal.ErrTampered):
			p.warnOnce(o.Key, "a founding claim does not open and is left out", "key", o.Key, "err", err)
			shut = append(shut, o.Key)
			continue
		case err != nil:
			return nil, nil, nil, failed(err)
		}
		keys = append(keys, o.Key)
		if !id.Empty() && !slices.ContainsFunc(ids, func(x cluster.Identity) bool { return x.Cluster == id.Cluster }) {
			ids = append(ids, id)
		}
	}
	return keys, ids, shut, nil
}

func (p *Place) Folders(ctx context.Context) ([]cluster.ClusterID, map[cluster.ClusterID]cluster.Moment, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return nil, nil, err
	}
	_, ids, _, err := p.claims(ctx, c)
	if err != nil {
		return nil, nil, err
	}
	var live []cluster.ClusterID
	stopped := map[cluster.ClusterID]cluster.Moment{}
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
			live = append(live, id.Cluster)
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

func (p *Place) Chain(ctx context.Context, name string, handed cluster.Stopped) ([]cluster.Identity, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return nil, err
	}
	_, births, shut, err := p.claims(ctx, c)
	if err != nil {
		return nil, err
	}
	if len(shut) > 0 {
		return nil, fmt.Errorf("the founding claims %s do not open with the key file", strings.Join(shut, ", "))
	}
	var current [][]cluster.Identity
	var over error
	for _, first := range births {
		if first.Endpoint != name || first.TakesOver != "" || first.Follows {
			continue
		}
		founded, _, err := readJSON[cluster.Founded](ctx, c.In(string(first.Cluster)), foundedKey)
		if err != nil {
			return nil, failed(err)
		}
		if founded.Empty() {
			continue
		}
		walked, err := p.walk(ctx, c, first, births, handed)
		switch {
		case errors.Is(err, chain.ErrOver):
			over = err
		case err != nil:
			return nil, err
		default:
			current = append(current, walked)
		}
	}
	switch len(current) {
	case 0:
		return nil, over
	case 1:
		return current[0], nil
	}
	var last []cluster.ClusterID
	for _, walked := range current {
		last = append(last, walked[len(walked)-1].Cluster)
	}
	return nil, fmt.Errorf("%w: %s are all named %s", chain.ErrAmbiguous, names(last), name)
}

func (p *Place) walk(ctx context.Context, c *seal.Store, first cluster.Identity, births []cluster.Identity, handed cluster.Stopped) ([]cluster.Identity, error) {
	return chain.Walk(first, births, func(id cluster.ClusterID) (cluster.Stopped, error) {
		if id == handed.Cluster {
			return handed, nil
		}
		end, _, err := readJSON[cluster.Stopped](ctx, c.In(string(id)), stoppedKey)
		if err != nil {
			return end, failed(err)
		}
		return named(end, births)
	})
}

func names(ids []cluster.ClusterID) string {
	said := make([]string, len(ids))
	for i, id := range ids {
		said[i] = string(id)
	}
	slices.Sort(said)
	return strings.Join(said, " and ")
}

func (p *Place) Live(ctx context.Context, endpoint string, handedTo cluster.ClusterID) (cluster.Identity, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return cluster.Identity{}, err
	}
	_, all, shut, err := p.claims(ctx, c)
	if err != nil {
		return cluster.Identity{}, err
	}
	if len(shut) > 0 {
		return cluster.Identity{}, fmt.Errorf("the founding claims %s do not open with the key file", strings.Join(shut, ", "))
	}
	ids := slices.DeleteFunc(all, func(id cluster.Identity) bool { return id.Endpoint != endpoint })
	first := slices.DeleteFunc(slices.Clone(ids), func(id cluster.Identity) bool { return id.TakesOver != "" || id.Follows })
	var live []cluster.Identity
	var chains, over []string
	for _, f := range first {
		last, ended, err := p.chain(ctx, c, ids, f, handedTo)
		if err != nil {
			return cluster.Identity{}, err
		}
		chain := fmt.Sprintf("the chain from cluster %s to cluster %s", f.Cluster, last.Cluster)
		if ended {
			over = append(over, chain)
			continue
		}
		live, chains = append(live, last), append(chains, chain)
	}
	switch {
	case len(live) == 1:
		return live[0], nil
	case len(first) == 0:
		return cluster.Identity{}, fmt.Errorf("%w: the store holds no first claim of endpoint %s", cluster.ErrNoCurrent, endpoint)
	case len(live) == 0:
		return cluster.Identity{}, fmt.Errorf("%w: every chain of endpoint %s is over, its last folder stopped with nothing after it: %s", cluster.ErrNoCurrent, endpoint, strings.Join(over, "; "))
	}
	return cluster.Identity{}, fmt.Errorf("%w: %d chains of endpoint %s are live: %s", cluster.ErrNoCurrent, len(live), endpoint, strings.Join(chains, "; "))
}

func (p *Place) chain(ctx context.Context, c *seal.Store, ids []cluster.Identity, first cluster.Identity, handedTo cluster.ClusterID) (last cluster.Identity, over bool, err error) {
	at, walked := first, map[cluster.ClusterID]bool{}
	for !walked[at.Cluster] {
		walked[at.Cluster] = true
		next, over, err := p.next(ctx, c, ids, at.Cluster, handedTo)
		switch {
		case err != nil:
			return cluster.Identity{}, false, err
		case next.Empty():
			return at, over, nil
		}
		at = next
	}
	return cluster.Identity{}, false, fmt.Errorf("the claims of endpoint %s take over each other in a loop at cluster %s", first.Endpoint, at.Cluster)
}

func (p *Place) next(ctx context.Context, c *seal.Store, ids []cluster.Identity, id, handedTo cluster.ClusterID) (next cluster.Identity, over bool, err error) {
	if i := slices.IndexFunc(ids, func(i cluster.Identity) bool {
		return i.Cluster == handedTo && i.FromCluster == id && i.Follows
	}); i >= 0 {
		return ids[i], false, nil
	}
	stopped, _, err := readJSON[cluster.Stopped](ctx, c.In(string(id)), stoppedKey)
	if err != nil || stopped.Empty() {
		return cluster.Identity{}, false, failed(err)
	}
	took := slices.DeleteFunc(slices.Clone(ids), func(i cluster.Identity) bool { return i.TakesOver != id })
	switch {
	case len(took) == 1:
		return took[0], false, nil
	case len(took) > 1:
		return cluster.Identity{}, false, fmt.Errorf("%d claims take over cluster %s", len(took), id)
	case stopped.HandedTo == "":
		return cluster.Identity{}, true, nil
	}
	if i := slices.IndexFunc(ids, func(i cluster.Identity) bool { return i.Cluster == stopped.HandedTo }); i >= 0 {
		return ids[i], false, nil
	}
	return cluster.Identity{}, false, fmt.Errorf("folder %s stopped after handing the endpoint to cluster %s, and the store holds no claim of that cluster", id, stopped.HandedTo)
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
	claimKeys, ids, _, err := p.claims(ctx, c)
	if err != nil {
		return err
	}
	markers := slices.Clone(claimKeys)
	for _, id := range ids {
		for _, key := range []string{identityKey, foundedKey, lossKey, stoppedKey} {
			markers = append(markers, string(id.Cluster)+"/"+key)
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

func readJSON[T any](ctx context.Context, c *seal.Store, key string) (T, seal.KeyID, error) {
	var doc T
	body, by, err := c.Get(ctx, key)
	if errors.Is(err, s3.ErrNotFound) {
		return doc, by, nil
	}
	if err != nil {
		return doc, by, err
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return doc, by, fmt.Errorf("read %s: %w", key, err)
	}
	return doc, by, nil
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
