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

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/s3"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

// ErrOtherCluster says the place carries the identity of another cluster.
var ErrOtherCluster = errors.New("the place belongs to another cluster")

const (
	foundingsDir = "foundings/"
	identityKey  = "identity.json"
	foundedKey   = "founded.json"
	lossKey      = "loss.json"
	stoppedKey   = "stopped.json"

	certificatesDir = "certificates/"
	requestKey      = "request.json"
	certificateKey  = "certificate.json"
)

// Config gives the places, read at each use like Credentials and Keys, and the roots an https store is checked against, nil for the binary's own. Running is the cluster that runs: the members' as the controller last heard them, or the cluster one instance's disk runs; empty at a founding, nil where the place is read only at a founding or with an empty disk.
type Config struct {
	Places      func() Places
	Running     func() cluster.ClusterID
	Credentials func() s3.Credentials
	Keys        func() (seal.Keys, error)
	Roots       *x509.CertPool
	// Major is the Postgres major of the programs the agent runs, written into each founding it claims; zero where none is claimed.
	Major int
}

// Places names the one store this cluster writes to, the folders it may restore from, and the founding mark its folder is claimed under.
type Places struct {
	Store       string
	RestoreFrom []string
	Mark        string
}

// Listing is what the store holds, as the cable reads it.
type Listing interface {
	Holds(ctx context.Context, place string, until cluster.Moment) (cluster.Holds, error)
	// History is a folder's history file of history number; s3.ErrNotFound while it holds none.
	History(ctx context.Context, place string, number cluster.Term) ([]byte, error)
}

// Place reads and writes the markers the cluster owns, sealed, each in its own folder of the store: <store>/<cluster id>/, at a founding found by the founding claim <store>/foundings/<mark>.json; s3.ErrUnreachable surfaces as cluster.ErrUnreachable.
type Place struct {
	cfg     Config
	listing Listing
	log     *slog.Logger

	mu   sync.Mutex
	said map[string]bool
}

func New(cfg Config, listing Listing, log *slog.Logger) *Place {
	return &Place{cfg: cfg, listing: listing, log: log.With("component", "place"), said: map[string]bool{}}
}

// warnOnce warns of what is said once per key.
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
	return seal.New(s3.New(parsed, p.cfg.Credentials, p.cfg.Roots), p.cfg.Keys), nil
}

// folder is the client of a folder's place, <store>/<cluster id>.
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

// own is the store's client and the cluster whose folder is the cluster's own: while no cluster runs, the one the founding claim under the mark names, with the key that sealed the claim, empty while none did; while one runs, that cluster, unless the claim names it or a founding from it. A claim that names another cluster is reported and never used. claimed is the cluster the claim names, empty while none does or it does not open.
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

// Folder is the cluster whose folder is the cluster's own; empty while none is.
func (p *Place) Folder(ctx context.Context) (cluster.ClusterID, error) {
	_, id, _, _, err := p.own(ctx)
	return id, failed(err)
}

// Identity reads the identity marker of folder id; a folder no founding claimed gives the zero value, and one sealed with another key seal.ErrNotOurKey.
func (p *Place) Identity(ctx context.Context, id cluster.ClusterID) (cluster.Identity, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return cluster.Identity{}, err
	}
	identity, _, err := readJSON[cluster.Identity](ctx, c.In(string(id)), identityKey)
	return identity, failed(err)
}

// Founded reads the founded marker of folder id; an unfounded folder gives the zero value.
func (p *Place) Founded(ctx context.Context, id cluster.ClusterID) (cluster.Founded, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return cluster.Founded{}, err
	}
	f, _, err := readJSON[cluster.Founded](ctx, c.In(string(id)), foundedKey)
	return f, failed(err)
}

// State reads the cluster's own folder first-hand; while it has none the store is reachable and empty. A store not founded with this key is Refused, the rest left unknown: the claim, the folder's identity marker or, while unclaimed, any other founding claim is sealed with a key the key file does not hold.
func (p *Place) State(ctx context.Context) (cluster.PlaceState, error) {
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

// otherKey is the key of a founding claim in the store that the key file does not hold, if one is.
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

// read is folder id's markers and what it holds.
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

// Sources reads the cluster's own folder, once it has one, and the folders to restore from; a folder to restore from that cannot be read is left out.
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

// Claimed reads the founding claim under mark: the identity of the folder it claims, the zero value while there is none.
func (p *Place) Claimed(ctx context.Context, mark string) (cluster.Identity, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return cluster.Identity{}, err
	}
	id, _, err := readJSON[cluster.Identity](ctx, c, claimKey(mark))
	return id, failed(err)
}

// Claim takes the folder for the founding: the claim under the mark, written once, then the identity marker in the folder it names. ErrTaken when the claim names another identity; the identity marker of the folder it names is written then, unless that folder stopped or is gone, so a founding cut off between the two resumes.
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

// ended is whether folder id stopped or is gone: it holds a "stopped here" marker, or a founding names it as its source or as the cluster it takes over, which a founding cut off before its identity marker never is.
func (p *Place) ended(ctx context.Context, c *seal.Store, id cluster.ClusterID) (bool, error) {
	stopped, _, err := readJSON[cluster.Stopped](ctx, c.In(string(id)), stoppedKey)
	if err != nil || !stopped.Empty() {
		return err == nil, failed(err)
	}
	_, ids, _, err := p.claims(ctx, c)
	return slices.ContainsFunc(ids, func(i cluster.Identity) bool { return i.FromCluster == id || i.TakesOver == id }), err
}

// Found writes the founded marker once; for a recovery from folder stops, first that folder's "stopped here" marker at its shipped end, naming no last record. ErrTaken when the founded marker is there already, ErrOtherCluster when the claimed folder is another cluster's.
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

// Holds is what folder id holds, by one listing of it.
func (p *Place) Holds(ctx context.Context, id cluster.ClusterID) (cluster.Holds, error) {
	holds, err := p.listing.Holds(ctx, cluster.Folder(p.cfg.Places().Store, id), 0)
	return holds, failed(err)
}

// Stopped reads the "stopped here" marker of folder id; a folder that has not stopped gives the zero value.
func (p *Place) Stopped(ctx context.Context, id cluster.ClusterID) (cluster.Stopped, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return cluster.Stopped{}, err
	}
	stopped, _, err := readJSON[cluster.Stopped](ctx, c.In(string(id)), stoppedKey)
	return stopped, failed(err)
}

// Stop writes the folder's "stopped here" marker once; ErrTaken when another is there.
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

// KeepLoss writes the loss report into the cluster's own folder once; wrote is false when another report is there.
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

// claims is every founding claim the store holds that opens, by its key, and the identities they name; one sealed with a key the key file no longer holds, or tampered with, is left out, said once and named in shut.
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

// Folders is every folder a founding claim names that is live, holding its identity marker and no "stopped here" marker, and every one that holds a "stopped here" marker, with the store's own time of it.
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

// listed is the object at key as a listing of folder gives it, the zero value while it holds none.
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

// Live is the identity of the live folder of the endpoint: the last folder of its one live chain. Each chain starts at one of the endpoint's first claims, a claim that takes over no cluster and is no follower's, and goes from each folder on to the cluster that took it over; a chain whose last folder stopped with nothing after it is over. ErrChains while no chain or more than one is live, naming them; an error while a founding claim does not open, or while a walk cannot tell.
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
		return cluster.Identity{}, fmt.Errorf("%w: the store holds no first claim of endpoint %s", cluster.ErrChains, endpoint)
	case len(live) == 0:
		return cluster.Identity{}, fmt.Errorf("%w: every chain of endpoint %s is over, its last folder stopped with nothing after it: %s", cluster.ErrChains, endpoint, strings.Join(over, "; "))
	}
	return cluster.Identity{}, fmt.Errorf("%w: %d chains of endpoint %s are live: %s", cluster.ErrChains, len(live), endpoint, strings.Join(chains, "; "))
}

// chain walks from the first claim to the last folder of its chain, and says whether that folder stopped with nothing after it.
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

// next is the cluster that took over folder id: handedTo once the hand-over the replica replayed names it, among the followers built from id; once id stopped here, the one claim that takes it over, else the cluster its marker says a switch handed the endpoint to. The zero value while id is live, and over once it stopped with nothing after it.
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

func certificatePath(endpoint, install, key string) string {
	return certificatesDir + endpoint + "/" + install + "/" + key
}

// AskCertificate writes a replica install's request for its read replicas' certificate, in place of the one there.
func (p *Place) AskCertificate(ctx context.Context, endpoint, install string, r cluster.CertificateRequest) error {
	return p.putJSON(ctx, certificatePath(endpoint, install, requestKey), r)
}

// Certificate reads the answer to a replica install's request; the zero value while there is none.
func (p *Place) Certificate(ctx context.Context, endpoint, install string) (cluster.CertificateAnswer, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return cluster.CertificateAnswer{}, err
	}
	answer, _, err := readJSON[cluster.CertificateAnswer](ctx, c, certificatePath(endpoint, install, certificateKey))
	return answer, failed(err)
}

// CertificatesAsked is every replica install's request under the endpoint, by the install's name; one that does not open is left out and said once.
func (p *Place) CertificatesAsked(ctx context.Context, endpoint string) (map[string]cluster.CertificateRequest, error) {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return nil, err
	}
	prefix := certificatesDir + endpoint + "/"
	objects, err := c.List(ctx, prefix)
	if err != nil {
		return nil, failed(fmt.Errorf("list %s: %w", prefix, err))
	}
	asked := map[string]cluster.CertificateRequest{}
	for _, o := range objects {
		install, ok := strings.CutSuffix(strings.TrimPrefix(o.Key, prefix), "/"+requestKey)
		if !ok || strings.Contains(install, "/") {
			continue
		}
		r, _, err := readJSON[cluster.CertificateRequest](ctx, c, o.Key)
		switch {
		case errors.Is(err, seal.ErrNotOurKey), errors.Is(err, seal.ErrTampered):
			p.warnOnce(o.Key, "a replica install's request for its certificate does not open and is left out", "key", o.Key, "err", err)
		case err != nil:
			return nil, failed(err)
		default:
			asked[install] = r
		}
	}
	return asked, nil
}

// GiveCertificate writes the answer to a replica install's request, in place of the one there.
func (p *Place) GiveCertificate(ctx context.Context, endpoint, install string, a cluster.CertificateAnswer) error {
	return p.putJSON(ctx, certificatePath(endpoint, install, certificateKey), a)
}

func (p *Place) putJSON(ctx context.Context, key string, doc any) error {
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return err
	}
	b, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	return failed(c.Put(ctx, key, b, s3.Always))
}

// Reseal writes every founding claim that opens, each claimed folder's markers and the replica certificates' requests and answers again under the key that seals now; while the key file holds one key it does nothing. Only the controller runs it.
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
	certificates, err := c.List(ctx, certificatesDir)
	if err != nil {
		return failed(fmt.Errorf("list %s: %w", certificatesDir, err))
	}
	for _, o := range certificates {
		markers = append(markers, o.Key)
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

// readJSON reads a document and the key that sealed it; an absent one is the zero value.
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

// putOnce writes body sealed unless the key holds an object; the same plaintext there counts as this write landed before, other plaintext, or an object that does not open, is ErrExists.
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
