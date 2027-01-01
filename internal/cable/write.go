package cable

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"sync"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/s3"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

type writer struct {
	atOnce     bool
	said       string
	down       bool
	copying    *aside
	unfinished string
	badPage    cluster.Term
	run        shipRun
}

type unopenedAt struct {
	key string
	err error
}

func (u unopenedAt) Error() string   { return fmt.Sprintf("%s does not open: %v", u.key, u.err) }
func (u unopenedAt) Unwrap() []error { return []error{ErrDiffers, u.err} }

type stopped struct {
	sync.Mutex
	key string
}

func (c *Cable) Unopened() string {
	c.stopped.Lock()
	defer c.stopped.Unlock()
	return c.stopped.key
}

func (c *Cable) stopsAt(key string) {
	c.stopped.Lock()
	defer c.stopped.Unlock()
	c.stopped.key = key
}

type supersession struct {
	sync.Mutex
	on bool
}

func (c *Cable) Superseded() bool {
	c.supersede.Lock()
	defer c.supersede.Unlock()
	return c.supersede.on
}

func (c *Cable) superseded(why string) {
	c.supersede.Lock()
	defer c.supersede.Unlock()
	if !c.supersede.on {
		c.supersede.on = true
		c.log.Error("the store holds other bytes where this disk's log goes, or a newer history; the cable ships and confirms nothing more", "why", why)
	}
}

type aside struct {
	term cluster.Term
	done chan error
}

type shipRun struct {
	on        bool
	store     string
	client    *seal.Store
	cluster   cluster.ClusterID
	term      cluster.Term
	lineage   cluster.Lineage
	size      uint64
	listing   listing
	founded   bool
	cut       cluster.Position
	unsealed  []cluster.Position
	lost      []cluster.Position
	histories map[cluster.Term]bool
	released  cluster.Position
	releasing bool
	letGo     bool
	waited    string
	failed    time.Time
}

func (c *Cable) Write(ctx context.Context, confirmed func() cluster.Confirmed) error {
	var w writer
	next := time.After(0)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-next:
		case <-c.now:
		}
		c.write(ctx, confirmed(), &w)
		next = time.After(shipEvery)
	}
}

// Ship ships what is confirmed now rather than at the next interval.
func (c *Cable) Ship() {
	select {
	case c.now <- struct{}{}:
	default:
	}
}

func (c *Cable) write(ctx context.Context, fact cluster.Confirmed, w *writer) {
	r := &w.run
	if c.Superseded() {
		return
	}
	if fact.Empty() || len(fact.Lineage) == 0 {
		*r = shipRun{}
		return
	}
	id, err := c.cfg.Identity(ctx, fact.Cluster)
	if errors.Is(err, seal.ErrNotOurKey) {
		c.warn(w, "the store was not founded with this key; the cable ships nothing to it", "err", err)
		*r = shipRun{}
		return
	}
	if err != nil {
		c.cannotShip(w, err)
		return
	}
	if id.Cluster != fact.Cluster {
		c.warn(w, "the store holds no folder of the cluster; the cable ships nothing to it", "cluster", fact.Cluster)
		*r = shipRun{}
		return
	}
	store := cluster.Folder(c.cfg.Store(), fact.Cluster)
	if !r.on || r.store != store || r.cluster != fact.Cluster || r.term != fact.History.Term || !slices.Equal(r.lineage, fact.Lineage) {
		if !c.start(ctx, w, store, fact) {
			return
		}
	}
	end, err := c.shipEnd(ctx, w, fact)
	if err == nil {
		err = c.ship(ctx, r, end)
	}
	if err != nil {
		r.on = false
		c.cannotShip(w, err)
		return
	}
	c.stopsAt("")
	if w.down {
		c.log.Info("the cable reaches the store again")
	}
	w.down = false
	if err := c.release(ctx, r); err != nil {
		c.warn(w, "the cable cannot let Postgres remove the shipped log", "err", err)
		return
	}
	ended := c.copyEnded(w)
	noted, err := c.noted(ctx, r)
	if err != nil {
		r.on = false
		c.cannotShip(w, err)
		return
	}
	pending := r.listing.at(0).Pending
	passed := !pending.Empty() && r.cut >= pending.End && r.waited != pending.Name
	if passed || r.letGo || noted {
		r.failed = time.Time{}
	}
	if ended || passed || r.letGo || noted {
		if passed {
			r.waited = pending.Name
		}
		if err := c.relist(ctx, r); err != nil {
			r.on = false
			c.cannotShip(w, err)
			return
		}
	}
	if !r.founded {
		founded, err := c.cfg.Founded(ctx, r.cluster)
		if err != nil {
			c.warn(w, "the cable cannot read the founded marker; it takes no copy", "err", err)
			return
		}
		r.founded = !founded.Empty() && founded.Cluster == r.cluster
	}
	w.said = ""
	if w.copying != nil || time.Since(r.failed) < copyRetry || w.badPage == r.term {
		return
	}
	if why := r.listing.copyDue(c.cfg.CopyEvery, time.Now(), r.founded); why != "" {
		w.copying = &aside{term: r.term, done: make(chan error, 1)}
		go c.takeCopy(ctx, r.store, r.client, why, w.copying.done)
	}
}

func (c *Cable) copyEnded(w *writer) bool {
	if w.copying == nil {
		return false
	}
	var err error
	select {
	case err = <-w.copying.done:
	default:
		return false
	}
	var bad BadPage
	switch {
	case err == nil:
		w.unfinished = ""
	case errors.As(err, &bad):
		w.badPage = w.copying.term
	default:
		if w.run.term == w.copying.term {
			w.run.failed = time.Now()
		}
		if said := err.Error(); said != w.unfinished {
			c.log.Warn("the copy did not finish", "err", failed(err))
			w.unfinished = said
		}
	}
	w.copying = nil
	return true
}

func (c *Cable) noted(ctx context.Context, r *shipRun) (bool, error) {
	newest := r.listing.at(0).Newest
	if newest.Empty() {
		return false, nil
	}
	objects, err := r.client.List(ctx, copyDir(newest.Name))
	if err != nil {
		return false, failed(fmt.Errorf("list %s: %w", copyDir(newest.Name), err))
	}
	return slices.ContainsFunc(objects, func(o s3.Object) bool { _, file, ok := copyOf(o.Key); return ok && file == copyNote }), nil
}

func (c *Cable) shipEnd(ctx context.Context, w *writer, fact cluster.Confirmed) (cluster.Position, error) {
	if w.atOnce {
		return fact.History.End, nil
	}
	flushed, err := c.pg.Flushed(ctx)
	return min(fact.History.End, flushed), err
}

func (c *Cable) start(ctx context.Context, w *writer, store string, fact cluster.Confirmed) bool {
	w.run = shipRun{}
	client, err := c.client(store)
	if err != nil {
		c.cannotShip(w, err)
		return false
	}
	size, err := c.pg.SegmentSize(ctx)
	if err != nil {
		c.cannotShip(w, err)
		return false
	}
	r := shipRun{
		store: store, client: client, cluster: fact.Cluster, term: fact.History.Term, lineage: slices.Clone(fact.Lineage),
		size: size, histories: map[cluster.Term]bool{},
	}
	if err := c.relist(ctx, &r); err != nil {
		c.cannotShip(w, err)
		return false
	}
	r.on = true
	w.run = r
	return true
}

func (c *Cable) relist(ctx context.Context, r *shipRun) error {
	l, err := c.list(ctx, r.store)
	if err != nil {
		return err
	}
	r.listing, r.letGo = l, false
	from := l.shipFrom(r.lineage, r.size, l.holds.Shipped)
	switch {
	case r.cut == 0:
		if from, err = c.startAt(ctx, r, from); err != nil {
			return err
		}
		if from, err = c.firstSegment(ctx, r, from); err != nil {
			return err
		}
	case from == 0 || from >= r.cut || slices.Contains(r.lost, l.holds.Shipped.End):
		return nil
	}
	r.cut, r.unsealed = from, nil
	return c.unsealedAt(ctx, r)
}

func (c *Cable) startAt(ctx context.Context, r *shipRun, from cluster.Position) (cluster.Position, error) {
	shipped, last := r.listing.holds.Shipped, r.listing.last()
	if shipped == last || !r.lineage.Holds(shipped.Term, shipped.End) {
		return from, nil
	}
	hole := shipped.End
	p := cutPiece(r.lineage, r.size, hole-hole%cluster.Position(r.size), hole, hole+1)
	_, err := c.pg.LogBytes(ctx, p.Number, p.From, p.To)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return r.listing.shipFrom(r.lineage, r.size, last), nil
	case err != nil:
		return 0, err
	}
	return from, nil
}

func (c *Cable) firstSegment(ctx context.Context, r *shipRun, from cluster.Position) (cluster.Position, error) {
	if len(r.lineage) < 2 {
		return from, nil
	}
	f := r.lineage[len(r.lineage)-1]
	first := f.At - f.At%cluster.Position(r.size)
	if from <= first {
		return from, nil
	}
	_, err := c.pg.LogBytes(ctx, f.Number, first, first+1)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return from, nil
	case err != nil:
		return 0, err
	}
	return first, nil
}

func (c *Cable) unsealedAt(ctx context.Context, r *shipRun) error {
	if r.cut == 0 {
		return nil
	}
	start := (r.cut - 1) - (r.cut-1)%cluster.Position(r.size)
	file := cutPiece(r.lineage, r.size, start, start, start+cluster.Position(r.size))
	objects, err := r.client.List(ctx, logPrefix(file.Number, file.Segment))
	if err != nil {
		return failed(fmt.Errorf("list %s: %w", logPrefix(file.Number, file.Segment), err))
	}
	if !slices.ContainsFunc(objects, func(o s3.Object) bool { p, ok := pieceOf(o.Key); return ok && p.Seal && sameSegment(p, file) }) {
		r.unsealed = []cluster.Position{start}
	}
	return nil
}

func (c *Cable) ship(ctx context.Context, r *shipRun, end cluster.Position) error {
	if r.cut == 0 {
		return nil
	}
	if err := c.shipHistories(ctx, r, end); err != nil {
		return err
	}
	if err := c.seal(ctx, r, end); err != nil {
		return err
	}
	size := cluster.Position(r.size)
	for r.cut < end {
		start := r.cut - r.cut%size
		p := cutPiece(r.lineage, r.size, start, r.cut, min(end, start+size))
		to, sealed, err := c.heldTo(ctx, r, p, end)
		if err != nil {
			return err
		}
		if to == r.cut {
			log, err := c.pg.LogBytes(ctx, p.Number, p.From, p.To)
			if errors.Is(err, fs.ErrNotExist) {
				c.log.Warn("the log was let go before it was shipped; the place holds a gap", "from", p.From, "to", start+size)
				r.lost = append(r.lost, r.cut)
				r.cut, r.letGo = start+size, true
				r.unsealed = slices.DeleteFunc(r.unsealed, func(s cluster.Position) bool { return s == start })
				continue
			}
			if err != nil {
				return err
			}
			if to, err = c.filePiece(ctx, r, p, log); err != nil {
				return failed(fmt.Errorf("ship %s: %w", pieceKey(p), err))
			}
		}
		if sealed {
			r.unsealed = slices.DeleteFunc(r.unsealed, func(s cluster.Position) bool { return s == start })
		} else if !slices.Contains(r.unsealed, start) {
			r.unsealed = append(r.unsealed, start)
		}
		r.cut = to
		if err := c.seal(ctx, r, end); err != nil {
			return err
		}
	}
	return nil
}

func (c *Cable) heldTo(ctx context.Context, r *shipRun, p Piece, end cluster.Position) (cluster.Position, bool, error) {
	h, ok := r.listing.heldAt(p)
	if !ok {
		return p.From, false, nil
	}
	kept, err := heldLog(ctx, r.client, h.Piece)
	if errors.Is(err, s3.ErrNotFound) {
		return p.From, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	to, err := c.agrees(ctx, p, h.key, kept, end)
	if err == nil && h.Seal {
		to = h.To
	}
	return to, h.Seal, err
}

func (c *Cable) filePiece(ctx context.Context, r *shipRun, p Piece, log []byte) (cluster.Position, error) {
	key := pieceKey(p)
	pinned, _, done, err := c.sealer(r.client)
	if err != nil {
		return 0, err
	}
	defer done()
	err = pinned.Put(ctx, key, log, s3.IfAbsent)
	if !errors.Is(err, s3.ErrExists) {
		return p.To, err
	}
	kept, err := heldLog(ctx, pinned, p)
	if err != nil {
		return 0, err
	}
	return c.agrees(ctx, p, key, kept, p.To)
}

func (c *Cable) agrees(ctx context.Context, p Piece, key string, kept []byte, end cluster.Position) (cluster.Position, error) {
	if len(kept) == 0 {
		return 0, fmt.Errorf("%s: %w", key, ErrDiffers)
	}
	n := min(cluster.Position(len(kept)), end-p.From)
	log, err := c.pg.LogBytes(ctx, p.Number, p.From, p.From+n)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return p.From + cluster.Position(len(kept)), nil
	case err != nil:
		return 0, err
	case !bytes.Equal(kept[:n], log):
		return 0, fmt.Errorf("%s: %w", key, ErrDiffers)
	}
	return p.From + n, nil
}

func heldLog(ctx context.Context, client *seal.Store, p Piece) ([]byte, error) {
	key := pieceKey(p)
	log, err := getAll(ctx, client, key)
	if err == nil && p.Seal {
		log, err = decompress(log)
		if err != nil {
			return nil, unopenedAt{key: key, err: err}
		}
	}
	if unopened(err) {
		return nil, unopenedAt{key: key, err: err}
	}
	if err != nil {
		return nil, failed(fmt.Errorf("read %s: %w", key, err))
	}
	return log, nil
}

func (c *Cable) shipHistories(ctx context.Context, r *shipRun, end cluster.Position) error {
	for i, f := range r.lineage {
		if i == 0 || f.At >= end || r.histories[f.Number] {
			continue
		}
		body, err := c.pg.History(ctx, f.Number)
		if errors.Is(err, fs.ErrNotExist) {
			r.histories[f.Number] = true
			continue
		}
		if err != nil {
			return err
		}
		key := historyKey(f.Number, r.lineage[i-1].Number, f.At)
		if err := c.file(ctx, r.client, key, body); err != nil {
			return failed(fmt.Errorf("ship %s: %w", key, err))
		}
		r.histories[f.Number] = true
	}
	return nil
}

func (c *Cable) seal(ctx context.Context, r *shipRun, end cluster.Position) error {
	size := cluster.Position(r.size)
	for len(r.unsealed) > 0 && r.unsealed[0]+size <= min(end, r.cut) {
		start := r.unsealed[0]
		seal := cutPiece(r.lineage, r.size, start, start, start+size)
		seal.Seal = true
		log, err := c.pg.LogBytes(ctx, seal.Number, seal.From, seal.To)
		switch {
		case errors.Is(err, fs.ErrNotExist):
		case err != nil:
			return err
		default:
			err := c.file(ctx, r.client, pieceKey(seal), log)
			if unopened(err) {
				return unopenedAt{key: pieceKey(seal), err: err}
			}
			if err != nil {
				return failed(fmt.Errorf("seal %s: %w", pieceKey(seal), err))
			}
		}
		r.unsealed = r.unsealed[1:]
	}
	return nil
}

func (c *Cable) release(ctx context.Context, r *shipRun) error {
	upTo := r.cut
	if len(r.unsealed) > 0 {
		upTo = min(upTo, r.unsealed[0])
	}
	at := upTo - upTo%cluster.Position(r.size)
	if r.releasing && at == r.released {
		return nil
	}
	if err := c.pg.Release(ctx, upTo); err != nil {
		return err
	}
	r.released, r.releasing = at, true
	return nil
}

func (c *Cable) cannotShip(w *writer, err error) {
	var u unopenedAt
	if errors.As(err, &u) {
		c.stopsAt(u.key)
		c.warn(w, "the store holds an object that does not open where the log ships from; the cable ships nothing past it", "object", u.key, "err", u.err)
		return
	}
	if w.atOnce && errors.Is(err, ErrDiffers) {
		c.superseded(err.Error())
		return
	}
	if !errors.Is(err, cluster.ErrUnreachable) && !errors.Is(err, s3.ErrUnreachable) {
		c.warn(w, "the cable cannot ship the log", "err", err)
		return
	}
	if !w.down {
		why := "the primary holds the unshipped log up to its limit"
		if w.atOnce {
			why = "commits wait until it can"
		}
		c.log.Warn("the cable cannot reach the store; "+why, "err", err)
	}
	w.down = true
}

func (c *Cable) warn(w *writer, msg string, args ...any) {
	if said := fmt.Sprint(append([]any{msg}, args...)...); said != w.said {
		c.log.Warn(msg, args...)
		w.said = said
	}
}
