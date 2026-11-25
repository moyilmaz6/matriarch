package cable

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// WriteAtOnce is the writer of one instance: the same pieces, names and listing as Write, but a piece is cut and put each time arrived says Postgres sent more log, one put in flight. held(h) says the store holds the log of the run's history up to h.End once a copy counts, no gap lies between it and the end, and the listing, read again every step, shows no history above the run's, so a disk the store has moved past gets no yes; the cut it says is only ever one it compared or put. It seals, copies and lets Postgres remove the shipped log as Write does, and holds no limit, so unshipped log is never let go.
func (c *Cable) WriteAtOnce(ctx context.Context, flushed func() cluster.Confirmed, arrived <-chan struct{}, held func(cluster.History)) error {
	w := writer{atOnce: true}
	tend := time.After(0)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tend:
			c.write(ctx, flushed(), &w)
			c.relistAtOnce(ctx, &w)
			tend = time.After(shipEvery)
		case <-arrived:
			c.shipAtOnce(ctx, flushed(), &w)
		}
		r := &w.run
		if h := r.listing.at(0); r.on && !c.Superseded() && !r.letGo && !h.Newest.Empty() && !h.GapCrossed() && h.Shipped.Term <= r.term {
			held(cluster.History{Term: r.term, End: r.cut})
		}
	}
}

// shipAtOnce ships the log from the cut to the flushed end in the run Write's own step began; a fact that no longer matches the run waits for that step.
func (c *Cable) shipAtOnce(ctx context.Context, fact cluster.Confirmed, w *writer) {
	r := &w.run
	if c.Superseded() || !r.on || fact.History.End <= r.cut || r.cluster != fact.Cluster || r.term != fact.History.Term || !slices.Equal(r.lineage, fact.Lineage) {
		return
	}
	if err := c.ship(ctx, r, fact.History.End); err != nil {
		r.on = false
		c.cannotShip(w, err)
	}
}

// relistAtOnce lists the folder again every step, so a history above the run's that another disk shipped stops the yeses within a step, and a gap the cut filled no longer holds them back.
func (c *Cable) relistAtOnce(ctx context.Context, w *writer) {
	r := &w.run
	if !r.on {
		return
	}
	if err := c.relist(ctx, r); err != nil {
		r.on = false
		c.cannotShip(w, err)
		return
	}
	if h := r.listing.at(0).Shipped; h.Term > r.term {
		c.superseded(fmt.Sprintf("the store holds history %d above this run's %d", h.Term, r.term))
	}
}
