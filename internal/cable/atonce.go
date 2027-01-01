package cable

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

func (c *Cable) WriteAtOnce(ctx context.Context, flushed func() cluster.Confirmed, arrived <-chan struct{}, held func(cluster.History)) error {
	w := writer{atOnce: true}
	tend := time.After(0)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tend:
			c.tend(ctx, flushed(), &w)
			tend = time.After(shipEvery)
		case <-c.now:
			c.tend(ctx, flushed(), &w)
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

func (c *Cable) tend(ctx context.Context, fact cluster.Confirmed, w *writer) {
	c.write(ctx, fact, w)
	c.relistAtOnce(ctx, w)
}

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
