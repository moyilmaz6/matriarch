package agent

import (
	"context"
	"sync"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

type store struct {
	mu        sync.Mutex
	reading   bool
	began     time.Time
	read      bool
	era       int
	freshness cluster.Freshness
}

func (a *Agent) Judge(ctx context.Context, state cluster.PostgresState, lineage cluster.Lineage, maxLag time.Duration) (lag int64, fresh bool) {
	switch {
	case !state.Running:
		lag = -1
	case state.Primary:
		return 0, false
	case state.Streaming:
		a.forgetStore()
		lag = state.Lag
	default:
		lag = a.storeLag(ctx, state.Replayed, lineage)
	}
	return lag, lag >= 0 && time.Duration(lag)*time.Microsecond <= maxLag
}

func (a *Agent) storeLag(ctx context.Context, replayed cluster.Position, lineage cluster.Lineage) int64 {
	a.store.mu.Lock()
	defer a.store.mu.Unlock()
	if now := a.clock.Now(); !a.store.reading && (a.store.began.IsZero() || now.Sub(a.store.began) >= a.cfg.Timers.PrimaryLost) {
		a.store.reading, a.store.began = true, now
		go a.readStore(ctx, a.store.era, replayed)
	}
	shipped := a.store.freshness.Shipped
	switch {
	case !a.store.read || shipped == (cluster.History{}) || !lineage.Holds(shipped.Term, shipped.End):
		return -1
	case replayed >= shipped.End:
		return 0
	}
	return a.store.freshness.Lag
}

func (a *Agent) readStore(ctx context.Context, era int, replayed cluster.Position) {
	ctx, cancel := context.WithTimeout(ctx, a.cfg.Timers.PrimaryLost)
	defer cancel()
	freshness, err := a.cable.Freshness(ctx, replayed)
	a.store.mu.Lock()
	defer a.store.mu.Unlock()
	a.store.reading = false
	if era == a.store.era {
		a.store.read, a.store.freshness = err == nil, freshness
	}
}

func (a *Agent) forgetStore() {
	a.store.mu.Lock()
	defer a.store.mu.Unlock()
	a.store.read, a.store.began = false, time.Time{}
	a.store.era++
}
