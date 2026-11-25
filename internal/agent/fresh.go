package agent

import (
	"context"
	"sync"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// store is how fresh the replay was against the store when it was last read off the round, while this instance did not stream; read is false while that is unknown, a reading begins at most once per PrimaryLost after the last began, and each stream seen starts a new era, so a reading begun before it is dropped and the next begins at once.
type store struct {
	mu        sync.Mutex
	reading   bool
	began     time.Time
	read      bool
	era       int
	freshness cluster.Freshness
}

// Judge is how many microseconds this instance judges itself behind, -1 when it cannot tell, and whether it is within maxLag: a primary is never behind and never serves reads; a standby that streams is as far behind as Postgres says, and one that does not is as far behind the store's shipped end, along its own lineage, as the store's own time at the last reading says against its time of the first piece the replay lacked then.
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

// forgetStore drops the last reading, so a stream that breaks is judged on a reading taken after it.
func (a *Agent) forgetStore() {
	a.store.mu.Lock()
	defer a.store.mu.Unlock()
	a.store.read, a.store.began = false, time.Time{}
	a.store.era++
}
