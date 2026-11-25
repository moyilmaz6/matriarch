package member

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/safety"
)

// noteWrite keeps the primary this agent counts for the write door.
func (a *Member) noteWrite(k safety.Knowledge) {
	var host string
	var at time.Time
	switch {
	case k.Postgres.Primary && !a.founding.on:
		host, at = a.base.Address, a.primary.seen
	case a.primary.seen.After(a.primary.ended):
		host, at = cmp.Or(a.heard[a.primary.from].status.Address, a.addresses[a.primary.from].host), a.primary.seen
	}
	a.body.SetWrite(host, at)
}

// judge is this member's own freshness and where its read door goes: a member serves reads while it is a readable standby of its cluster within reads.maxLag, outside a founding; one that hears a primary it does not stream from cannot tell, since the store is the reference only with no primary heard.
func (a *Member) judge(ctx context.Context, k safety.Knowledge, primaryHeard bool) {
	lag, fresh := int64(-1), false
	if k.Postgres.Primary || k.Postgres.Streaming || !primaryHeard {
		lag, fresh = a.body.Judge(ctx, k.Postgres, k.Log.Lineage, a.wanted.MaxLag)
	}
	a.reads.lag = lag
	a.reads.serves = fresh && !k.Marked && !k.Unreadable && !a.founding.on
	a.noteReads()
}

// noteReads keeps where the read door goes: this agent's own Postgres while it serves reads, else the other members whose last status says they serve reads and do not lead, by the address they announced.
func (a *Member) noteReads() {
	var hosts []string
	for id, h := range a.heard {
		if id != a.base.Self && h.status.ServesReads && h.status.Role != cluster.Primary && h.status.Address != "" {
			hosts = append(hosts, h.status.Address)
		}
	}
	slices.Sort(hosts)
	a.reads.hosts = hosts
	a.body.SetRead(a.reads.serves && !a.reads.left, hosts)
}

// leaveReads takes this agent's own Postgres out of its read door until the next round observes it, so the door goes to the other members that serve reads.
func (a *Member) leaveReads() {
	a.reads.left = true
	a.body.SetRead(false, a.reads.hosts)
}
