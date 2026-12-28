package member

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/safety"
)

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

func (a *Member) judge(ctx context.Context, k safety.Knowledge, primaryHeard bool) {
	lag, fresh := int64(-1), false
	if k.Postgres.Primary || k.Postgres.Streaming || !primaryHeard {
		lag, fresh = a.body.Judge(ctx, k.Postgres, k.Log.Lineage, a.wanted.MaxLag)
	}
	a.reads.lag = lag
	a.reads.serves = fresh && !k.Marked && !k.Unreadable && !a.founding.on
	a.noteReads()
}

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

func (a *Member) leaveReads() {
	a.reads.left = true
	a.body.SetRead(false, a.reads.hosts)
}
