package member

import (
	"cmp"
	"context"
	"errors"
	"fmt"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/safety"
)

// rewindAside carries out a Rewind off the round, like a copy: an unmarked disk is settled, rewound dry, its kept log read and the disk marked; the rewind itself then runs on the marked disk.
func (a *Member) rewindAside(ctx context.Context, r safety.Rewind) {
	if a.mark.on.Load() {
		a.rewindMarked(ctx, r)
		return
	}
	a.body.Background(ctx, func(ctx context.Context) func() {
		kept, err := a.markForRewind(ctx, r)
		return func() {
			if err != nil {
				a.rewindFailed(err)
				return
			}
			a.keepMark(kept)
			a.rewindMarked(ctx, r)
		}
	})
}

func (a *Member) markForRewind(ctx context.Context, r safety.Rewind) (cluster.Log, error) {
	if err := a.pg.Settle(ctx); err != nil {
		return cluster.Log{}, err
	}
	if err := a.pg.DryRewind(ctx, r.From); err != nil {
		return cluster.Log{}, err
	}
	kept, err := a.pg.ReadLogUntil(ctx, r.Keep)
	if err != nil {
		return cluster.Log{}, fmt.Errorf("read the log the disk keeps: %w", err)
	}
	if err := a.disk.Mark(ctx, kept); err != nil {
		return cluster.Log{}, fmt.Errorf("mark: %w", err)
	}
	return kept, nil
}

func (a *Member) rewindMarked(ctx context.Context, r safety.Rewind) {
	a.body.Background(ctx, func(ctx context.Context) func() {
		err := a.pg.Rewind(ctx, r.From, r.Lineage)
		if err == nil {
			if err = a.disk.Unmark(ctx); err != nil {
				err = fmt.Errorf("unmark: %w", err)
			}
		}
		return func() {
			if err != nil {
				a.rewindFailed(err)
				return
			}
			a.mark.on.Store(false)
			a.mark.kept = cluster.Log{}
		}
	})
}

// rewindFailed leaves the mark as it is: a marked disk rewinds again once it hears a primary.
func (a *Member) rewindFailed(err error) {
	if errors.Is(err, cluster.ErrCannotRewind) {
		a.mark.cannotRewind = true
		a.needsReplacing(err.Error())
		return
	}
	a.log.Warn("rewind failed", "err", err)
}

// keepMark replaces what the agent last knew and announced with the marked disk, so no status says the old history.
func (a *Member) keepMark(kept cluster.Log) {
	a.mark.on.Store(true)
	a.mark.kept = kept
	a.known = safety.Knowledge{Self: a.base.Self, Cluster: cmp.Or(a.known.Cluster, kept.Cluster), Memory: a.memory, Members: a.wanted.Members, Marked: true, Kept: kept}
	a.announced = a.status(a.known, safety.Hearsay{})
}
