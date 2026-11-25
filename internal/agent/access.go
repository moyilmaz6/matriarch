package agent

import (
	"context"
	"slices"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// Keep runs beside Run, so a write waiting for confirmation or a slot waiting for open transactions never holds up a round or a vote: each round, while this member is primary, it makes access true, the application's database open or closed as the round last decided, and makes each following asked for within the last PrimaryLost; a round where nothing differs is a few reads.
func (a *Agent) Keep(ctx context.Context, followings func() []string) error {
	next := a.clock.After(0)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-next:
			next = a.clock.After(a.cfg.Timers.Round)
		}
		state, err := a.pg.Observe(ctx)
		if err != nil || !state.Primary {
			continue
		}
		err = a.accessInTurn(ctx)
		switch {
		case ctx.Err() != nil:
			return nil
		case !a.said.changed("access", ErrText(err)):
		case err != nil:
			a.log.Warn("access: not made true yet; tried again next round", "err", err)
		default:
			a.log.Info("access: made true")
		}
		for _, slot := range followings() {
			if slices.ContainsFunc(state.Followers, func(f cluster.Follower) bool { return f.Slot == slot && !f.Lost }) {
				continue
			}
			err := a.pg.BeFollowed(ctx, slot)
			switch {
			case ctx.Err() != nil:
				return nil
			case a.said.changed("following made", ErrText(err)) && err != nil:
				a.log.Warn("a following is not made yet; made again while it is asked for", "slot", slot, "err", err)
			}
		}
	}
}

// accessInTurn makes access true as the round last decided, nothing until it decided in this primary run.
func (a *Agent) accessInTurn(ctx context.Context) error {
	select {
	case a.access.turn <- struct{}{}:
		defer func() { <-a.access.turn }()
	case <-ctx.Done():
		return ctx.Err()
	}
	a.access.mu.Lock()
	open, decided := a.access.open, a.access.decided
	a.access.mu.Unlock()
	if !decided {
		return nil
	}
	return a.pg.Access(ctx, open)
}

// SetAccess keeps the round's decision on the application's database for Keep.
func (a *Agent) SetAccess(open bool) {
	a.access.mu.Lock()
	a.access.open, a.access.decided = open, true
	a.access.mu.Unlock()
}

// ForgetAccess makes Keep wait until the round decides again: a new primary run.
func (a *Agent) ForgetAccess() {
	a.access.mu.Lock()
	a.access.decided = false
	a.access.mu.Unlock()
}

// Close takes Access's turn, keeps the database closed and runs closing in that turn.
func (a *Agent) Close(ctx context.Context, closing func(context.Context) error) error {
	select {
	case a.access.turn <- struct{}{}:
		defer func() { <-a.access.turn }()
	case <-ctx.Done():
		return ctx.Err()
	}
	a.access.mu.Lock()
	a.access.open = false
	a.access.mu.Unlock()
	return closing(ctx)
}
