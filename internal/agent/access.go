package agent

import (
	"context"
	"slices"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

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

func (a *Agent) SetAccess(open bool) {
	a.access.mu.Lock()
	a.access.open, a.access.decided = open, true
	a.access.mu.Unlock()
}

func (a *Agent) ForgetAccess() {
	a.access.mu.Lock()
	a.access.decided = false
	a.access.mu.Unlock()
}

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
