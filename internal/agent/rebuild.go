package agent

import (
	"context"
	"errors"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

func (a *Agent) RebuildAside(ctx context.Context, from *cluster.Upstream) {
	a.Background(ctx, func(ctx context.Context) func() {
		err := a.Rebuild(ctx, from)
		return func() {
			if a.said.changed("rebuild", ErrText(err)) && err != nil {
				a.log.Warn("rebuild failed; it is tried again next round", "err", err)
			}
		}
	})
}

// Rebuild is the one rebuild routine for safety.Rebuild and founding.Rebuild: the cable fills the empty disk, else, while the store cannot be reached or holds no copy that counts, a direct copy from the live member from, if any; it ends started and following from.
func (a *Agent) Rebuild(ctx context.Context, from *cluster.Upstream) error {
	_, err := a.cable.Fill(ctx, cluster.Fill{})
	switch {
	case err == nil:
		return a.serve(ctx, from)
	case !errors.Is(err, cluster.ErrUnreachable) && !errors.Is(err, cluster.ErrNoCopy):
		return err
	case from == nil:
		a.Wait("no copy to fill from and no live member to copy from")
		return nil
	}
	a.log.Warn("copying directly from a live member", "from", from.Member, "err", err)
	if err := a.pg.Clone(ctx, *from); err != nil {
		return err
	}
	return a.serve(ctx, from)
}

func (a *Agent) serve(ctx context.Context, from *cluster.Upstream) error {
	if from != nil {
		if err := a.pg.Follow(ctx, *from); err != nil {
			return err
		}
	}
	return a.pg.Start(ctx)
}
