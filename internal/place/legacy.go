package place

import (
	"context"
	"fmt"
	"slices"

	"github.com/moyilmaz6/matriarch/internal/chain"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

// successor is the one database an end leads to. One written by v0.2.6 may not name it, and two may have come after it.
func (p *Place) successor(ctx context.Context, c *seal.Store, births []cluster.Identity) func(cluster.ClusterID) (cluster.ClusterID, bool, error) {
	return func(id cluster.ClusterID) (cluster.ClusterID, bool, error) {
		end, err := readJSON[cluster.Stopped](ctx, c.In(string(id)), stoppedKey)
		if err != nil || end.Empty() {
			return "", false, failed(err)
		}
		var took, founded []cluster.ClusterID
		for _, b := range births {
			if b.TakesOver != id {
				continue
			}
			took = append(took, b.Cluster)
			switch is, err := p.founded(ctx, c, b.Cluster); {
			case err != nil:
				return "", true, err
			case is || b.Cluster == end.HandedTo:
				founded = append(founded, b.Cluster)
			}
		}
		if end.HandedTo != "" && !slices.Contains(founded, end.HandedTo) {
			founded = append(founded, end.HandedTo)
		}
		switch {
		case len(founded) == 1:
			return founded[0], true, nil
		case len(took) == 0:
			return "", true, nil
		case len(took) == 1 && len(founded) == 0:
			return took[0], true, nil
		case len(founded) == 0:
			founded = took
		}
		return "", true, fmt.Errorf("%w: %s came after %s", chain.ErrAmbiguous, names(founded), id)
	}
}

func (p *Place) openedBefore(ctx context.Context, c *seal.Store, id cluster.ClusterID) (bool, error) {
	birth, err := readJSON[cluster.Identity](ctx, c.In(string(id)), identityKey)
	if err != nil || birth.Empty() || birth.Name != "" {
		return false, failed(err)
	}
	if birth.Follows {
		end, err := readJSON[cluster.Stopped](ctx, c.In(string(birth.FromCluster)), stoppedKey)
		return end.HandedTo == id, failed(err)
	}
	founded, err := readJSON[cluster.Founded](ctx, c.In(string(id)), foundedKey)
	return !founded.Empty(), failed(err)
}
