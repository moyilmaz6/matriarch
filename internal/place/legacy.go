package place

import (
	"context"
	"fmt"

	"github.com/moyilmaz6/matriarch/internal/chain"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

func (p *Place) tookOver(ctx context.Context, c *seal.Store, ended cluster.ClusterID, births []cluster.Identity) (cluster.ClusterID, error) {
	var took, founded []cluster.ClusterID
	for _, b := range births {
		if b.TakesOver != ended {
			continue
		}
		took = append(took, b.Cluster)
		f, err := readJSON[cluster.Founded](ctx, c.In(string(b.Cluster)), foundedKey)
		if err != nil {
			return "", failed(err)
		}
		if !f.Empty() {
			founded = append(founded, b.Cluster)
		}
	}
	switch {
	case len(took) == 0:
		return "", nil
	case len(took) == 1:
		return took[0], nil
	case len(founded) == 1:
		return founded[0], nil
	}
	return "", fmt.Errorf("%w: %s came after %s", chain.ErrAmbiguous, names(took), ended)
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
