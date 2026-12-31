package place

import (
	"fmt"

	"github.com/moyilmaz6/matriarch/internal/chain"
	"github.com/moyilmaz6/matriarch/internal/cluster"
)

func named(end cluster.Stopped, births []cluster.Identity) (cluster.Stopped, error) {
	if end.Empty() || end.HandedTo != "" {
		return end, nil
	}
	var took []cluster.ClusterID
	for _, b := range births {
		if b.TakesOver == end.Cluster {
			took = append(took, b.Cluster)
		}
	}
	switch len(took) {
	case 0:
		return end, nil
	case 1:
		end.HandedTo = took[0]
		return end, nil
	}
	return cluster.Stopped{}, fmt.Errorf("%w: %s after %s", chain.ErrAmbiguous, names(took), end.Cluster)
}
