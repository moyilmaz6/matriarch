// Package chain follows a database from its first birth to the one that is current.
package chain

import (
	"fmt"
	"slices"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

var (
	ErrAmbiguous = fmt.Errorf("%w: more than one could be", cluster.ErrNoCurrent)
	ErrOver      = fmt.Errorf("%w: the last one ended and nothing came after it", cluster.ErrNoCurrent)
)

// Walk returns first and every database that came after it, as each end names the next; the last one has no end and is current.
func Walk(first cluster.Identity, births []cluster.Identity, end func(cluster.ClusterID) (cluster.Stopped, error)) ([]cluster.Identity, error) {
	walked := []cluster.Identity{first}
	for {
		at := walked[len(walked)-1].Cluster
		stopped, err := end(at)
		switch {
		case err != nil:
			return nil, err
		case stopped.Empty():
			return walked, nil
		case stopped.HandedTo == "":
			return nil, fmt.Errorf("%w: %s", ErrOver, at)
		case slices.ContainsFunc(walked, func(b cluster.Identity) bool { return b.Cluster == stopped.HandedTo }):
			return nil, fmt.Errorf("%w: %s and %s end in each other", cluster.ErrNoCurrent, stopped.HandedTo, at)
		}
		i := slices.IndexFunc(births, func(b cluster.Identity) bool { return b.Cluster == stopped.HandedTo })
		if i < 0 {
			return nil, fmt.Errorf("%w: %s ended for %s, and the storage holds no record of its birth", cluster.ErrNoCurrent, at, stopped.HandedTo)
		}
		walked = append(walked, births[i])
	}
}
