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

// Walk returns first and every database that came after it, as each end leads to the next; the last one has no end and is current. It stops before one that on refuses.
func Walk(first cluster.Identity, births []cluster.Identity, next func(cluster.ClusterID) (id cluster.ClusterID, ended bool, err error), on func(cluster.Identity) bool) ([]cluster.Identity, error) {
	walked := []cluster.Identity{first}
	for {
		at := walked[len(walked)-1].Cluster
		id, ended, err := next(at)
		switch {
		case err != nil:
			return nil, err
		case !ended:
			return walked, nil
		case id == "":
			return nil, fmt.Errorf("%w: %s", ErrOver, at)
		case slices.ContainsFunc(walked, func(b cluster.Identity) bool { return b.Cluster == id }):
			return nil, fmt.Errorf("%w: %s and %s end in each other", cluster.ErrNoCurrent, id, at)
		}
		i := slices.IndexFunc(births, func(b cluster.Identity) bool { return b.Cluster == id })
		if i < 0 {
			return nil, fmt.Errorf("%w: %s ended for %s, and the storage holds no record of its birth", cluster.ErrNoCurrent, at, id)
		}
		if on != nil && !on(births[i]) {
			return walked, nil
		}
		walked = append(walked, births[i])
	}
}
