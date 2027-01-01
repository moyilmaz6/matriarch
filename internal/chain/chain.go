// Package chain follows a database from its first birth to the one that is current.
package chain

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

var ErrOver = fmt.Errorf("%w: the last one ended and nothing came after it", cluster.ErrNoCurrent)

// Walk returns first and every database that came after it, as each end leads to the next; the last one has no end and is current. With an error it returns how far it came.
func Walk(first cluster.Identity, births []cluster.Identity, endOf func(cluster.ClusterID) (cluster.Stopped, error)) ([]cluster.Identity, error) {
	walked := []cluster.Identity{first}
	for {
		at := walked[len(walked)-1]
		end, err := endOf(at.Cluster)
		switch {
		case err != nil:
			return walked, err
		case end.Empty():
			return walked, nil
		case end.HandedTo == "":
			return walked, fmt.Errorf("%w: %s", ErrOver, at.Cluster)
		case slices.ContainsFunc(walked, func(b cluster.Identity) bool { return b.Cluster == end.HandedTo }):
			return walked, fmt.Errorf("%w: %s and %s end in each other", cluster.ErrNoCurrent, end.HandedTo, at.Cluster)
		}
		i := slices.IndexFunc(births, func(b cluster.Identity) bool { return b.Cluster == end.HandedTo })
		switch {
		case i >= 0:
			walked = append(walked, births[i])
		case !end.Answer.Empty():
			walked = append(walked, unborn(at, end))
		default:
			return walked, fmt.Errorf("%w: %s ended for %s, and the storage holds no record of its birth", cluster.ErrNoCurrent, at.Cluster, end.HandedTo)
		}
	}
}

func unborn(before cluster.Identity, end cluster.Stopped) cluster.Identity {
	return cluster.Identity{Cluster: end.HandedTo, Name: end.Answer.Name, Endpoint: before.Endpoint, TakesOver: before.Cluster, Declared: end.Answer.Lost}
}

// Left says what a rebuild that comes after the last of these starts from: the last one that may have taken writes, and every copy of it that was begun after.
func Left(before []cluster.Identity, opened func(cluster.ClusterID) (bool, error)) (cluster.Left, error) {
	var left cluster.Left
	var copies []cluster.Identity
	for _, b := range before {
		is, err := opened(b.Cluster)
		switch {
		case err != nil:
			return cluster.Left{}, err
		case is:
			left.Last, left.Lost, copies = b, nil, nil
		case b.Born() && !b.Follows:
			copies = append(copies, b)
		}
		if !is && b.Rebuilds() {
			left.Lost = append(left.Lost, b.Declared...)
		}
		left.Before = append(left.Before, b.Cluster)
	}
	left.From = []cluster.Begun{{Cluster: left.Last.Cluster}}
	for _, b := range copies {
		i := slices.IndexFunc(left.From, func(f cluster.Begun) bool { return f.Cluster == b.FromCluster })
		if i >= 0 {
			left.From = append(left.From, cluster.Begun{Cluster: b.Cluster, Term: cmp.Or(left.From[i].Term, b.FromTerm)})
		}
	}
	return left, nil
}
