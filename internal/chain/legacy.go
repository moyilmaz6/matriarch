package chain

import (
	"slices"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// end is the end of a database and the one it leads to. An end written by v0.2.6 may not name it, and two may have come after it; then a person says which.
func (r Records) end(id cluster.ClusterID) (cluster.Stopped, error) {
	of := r.Of[id]
	end := of.End
	if of.Err != nil || end.Empty() || !end.Answer.Empty() {
		return end, of.Err
	}
	var took, founded []cluster.ClusterID
	for _, b := range r.births() {
		if b.TakesOver != id {
			continue
		}
		took = append(took, b.Cluster)
		switch next := r.Of[b.Cluster]; {
		case next.Err != nil:
			return cluster.Stopped{}, next.Err
		case !next.Founded.Empty() || b.Cluster == end.HandedTo:
			founded = append(founded, b.Cluster)
		}
	}
	if end.HandedTo != "" && !slices.Contains(founded, end.HandedTo) {
		founded = append(founded, end.HandedTo)
	}
	if len(founded) == 0 {
		founded = took
	}
	switch {
	case len(founded) == 1:
		end.HandedTo = founded[0]
	case len(founded) > 1 && of.Next == "":
		return end, &cluster.Ambiguous{After: id, Could: founded}
	case len(founded) > 1:
		end.HandedTo = of.Next
	}
	return end, nil
}

// pick is the one line of a name, or the one a person said it is.
func (r Records) pick(name string, lines [][]cluster.Identity) ([]cluster.Identity, error) {
	if len(lines) == 1 {
		return lines[0], nil
	}
	a := &cluster.Ambiguous{Name: name}
	for _, line := range lines {
		if Includes(line, r.Names[name]) {
			return line, nil
		}
		a.Could = append(a.Could, line[len(line)-1].Cluster)
	}
	slices.Sort(a.Could)
	return nil, a
}

// Opened is whether a database may take writes. One that was born without a name is from before the store said so.
func (r Records) Opened(id cluster.ClusterID) bool {
	switch of := r.Of[id]; {
	case of.Opened:
		return true
	case of.Birth.Empty() || of.Birth.Name != "":
		return false
	case of.Birth.Follows:
		return r.Of[of.Birth.FromCluster].End.HandedTo == id
	default:
		return !of.Founded.Empty()
	}
}

// last counts the databases of a line up to the last one that runs under the cluster's own name. A birth of v0.2.6 does not say its name.
func (n Named) last(walked []cluster.Identity) int {
	last := 0
	for i, b := range walked {
		first, unnamed := i == 0 && !n.Built, b.Name == "" && b.Rebuilds() && last == i && i > 0
		if first || unnamed || b.Name == n.Name || b.Cluster == n.Claimed {
			last = i + 1
		}
	}
	return last
}
