package cluster

import "slices"

// Confirmed is the one fact the cluster publishes: a majority holds the log of Cluster through History.End on history History.Term, along Lineage. The cable ships nothing past it.
type Confirmed struct {
	Cluster ClusterID
	History History
	Lineage Lineage
}

func (c Confirmed) Empty() bool { return c.History.Term == 0 }

func (c Confirmed) Holds(number Term, end Position) bool {
	return !c.Empty() && end <= c.History.End && c.Lineage.Holds(number, end)
}

// Began says history number began inside the confirmed log, so its history file may ship.
func (c Confirmed) Began(number Term) bool {
	i := slices.IndexFunc(c.Lineage, func(f Fork) bool { return f.Number == number })
	return !c.Empty() && i >= 0 && c.Lineage[i].At < c.History.End
}

// Point is where a fill's log stops: at Until, else just before At, else just after the record that starts at Through, else at the end of what the place holds.
type Point struct {
	Until   Moment
	At      Position
	Through Position
}

// Fill is the one act: fill an empty disk from Place (the store when empty) with the newest copy that counts at Point. With Promote (a founding's fill) the log is replayed up to Point, taking no history above Highest, which it must name, and promoted onto the next history number; without it the standby's start replays the log. Either way it ends on a stopped disk.
type Fill struct {
	Place   string
	Highest Term
	Point   Point
	Promote bool
}
