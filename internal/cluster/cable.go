package cluster

import "slices"

type Confirmed struct {
	Cluster ClusterID
	History History
	Lineage Lineage
}

func (c Confirmed) Empty() bool { return c.History.Term == 0 }

func (c Confirmed) Holds(number Term, end Position) bool {
	return !c.Empty() && end <= c.History.End && c.Lineage.Holds(number, end)
}

func (c Confirmed) Began(number Term) bool {
	i := slices.IndexFunc(c.Lineage, func(f Fork) bool { return f.Number == number })
	return !c.Empty() && i >= 0 && c.Lineage[i].At < c.History.End
}

type Point struct {
	Until   Moment
	At      Position
	Through Position
}

type Fill struct {
	Place   string
	Highest Term
	Point   Point
	Promote bool
}
