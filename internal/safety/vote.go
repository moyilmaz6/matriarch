package safety

import (
	"slices"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

func lost(k Knowledge) bool { return k.Marked || k.Unreadable }

// mayCampaign lets a disk outside its latest membership campaign only while no member it hears is as advanced.
func mayCampaign(k Knowledge, h Hearsay) bool {
	if lost(k) || k.Log.Empty() {
		return false
	}
	members := k.Log.Membership()
	return members.Contains(k.Self) || !slices.ContainsFunc(h.Peers, func(s cluster.Status) bool {
		return members.Contains(s.Member) && !s.History.Behind(k.Log.History())
	})
}

func outside(k Knowledge) bool { return !k.Log.Membership().Contains(k.Self) }

func canFollow(l cluster.Log, lineage cluster.Lineage) bool {
	return lineage.Holds(l.History().Term, l.End)
}

func mayVoteFor(k Knowledge, candidate cluster.MemberID, term cluster.Term, theirs cluster.History) bool {
	mine := k.Log.History()
	otherCluster := k.Cluster != "" && k.Log.Cluster != k.Cluster
	switch {
	case lost(k), k.Log.Empty(), otherCluster:
	case candidate == k.Self:
	case term <= mine.Term, !k.Memory.Permits(cluster.VoteMemory{Term: term, VotedFor: candidate}):
	case theirs.Behind(mine):
	default:
		return true
	}
	return false
}

func keptVoter(k Knowledge) Knowledge {
	return Knowledge{Self: k.Self, Cluster: k.Cluster, Memory: k.Memory, Log: k.Kept, Members: k.Members}
}

func keepEnd(mine cluster.Log, lineage cluster.Lineage) cluster.Position {
	if canFollow(mine, lineage) {
		return mine.End
	}
	fork, ok := forkPoint(mine.Lineage, lineage)
	if !ok {
		return 0
	}
	return min(fork, mine.End)
}

func stopFollowing(pg cluster.PostgresState) []Step {
	switch {
	case pg.Primary:
		return []Step{StepDown{}, StopFollowing{}}
	case !pg.Running:
		return []Step{Start{}, StopFollowing{}}
	case !pg.Fenced():
		return []Step{StopFollowing{}}
	}
	return nil
}

func majority(k Knowledge, yes []cluster.MemberID) bool {
	members := k.Log.Membership()
	counted := map[cluster.MemberID]bool{}
	for _, id := range append(yes, k.Self) {
		if members.Contains(id) {
			counted[id] = true
		}
	}
	return len(counted) >= members.Majority()
}
