package safety

import (
	"cmp"
	"maps"
	"slices"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// Confirmed is the cluster's one published fact: on a primary, how far a majority of its latest membership holds its log, and in which term; zero when it does not lead or no majority holds any of it.
func Confirmed(k Knowledge) cluster.Confirmed {
	if !k.Postgres.Primary {
		return cluster.Confirmed{}
	}
	members := confirming(k)
	held := map[cluster.MemberID]cluster.Position{}
	if members.Contains(k.Self) {
		held[k.Self] = k.Log.End
	}
	for _, r := range k.Postgres.Replicas {
		if r.Member != k.Self && members.Contains(r.Member) {
			held[r.Member] = max(held[r.Member], r.Flushed)
		}
	}
	need := members.Majority()
	if len(held) < need {
		return cluster.Confirmed{}
	}
	ends := slices.SortedFunc(maps.Values(held), func(x, y cluster.Position) int { return cmp.Compare(y, x) })
	return cluster.Confirmed{Cluster: k.Log.Cluster, History: cluster.History{Term: k.Log.History().Term, End: ends[need-1]}, Lineage: k.Log.Lineage}
}

func confirmedAt(k Knowledge, end cluster.Position) bool {
	c := Confirmed(k)
	return !c.Empty() && c.History.End >= end
}

func settled(k Knowledge) bool {
	return k.Log.Term.Primary == k.Self && k.Log.Term.Term == k.Memory.Term &&
		confirmedAt(k, max(k.Log.TermAt, k.Log.ChangeAt))
}

func confirming(k Knowledge) cluster.Membership { return k.Log.Membership() }

// MayRewind names, on a primary, the diverged members a majority of the others holds the log of up to their fork; a retired member that is neither heard nor a replica holds every fork.
func MayRewind(k Knowledge, h Hearsay) []cluster.MemberID {
	_, named := rewinds(k, h)
	return named
}

// CannotRewind names, on a primary, the diverged members that MayRewind does not name yet.
func CannotRewind(k Knowledge, h Hearsay) []cluster.MemberID {
	diverged, named := rewinds(k, h)
	var cannot []cluster.MemberID
	for _, d := range diverged {
		if !slices.Contains(named, d.member) {
			cannot = append(cannot, d.member)
		}
	}
	slices.Sort(cannot)
	return cannot
}

func rewinds(k Knowledge, h Hearsay) (diverged []shared, named []cluster.MemberID) {
	if !k.Postgres.Primary || lost(k) {
		return nil, nil
	}
	for _, s := range h.Peers {
		if sh, ok := sharedWith(k, h, s.Member); ok && sh.diverged && s.Member != k.Self {
			diverged = append(diverged, sh)
		}
	}
	slices.SortFunc(diverged, func(a, b shared) int { return cmp.Or(cmp.Compare(a.end, b.end), cmp.Compare(a.member, b.member)) })
	members := confirming(k)
	for i, d := range diverged {
		held := 0
		for _, m := range members.Members() {
			sh, known := sharedWith(k, h, m)
			forksLater := slices.ContainsFunc(diverged[i+1:], func(e shared) bool { return e.member == m })
			reachesFork := !sh.diverged && sh.end >= d.end
			switch {
			case m == d.member:
			case known && (forksLater || reachesFork), retired(k, h, m):
				held++
			}
		}
		if held >= members.Majority() {
			named = append(named, d.member)
		}
	}
	slices.Sort(named)
	return diverged, named
}

func retired(k Knowledge, h Hearsay, m cluster.MemberID) bool {
	return slices.Contains(k.Log.Retired, m) && confirming(k).Contains(m) && !heard(h, m) &&
		!slices.ContainsFunc(k.Postgres.Replicas, func(r cluster.Replica) bool { return r.Member == m })
}

// shared is how far a member's log is known to be the primary's own: for a diverged member, its fork.
type shared struct {
	member   cluster.MemberID
	end      cluster.Position
	diverged bool
}

func sharedWith(k Knowledge, h Hearsay, m cluster.MemberID) (shared, bool) {
	if m == k.Self {
		return shared{member: m, end: k.Log.End}, true
	}
	var flushed cluster.Position
	i := slices.IndexFunc(k.Postgres.Replicas, func(r cluster.Replica) bool { return r.Member == m })
	if i >= 0 {
		flushed = k.Postgres.Replicas[i].Flushed
	}
	j := slices.IndexFunc(h.Peers, func(s cluster.Status) bool { return s.Member == m })
	if j < 0 {
		return shared{member: m, end: flushed}, i >= 0
	}
	switch s := h.Peers[j]; {
	case s.NeedsReplacing || s.History == (cluster.History{}):
		return shared{}, false
	case k.Log.Lineage.Holds(s.History.Term, s.History.End):
		return shared{member: m, end: max(s.History.End, flushed)}, true
	default:
		fork, ok := forkPoint(s.Lineage, k.Log.Lineage)
		return shared{member: m, end: fork, diverged: true}, ok
	}
}

func tightened(k Knowledge, base cluster.Membership) (cluster.Membership, bool) {
	rule := k.Postgres.Rule
	if !k.Postgres.Primary || rule.Primary != k.Self || base.Size() > k.Members || !base.Contains(k.Self) {
		return cluster.Membership{}, false
	}
	joining, ok := cluster.Change{From: base, To: rule.Members}.Added()
	if !ok || base.Removed(joining) || !slices.ContainsFunc(k.Postgres.Replicas, func(r cluster.Replica) bool {
		return r.Member == joining && r.Streaming
	}) {
		return cluster.Membership{}, false
	}
	return rule.Members, true
}

func caughtUp(k Knowledge, joining cluster.MemberID) bool {
	members := k.Log.Membership()
	return slices.ContainsFunc(k.Postgres.Replicas, func(r cluster.Replica) bool {
		return r.Member == joining && r.Streaming && r.Holds(k.Log.End) &&
			!members.Contains(joining) && !members.Removed(joining)
	})
}

func joining(k Knowledge) (cluster.MemberID, bool) {
	if tight, ok := tightened(k, k.Log.Membership()); ok {
		if id, _ := (cluster.Change{From: k.Log.Membership(), To: tight}).Added(); caughtUp(k, id) {
			return id, true
		}
	}
	for _, r := range k.Postgres.Replicas {
		if caughtUp(k, r.Member) {
			return r.Member, true
		}
	}
	return "", false
}

// copied reports a streaming member whose log holds no term start: its copy began after the latest one.
func copied(k Knowledge, h Hearsay) bool {
	return slices.ContainsFunc(h.Peers, func(s cluster.Status) bool {
		return s.Cluster == "" && slices.ContainsFunc(k.Postgres.Replicas, func(r cluster.Replica) bool {
			return r.Member == s.Member && r.Streaming && r.Holds(k.Log.TermAt)
		})
	})
}

func syncRule(k Knowledge) Decision {
	if rule := CommitRule(k); k.Postgres.Primary && !rule.Equal(k.Postgres.Rule) {
		return do(SetCommitRule{rule})
	}
	return Decision{}
}

func whole(k Knowledge) bool { return wholeWithout(k, k.Self) }

func wholeWithout(k Knowledge, member cluster.MemberID) bool {
	for _, m := range k.Log.Membership().Members() {
		if m != k.Self && m != member && !streaming(k, m) {
			return false
		}
	}
	return true
}

type refusal func(Decision, string) (Decision, cluster.YesAnswer)

func approveStop(k Knowledge, act cluster.Act, refuse refusal) (Decision, cluster.YesAnswer) {
	approval := cluster.StopApproval{Act: act.ID, Member: act.Member}
	members := k.Log.Membership()
	switch {
	case !members.Contains(act.Member) && !members.Removed(act.Member):
		return refuse(Decision{}, "the log has never known this member")
	case act.Member == k.Self:
		return refuse(Decision{}, "the primary is not stopped while it leads")
	case !wholeWithout(k, act.Member):
		return refuse(Decision{}, "the cluster is not whole without it")
	case k.Log.Stop != approval:
		return refuse(do(Write{approval}), "the approval is being written")
	case !confirmedAt(k, k.Log.StopAt):
		return refuse(Decision{}, "the approval is unconfirmed")
	}
	return Decision{}, cluster.YesAnswer{From: k.Self, Term: k.Memory.Term, Act: act, Yes: true}
}

func approveHandover(k Knowledge, act cluster.Act, refuse refusal) (Decision, cluster.YesAnswer) {
	handover := cluster.Handover{Act: act.ID, To: act.Member}
	switch {
	case !k.Log.Membership().Contains(act.Member):
		return refuse(Decision{}, "it is not a member")
	case act.Member == k.Self:
		return refuse(Decision{}, "the primary hands over to another member")
	case !whole(k):
		return refuse(Decision{}, "the cluster is not whole")
	case k.Log.Handover != handover:
		return refuse(do(Write{handover}), "the handover is being written")
	case !confirmedAt(k, k.Log.HandoverAt):
		return refuse(Decision{}, "the handover is unconfirmed")
	}
	return Decision{}, cluster.YesAnswer{From: k.Self, Term: k.Memory.Term, Act: act, Yes: true}
}

func handedOver(k Knowledge) bool {
	return k.Log.HandedTo() != "" && settled(k) && confirmedAt(k, k.Log.HandoverAt)
}

func approveRetirement(k Knowledge, act cluster.Act, refuse refusal) (Decision, cluster.YesAnswer) {
	members := k.Log.Membership()
	switch {
	case !members.Contains(act.Member):
		return refuse(Decision{}, "it is not a member")
	case act.Member == k.Self:
		return refuse(Decision{}, "the primary is never retired")
	case streaming(k, act.Member):
		return refuse(Decision{}, "it streams from the primary")
	case len(retiredWith(k.Log.Retired, act.Member)) >= members.Majority():
		return refuse(Decision{}, "a majority retired is a recovery, not a repair")
	case !slices.Contains(k.Log.Retired, act.Member):
		return refuse(do(Write{cluster.Retirement{Act: act.ID, Member: act.Member}}), "the retirement is being written")
	}
	return Decision{}, cluster.YesAnswer{From: k.Self, Term: k.Memory.Term, Act: act, Yes: true}
}

func retiredWith(retired []cluster.MemberID, m cluster.MemberID) []cluster.MemberID {
	if slices.Contains(retired, m) {
		return retired
	}
	return append(slices.Clone(retired), m)
}

func approveRemoval(k Knowledge, act cluster.Act, refuse refusal) (Decision, cluster.YesAnswer) {
	members := k.Log.Membership()
	switch {
	case members.Contains(act.Member) && act.Kind == cluster.RemoveMember:
		return refuse(Remove(k, act.Member), "the removal is not yet confirmed")
	case members.Contains(act.Member):
		return refuse(Decision{}, "it is still a member")
	case !members.Removed(act.Member):
		return refuse(Decision{}, "the log has never known this member")
	case k.Postgres.Rule.Members.Contains(act.Member):
		return refuse(syncRule(k), "the commit rule still names it")
	case act.Kind == cluster.EraseDisk && !whole(k):
		return refuse(Decision{}, "the cluster is not whole without it")
	}
	return Decision{}, cluster.YesAnswer{From: k.Self, Term: k.Memory.Term, Act: act, Yes: true}
}

func forkPoint(mine, theirs cluster.Lineage) (cluster.Position, bool) {
	for j := len(mine) - 1; j >= 0; j-- {
		i := slices.IndexFunc(theirs, func(f cluster.Fork) bool { return f.Number == mine[j].Number })
		if i < 0 {
			continue
		}
		fork, bounded := cluster.Position(0), false
		if j+1 < len(mine) {
			fork, bounded = mine[j+1].At, true
		}
		if i+1 < len(theirs) && (!bounded || theirs[i+1].At < fork) {
			fork, bounded = theirs[i+1].At, true
		}
		return fork, bounded
	}
	return 0, false
}
