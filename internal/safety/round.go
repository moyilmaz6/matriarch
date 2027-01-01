package safety

import (
	"slices"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

func do(steps ...Step) Decision { return Decision{Steps: steps} }

func wait(why string) Decision { return do(Wait{why}) }

func rewindMarked(k Knowledge, h Hearsay) Decision {
	if k.CannotRewind {
		return do(NeedsReplacing{"the rewind cannot work"})
	}
	p, ok := primaryToFollow(k, h)
	switch {
	case ok:
		return do(Rewind{From: upstream(p), Lineage: p.Lineage})
	case k.Kept.Empty():
		return wait("a marked disk that keeps no log cannot vote and waits for a primary to rewind from")
	}
	return wait("a marked disk waits for a primary to rewind from")
}

func unreadable(k Knowledge) Decision {
	if k.Postgres.Primary {
		return do(StepDown{})
	}
	return wait("the log cannot be read")
}

func rebuild(k Knowledge, h Hearsay) Decision {
	p, ok := primaryToFollow(k, h)
	if !ok {
		return wait("an empty disk waits for a primary to copy from")
	}
	return do(Rebuild{upstream(p)})
}

func followCopy(k Knowledge, h Hearsay) Decision {
	p, ok := primaryToFollow(k, h)
	switch {
	case !ok:
		return wait("a copy without a term start waits for a primary to follow")
	case k.Postgres.Following == p.Address:
		return wait("a copy follows until its log holds a term start")
	}
	return do(Follow{upstream(p)})
}

func follow(k Knowledge, h Hearsay) Decision {
	p, found := primaryToFollow(k, h)
	followingIt := found && k.Postgres.Following == p.Address
	if !k.Postgres.Fenced() && !followingIt && k.Memory.Term > k.Log.History().Term {
		return do(StopFollowing{})
	}
	if !found {
		if mayCampaign(k, h) && !h.PrimaryHeard {
			return do(Campaign{ask(k, h)})
		}
		return wait("no primary to follow")
	}
	state := ClassifyDisk(k.Log, p)
	switch {
	case state == SameHistory && followingIt:
		return Decision{}
	case state == SameHistory:
		return do(Follow{upstream(p)})
	}
	switch state {
	case Diverged:
		switch {
		case k.CannotRewind:
			return do(NeedsReplacing{"the rewind cannot work"})
		case !canFollow(k.Log, p.Lineage) && !slices.Contains(p.MayRewind, k.Self):
			return wait("a diverged disk waits until the majority without it holds its log up to the fork")
		}
		return do(Rewind{upstream(p), p.Lineage, keepEnd(k.Log, p.Lineage)})
	case Foreign:
		return foreign(k)
	}
	return do(NeedsReplacing{"diverged beyond the log it keeps"})
}

func foreign(k Knowledge) Decision {
	return do(NeedsReplacing{"the disk belongs to another cluster"})
}

func lead(k Knowledge, h Hearsay) Decision {
	term := k.Log.History().Term
	switch {
	case k.Memory.Term > term || newerTermHeard(k, h):
		return do(StepDown{}, StopFollowing{})
	case isolated(k, h):
		return do(StepDown{})
	case outside(k) && settled(k), handedOver(k):
		return do(StepDown{})
	case k.Closed.closed() && k.Closed.Waited && !k.Log.Handed():
		return do(Reopen{NotAskedAgain})
	}
	var d Decision
	if rule := CommitRule(k); !rule.Equal(k.Postgres.Rule) {
		d.Steps = append(d.Steps, SetCommitRule{rule})
	}
	switch {
	case k.Log.Term.Term < term:
		d.Steps = append(d.Steps, Write{termStart(k, term)})
	case !settled(k) && k.Log.ChangeAt > k.Log.TermAt:
		d.Steps = append(d.Steps, Wait{"the membership change waits for confirmation by the majority"})
	case !settled(k):
		d.Steps = append(d.Steps, Wait{"the term start waits for confirmation by the majority"})
	case !SwitchConfirmed(k):
		d.Steps = append(d.Steps, Wait{"the switch record waits for confirmation by the majority"})
	case k.Postgres.Subscription != "" && !k.Postgres.Applying:
		d.Steps = append(d.Steps, Apply{})
	case MajorityStreams(k) && (k.Regained || k.Log.ChangeAt > 0 || k.Log.End-k.Log.TermAt >= cluster.RepeatEvery || copied(k, h)):
		d.Steps = append(d.Steps, Write{termStart(k, term)})
	case len(d.Steps) == 0:
		if id, ok := joining(k); ok {
			return Admit(k, id)
		}
	}
	return d
}

// MajorityStreams is whether this primary can confirm a write now.
func MajorityStreams(k Knowledge) bool {
	members := k.Log.Membership()
	with := 1
	for _, m := range members.Members() {
		if m != k.Self && streaming(k, m) {
			with++
		}
	}
	return with >= members.Majority()
}

func isolated(k Knowledge, h Hearsay) bool {
	members := k.Log.Membership()
	reached := 1
	for _, m := range members.Members() {
		if m != k.Self && (streaming(k, m) || heard(h, m)) {
			reached++
		}
	}
	return reached < members.Majority()
}

func streaming(k Knowledge, m cluster.MemberID) bool {
	return slices.ContainsFunc(k.Postgres.Replicas, func(r cluster.Replica) bool { return r.Member == m && r.Streaming })
}

func heard(h Hearsay, m cluster.MemberID) bool {
	return slices.ContainsFunc(h.Peers, func(s cluster.Status) bool { return s.Member == m })
}

func newerTermHeard(k Knowledge, h Hearsay) bool {
	members := k.Log.Membership()
	return slices.ContainsFunc(h.Peers, func(s cluster.Status) bool {
		return members.Contains(s.Member) && s.Term > k.Memory.Term
	})
}

func primaryToFollow(k Knowledge, h Hearsay) (cluster.Status, bool) {
	floor := newestTerm(k)
	var best cluster.Status
	found := false
	for _, s := range h.Peers {
		eligible := s.Role == cluster.Primary && s.Member != k.Self && s.History.Term >= floor &&
			(k.Cluster == "" || s.Cluster == k.Cluster)
		if eligible && (!found || best.History.Behind(s.History)) {
			best, found = s, true
		}
	}
	return best, found
}

func upstream(s cluster.Status) cluster.Upstream {
	return cluster.Upstream{Member: s.Member, Term: s.History.Term, Address: s.Address}
}

func ask(k Knowledge, h Hearsay) cluster.AskFirst {
	term := newestTerm(k)
	for _, s := range h.Peers {
		term = max(term, s.Term)
	}
	return cluster.AskFirst{Candidate: k.Self, Term: term.Next(), History: k.Log.History()}
}

func newestTerm(k Knowledge) cluster.Term { return max(k.Memory.Term, k.Log.History().Term) }

func termStart(k Knowledge, term cluster.Term) cluster.TermStart {
	return cluster.TermStart{Cluster: k.Log.Cluster, Term: term, Primary: k.Self, Membership: k.Log.Membership(), Follows: k.Log.Follows(), Number: k.Log.Number(), Handover: k.Log.LastHandover()}
}
