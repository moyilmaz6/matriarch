package founding

import (
	"fmt"
	"slices"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// builds is a founding from another cluster: a move, the way back or blue-green.
func builds(k Knowledge) bool { return k.Intent.Kind == Moving || k.Intent.Kind == Following }

// OfSource is whether log is the log of a cluster the config builds from.
func OfSource(intent Intent, log cluster.Log) bool {
	return !log.Empty() && slices.ContainsFunc(intent.RestoreFrom, func(folder string) bool {
		_, id, ok := cluster.FolderOf(folder)
		return ok && id == log.Cluster
	})
}

// build founds a cluster from another. Every member's disk is built ahead from the source and checked; once every member is, each holds its replay, and the first to claim founds. The founder catches up, through the last record of a move's "stopped here" marker or to a follower's slot; with one instance, or across majors, it takes the first copy before its term start, and with 3 or 5 the others follow it from its term start.
func build(k Knowledge) Decision {
	switch marker := k.Place.Identity; {
	case !k.Place.Reachable:
		return wait("the place cannot be reached")
	case marker.Empty():
		return buildAhead(k)
	}
	if err := checkPlace(k); err != nil {
		return refuse(err.Error())
	}
	from, ok := claimedSource(k)
	if !ok {
		return wait(fmt.Sprintf("the source %s cannot be read", k.Place.Identity.From))
	}
	if k.Place.Identity.Founder == k.Self {
		return buildFounder(k, from)
	}
	return buildMember(k, from)
}

// buildAhead builds the disk ahead from the source, holds it once every member is built ahead, and then claims; a check that fails refuses before anything is claimed, and what following cannot carry is checked again while the disk replays.
func buildAhead(k Knowledge) Decision {
	from, ok := Choose(k.Sources, 0)
	if !ok {
		return wait("no copy that counts in the folder it is built from")
	}
	ahead := aheadPeers(k)
	switch {
	case k.Unfit != "":
		return refuse(k.Unfit)
	case !k.Ahead:
		return aheadStep(k, from)
	case k.Uncarried != "" && k.Postgres.Running:
		return do(Refuse{k.Uncarried}, Ahead{Source: from, Filled: true})
	case k.Uncarried != "":
		return refuse(k.Uncarried)
	case len(ahead)+1 < k.Members:
		return wait(fmt.Sprintf("built ahead from %s; %d of %d members are built ahead", from.Place, len(ahead)+1, k.Members))
	case k.Postgres.Running:
		return do(Hold{})
	}
	disks := []cluster.ClusterID{k.Log.Cluster}
	for _, p := range ahead {
		disks = append(disks, p.Cluster)
	}
	if err := Check(Plan{From: from, Disks: disks}); err != nil {
		return refuse(err.Error())
	}
	ids := []cluster.MemberID{k.Self}
	for _, p := range ahead[:k.Members-1] {
		ids = append(ids, p.Member)
	}
	membership, err := cluster.NewMembership(ids...)
	if err != nil {
		return wait(err.Error())
	}
	return do(Claim{cluster.Identity{
		Founder: k.Self, Membership: membership, From: origin(from),
		FromCluster: from.Cluster, FromTerm: from.History.Term, TakesOver: k.Intent.TakesOver,
		Follows: k.Intent.Kind == Following, Endpoint: k.Intent.Endpoint,
	}})
}

// aheadStep builds the disk ahead: an empty disk is filled from the source's newest copy, one that holds a placed copy of it replays again.
func aheadStep(k Knowledge, from cluster.Source) Decision {
	switch {
	case blank(k):
		return do(Ahead{Source: from})
	case OfSource(k.Intent, k.Log) || k.Log.Empty() && k.Log.End > 0:
		return do(Ahead{Source: from, Filled: true})
	}
	return do(Discard{}, Ahead{Source: from})
}

// aheadPeers are the members heard built ahead, lowest first.
func aheadPeers(k Knowledge) []cluster.Status {
	return filter(heard(k), func(p cluster.Status) bool { return p.Ahead && !p.Unreadable })
}

// firstCopied is whether the founding's first copy is in the store before its term start: with one instance, and where the founder upgrades, so its members cannot follow it.
func firstCopied(k Knowledge, from cluster.Source) bool {
	return k.Members == 1 || from.Major != k.Place.Identity.Major
}

// buildFounder is the claim's founder: it catches up, upgrades where the majors differ, and writes its term start, after the first copy or for its members to follow.
func buildFounder(k Knowledge, from cluster.Source) Decision {
	marker := k.Place.Identity
	if !marker.Membership.Contains(k.Self) {
		return refuse("the place's marker does not name its founder as a member")
	}
	written := k.Log.Cluster == marker.Cluster
	switch {
	case k.Unfit != "":
		return refuse(k.Unfit)
	case !written && !k.Made:
		return catchUp(k, from)
	case firstCopied(k, from):
		return foundFirstCopy(k, written)
	}
	return foundForMembers(k, written)
}

// catchUp brings the founder's disk to where the founding begins, checked as it is made; a disk that already left the source's history in an earlier run of the agent, or replayed past that point, as one built ahead from a folder that stopped before it does, is discarded and filled again.
func catchUp(k Knowledge, from cluster.Source) Decision {
	point, source, d, ok := founderPoint(k, from)
	if !ok {
		return d
	}
	held := OfSource(k.Intent, k.Log) && k.Log.History().Term <= k.Place.Identity.FromTerm && k.Log.End <= source.History.End
	switch {
	case held:
		return withAsk(d, CatchUp{Source: source, Point: point})
	case !blank(k):
		return withAsk(d, Discard{}, Fill{Source: source, Point: point})
	}
	return withAsk(d, Fill{Source: source, Point: point})
}

// founderPoint is where the founder's catch-up stops and the source as it replays it: for a move or the way back, once the folder it takes over stopped, through the last record the source folder's own "stopped here" marker names, the same folder for a move; for a follower, just before the slot the cluster it follows answers with. d carries the follower's ask, and the wait or refusal while ok is false.
func founderPoint(k Knowledge, from cluster.Source) (cluster.Point, cluster.Source, Decision, bool) {
	marker := k.Place.Identity
	if k.Intent.Kind == Moving {
		stopped := from.Stopped
		switch {
		case k.TakesOver.Empty():
			return cluster.Point{}, from, wait(fmt.Sprintf("claimed; %s stops on the claim and leaves its \"stopped here\" marker", marker.TakesOver)), false
		case stopped.Empty():
			return cluster.Point{}, from, wait(fmt.Sprintf("waiting for the \"stopped here\" marker of the source %s", from.Cluster)), false
		case stopped.Last == 0:
			return cluster.Point{}, from, refuse(fmt.Sprintf("the \"stopped here\" marker of %s names no last record to catch up through", stopped.Cluster)), false
		}
		from.History = stopped.History
		return cluster.Point{Through: stopped.Last}, from, Decision{}, true
	}
	s, ask := k.Followed, AskToFollow{}
	switch {
	case s == cluster.FollowAnswer{}:
		return cluster.Point{}, from, do(ask, Wait{"no answer from the cluster it follows"}), false
	case s.Why != "":
		return cluster.Point{}, from, do(ask, Refuse{s.Why}), false
	case s.At == 0:
		return cluster.Point{}, from, do(ask, Wait{"the cluster it follows makes the slot of its following"}), false
	case s.Cluster != marker.FromCluster:
		return cluster.Point{}, from, do(ask, Refuse{"archive.restoreFrom is not the archive of the cluster it follows"}), false
	case s.Term != marker.FromTerm:
		return cluster.Point{}, from, do(ask, Refuse{changedPrimary}), false
	}
	slot := cluster.History{Term: s.Term, End: s.At}
	if from.History.Compare(slot) <= 0 {
		return cluster.Point{}, from, do(ask, Wait{fmt.Sprintf("the source has not shipped past the slot's position %s on history number %d", slot.End, slot.Term)}), false
	}
	from.History = slot
	return cluster.Point{At: s.At}, from, do(ask), true
}

func withAsk(d Decision, steps ...Step) Decision {
	return do(append(slices.Clone(d.Steps), steps...)...)
}

// foundFirstCopy founds as one instance does: the disk of the older major is upgraded, a follower subscribes before it, and the first copy is in the store before the term start.
func foundFirstCopy(k Knowledge, written bool) Decision {
	holds := k.Place.Holds
	shipped := !holds.Pending.Empty() || !holds.Newest.Empty() || holds.Shipped != (cluster.History{})
	switch {
	case written || shipped:
		return found(k)
	case k.Older && k.Intent.Kind == Following:
		sub, d, ok := subscribe(k)
		if !ok {
			return d
		}
		return do(Upgrade{}, StartPrivately{}, sub)
	case k.Older:
		return do(Upgrade{})
	}
	return firstCopy(k)
}

// foundForMembers founds with 3 or 5 on one major: the founder's database runs closed to the application, a follower subscribes, it writes its term start for the others to follow, and it publishes once a majority holds that.
func foundForMembers(k Knowledge, written bool) Decision {
	marker := k.Place.Identity
	var d Decision
	switch {
	case written && holding(k) >= marker.Membership.Majority():
		d = do(Publish{Founded: cluster.Founded{Cluster: marker.Cluster, Term: k.Log.Term.Term, At: k.Log.TermAt}})
	case written:
		d = do(StartForMembers{}, Wait{fmt.Sprintf("%d of %d members hold the term start; it publishes once a majority does", holding(k), marker.Membership.Size())})
	case !k.Postgres.Running:
		d = do(StartForMembers{}, Wait{"the founder's database starts closed to the application before its term start"})
	case k.Intent.Kind == Following && k.Postgres.Subscription == "":
		sub, refused, ok := subscribe(k)
		if !ok {
			return refused
		}
		d = do(StartForMembers{}, sub, Access{}, Write{termStart(k)})
	default:
		d = do(StartForMembers{}, Access{}, Write{termStart(k)})
	}
	d.Confirmed = confirmed(k)
	return d
}

// holding is how many members of the place's membership hold the founder's term start, itself and those heard: hearsay, which only publishes.
func holding(k Knowledge) int {
	marker := k.Place.Identity
	n := 1
	for _, p := range heard(k) {
		if marker.Membership.Contains(p.Member) && p.Cluster == marker.Cluster && p.History.Term == k.Log.History().Term && p.History.End >= k.Log.TermAt {
			n++
		}
	}
	return n
}

// buildMember is a member the claim names that does not found: it is built ahead like the founder and held where it is, and once the founder's term start is heard it follows the founder, which streams it the source's log up to its fork and its own after, or, past that fork or once the founder no longer keeps the log from where the disk ends, is copied directly from the founder; across majors it waits for the first copy instead.
func buildMember(k Knowledge, from cluster.Source) Decision {
	marker := k.Place.Identity
	founder, heardFounder := heardMember(k, marker.Founder)
	started := heardFounder && founder.Cluster == marker.Cluster
	upstream := cluster.Upstream{Member: founder.Member, Term: founder.History.Term, Address: founder.Address}
	switch {
	case !marker.Membership.Contains(k.Self):
		return wait(fmt.Sprintf("%s founds the cluster without this member; it joins once the founding is published", marker.Founder))
	case firstCopied(k, from):
		return wait(fmt.Sprintf("%s founds the cluster on its first copy; this disk is rebuilt from it once the founding is published", marker.Founder))
	case k.Log.Cluster == marker.Cluster && k.Postgres.Running:
		return wait(fmt.Sprintf("following the founder %s until it publishes the founding", marker.Founder))
	case k.Log.Cluster == marker.Cluster && started:
		return do(FollowFounder{Founder: upstream})
	case k.Log.Cluster == marker.Cluster:
		return wait(fmt.Sprintf("waiting to hear the founder %s again", marker.Founder))
	case !OfSource(k.Intent, k.Log) && started:
		return copyFounder(k, upstream)
	case !OfSource(k.Intent, k.Log) && !k.Ahead:
		return aheadStep(k, from)
	case OfSource(k.Intent, k.Log) && k.Postgres.Running && k.Postgres.Following == "":
		return do(Hold{})
	case !started:
		return wait(fmt.Sprintf("built ahead; waiting for the term start of the founder %s", marker.Founder))
	case k.Postgres.Running && k.Postgres.Following == founder.Address && kept(k, founder):
		return wait(fmt.Sprintf("following the founder %s until it publishes the founding", marker.Founder))
	case past(k, founder) || !kept(k, founder):
		return copyFounder(k, upstream)
	}
	return do(FollowFounder{Founder: upstream})
}

func kept(k Knowledge, founder cluster.Status) bool {
	return founder.Start <= k.Log.End
}

func copyFounder(k Knowledge, founder cluster.Upstream) Decision {
	if blank(k) {
		return do(Rebuild{From: &founder})
	}
	return do(Discard{}, Rebuild{From: &founder})
}

// past is whether the disk holds log past the founder's fork, as one built ahead from a folder that stopped before it does, or of a newer history than the one the founder forked from, so it cannot follow the founder.
func past(k Knowledge, founder cluster.Status) bool {
	n := len(founder.Lineage)
	if n == 0 {
		return true
	}
	fork := founder.Lineage[n-1]
	return k.Log.End > fork.At || k.Log.History().Term >= fork.Number
}

func heardMember(k Knowledge, id cluster.MemberID) (cluster.Status, bool) {
	i := slices.IndexFunc(heard(k), func(p cluster.Status) bool { return p.Member == id })
	if i < 0 {
		return cluster.Status{}, false
	}
	return heard(k)[i], true
}
