package founding

import (
	"fmt"
	"slices"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

func builds(k Knowledge) bool { return k.Intent.Kind == Moving || k.Intent.Kind == Following }

// Builds is whether a cluster is still being built beside the one it comes after.
func Builds(intent Intent, place cluster.PlaceState) bool {
	return (intent.Kind == Moving || intent.Kind == Following) && !Done(place) && place.Rebuild.Empty()
}

func OfSource(intent Intent, log cluster.Log) bool {
	return !log.Empty() && slices.ContainsFunc(intent.RestoreFrom, func(folder string) bool {
		_, id, ok := cluster.FolderOf(folder)
		return ok && id == log.Cluster
	})
}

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
		Name: k.Intent.Name, Founder: k.Self, Membership: membership, From: origin(from),
		FromCluster: from.Cluster, FromTerm: from.History.Term, TakesOver: k.Intent.TakesOver,
		Follows: k.Intent.Kind == Following, Endpoint: k.Intent.Endpoint,
	}})
}

func aheadStep(k Knowledge, from cluster.Source) Decision {
	switch {
	case blank(k):
		return do(Ahead{Source: from})
	case OfSource(k.Intent, k.Log) || k.Log.Empty() && k.Log.End > 0:
		return do(Ahead{Source: from, Filled: true})
	}
	return do(Discard{}, Ahead{Source: from})
}

func aheadPeers(k Knowledge) []cluster.Status {
	return filter(heard(k), func(p cluster.Status) bool { return p.Ahead && !p.Unreadable })
}

func firstCopied(k Knowledge, from cluster.Source) bool {
	return k.Members == 1 || from.Major != k.Place.Identity.Major
}

func buildFounder(k Knowledge, from cluster.Source) Decision {
	marker := k.Place.Identity
	if !marker.Membership.Contains(k.Self) {
		return refuse("the place's marker does not name its founder as a member")
	}
	written := k.Log.Cluster == marker.Cluster
	switch {
	case k.Unfit != "":
		return refuse(k.Unfit)
	case k.Intent.Kind == Moving && !written && !k.Made && k.TakesOver.Empty() && !k.Copied:
		return do(CopyAhead{}, Ahead{Source: from, Filled: true}, Hold{})
	case !written && !k.Made:
		return catchUp(k, from)
	case firstCopied(k, from):
		return foundFirstCopy(k, written)
	}
	return foundForMembers(k, written)
}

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

func founderPoint(k Knowledge, from cluster.Source) (cluster.Point, cluster.Source, Decision, bool) {
	marker := k.Place.Identity
	if k.Intent.Kind == Moving {
		stopped := from.Stopped
		switch {
		case k.TakesOver.Empty():
			ask := AskToTake{From: marker.TakesOver, To: cluster.Follows{Cluster: marker.Cluster, Name: k.Intent.Name}}
			return cluster.Point{}, from, do(ask, Wait{fmt.Sprintf("claimed; %s is asked to hand over and has not ended yet", marker.TakesOver)}), false
		case k.TakesOver.HandedTo != "" && k.TakesOver.HandedTo != marker.Cluster:
			return cluster.Point{}, from, giveUp(fmt.Sprintf("%s handed over to %s, not to this cluster", marker.TakesOver, k.TakesOver.HandedTo)), false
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
		return cluster.Point{}, from, do(ask, GiveUp{changedPrimary}), false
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

func foundForMembers(k Knowledge, written bool) Decision {
	marker := k.Place.Identity
	var d Decision
	switch {
	case written && holding(k) >= marker.Membership.Majority():
		d = do(Publish{Founded: cluster.Founded{Cluster: marker.Cluster, Term: k.Log.Term.Term, At: k.Log.TermAt}})
	case written && !copied(k):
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

func copied(k Knowledge) bool {
	return slices.ContainsFunc(k.Postgres.Replicas, func(r cluster.Replica) bool {
		p, ok := heardMember(k, r.Member)
		return ok && p.Cluster == "" && r.Streaming && r.Holds(k.Log.TermAt)
	})
}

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
	case started && copyOf(k.Log, founder) && k.Postgres.Running:
		return wait(fmt.Sprintf("copied from the founder %s; waiting for it to repeat its term start", marker.Founder))
	case started && copyOf(k.Log, founder):
		return do(FollowFounder{Founder: upstream})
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

func copyOf(log cluster.Log, founder cluster.Status) bool {
	return log.Empty() && log.End > 0 && log.History().Term == founder.History.Term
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
