package founding

import (
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

func do(steps ...Step) Decision { return Decision{Steps: steps} }

func wait(why string) Decision { return do(Wait{why}) }

func refuse(why string) Decision { return do(Refuse{why}) }

func claim(k Knowledge) Decision {
	if d, stop := declaredAnswers(k); stop {
		return d
	}
	from, ok := cluster.Source{}, true
	if k.Intent.Kind != DayOne {
		if from, ok = Choose(k.Sources, k.Intent.Until); !ok {
			return wait("no place or surviving disk to found from")
		}
	}
	if folder := cluster.Folder(k.Intent.Store, from.Cluster); k.Intent.Kind == Recovering && !slices.Contains(k.Intent.RestoreFrom, folder) {
		return wait(fmt.Sprintf("a recovery reads the folder of the cluster it recovers as a source: archive.restoreFrom must name %s", folder))
	}
	peers := heard(k)
	disks := []cluster.ClusterID{k.Log.Cluster}
	for _, p := range peers {
		disks = append(disks, p.Cluster)
	}
	if err := Check(Plan{From: from, Until: k.Intent.Until, Disks: disks}); err != nil {
		return refuse(err.Error())
	}
	empty, need := emptyDisks(k), k.Members
	if k.Intent.Kind == Recovering && from.Member != "" {
		need--
	}
	if len(empty) < need {
		return wait(fmt.Sprintf("%d of %d empty disks heard ready to found", len(empty), need))
	}
	ids := empty[:need:need]
	var founder cluster.MemberID
	switch {
	case need < k.Members:
		founder, ids = from.Member, append(ids, from.Member)
	case need > 0:
		founder = ids[0]
	}
	if founder != k.Self {
		return wait(fmt.Sprintf("%s claims the place", founder))
	}
	membership, err := cluster.NewMembership(ids...)
	if err != nil {
		return wait(err.Error())
	}
	id := cluster.Identity{
		Founder: k.Self, Membership: membership, From: origin(from), Until: k.Intent.Until,
		FromCluster: from.Cluster, FromTerm: from.History.Term, Endpoint: k.Intent.Endpoint,
	}
	if k.Intent.Kind == Recovering {
		id.TakesOver, id.Declared = from.Cluster, declaredIDs(k.Intent.Declared)
	}
	return do(Claim{id})
}

func found(k Knowledge) Decision {
	marker := k.Place.Identity
	if err := checkPlace(k); err != nil {
		return refuse(err.Error())
	}
	if d, stop := declaredAnswers(k); stop {
		return d
	}
	if !marker.Membership.Contains(k.Self) {
		return refuse("the place's marker does not name its founder as a member")
	}
	holds := k.Place.Holds
	copy := holds.Pending
	if copy.Empty() {
		copy = holds.Newest
	}
	written := k.Log.Cluster == marker.Cluster
	switch shipped := !copy.Empty() || holds.Shipped != (cluster.History{}); {
	case !shipped:
		return begin(k)
	case !written && copy.Empty():
		return freshCopy(k)
	case copy.Empty() || k.Log.History().Term != copy.Term || k.Log.End < copy.End:
		return refuse("the founder's disk no longer holds the history its founding shipped")
	case !written && holds.GapCrossed():
		return freshCopy(k)
	case !written && k.Intent.Kind == Following && !k.Postgres.Running:
		d := do(StartPrivately{}, Wait{"the founder's database starts privately before its term start"})
		d.Confirmed = confirmed(k)
		return d
	case !written && k.Intent.Kind == Following && k.Postgres.Subscription == "":
		return refuse("the founder's disk holds no subscription to the cluster it follows; delete this cluster and found it again")
	case !written:
		d := do(append(startPrivately(k, true), Access{}, Write{termStart(k)})...)
		d.Confirmed = confirmed(k)
		return d
	}
	newest, start := holds.Newest, cluster.History{Term: k.Log.Term.Term, End: k.Log.TermAt}
	switch {
	case !newest.Empty() && newest.Start < start.End && !holds.Shipped.Behind(start) && !holds.GapCrossed():
		d := do(Publish{Founded: cluster.Founded{Cluster: marker.Cluster, Term: start.Term, At: start.End, Copy: newest.Name}, Stops: stops(k)})
		d.Confirmed = confirmed(k)
		return d
	case !newest.Empty() && (newest.Start >= start.End || holds.GapCrossed()):
		return refuse("the founder's log since its first copy is incomplete")
	}
	d := do(append(startPrivately(k, true), Wait{"the cable ships the founding's log through its term start"})...)
	d.Confirmed = confirmed(k)
	return d
}

func begin(k Knowledge) Decision {
	marker := k.Place.Identity
	if k.Intent.Kind == Recovering && marker.From == string(k.Self) {
		promoted := k.Log.Cluster == marker.Cluster || k.Log.History().Term > marker.FromTerm
		switch {
		case k.Log.Empty():
			return refuse("the surviving disk the recovery starts from is lost")
		case !promoted:
			return do(Promote{})
		}
		return firstCopy(k)
	}
	from, ok := claimedSource(k)
	if !ok {
		return wait(fmt.Sprintf("the source %s cannot be read", marker.From))
	}
	if err := Check(Plan{From: from, Until: k.Intent.Until, Disks: []cluster.ClusterID{k.Log.Cluster}, Place: marker}); err != nil {
		return refuse(err.Error())
	}
	if marker.Until == 0 && k.Short != "" && from.Copy.Name == k.Short {
		return refuse(fmt.Sprintf("the restore from %s ends short of the source's end; it is tried again when the source has a newer copy than %s", marker.From, k.Short))
	}
	if marker.Until == 0 && !from.Gap.Empty() && from.Gap.From >= from.History.End {
		return refuse(fmt.Sprintf("the restore from %s cannot reach the log the source holds past %s: a piece is missing from the archive; it is tried again when the source has a newer copy", marker.From, from.History.End))
	}
	switch {
	case k.Unfit != "":
		return refuse(k.Unfit)
	case k.Made && k.Older:
		return do(Upgrade{})
	case k.Made:
		return firstCopy(k)
	}
	var steps []Step
	if !blank(k) {
		steps = append(steps, Discard{})
	}
	if k.Intent.Kind == DayOne {
		return do(append(steps, Create{})...)
	}
	return do(append(steps, Fill{Source: from, Point: cluster.Point{Until: marker.Until}})...)
}

// firstCopy keeps the founder's private database running and publishes all of its log, so the cable takes the founding's first copy before the term start.
func firstCopy(k Knowledge) Decision {
	return waitForCopy(k, "the cable takes the founding's first copy")
}

func freshCopy(k Knowledge) Decision {
	return waitForCopy(k, "the cable takes a fresh first copy, as the founding's copy no longer counts or a gap follows it")
}

func waitForCopy(k Knowledge, why string) Decision {
	d := do(append(startPrivately(k, true), Wait{why})...)
	d.Confirmed = confirmed(k)
	return d
}

// stops is the folder a recovery takes over, which it marks stopped here; a cluster built from another stops nothing itself, since the one it takes over stops on its claim.
func stops(k Knowledge) cluster.ClusterID {
	if k.Intent.Kind != Recovering {
		return ""
	}
	return k.Place.Identity.TakesOver
}

func termStart(k Knowledge) cluster.TermStart {
	marker := k.Place.Identity
	return cluster.TermStart{Cluster: marker.Cluster, Term: k.Log.History().Term, Primary: k.Self, Membership: marker.Membership, Follows: follows(k)}
}

// confirmed is the fact a founder publishes for its private database: everything on its disk, which it alone holds, under the place's new identity.
func confirmed(k Knowledge) cluster.Confirmed {
	return cluster.Confirmed{Cluster: k.Place.Identity.Cluster, History: cluster.History{Term: k.Log.History().Term, End: math.MaxUint64}, Lineage: k.Log.Lineage}
}

const changedPrimary = "the cluster it follows changed its primary; delete this cluster and found it again"

// subscribe asks the cluster it follows for the slot at the founder's fork, where its catch-up stopped, and subscribes to it only on that answer.
func subscribe(k Knowledge) (Subscribe, Decision, bool) {
	marker, s := k.Place.Identity, k.Followed
	at := lastFork(k.Log).At
	ask := AskToFollow{at}
	switch {
	case s.Term > marker.FromTerm:
		return Subscribe{}, do(ask, Refuse{changedPrimary}), false
	case s == cluster.FollowAnswer{}:
		return Subscribe{}, do(ask, Wait{"no answer from the cluster it follows"}), false
	case s.Why != "":
		return Subscribe{}, do(ask, Refuse{s.Why}), false
	case s.Cluster != marker.FromCluster || s.Term != marker.FromTerm || s.At != at:
		return Subscribe{}, do(ask, Refuse{fmt.Sprintf("the cluster it follows holds no slot at %s in term %d", at, marker.FromTerm)}), false
	}
	return Subscribe{From: cluster.Upstream{Member: s.From, Term: s.Term, Address: s.Address}, Slot: s.Slot, At: s.At}, Decision{}, true
}

func lastFork(l cluster.Log) cluster.Fork {
	if n := len(l.Lineage); n > 0 {
		return l.Lineage[n-1]
	}
	return cluster.Fork{}
}

func follows(k Knowledge) cluster.Follows {
	if k.Intent.Kind != Following {
		return cluster.Follows{}
	}
	return cluster.Follows{Cluster: k.Place.Identity.FromCluster, Name: k.Intent.Named, Term: k.Place.Identity.FromTerm}
}

func startPrivately(k Knowledge, may bool) []Step {
	if may && !k.Postgres.Running {
		return []Step{StartPrivately{}}
	}
	return nil
}

func checkPlace(k Knowledge) error {
	marker := k.Place.Identity
	if k.Intent.Kind == DayOne && marker.From != "" || k.Intent.Kind != DayOne && k.Intent.Kind != Recovering && marker.From == "" {
		return fmt.Errorf("%w: the place carries the founding of cluster %s from %q", ErrForeign, marker.Cluster, marker.From)
	}
	from, _ := claimedSource(k)
	return Check(Plan{From: from, Until: k.Intent.Until, Place: marker})
}

func claimedSource(k Knowledge) (cluster.Source, bool) {
	from := k.Place.Identity.From
	switch {
	case from == "":
		return cluster.Source{}, true
	case from == string(k.Self):
		return cluster.Source{Member: k.Self, Cluster: k.Log.Cluster, History: k.Log.History()}, true
	}
	if i := slices.IndexFunc(k.Sources, func(s cluster.Source) bool { return origin(s) == from }); i >= 0 {
		return k.Sources[i], true
	}
	return cluster.Source{Place: from}, false
}

func survivor(k Knowledge) bool {
	if k.Intent.Kind != Recovering || k.Log.Empty() {
		return false
	}
	best, ok := Choose(k.Sources, k.Intent.Until)
	return ok && best.Member == k.Self
}

func declaredAnswers(k Knowledge) (Decision, bool) {
	if k.Intent.Kind != Recovering {
		return Decision{}, false
	}
	gone := declaredIDs(k.Intent.Declared)
	if len(gone) == 0 {
		return wait("no member is declared gone"), true
	}
	for _, p := range heard(k) {
		if slices.Contains(gone, p.Member) && p.Serves() {
			return refuse(fmt.Sprintf("%s is declared gone but still serves", p.Member)), true
		}
	}
	return Decision{}, false
}

func emptyDisk(k Knowledge) bool { return k.Log.Empty() && !k.Postgres.Running }

// emptyDisks are the empty disks heard, its own included, lowest first; a marked or unreadable disk is never one.
func emptyDisks(k Knowledge) []cluster.MemberID {
	var empty []cluster.MemberID
	if emptyDisk(k) {
		empty = append(empty, k.Self)
	}
	for _, p := range heard(k) {
		if p.Cluster == "" && !p.Marked && !p.Unreadable {
			empty = append(empty, p.Member)
		}
	}
	slices.Sort(empty)
	return empty
}

func blank(k Knowledge) bool { return emptyDisk(k) && k.Log.End == 0 && len(k.Log.Lineage) == 0 }

func primaryHeard(k Knowledge, of cluster.ClusterID) bool {
	return slices.ContainsFunc(heard(k), func(p cluster.Status) bool {
		return p.Role == cluster.Primary && (of == "" || p.Cluster == of)
	})
}

func heard(k Knowledge) []cluster.Status {
	peers := filter(k.Peers, func(p cluster.Status) bool { return p.Member != k.Self })
	slices.SortStableFunc(peers, func(x, y cluster.Status) int { return strings.Compare(string(x.Member), string(y.Member)) })
	return slices.CompactFunc(peers, func(x, y cluster.Status) bool { return x.Member == y.Member })
}

func origin(s cluster.Source) string {
	if s.Place != "" {
		return s.Place
	}
	return string(s.Member)
}

func qualifies(s cluster.Source, until cluster.Moment) bool {
	if until == 0 {
		return s.Member != "" || !s.Copy.Empty()
	}
	return !s.Copy.Empty() && s.Copy.Taken <= until
}

func declaredIDs(ds []Declaration) []cluster.MemberID {
	ids := make([]cluster.MemberID, 0, len(ds))
	for _, d := range ds {
		ids = append(ids, d.Member)
	}
	return ids
}

func filter[T any](xs []T, keep func(T) bool) []T {
	var kept []T
	for _, x := range xs {
		if keep(x) {
			kept = append(kept, x)
		}
	}
	return kept
}

func names(ids []cluster.MemberID) string {
	s := make([]string, len(ids))
	for i, id := range ids {
		s[i] = string(id)
	}
	if len(s) < 2 {
		return strings.Join(s, "")
	}
	return strings.Join(s[:len(s)-1], ", ") + " and " + s[len(s)-1]
}

func describe(s cluster.Source) string {
	if s.Member != "" {
		return fmt.Sprintf("the surviving disk of %s", s.Member)
	}
	return fmt.Sprintf("the archive in %s", s.Place)
}
