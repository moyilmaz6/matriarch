// Package founding decides how a cluster begins: empty, restored from a store, recovered from a surviving disk, or built from another cluster. It does no input or output.
package founding

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

var ErrForeign = errors.New("belongs to another cluster")

type Kind uint8

const (
	None Kind = iota
	DayOne
	Restoring
	Recovering
	Following
	Moving
)

// Intent is what the config asks for; Until goes back in time, Declared are the members a human declared gone, Named is a follower's name, Store and RestoreFrom are the config's store and folders to restore from, TakesOver is the cluster a move or the way back takes the endpoint over from, and Endpoint is the endpoint the cluster serves. Moving also covers the way back.
type Intent struct {
	Kind        Kind
	Until       cluster.Moment
	Declared    []Declaration
	Named       string
	Store       string
	RestoreFrom []string
	TakesOver   cluster.ClusterID
	Endpoint    string
}

// Knowledge is what a member sees while a founding may concern it; Peers is hearsay, which only starts a founding: the claim on the place grants it.
type Knowledge struct {
	Self     cluster.MemberID
	Members  int
	Intent   Intent
	Log      cluster.Log
	Postgres cluster.PostgresState
	Place    cluster.PlaceState
	Sources  []cluster.Source
	Peers    []cluster.Status
	// Made says the founder's disk was created or filled in this run of the agent.
	Made bool
	// Short names the copy whose fill fell short of its source's end; it is not filled from again.
	Short string
	// Followed is, for a follower, the latest answer to its founder's FollowRequest; hearsay, zero when none is heard.
	Followed cluster.FollowAnswer
	// Older says the founder's disk is of an older Postgres major than its image; Unfit says why it cannot be upgraded to the image's, as the upgrade or the disk built ahead was checked.
	Older bool
	Unfit string
	// Ahead says the disk was built ahead from the source in this run of the agent and passed the check of the upgrade on the older major; Uncarried names, for a follower, what following cannot carry on it as last checked.
	Ahead     bool
	Uncarried string
	// TakesOver is the "stopped here" marker of the folder the founding takes over, zero while it has none.
	TakesOver cluster.Stopped
}

// Decision carries, during a founding, the fact the founder publishes for its private database; zero publishes none.
type Decision struct {
	Steps     []Step
	Confirmed cluster.Confirmed
}

type Step interface{ step() }

// Claim writes the identity marker to the empty place; the agent mints Identity.Cluster when it carries the claim out.
type Claim struct{ Identity cluster.Identity }

// Discard empties the data directory, never the disk's identity or vote memory.
type Discard struct{}

// Create runs initdb and starts the database privately.
type Create struct{}

// Fill fills the disk from the source's place up to Point, taking no history above the source's, and promotes it onto the next history number; the disk ends stopped.
type Fill struct {
	Source cluster.Source
	Point  cluster.Point
}

// Ahead fills the empty disk from the source's newest copy without promoting it, unless Filled says it holds a placed copy of the source already, and starts its Postgres privately as a standby that replays the source's log as it is shipped.
type Ahead struct {
	Source cluster.Source
	Filled bool
}

// Hold stops the replay of a disk built ahead where it is.
type Hold struct{}

// CatchUp replays the held disk built ahead to Point and promotes it onto the next history number; the disk ends stopped.
type CatchUp struct {
	Source cluster.Source
	Point  cluster.Point
}

// FollowFounder starts a member's disk built ahead as a standby that follows Founder.
type FollowFounder struct {
	Founder cluster.Upstream
}

// StartForMembers starts the founder's database closed to the application and reachable for the members' replication.
type StartForMembers struct{}

// Promote takes the founder's surviving disk privately onto the next history number.
type Promote struct{}

// Upgrade converts the founder's filled disk of an older major to its image's, after the checks that it can.
type Upgrade struct{}

type StartPrivately struct{}

// Access makes the members' role and the application's user, database and password right on the private database.
type Access struct{}

type Write struct{ Record cluster.TermStart }

// Publish stops the database and writes Founded; a recovery first marks the folder it recovered from, Stops, stopped here.
type Publish struct {
	Founded cluster.Founded
	Stops   cluster.ClusterID
}

// AskToFollow sends the cluster it follows the founder's FollowRequest with At; the answer is the next round's Followed.
type AskToFollow struct{ At cluster.Position }

// Subscribe drops the publications and the freeze the copy carried and subscribes to the slot at At, in one transaction.
type Subscribe struct {
	From cluster.Upstream
	Slot string
	At   cluster.Position
}

// Rebuild fills an empty disk from the place's founding, else, with From, by a direct copy from that live member, which it then follows.
type Rebuild struct{ From *cluster.Upstream }

type Wait struct{ Why string }

// Refuse stops the founding and reports it as needing a human.
type Refuse struct{ Why string }

func (Claim) step()           {}
func (Discard) step()         {}
func (Create) step()          {}
func (Fill) step()            {}
func (Promote) step()         {}
func (Ahead) step()           {}
func (Hold) step()            {}
func (CatchUp) step()         {}
func (FollowFounder) step()   {}
func (StartForMembers) step() {}
func (Upgrade) step()         {}
func (StartPrivately) step()  {}
func (Access) step()          {}
func (Write) step()           {}
func (Publish) step()         {}
func (Rebuild) step()         {}
func (AskToFollow) step()     {}
func (Subscribe) step()       {}
func (Wait) step()            {}
func (Refuse) step()          {}

// Decide is one round before the member lifecycle; ok is false when the lifecycle decides.
func Decide(k Knowledge) (d Decision, ok bool) {
	marker := k.Place.Identity
	claimed := k.Place.Reachable && !marker.Empty()
	switch {
	case k.Intent.Kind == None:
		return Decision{}, false
	case k.Place.Refused != "":
		return refuse(k.Place.Refused), true
	case builds(k) && !Done(k.Place) && (k.Log.Empty() || OfSource(k.Intent, k.Log) || claimed && k.Log.Cluster == marker.Cluster):
		return build(k), true
	case builds(k) && OfSource(k.Intent, k.Log):
		return do(Discard{}), true
	case claimed && marker.Founder == k.Self && !Done(k.Place):
		return found(k), true
	case k.Place.Reachable && marker.Empty() && survivor(k):
		if len(emptyDisks(k)) < k.Members-1 {
			return Decision{}, false
		}
		return claim(k), true
	case !emptyDisk(k):
		return Decision{}, false
	case !k.Place.Reachable && primaryHeard(k, ""):
		return Decision{}, false
	case !k.Place.Reachable:
		return wait("the place cannot be reached"), true
	case claimed && primaryHeard(k, marker.Cluster):
		return Decision{}, false
	case marker.Empty():
		return claim(k), true
	}
	if err := checkPlace(k); err != nil {
		return refuse(err.Error()), true
	}
	if Done(k.Place) {
		return do(Rebuild{}), true
	}
	return wait(fmt.Sprintf("%s founds the cluster; waiting for the place to be founded", marker.Founder)), true
}

// Done reads first-hand whether the place's founding is finished: its founded marker is the place's own, for good.
func Done(place cluster.PlaceState) bool {
	f := place.Founded
	return place.Reachable && !f.Empty() && f.Cluster == place.Identity.Cluster
}

// Reaches checks a disk filled for a founding from s up to p: its log is on a newer history number than the source's, begun at p.At, or through p.Through at the end of the last record its "stopped here" marker names, or with no point begun at or past reached, the end of the last whole record of the source the disk holds, or while that is unknown (zero), past the source's last piece; short of that it wraps cluster.ErrShort, since Postgres promotes silently when a piece is missing, and a last piece that holds only part of a record does not make it short.
func Reaches(filled cluster.Log, s cluster.Source, p cluster.Point, reached cluster.Position) error {
	var fork cluster.Fork
	if n := len(filled.Lineage); n > 0 {
		fork = filled.Lineage[n-1]
	}
	switch {
	case fork.Number <= s.History.Term:
		return fmt.Errorf("ended on history number %d", fork.Number)
	case p.At != 0 && fork.At != p.At:
		return fmt.Errorf("history number %d begins at %s, not at the slot's position %s", fork.Number, fork.At, p.At)
	case p.Through != 0 && fork.At != s.Stopped.History.End:
		return fmt.Errorf("history number %d begins at %s, not at %s where the last record the source stopped at ends", fork.Number, fork.At, s.Stopped.History.End)
	case p == cluster.Point{} && reached == 0 && fork.At <= s.Last:
		return fmt.Errorf("%w: the log ends at %s, short of the last shipped piece from %s to %s: a piece is missing from the archive", cluster.ErrShort, fork.At, s.Last, s.History.End)
	case p == cluster.Point{} && fork.At < reached:
		return fmt.Errorf("%w: the log ends at %s, short of the last whole record of the source at %s: a piece is missing from the archive", cluster.ErrShort, fork.At, reached)
	}
	return nil
}

// Plan is one founding as Check sees it; Disks are the clusters its disks belong to, empty for an empty disk.
type Plan struct {
	From  cluster.Source
	Until cluster.Moment
	Disks []cluster.ClusterID
	Place cluster.Identity
}

// Check refuses with ErrForeign a disk of another cluster than its source's, or a place carrying another founding's identity.
func Check(p Plan) error {
	if !p.Place.Empty() && (p.Place.From != origin(p.From) || p.Place.Until != p.Until) {
		return fmt.Errorf("%w: the place carries the founding of cluster %s from %q", ErrForeign, p.Place.Cluster, p.Place.From)
	}
	for _, c := range p.Disks {
		if c != "" && c != p.From.Cluster && c != p.Place.Cluster {
			return fmt.Errorf("%w: a disk belongs to cluster %s", ErrForeign, c)
		}
	}
	return nil
}

// Choose picks the most advanced source; with until set, only one whose copy was taken at or before it.
func Choose(sources []cluster.Source, until cluster.Moment) (cluster.Source, bool) {
	var best cluster.Source
	found := false
	for _, s := range sources {
		if !qualifies(s, until) {
			continue
		}
		if c := s.History.Compare(best.History); !found || c > 0 || c == 0 && origin(s) < origin(best) {
			best, found = s, true
		}
	}
	return best, found
}

type Declaration struct {
	Member cluster.MemberID
	By     string
}

// BadDay is what is known when a majority of disks may be lost; Folder is the folder of the cluster to recover, which RestoreFrom, the config's, must name.
type BadDay struct {
	Membership  cluster.Membership
	Declared    []Declaration
	Serving     []cluster.MemberID
	Sources     []cluster.Source
	Folder      string
	RestoreFrom []string
}

type Verdict uint8

const (
	Ask Verdict = iota
	Refused
	Proceed
)

// Outcome of a bad day: Proceed carries the source whose end is the cut, Ask the one exact question.
type Outcome struct {
	Verdict  Verdict
	Question Question
	Source   cluster.Source
	Why      string
}

// Question asks the human which of the members that do not serve are gone, states the cut, and ends with the lines to paste into the config; Folder is the folder of the cluster to recover.
type Question struct {
	Gone        []cluster.MemberID
	Silent      []cluster.MemberID
	Unreadable  []cluster.MemberID
	Unconfirmed []cluster.MemberID
	// LastKnown is whether every disk is lost, so the members named are only the last known.
	LastKnown bool
	Source    cluster.Source
	Folder    string
}

func (q Question) String() string { return q.Ask(ConfigDeclaration) }

// ConfigDeclaration is the sentence that ends the question: the lines to paste into the config, naming the members lost and the folder to recover from, when there is one.
func ConfigDeclaration(lost []string, folder string) string {
	quoted := make([]string, len(lost))
	for i, id := range lost {
		quoted[i] = strconv.Quote(id)
	}
	s := fmt.Sprintf(`To recover, put in the config, naming only those gone for good: "recover": {"lost": [%s], "by": "…"}`, strings.Join(quoted, ", "))
	if folder != "" {
		s += fmt.Sprintf(` and "archive": {"restoreFrom": [%s]}`, strconv.Quote(folder))
	}
	return s
}

// Ask is the question, ending with the declaration declare says for the members that may be gone and the folder to recover from.
func (q Question) Ask(declare func(lost []string, folder string) string) string {
	var b strings.Builder
	var says []string
	for _, part := range []struct {
		what string
		ids  []cluster.MemberID
	}{{"confirmed gone", q.Gone}, {"silent", q.Silent}, {"answering with a disk that cannot be read", q.Unreadable}} {
		if len(part.ids) > 0 {
			says = append(says, part.what+": "+names(part.ids))
		}
	}
	if q.LastKnown {
		b.WriteString("Every disk is lost; the members named are the last known. ")
	}
	fmt.Fprintf(&b, "Not serving, %s. Which of them are gone for good?", strings.Join(says, "; "))
	if len(q.Unconfirmed) > 0 {
		verb := "is"
		if len(q.Unconfirmed) > 1 {
			verb = "are"
		}
		fmt.Fprintf(&b, " The platform could not confirm that %s %s stopped.", names(q.Unconfirmed), verb)
	}
	fmt.Fprintf(&b, " Recovery would found a new cluster from %s, cut at term %d, position %s; writes after the cut are lost.",
		describe(q.Source), q.Source.History.Term, q.Source.History.End)
	var lost []string
	for _, id := range slices.Concat(q.Gone, q.Silent, q.Unreadable) {
		lost = append(lost, string(id))
	}
	b.WriteString(" " + declare(lost, q.Folder))
	return b.String()
}

// Recover never proceeds on a timeout: it asks while a member that does not serve is undeclared.
func Recover(b BadDay) Outcome {
	members := b.Membership.Members()
	gone := declaredIDs(b.Declared)
	if i := slices.IndexFunc(b.Serving, func(id cluster.MemberID) bool { return slices.Contains(gone, id) }); i >= 0 {
		return Outcome{Verdict: Refused, Why: fmt.Sprintf("%s is declared gone but still serves", b.Serving[i])}
	}
	if serving := filter(members, func(id cluster.MemberID) bool { return slices.Contains(b.Serving, id) }); len(serving) >= b.Membership.Majority() {
		return Outcome{Verdict: Refused, Why: "a majority of the members serves, so the cluster recovers by itself"}
	}
	source, ok := Choose(b.Sources, 0)
	if !ok {
		return Outcome{Verdict: Refused, Why: "no surviving disk and no place to recover from"}
	}
	if slices.ContainsFunc(members, func(id cluster.MemberID) bool { return !slices.Contains(b.Serving, id) && !slices.Contains(gone, id) }) {
		return Outcome{Verdict: Ask, Question: Question{Source: source}}
	}
	if b.Folder != "" && !slices.Contains(b.RestoreFrom, b.Folder) {
		return Outcome{Verdict: Refused, Why: fmt.Sprintf("a recovery reads the folder of the cluster it recovers as a source: archive.restoreFrom must name %s", b.Folder)}
	}
	return Outcome{Verdict: Proceed, Source: source}
}
