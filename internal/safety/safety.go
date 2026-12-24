// Package safety is the core that keeps two primaries and lost writes from happening: the vote, the fence and the commit rule. It decides from what a member knows first-hand; hearsay, what others said, may start an act and never allows one. It does no input or output.
package safety

import (
	"slices"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// Knowledge is what a member knows first-hand; Cluster is the cluster it serves as the agent learned it, empty while unknown.
type Knowledge struct {
	Self         cluster.MemberID
	Cluster      cluster.ClusterID
	Memory       cluster.VoteMemory
	Log          cluster.Log
	Postgres     cluster.PostgresState
	Members      int
	CannotRewind bool
	// Marked and Unreadable leave Log the zero log; Kept is set only with Marked.
	Marked     bool
	Unreadable bool
	Kept       cluster.Log
	Closed     Closed
	Uncarried  cluster.Uncarried
}

// Hearsay may start an act, never grant one.
type Hearsay struct {
	Peers        []cluster.Status
	PrimaryHeard bool
}

// Decision's Remember is saved before any step runs or any answer is sent; zero means nothing new.
type Decision struct {
	Remember cluster.VoteMemory
	Steps    []Step
}

type Step interface{ step() }

// Start starts Postgres, always as a standby.
type Start struct{}

// StepDown stops a primary and starts it as a standby.
type StepDown struct{}

// StopFollowing stops following durably, until a later Follow.
type StopFollowing struct{}

type Follow struct{ Upstream cluster.Upstream }

// Rewind leaves nothing on the disk of a term the primary's Lineage skips; Keep is where the kept log ends, zero for a marked disk.
type Rewind struct {
	From    cluster.Upstream
	Lineage cluster.Lineage
	Keep    cluster.Position
}

// Rebuild fills an empty disk from the archive, else from a live member, and leaves it following From.
type Rebuild struct{ From cluster.Upstream }

// NeedsReplacing reports in the member's status that its disk must be replaced by a new member.
type NeedsReplacing struct{ Why string }

type Campaign struct{ Ask cluster.AskFirst }

type Promote struct{ Term cluster.Term }

type SetCommitRule struct{ Rule cluster.CommitRule }

type Write struct{ Record cluster.Record }

type Wait struct{ Why string }

// BeFollowed is made aside, never on the round, since making the slot waits for open transactions.
type BeFollowed struct{ Slot string }

// Unfollow ends one following: its sender, its slot, its publication, and with the last publication the freeze.
type Unfollow struct{ Slot string }

// Close closes the cluster to the application for the switch Act; the agent remembers the position it closed at.
type Close struct{ Act string }

type Reopen struct{ Why string }

// Level gives the taker the server's sequence values and users, dropping the application's users the yes does not carry.
type Level struct{ Carried cluster.Carried }

// EndSubscription leaves the server's slot to the server.
type EndSubscription struct{}

// Apply turns the subscription on, only on a settled primary: the slot it follows then never passes what this cluster's majority holds.
type Apply struct{}

func (Start) step()           {}
func (StepDown) step()        {}
func (StopFollowing) step()   {}
func (Follow) step()          {}
func (Rewind) step()          {}
func (Rebuild) step()         {}
func (NeedsReplacing) step()  {}
func (Campaign) step()        {}
func (Promote) step()         {}
func (SetCommitRule) step()   {}
func (Write) step()           {}
func (Wait) step()            {}
func (BeFollowed) step()      {}
func (Unfollow) step()        {}
func (Close) step()           {}
func (Reopen) step()          {}
func (Level) step()           {}
func (EndSubscription) step() {}
func (Apply) step()           {}

type DiskState uint8

const (
	Empty DiskState = iota
	SameHistory
	Diverged
	BeyondRewind
	Foreign
)

// Decide is one round of the member lifecycle.
func Decide(k Knowledge, h Hearsay) Decision {
	switch {
	case k.Marked:
		return rewindMarked(k, h)
	case k.Unreadable:
		return unreadable(k)
	case k.Log.Empty() && k.Log.End == 0 && !k.Postgres.Running:
		return rebuild(k, h)
	case k.Log.Empty() && !k.Postgres.Running:
		return do(Start{})
	case k.Log.Empty() && k.Postgres.Primary:
		return wait("a primary whose log holds no term start is a founding's")
	case k.Log.Empty():
		return followCopy(k, h)
	case !k.Postgres.Running && k.Cluster != "" && k.Log.Cluster != k.Cluster:
		return foreign(k)
	case !k.Postgres.Running:
		return do(Start{})
	case k.Postgres.Primary:
		return lead(k, h)
	}
	return follow(k, h)
}

// AnswerAskFirst saves nothing and stops nothing; it says no while a working primary is heard, unless the candidate is the one the handover in force names.
func AnswerAskFirst(k Knowledge, h Hearsay, q cluster.AskFirst) cluster.AskFirstAnswer {
	voter := k
	if k.Marked {
		voter = keptVoter(k)
	}
	yes := mayVoteFor(voter, q.Candidate, q.Term, q.History) && !voter.Postgres.Primary && (!h.PrimaryHeard || q.Candidate == voter.Log.HandedTo())
	return cluster.AskFirstAnswer{From: k.Self, Term: k.Memory.Term, Yes: yes}
}

// AnswerVote answers yes only once the stop is durable; until final, carry out d, look again and ask again.
func AnswerVote(k Knowledge, q cluster.VoteRequest) (d Decision, a cluster.VoteAnswer, final bool) {
	no := cluster.VoteAnswer{From: k.Self, Term: k.Memory.Term}
	if k.Marked {
		v := keptVoter(k)
		if q.Cluster != v.Log.Cluster || !mayVoteFor(v, q.Candidate, q.Term, q.History) {
			return Decision{}, no, true
		}
		if vote := (cluster.VoteMemory{Term: q.Term, VotedFor: q.Candidate}); vote != k.Memory {
			d.Remember = vote
		}
		return d, cluster.VoteAnswer{From: k.Self, Term: q.Term, Yes: true}, true
	}
	if q.Cluster != k.Log.Cluster || !mayVoteFor(k, q.Candidate, q.Term, q.History) {
		return Decision{}, no, true
	}
	if vote := (cluster.VoteMemory{Term: q.Term, VotedFor: q.Candidate}); vote != k.Memory {
		d.Remember = vote
	}
	if d.Steps = stopFollowing(k.Postgres); len(d.Steps) > 0 {
		return d, no, false
	}
	return d, cluster.VoteAnswer{From: k.Self, Term: q.Term, Yes: true}, true
}

func StartTerm(k Knowledge, h Hearsay, ask cluster.AskFirst, answers []cluster.AskFirstAnswer) (Decision, bool) {
	if !mayCampaign(k, h) || k.Postgres.Primary || ask.Candidate != k.Self || ask.Term <= newestTerm(k) {
		return Decision{}, false
	}
	var yes []cluster.MemberID
	for _, a := range answers {
		if a.Yes {
			yes = append(yes, a.From)
		}
	}
	if !majority(k, yes) {
		return Decision{}, false
	}
	return Decision{Remember: cluster.VoteMemory{Term: ask.Term, VotedFor: k.Self}, Steps: stopFollowing(k.Postgres)}, true
}

func Candidacy(k Knowledge, h Hearsay) (cluster.VoteRequest, bool) {
	pg := k.Postgres
	if !mayCampaign(k, h) || k.Memory.VotedFor != k.Self || k.Memory.Term <= k.Log.History().Term ||
		!pg.Running || !pg.Fenced() {
		return cluster.VoteRequest{}, false
	}
	return cluster.VoteRequest{Cluster: k.Log.Cluster, Candidate: k.Self, Term: k.Memory.Term, History: k.Log.History()}, true
}

func Won(k Knowledge, h Hearsay, q cluster.VoteRequest, answers []cluster.VoteAnswer) Decision {
	current, ok := Candidacy(k, h)
	if !ok || current.Term != q.Term || q.Candidate != k.Self || k.Log.History().Behind(q.History) {
		return Decision{}
	}
	var yes []cluster.MemberID
	for _, a := range answers {
		if a.Yes && a.Term == q.Term {
			yes = append(yes, a.From)
		}
	}
	if !majority(k, yes) {
		return Decision{}
	}
	return do(SetCommitRule{CommitRule(k)}, Promote{q.Term}, Write{termStart(k, q.Term)})
}

// CommitRule follows the latest membership record, tightened to a new member that streams before its admission is written.
func CommitRule(k Knowledge) cluster.CommitRule {
	members := confirming(k)
	if joining, ok := tightened(k, members); ok {
		members = joining
	}
	return cluster.CommitRule{Primary: k.Self, Members: members}
}

func Admit(k Knowledge, joining cluster.MemberID) Decision {
	members := k.Log.Membership()
	switch {
	case members.Contains(joining):
		return Decision{}
	case outside(k):
		return wait("a primary outside its membership writes no membership change")
	case !settled(k):
		return wait("one change at a time: the term start or the last change is unconfirmed")
	case members.Size() > k.Members:
		return wait("admission never goes beyond the configured member count plus one")
	case !caughtUp(k, joining):
		return wait("the new member has not caught up")
	}
	admission, err := cluster.Admit(members, joining)
	if err != nil {
		return wait(err.Error())
	}
	rule := cluster.CommitRule{Primary: k.Self, Members: admission.Change.To}
	if !k.Postgres.Rule.Equal(rule) {
		return do(SetCommitRule{rule})
	}
	return do(Write{admission})
}

// Remove writes the membership change; the commit rule follows it from the moment it is on the disk.
func Remove(k Knowledge, member cluster.MemberID) Decision {
	members := k.Log.Membership()
	switch {
	case !members.Contains(member):
		return syncRule(k)
	case outside(k):
		return wait("a primary outside its membership writes no membership change")
	case !settled(k):
		return wait("one change at a time: the term start or the last change is unconfirmed")
	case member == k.Self:
		return wait("the primary hands over before it is removed")
	}
	if _, admitting := tightened(k, members); admitting {
		return wait("one change at a time: an admission is in progress")
	}
	change, err := cluster.Remove(members, member)
	if err != nil {
		return wait(err.Error())
	}
	return do(Write{change})
}

// AnswerYes says yes only once a record proving the act safe is confirmed, except a retirement, whose record need only be on the primary's disk.
func AnswerYes(k Knowledge, act cluster.Act) (Decision, cluster.YesAnswer) {
	answer := cluster.YesAnswer{From: k.Self, Term: k.Memory.Term, Act: act}
	refuse := func(d Decision, why string) (Decision, cluster.YesAnswer) {
		answer.Why = why
		return d, answer
	}
	switch {
	case lost(k):
		return refuse(Decision{}, "a marked disk or one whose log cannot be read counts as lost")
	case !k.Postgres.Primary:
		return refuse(Decision{}, "only the primary sees which records are confirmed")
	case act.Kind == cluster.RetireMember:
		return approveRetirement(k, act, refuse)
	case outside(k):
		return refuse(Decision{}, "a primary outside its membership answers no act but a retirement")
	case !settled(k):
		return refuse(Decision{}, "the term start or the last membership change is unconfirmed")
	}
	switch act.Kind {
	case cluster.StopMember:
		return approveStop(k, act, refuse)
	case cluster.HandOver:
		return approveHandover(k, act, refuse)
	case cluster.RemoveMember, cluster.EraseDisk:
		return approveRemoval(k, act, refuse)
	case cluster.Unfollow:
		return approveUnfollow(k, act, refuse)
	case cluster.Switch:
		return approveSwitch(k, act, refuse)
	}
	return refuse(Decision{}, "unknown act")
}

// ClassifyDisk counts a disk that holds the history of a term the primary's lineage skips as diverged, even with none of its log.
func ClassifyDisk(mine cluster.Log, primary cluster.Status) DiskState {
	switch {
	case mine.Empty():
		return Empty
	case mine.Cluster != primary.Cluster:
		return Foreign
	case !canFollow(mine, primary.Lineage):
		if fork, ok := forkPoint(mine.Lineage, primary.Lineage); ok && fork >= mine.Start {
			return Diverged
		}
		return BeyondRewind
	case slices.ContainsFunc(mine.Histories, primary.Lineage.Skips):
		return Diverged
	}
	return SameHistory
}
