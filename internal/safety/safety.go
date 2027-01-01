// Package safety is the vote, the fence and the commit rule.
package safety

import (
	"slices"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

type Knowledge struct {
	Self         cluster.MemberID
	Cluster      cluster.ClusterID
	Memory       cluster.VoteMemory
	Log          cluster.Log
	Postgres     cluster.PostgresState
	Members      int
	CannotRewind bool
	Marked       bool
	Unreadable   bool
	Kept         cluster.Log
	Closed       Closed
	Stored       cluster.Position
	Uncarried    cluster.Uncarried
	Next         cluster.Identity
	// Regained is whether the majority was away since the last term start. The next one then shows that the cluster served again.
	Regained bool
}

// Hearsay may start an act, never grant one.
type Hearsay struct {
	Peers        []cluster.Status
	PrimaryHeard bool
}

// Decision's Remember is saved before any step runs or any answer is sent.
type Decision struct {
	Remember cluster.VoteMemory
	Steps    []Step
}

type Step interface{ step() }

type Start struct{}

type StepDown struct{}

type StopFollowing struct{}

type Follow struct{ Upstream cluster.Upstream }

type Rewind struct {
	From    cluster.Upstream
	Lineage cluster.Lineage
	Keep    cluster.Position
}

type Rebuild struct{ From cluster.Upstream }

type NeedsReplacing struct{ Why string }

type Campaign struct{ Ask cluster.AskFirst }

type Promote struct{ Term cluster.Term }

type SetCommitRule struct{ Rule cluster.CommitRule }

type Write struct{ Record cluster.Record }

type Wait struct{ Why string }

type BeFollowed struct{ Slot string }

type Unfollow struct{ Slot string }

type Close struct{ Act string }

type Reopen struct{ Why string }

type Level struct{ Carried cluster.Carried }

type EndSubscription struct{}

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

func AnswerAskFirst(k Knowledge, h Hearsay, q cluster.AskFirst) cluster.AskFirstAnswer {
	voter := k
	if k.Marked {
		voter = keptVoter(k)
	}
	yes := mayVoteFor(voter, q.Candidate, q.Term, q.History) && !voter.Postgres.Primary && (!h.PrimaryHeard || q.Candidate == voter.Log.HandedTo())
	return cluster.AskFirstAnswer{From: k.Self, Term: k.Memory.Term, Yes: yes}
}

// AnswerVote answers yes only once the stop is durable.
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
