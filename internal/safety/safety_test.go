package safety_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/safety"
)

func members(ids ...cluster.MemberID) cluster.Membership {
	m, err := cluster.NewMembership(ids...)
	if err != nil {
		panic(err)
	}
	return m
}

var (
	abc      = members("a", "b", "c")
	abcd     = members("a", "b", "c", "d")
	withoutD = removal(abcd, "d")
)

func removal(m cluster.Membership, id cluster.MemberID) cluster.Change {
	r, err := cluster.Remove(m, id)
	if err != nil {
		panic(err)
	}
	return r.Change
}

func logOf(m cluster.Membership, term cluster.Term, end cluster.Position) cluster.Log {
	return cluster.Log{
		Cluster: "c",
		End:     end,
		Term:    cluster.TermStart{Cluster: "c", Term: term, Primary: "a", Membership: m},
		TermAt:  10,
		Lineage: cluster.Lineage{{Number: term}},
	}
}

func standby(self cluster.MemberID, m cluster.Membership, term cluster.Term, end cluster.Position) safety.Knowledge {
	return safety.Knowledge{
		Self:     self,
		Memory:   cluster.VoteMemory{Term: term, VotedFor: "a"},
		Log:      logOf(m, term, end),
		Postgres: cluster.PostgresState{Running: true, Following: "a", Streaming: true},
		Members:  m.Size(),
	}
}

func fenced(k safety.Knowledge) safety.Knowledge {
	k.Postgres = cluster.PostgresState{Running: true}
	return k
}

func leader(m cluster.Membership, end cluster.Position, replicas ...cluster.Replica) safety.Knowledge {
	return safety.Knowledge{
		Self:     "a",
		Memory:   cluster.VoteMemory{Term: 8, VotedFor: "a"},
		Log:      logOf(m, 8, end),
		Postgres: cluster.PostgresState{Running: true, Primary: true, Rule: cluster.CommitRule{Primary: "a", Members: m}, Replicas: replicas},
		Members:  m.Size(),
	}
}

func flushed(at cluster.Position, ids ...cluster.MemberID) []cluster.Replica {
	var rs []cluster.Replica
	for _, id := range ids {
		rs = append(rs, cluster.Replica{Member: id, Flushed: at, Streaming: true})
	}
	return rs
}

func request(candidate cluster.MemberID, term cluster.Term, history cluster.History) cluster.VoteRequest {
	return cluster.VoteRequest{Cluster: "c", Candidate: candidate, Term: term, History: history}
}

func has[S safety.Step](d safety.Decision) (S, bool) {
	for _, s := range d.Steps {
		if s, ok := s.(S); ok {
			return s, true
		}
	}
	var zero S
	return zero, false
}

func rule(m cluster.Membership) cluster.CommitRule {
	return cluster.CommitRule{Primary: "a", Members: m}
}

// TestOneVotePerTerm guards the root of one primary per term: a member never gives a second vote in a term, also after a restart.
func TestOneVotePerTerm(t *testing.T) {
	b := fenced(standby("b", abc, 8, 100))
	d, yes, final := safety.AnswerVote(b, request("c", 9, cluster.History{Term: 8, End: 100}))
	if !yes.Yes || !final || d.Remember != (cluster.VoteMemory{Term: 9, VotedFor: "c"}) {
		t.Fatalf("first vote: %+v %+v %v", d, yes, final)
	}
	restarted := b
	restarted.Memory = d.Remember
	if _, a, _ := safety.AnswerVote(restarted, request("a", 9, cluster.History{Term: 8, End: 200})); a.Yes {
		t.Fatal("a second candidate got a vote in the same term")
	}
	if _, a, _ := safety.AnswerVote(restarted, request("a", 8, cluster.History{Term: 8, End: 200})); a.Yes {
		t.Fatal("a vote in an older term")
	}
	if d, a, _ := safety.AnswerVote(restarted, request("c", 9, cluster.History{Term: 8, End: 100})); !a.Yes || d.Remember != (cluster.VoteMemory{}) {
		t.Fatalf("the repeated request from the same candidate: %+v %+v", d, a)
	}
}

// TestNeverVotesForBehind guards that every confirmed write survives a vote: histories rank by term first, then position.
func TestNeverVotesForBehind(t *testing.T) {
	mine := cluster.History{Term: 8, End: 50}
	for _, c := range []struct {
		candidate cluster.History
		yes       bool
	}{
		{cluster.History{Term: 7, End: 900}, false},
		{cluster.History{Term: 8, End: 49}, false},
		{cluster.History{Term: 8, End: 50}, true},
		{cluster.History{Term: 9, End: 51}, true},
	} {
		b := fenced(standby("b", abc, mine.Term, mine.End))
		b.Log.Term.Term = mine.Term
		q := request("c", 10, c.candidate)
		if _, a, _ := safety.AnswerVote(b, q); a.Yes != c.yes {
			t.Errorf("candidate %+v against %+v: yes %v, want %v", c.candidate, mine, a.Yes, c.yes)
		}
	}
}

// TestYesOnlyAfterStop guards that a voter has stopped following the old primary before its yes counts, also after a crash between saving and stopping.
func TestYesOnlyAfterStop(t *testing.T) {
	q := request("c", 9, cluster.History{Term: 8, End: 100})
	following := standby("b", abc, 8, 100)
	d, a, final := safety.AnswerVote(following, q)
	if _, stops := has[safety.StopFollowing](d); a.Yes || final || !stops || d.Remember.Term != 9 {
		t.Fatalf("while following: %+v %+v %v", d, a, final)
	}

	crashed := following
	crashed.Memory = d.Remember
	for name, pg := range map[string]cluster.PostgresState{
		"still following": following.Postgres,
		"not running":     {Following: "a"},
		"still primary":   {Running: true, Primary: true},
	} {
		crashed.Postgres = pg
		d, a, final := safety.AnswerVote(crashed, q)
		if _, stops := has[safety.StopFollowing](d); a.Yes || final || !stops {
			t.Errorf("%s after a crash: %+v %+v %v", name, d, a, final)
		}
	}

	if _, a, final := safety.AnswerVote(fenced(crashed), q); !a.Yes || !final {
		t.Fatalf("once stopped: %+v %v", a, final)
	}
	ahead := fenced(crashed)
	ahead.Log.End = 150
	if _, a, _ := safety.AnswerVote(ahead, q); a.Yes {
		t.Fatal("a saved vote granted a yes to a candidate now behind")
	}

	// A member is stopped only while the cluster is whole without it, so one stop never leaves a second member down.
	bDown := append(flushed(30, "c"), cluster.Replica{Member: "b", Flushed: 30})
	for _, c := range []struct {
		name     string
		member   cluster.MemberID
		replicas []cluster.Replica
		stops    bool
	}{
		{"a member that does not stream while every other streams", "b", bDown, true},
		{"a member while another does not stream", "c", bDown, false},
		{"the primary itself", "a", flushed(30, "b", "c"), false},
	} {
		act := cluster.Act{ID: "stop-" + string(c.member), Kind: cluster.StopMember, Member: c.member}
		d, a := safety.AnswerYes(leader(abc, 30, c.replicas...), act)
		if _, writes := has[safety.Write](d); writes != c.stops || a.Yes {
			t.Errorf("%s: %+v %+v", c.name, d, a)
		}
	}
}

// TestAskFirstChangesNothing guards that a candidate that would lose cannot disturb a working primary.
func TestAskFirstChangesNothing(t *testing.T) {
	b := standby("b", abc, 8, 100)
	q := cluster.AskFirst{Candidate: "c", Term: 9, History: cluster.History{Term: 8, End: 100}}
	if a := safety.AnswerAskFirst(b, safety.Hearsay{}, q); !a.Yes {
		t.Fatal("no primary heard and the candidate is not behind")
	}
	if a := safety.AnswerAskFirst(b, safety.Hearsay{PrimaryHeard: true}, q); a.Yes {
		t.Fatal("yes while a working primary is heard")
	}
	behind := q
	behind.History.End = 99
	if a := safety.AnswerAskFirst(b, safety.Hearsay{}, behind); a.Yes {
		t.Fatal("yes to a candidate behind")
	}
	if _, a, _ := safety.AnswerVote(fenced(b), request("a", 9, cluster.History{Term: 8, End: 100})); !a.Yes {
		t.Fatal("asking first left a vote behind")
	}
}

// TestWinNeedsMajority guards one primary per term at every size, including 4 on the way from 3 to 5.
func TestWinNeedsMajority(t *testing.T) {
	for size := 3; size <= 5; size++ {
		var ids []cluster.MemberID
		for i := range size {
			ids = append(ids, cluster.MemberID(fmt.Sprintf("m%d", i)))
		}
		m := members(ids...)
		k := fenced(standby("m0", m, 8, 100))
		k.Log.Term.Primary = "m1"
		k.Memory = cluster.VoteMemory{Term: 9, VotedFor: "m0"}
		q, ok := safety.Candidacy(k, safety.Hearsay{})
		if !ok {
			t.Fatalf("size %d: no candidacy", size)
		}
		for yes := range size {
			answers := []cluster.VoteAnswer{{From: "joining", Term: 9, Yes: true}, {From: "m1", Term: 8, Yes: true}}
			for _, id := range ids[1 : yes+1] {
				answers = append(answers, cluster.VoteAnswer{From: id, Term: 9, Yes: true}, cluster.VoteAnswer{From: id, Term: 9, Yes: true})
			}
			_, won := has[safety.Promote](safety.Won(k, safety.Hearsay{}, q, answers))
			if want := yes+1 >= m.Majority(); won != want {
				t.Errorf("size %d with %d yes besides its own: won %v, want %v", size, yes, won, want)
			}
		}
	}
}

// TestCommitRuleFollowsTheLatestRecord guards that the commit rule is the latest membership record on the disk, at once, whether or not the record is confirmed.
func TestCommitRuleFollowsTheLatestRecord(t *testing.T) {
	removing := leader(abcd, 30, flushed(15, "b", "c")...)
	removing.Log.Change, removing.Log.ChangeAt = withoutD, 20
	if got := safety.CommitRule(removing); !got.Members.Equal(withoutD.To) {
		t.Errorf("unconfirmed removal: rule %v", got.Members.Members())
	}

	admitting := leader(abc, 30, flushed(15, "b", "c", "d")...)
	admitting.Log.Change, admitting.Log.ChangeAt = cluster.Change{From: abc, To: abcd}, 20
	if got := safety.CommitRule(admitting); !got.Members.Equal(abcd) {
		t.Errorf("unconfirmed admission: rule %v", got.Members.Members())
	}

	promoted := leader(abc, 11)
	promoted.Log.Change, promoted.Log.ChangeAt = withoutD, 5
	promoted.Postgres.Replicas = flushed(11, "d")
	for name, d := range map[string]safety.Decision{"admit": safety.Admit(promoted, "d"), "remove": safety.Remove(promoted, "c")} {
		if _, writes := has[safety.Write](d); writes {
			t.Errorf("%s before the term start is confirmed: %+v", name, d)
		}
		if _, sets := has[safety.SetCommitRule](d); sets {
			t.Errorf("%s before the term start is confirmed: %+v", name, d)
		}
	}
}

// TestChangeOrder guards the order that keeps every majority overlapping: tighten before adding, follow the removal record at once, one change at a time.
func TestChangeOrder(t *testing.T) {
	k := leader(abc, 30, flushed(30, "b", "c", "d")...)
	d := safety.Admit(k, "d")
	if s, ok := has[safety.SetCommitRule](d); !ok || !s.Rule.Members.Equal(abcd) || len(d.Steps) != 1 {
		t.Fatalf("admission first step: %+v", d)
	}
	k.Postgres.Rule = rule(abcd)
	if w, ok := has[safety.Write](safety.Admit(k, "d")); !ok || w.Record.(cluster.Admission).Member() != "d" {
		t.Fatalf("admission second step: %+v", w)
	}
	if _, undone := has[safety.SetCommitRule](safety.Decide(k, safety.Hearsay{})); undone {
		t.Fatal("a round undid the tightening")
	}
	if _, writes := has[safety.Write](safety.Remove(k, "c")); writes {
		t.Fatal("a removal while an admission is in progress")
	}

	k = leader(abcd, 30, flushed(30, "b", "c", "d")...)
	d = safety.Remove(k, "d")
	if w, ok := has[safety.Write](d); !ok || len(d.Steps) != 1 {
		t.Fatalf("removal first step: %+v", d)
	} else if removed, _ := w.Record.(cluster.MembershipChange).Change.Removed(); removed != "d" {
		t.Fatalf("removal record: %+v", w)
	}
	k.Log.Change, k.Log.ChangeAt, k.Log.End = withoutD, 31, 31
	if s, ok := has[safety.SetCommitRule](safety.Decide(k, safety.Hearsay{})); !ok || !s.Rule.Members.Equal(withoutD.To) {
		t.Fatal("did not follow the removal record at once")
	}
	if _, writes := has[safety.Write](safety.Admit(k, "e")); writes {
		t.Fatal("an admission while a removal is unconfirmed")
	}

	full := leader(abcd, 30, flushed(30, "b", "c", "d", "e")...)
	full.Members = 3
	if _, acts := has[safety.SetCommitRule](safety.Admit(full, "e")); acts {
		t.Fatal("admitted beyond the configured member count plus one")
	}
}

// TestCampaigningGoesByHistory guards that a removed member or a joiner holding the newest log can still be voted in, while one that a member is as advanced as never disturbs the cluster, and that votes count only in the candidate's latest membership.
func TestCampaigningGoesByHistory(t *testing.T) {
	removed := fenced(standby("d", abcd, 8, 100))
	removed.Log.Change, removed.Log.ChangeAt = withoutD, 20
	joiner := fenced(standby("d", abc, 8, 100))
	member := fenced(standby("b", abc, 8, 100))
	copied := fenced(standby("d", abc, 8, 100))
	copied.Log = cluster.Log{End: 100, Lineage: cluster.Lineage{{Number: 8}}}
	marked := safety.Knowledge{Self: "b", Cluster: "c", Memory: member.Memory, Members: 3, Marked: true, Kept: logOf(abc, 8, 100)}
	hearing := func(id cluster.MemberID, end cluster.Position) safety.Hearsay {
		return safety.Hearsay{Peers: []cluster.Status{{Member: id, Cluster: "c", Term: 8, History: cluster.History{Term: 8, End: end}}}}
	}
	campaigns := func(k safety.Knowledge, h safety.Hearsay) bool {
		_, ok := has[safety.Campaign](safety.Decide(k, h))
		k.Memory = cluster.VoteMemory{Term: 9, VotedFor: k.Self}
		_, candidate := safety.Candidacy(k, h)
		if ok != candidate {
			t.Fatalf("%s: Decide campaigns %v, Candidacy %v", k.Self, ok, candidate)
		}
		return ok
	}

	for name, k := range map[string]safety.Knowledge{"a removed member": removed, "a joiner": joiner} {
		if !campaigns(k, safety.Hearsay{}) || !campaigns(k, hearing("b", 99)) {
			t.Errorf("%s with the newest log did not campaign", name)
		}
		if campaigns(k, hearing("b", 100)) || campaigns(k, hearing("c", 150)) {
			t.Errorf("%s campaigned while it hears a member as advanced", name)
		}
		if !campaigns(k, hearing("e", 150)) {
			t.Errorf("%s did not campaign while it hears only a disk outside its membership ahead of it", name)
		}
	}
	if !campaigns(member, hearing("c", 150)) {
		t.Error("a member did not campaign while it hears a member ahead of it")
	}
	if campaigns(copied, safety.Hearsay{}) || campaigns(marked, safety.Hearsay{}) {
		t.Error("a disk with no latest membership or a marked disk campaigned")
	}

	q := request("b", 9, cluster.History{Term: 8, End: 100})
	if _, a, _ := safety.AnswerVote(joiner, q); !a.Yes {
		t.Fatal("a joiner did not vote by history for a candidate not behind it")
	}
	b := member
	b.Memory = cluster.VoteMemory{Term: 9, VotedFor: "b"}
	if _, won := has[safety.Promote](safety.Won(b, safety.Hearsay{}, q, []cluster.VoteAnswer{{From: "d", Term: 9, Yes: true}})); won {
		t.Fatal("a yes from outside the candidate's latest membership counted")
	}
	d := removed
	d.Memory = cluster.VoteMemory{Term: 9, VotedFor: "d"}
	outside := request("d", 9, cluster.History{Term: 8, End: 100})
	if _, won := has[safety.Promote](safety.Won(d, safety.Hearsay{}, outside, []cluster.VoteAnswer{{From: "a", Term: 9, Yes: true}})); won {
		t.Fatal("a candidate outside its membership counted a vote of its own")
	}
	if _, won := has[safety.Promote](safety.Won(d, safety.Hearsay{}, outside, []cluster.VoteAnswer{{From: "a", Term: 9, Yes: true}, {From: "b", Term: 9, Yes: true}})); !won {
		t.Fatal("a candidate outside its membership did not win on a majority of it")
	}
}

// TestPrimaryLearnsNewerTerm guards that every win is a promotion: a primary that learns of a newer term stops and asks like any member, and an isolated one stops itself.
func TestPrimaryLearnsNewerTerm(t *testing.T) {
	k := leader(abc, 30, flushed(30, "b", "c")...)
	newer := safety.Hearsay{PrimaryHeard: true, Peers: []cluster.Status{{Member: "b", Cluster: "c", Term: 9}}}
	d := safety.Decide(k, newer)
	if _, stops := has[safety.StepDown](d); !stops {
		t.Fatalf("kept leading after learning of a newer term: %+v", d)
	}
	if _, campaigns := has[safety.Campaign](d); campaigns {
		t.Fatal("campaigned while primary")
	}
	yes := []cluster.AskFirstAnswer{{From: "b", Yes: true}}
	if _, ok := safety.StartTerm(k, safety.Hearsay{}, cluster.AskFirst{Candidate: "a", Term: 10, History: k.Log.History()}, yes); ok {
		t.Fatal("started a term while primary")
	}

	stepped := fenced(k)
	c, ok := has[safety.Campaign](safety.Decide(stepped, safety.Hearsay{Peers: newer.Peers}))
	if !ok || c.Ask.Term != 10 {
		t.Fatalf("a stepped-down primary did not ask for a new term: %+v", c)
	}
	d, ok = safety.StartTerm(stepped, safety.Hearsay{}, c.Ask, yes)
	stepped.Memory = d.Remember
	q, candidate := safety.Candidacy(stepped, safety.Hearsay{})
	p, promoted := has[safety.Promote](safety.Won(stepped, safety.Hearsay{}, q, []cluster.VoteAnswer{{From: "b", Term: 10, Yes: true}}))
	if !ok || !candidate || !promoted || p.Term != 10 {
		t.Fatalf("the win was not a promotion into term 10: %+v", p)
	}

	alone := leader(abc, 30)
	if _, stops := has[safety.StepDown](safety.Decide(alone, safety.Hearsay{PrimaryHeard: true})); !stops {
		t.Fatal("an isolated primary kept going")
	}
}

// TestYesNeedsConfirmedRecord guards that the controller can never take anything away on the word of a primary alone.
func TestYesNeedsConfirmedRecord(t *testing.T) {
	act := cluster.Act{ID: "restart-b", Kind: cluster.StopMember, Member: "b"}
	k := leader(abc, 30, flushed(30, "b", "c")...)
	d, a := safety.AnswerYes(k, act)
	if w, ok := has[safety.Write](d); a.Yes || !ok || w.Record != (cluster.StopApproval{Act: act.ID, Member: "b"}) {
		t.Fatalf("first ask: %+v %+v", d, a)
	}
	k.Log.Stop, k.Log.StopAt, k.Log.End = cluster.StopApproval{Act: act.ID, Member: "b"}, 31, 31
	if _, a := safety.AnswerYes(k, act); a.Yes {
		t.Fatal("yes on an unconfirmed approval")
	}
	k.Postgres.Replicas = flushed(31, "b", "c")
	if _, a := safety.AnswerYes(k, act); !a.Yes {
		t.Fatalf("no on a confirmed approval: %+v", a)
	}
	cutOff := k
	cutOff.Postgres.Replicas = nil
	if _, a := safety.AnswerYes(cutOff, act); a.Yes {
		t.Fatal("a cut-off primary said yes")
	}
	if _, a := safety.AnswerYes(fenced(standby("b", abc, 8, 31)), act); a.Yes {
		t.Fatal("a standby said yes")
	}

	erase := cluster.Act{ID: "erase-d", Kind: cluster.EraseDisk, Member: "d"}
	if _, a := safety.AnswerYes(k, erase); a.Yes {
		t.Fatal("erased a disk with no removal in the log")
	}
	k.Log.Change, k.Log.ChangeAt, k.Log.End = withoutD, 31, 31
	k.Postgres.Replicas = flushed(30, "b", "c")
	if _, a := safety.AnswerYes(k, erase); a.Yes {
		t.Fatal("erased a disk on an unconfirmed removal")
	}
	k.Postgres.Replicas = append(flushed(31, "b"), flushed(30, "c")...)
	if _, a := safety.AnswerYes(k, erase); !a.Yes {
		t.Fatal("did not count the removal in the membership it leads to")
	}
	k.Postgres.Replicas = flushed(31, "b", "c")
	if _, a := safety.AnswerYes(k, erase); !a.Yes {
		t.Fatalf("no on a confirmed removal: %+v", a)
	}
	remove := cluster.Act{ID: "remove-c", Kind: cluster.RemoveMember, Member: "c"}
	if d, a := safety.AnswerYes(leader(abcd, 30, flushed(30, "b", "c", "d")...), remove); a.Yes || len(d.Steps) != 1 {
		t.Fatalf("removal before its record: %+v %+v", d, a)
	}
}

// TestClassifyDisk guards the one way in: only an unconfirmed tail or a lost term's history is rewound, and a disk past rewinding or from another cluster is replaced.
func TestClassifyDisk(t *testing.T) {
	primary := cluster.Status{Cluster: "c", Lineage: cluster.Lineage{{Number: 7}, {Number: 8, At: 100}}}
	on7 := cluster.Lineage{{Number: 7}}
	skipping := cluster.Status{Cluster: "c", Lineage: cluster.Lineage{{Number: 1}, {Number: 5, At: 50}, {Number: 7, At: 100}}}
	on5 := cluster.Lineage{{Number: 1}, {Number: 5, At: 50}}
	unknown := cluster.Status{Cluster: "c", Lineage: cluster.Lineage{{Number: 7}}}
	for _, c := range []struct {
		name    string
		mine    cluster.Log
		primary cluster.Status
		want    safety.DiskState
	}{
		{"empty", cluster.Log{}, primary, safety.Empty},
		{"behind on the same history", cluster.Log{Cluster: "c", End: 90, Lineage: on7}, primary, safety.SameHistory},
		{"on the newest history", cluster.Log{Cluster: "c", End: 150, Lineage: primary.Lineage}, primary, safety.SameHistory},
		{"old primary's tail", cluster.Log{Cluster: "c", End: 120, Lineage: on7}, primary, safety.Diverged},
		{"tail beyond the log kept", cluster.Log{Cluster: "c", Start: 110, End: 120, Lineage: on7}, primary, safety.BeyondRewind},
		{"another cluster", cluster.Log{Cluster: "other", End: 90, Lineage: on7}, primary, safety.Foreign},
		{"the lost term 6's history with none of its log", cluster.Log{Cluster: "c", End: 100, Lineage: on5, Histories: []cluster.Term{5, 6}}, skipping, safety.Diverged},
		{"the lost term's history on the primary's history", cluster.Log{Cluster: "c", End: 150, Lineage: skipping.Lineage, Histories: []cluster.Term{5, 6, 7}}, skipping, safety.Diverged},
		{"a stub at 6, which is no history", cluster.Log{Cluster: "c", End: 100, Lineage: on5, Histories: []cluster.Term{5}}, skipping, safety.SameHistory},
		{"the primary's own history ahead of the disk", cluster.Log{Cluster: "c", End: 100, Lineage: on5, Histories: []cluster.Term{5, 7}}, skipping, safety.SameHistory},
		{"a newer term's history, whose primary is not heard yet", cluster.Log{Cluster: "c", End: 150, Lineage: skipping.Lineage, Histories: []cluster.Term{5, 7, 8}}, skipping, safety.SameHistory},
		{"the lost history and a tail beyond the log kept", cluster.Log{Cluster: "c", Start: 110, End: 120, Lineage: on5, Histories: []cluster.Term{5, 6}}, skipping, safety.BeyondRewind},
		{"a number below what the primary's lineage shows", cluster.Log{Cluster: "c", End: 150, Lineage: unknown.Lineage, Histories: []cluster.Term{6, 7}}, unknown, safety.SameHistory},
	} {
		if got := safety.ClassifyDisk(c.mine, c.primary); got != c.want {
			t.Errorf("%s: %d, want %d", c.name, got, c.want)
		}
	}
}

// TestAdmissionTrigger guards that the primary admits only a follower caught up to its current point that may confirm, never past the configured count plus one, one change at a time.
func TestAdmissionTrigger(t *testing.T) {
	k := leader(abc, 30, flushed(30, "b", "c", "d")...)
	if s, ok := has[safety.SetCommitRule](safety.Decide(k, safety.Hearsay{})); !ok || !s.Rule.Members.Equal(abcd) {
		t.Fatalf("a caught-up follower was not admitted: %+v", s)
	}
	full := leader(abcd, 30, flushed(30, "b", "c", "d", "e")...)
	full.Members = 3
	if _, acts := has[safety.SetCommitRule](safety.Decide(full, safety.Hearsay{})); acts {
		t.Fatal("admitted beyond the configured member count plus one")
	}
	tightened := leader(abc, 30, flushed(30, "b", "c", "d", "e")...)
	tightened.Postgres.Rule = rule(abcd)
	if w, ok := has[safety.Write](safety.Decide(tightened, safety.Hearsay{})); !ok || w.Record.(cluster.Admission).Member() != "d" {
		t.Fatalf("a second follower displaced the admission in progress: %+v", w)
	}
	unconfirmed := leader(abcd, 31, flushed(30, "b", "c", "d", "e")...)
	unconfirmed.Log.Change, unconfirmed.Log.ChangeAt = cluster.Change{From: abc, To: abcd}, 31
	if _, acts := has[safety.SetCommitRule](safety.Admit(unconfirmed, "e")); acts {
		t.Fatal("an admission while the last change is unconfirmed")
	}
	termStartOnly := leader(abc, 30, append(flushed(30, "b", "c"), flushed(10, "d")...)...)
	if _, acts := has[safety.SetCommitRule](safety.Admit(termStartOnly, "d")); acts {
		t.Fatal("a follower holding only the term start was taken as caught up")
	}
}

// TestTermStartRepeatsForCopy guards that a copied disk comes to hold a term start, so it can be admitted and vote.
func TestTermStartRepeatsForCopy(t *testing.T) {
	k := leader(abc, 30, flushed(30, "b", "c", "d")...)
	copied := safety.Hearsay{Peers: []cluster.Status{{Member: "d"}}}
	if w, ok := has[safety.Write](safety.Decide(k, copied)); !ok || w.Record.(cluster.TermStart).Term != 8 {
		t.Fatalf("no repeated term start for a streaming copy: %+v", w)
	}
	if _, writes := has[safety.Write](safety.Decide(k, safety.Hearsay{})); writes {
		t.Fatal("repeated the term start with no copy reporting an empty log")
	}
}

// TestTheTermStartRepeatsTheLastHandover guards that a handover survives in the log: a new primary's term start carries the act and term of the handover its log holds, and a repeat in the same term keeps it.
func TestTheTermStartRepeatsTheLastHandover(t *testing.T) {
	past := cluster.PastHandover{Act: "handover-b-old", Term: 6}
	written := func(d safety.Decision) cluster.PastHandover {
		w, ok := has[safety.Write](d)
		if !ok {
			t.Fatalf("no term start written: %+v", d)
		}
		return w.Record.(cluster.TermStart).Handover
	}
	voted := leader(abc, 40, flushed(40, "b", "c")...)
	voted.Memory = cluster.VoteMemory{Term: 9, VotedFor: "a"}
	voted.Log.Lineage = cluster.Lineage{{Number: 8}, {Number: 9, At: 31}}
	voted.Log.Term.Handover = past
	if got := written(safety.Decide(voted, safety.Hearsay{})); got != past {
		t.Fatalf("a new term start carries %+v, want %+v", got, past)
	}
	voted.Log.Handover = cluster.Handover{Act: "handover-c-new", To: "c"}
	if got, want := written(safety.Decide(voted, safety.Hearsay{})), (cluster.PastHandover{Act: "handover-c-new", To: "c", Term: 8}); got != want {
		t.Fatalf("a new term start carries %+v, want %+v", got, want)
	}

	repeat := leader(abc, 30+cluster.RepeatEvery, flushed(30+cluster.RepeatEvery, "b", "c")...)
	repeat.Log.Term.Handover = past
	if got := written(safety.Decide(repeat, safety.Hearsay{})); got != past {
		t.Fatalf("a repeated term start carries %+v, want %+v", got, past)
	}
}

// TestEraseNeedsWhole guards that a disk is erased only once the cluster is whole without it.
func TestEraseNeedsWhole(t *testing.T) {
	erase := cluster.Act{ID: "erase-d", Kind: cluster.EraseDisk, Member: "d"}
	k := leader(abc, 31, append(flushed(31, "b"), cluster.Replica{Member: "c", Flushed: 31})...)
	k.Log.Change, k.Log.ChangeAt = withoutD, 31
	if _, a := safety.AnswerYes(k, erase); a.Yes {
		t.Fatal("erased a disk while the cluster is not whole without it")
	}
	k.Postgres.Replicas = flushed(31, "b", "c")
	if _, a := safety.AnswerYes(k, erase); !a.Yes {
		t.Fatalf("refused to erase in a whole cluster: %+v", a)
	}
}

// TestForeignDiskIsNeverStarted guards that a stopped disk known to belong to another cluster never serves that cluster's data.
func TestForeignDiskIsNeverStarted(t *testing.T) {
	k := standby("b", abc, 7, 90)
	k.Cluster, k.Postgres = "c", cluster.PostgresState{}
	if _, starts := has[safety.Start](safety.Decide(k, safety.Hearsay{})); !starts {
		t.Fatal("a stopped disk of its own cluster was not started")
	}
	k.Log.Cluster, k.Log.Term.Cluster = "other", "other"
	d := safety.Decide(k, safety.Hearsay{})
	if r, ok := has[safety.NeedsReplacing](d); !ok || r.Why != "the disk belongs to another cluster" {
		t.Fatalf("a foreign disk was not reported for replacing: %+v", d)
	}
	if _, starts := has[safety.Start](d); starts {
		t.Fatal("a foreign disk was started")
	}
}

func primaryOf(term cluster.Term, end cluster.Position, lineage cluster.Lineage) cluster.Status {
	return cluster.Status{Member: "a", Address: "a", Role: cluster.Primary, Cluster: "c", Term: term,
		History: cluster.History{Term: term, End: end}, Lineage: lineage}
}

// TestAnUnreadableDiskNeverStartsAndNeverVotes guards that a disk whose log cannot be read counts as lost: it never serves, never votes, and leaves only by a replacement.
func TestAnUnreadableDiskNeverStartsAndNeverVotes(t *testing.T) {
	p := primaryOf(9, 200, cluster.Lineage{{Number: 8}, {Number: 9, At: 100}})
	heard := safety.Hearsay{Peers: []cluster.Status{p}, PrimaryHeard: true}
	ask := cluster.AskFirst{Candidate: "c", Term: 10, History: p.History}
	vote := cluster.VoteRequest{Cluster: "c", Candidate: "c", Term: 10, History: p.History}
	act := cluster.Act{ID: "restart-c", Kind: cluster.StopMember, Member: "c"}
	memory := cluster.VoteMemory{Term: 9, VotedFor: "a"}
	for pgName, pg := range map[string]cluster.PostgresState{"stopped": {}, "fenced": {Running: true}, "primary": {Running: true, Primary: true}} {
		k := safety.Knowledge{Self: "b", Cluster: "c", Memory: memory, Members: 3, Unreadable: true, Postgres: pg}
		for _, h := range []safety.Hearsay{{}, heard} {
			d := safety.Decide(k, h)
			_, starts := has[safety.Start](d)
			_, campaigns := has[safety.Campaign](d)
			_, rebuilds := has[safety.Rebuild](d)
			if starts || campaigns || rebuilds {
				t.Errorf("%s: %+v", pgName, d)
			}
		}
		if a := safety.AnswerAskFirst(k, safety.Hearsay{}, ask); a.Yes {
			t.Errorf("%s: said it would vote", pgName)
		}
		if _, a, _ := safety.AnswerVote(k, vote); a.Yes {
			t.Errorf("%s: voted", pgName)
		}
		if _, a := safety.AnswerYes(k, act); a.Yes {
			t.Errorf("%s: gave the cluster's yes", pgName)
		}
	}

	unreadable := safety.Knowledge{Self: "a", Cluster: "c", Memory: memory, Members: 3, Unreadable: true,
		Postgres: cluster.PostgresState{Running: true, Primary: true}}
	if _, steps := has[safety.StepDown](safety.Decide(unreadable, safety.Hearsay{})); !steps {
		t.Fatal("a primary whose log cannot be read kept leading")
	}
}

// TestAMarkedDiskNeverStartsAndVotesByTheLogItKeeps guards that a disk in the middle of a rewind never serves and never campaigns, and still votes by the log it kept, so that a majority of what the cluster holds can elect a primary while the disk is rewound.
func TestAMarkedDiskNeverStartsAndVotesByTheLogItKeeps(t *testing.T) {
	p := primaryOf(9, 200, cluster.Lineage{{Number: 8}, {Number: 9, At: 100}})
	heard := safety.Hearsay{Peers: []cluster.Status{p}, PrimaryHeard: true}
	act := cluster.Act{ID: "restart-c", Kind: cluster.StopMember, Member: "c"}
	memory := cluster.VoteMemory{Term: 9, VotedFor: "a"}
	marked := safety.Knowledge{Self: "b", Cluster: "c", Memory: memory, Members: 3, Marked: true, Kept: logOf(abc, 8, 150)}
	ask := func(candidate cluster.MemberID, history cluster.History) cluster.AskFirst {
		return cluster.AskFirst{Candidate: candidate, Term: 10, History: history}
	}
	notBehind := cluster.History{Term: 8, End: 150}

	for pgName, pg := range map[string]cluster.PostgresState{"stopped": {}, "fenced": {Running: true}, "primary": {Running: true, Primary: true}} {
		k := marked
		k.Postgres = pg
		for _, h := range []safety.Hearsay{{}, heard} {
			d := safety.Decide(k, h)
			_, starts := has[safety.Start](d)
			_, campaigns := has[safety.Campaign](d)
			_, rebuilds := has[safety.Rebuild](d)
			if starts || campaigns || rebuilds {
				t.Errorf("%s: %+v", pgName, d)
			}
		}
	}

	if r, ok := has[safety.Rewind](safety.Decide(marked, heard)); !ok || r.From.Member != "a" || !slices.Equal(r.Lineage, p.Lineage) || r.Keep != 0 {
		t.Fatalf("a marked disk with a primary heard did not rewind from it, its term start unconfirmed: %+v", r)
	}
	cannot := marked
	cannot.CannotRewind = true
	if d := safety.Decide(cannot, heard); len(d.Steps) != 1 || d.Steps[0] != (safety.NeedsReplacing{Why: "the rewind cannot work"}) {
		t.Fatalf("a marked disk that cannot rewind did not only ask to be replaced: %+v", d)
	}

	if !safety.AnswerAskFirst(marked, safety.Hearsay{}, ask("c", notBehind)).Yes {
		t.Fatal("a marked disk did not say it would vote for a candidate not behind the log it keeps")
	}
	if safety.AnswerAskFirst(marked, heard, ask("c", notBehind)).Yes {
		t.Fatal("a marked disk said it would vote with a primary heard")
	}
	d, a, final := safety.AnswerVote(marked, request("c", 10, notBehind))
	if !a.Yes || !final || len(d.Steps) != 0 || d.Remember != (cluster.VoteMemory{Term: 10, VotedFor: "c"}) {
		t.Fatalf("a marked disk's yes was not final at once with its vote remembered and no step: %+v %+v final %v", d, a, final)
	}
	if _, a, _ := safety.AnswerVote(marked, request("c", 10, cluster.History{Term: 8, End: 100})); a.Yes {
		t.Fatal("a marked disk voted for a candidate behind the log it keeps")
	}
	if _, a, _ := safety.AnswerVote(marked, request("d", 10, notBehind)); !a.Yes {
		t.Fatal("a marked disk did not vote by history for a candidate its kept log does not list")
	}
	empty := marked
	empty.Kept = cluster.Log{}
	if safety.AnswerAskFirst(empty, safety.Hearsay{}, ask("c", notBehind)).Yes {
		t.Fatal("a marked disk that keeps no log said it would vote")
	}
	if _, a, _ := safety.AnswerVote(empty, request("c", 10, notBehind)); a.Yes {
		t.Fatal("a marked disk that keeps no log voted")
	}
	if _, a := safety.AnswerYes(marked, act); a.Yes {
		t.Fatal("a marked disk gave the cluster's yes")
	}
}

func statusOf(k safety.Knowledge) cluster.Status {
	return cluster.Status{Member: k.Self, Address: string(k.Self), Cluster: "c", Term: k.Memory.Term, History: k.Log.History(), Lineage: k.Log.Lineage}
}

func diverged(self cluster.MemberID, end cluster.Position, lineage cluster.Lineage) safety.Knowledge {
	k := fenced(standby(self, abc, lineage[len(lineage)-1].Number, end))
	k.Memory = cluster.VoteMemory{Term: 9, VotedFor: "a"}
	k.Log.Lineage = lineage
	return k
}

// TestADivergedDiskWaitsUntilTheMajorityHoldsItsFork guards that a rewind never takes away the last copy a majority keeps of the log up to the disk's fork, and that diverged disks never wait on each other.
func TestADivergedDiskWaitsUntilTheMajorityHoldsItsFork(t *testing.T) {
	lineage := cluster.Lineage{{Number: 8}, {Number: 9, At: 100}}
	primary := leader(abc, 200)
	primary.Log.Lineage = lineage
	b := diverged("b", 120, cluster.Lineage{{Number: 8}})
	behind := diverged("c", 90, cluster.Lineage{{Number: 8}})
	heard := safety.Hearsay{Peers: []cluster.Status{statusOf(b), statusOf(behind)}}
	hearing := func(p cluster.Status) safety.Hearsay { return safety.Hearsay{Peers: []cluster.Status{p}} }

	p := primaryOf(9, 200, lineage)
	p.MayRewind = safety.MayRewind(primary, heard)
	if d := safety.Decide(b, hearing(p)); len(d.Steps) != 1 || d.Steps[0] != (safety.Wait{Why: "a diverged disk waits until the majority without it holds its log up to the fork"}) {
		t.Fatalf("a diverged disk did not wait while only it and the primary hold the log up to its fork: %+v", d)
	}
	primary.Postgres.Replicas = flushed(150, "c")
	p.MayRewind = safety.MayRewind(primary, heard)
	if r, ok := has[safety.Rewind](safety.Decide(b, hearing(p))); !ok || r.From.Member != "a" {
		t.Fatalf("a diverged disk did not rewind once the majority without it holds the log past its fork: %+v", r)
	}

	for name, other := range map[string]safety.Knowledge{
		"a later fork":                     diverged("c", 170, cluster.Lineage{{Number: 8}, {Number: 9, At: 100}}),
		"the same fork, a higher identity": diverged("c", 130, cluster.Lineage{{Number: 8}}),
	} {
		lineage := cluster.Lineage{{Number: 8}, {Number: 9, At: 100}, {Number: 11, At: 150}}
		primary := leader(abc, 200)
		primary.Log.Lineage = lineage
		p := primaryOf(11, 200, lineage)
		p.MayRewind = safety.MayRewind(primary, safety.Hearsay{Peers: []cluster.Status{statusOf(b), statusOf(other)}})
		if _, ok := has[safety.Rewind](safety.Decide(b, hearing(p))); !ok {
			t.Errorf("against %s, the first diverged disk did not rewind", name)
		}
		if _, ok := has[safety.Wait](safety.Decide(other, hearing(p))); !ok {
			t.Errorf("the diverged disk with %s did not wait", name)
		}
	}

	skipping := primaryOf(7, 200, cluster.Lineage{{Number: 1}, {Number: 5, At: 50}, {Number: 7, At: 100}})
	lostHistory := fenced(standby("b", abc, 5, 100))
	lostHistory.Memory = cluster.VoteMemory{Term: 7, VotedFor: "a"}
	lostHistory.Log.Lineage, lostHistory.Log.Histories = cluster.Lineage{{Number: 1}, {Number: 5, At: 50}}, []cluster.Term{5, 6}
	if _, rewinds := has[safety.Rewind](safety.Decide(lostHistory, hearing(skipping))); !rewinds {
		t.Fatal("a disk holding only a skipped term's history waited for the majority it is part of")
	}
}

// TestAnOutsidePrimaryStepsDownOnceSettled guards that a primary its own membership does not contain only hands its log to the members: its own flush confirms nothing, it changes nothing and it leaves once they hold the log.
func TestAnOutsidePrimaryStepsDownOnceSettled(t *testing.T) {
	d := leader(abc, 30, flushed(30, "b")...)
	d.Self, d.Memory.VotedFor, d.Log.Term.Primary = "d", "d", "d"
	d.Postgres.Rule = cluster.CommitRule{Primary: "d", Members: abc}
	if dec := safety.Decide(d, safety.Hearsay{}); len(dec.Steps) != 1 || dec.Steps[0] != (safety.Wait{Why: "the term start waits for confirmation by the majority"}) {
		t.Fatalf("an outside primary held by one member of three besides itself counted its own flush: %+v", dec)
	}

	retire := cluster.Act{ID: "retire-c", Kind: cluster.RetireMember, Member: "c"}
	if dec, a := safety.AnswerYes(d, retire); a.Yes || len(dec.Steps) != 1 || dec.Steps[0] != (safety.Write{Record: cluster.Retirement{Act: retire.ID, Member: "c"}}) {
		t.Fatalf("an unsettled outside primary did not write the retirement: %+v %+v", dec, a)
	}

	settled := d
	settled.Postgres.Replicas = flushed(30, "b", "c", "e")
	settled.Postgres.Rule = cluster.CommitRule{Primary: "d", Members: members("a", "b", "c", "e")}
	if got := safety.CommitRule(settled); !got.Members.Equal(abc) {
		t.Errorf("an outside primary tightened its rule: %v", got.Members.Members())
	}
	for name, dec := range map[string]safety.Decision{"admit": safety.Admit(settled, "e"), "remove": safety.Remove(settled, "c")} {
		_, writes := has[safety.Write](dec)
		_, sets := has[safety.SetCommitRule](dec)
		if writes || sets {
			t.Errorf("an outside primary began a membership change (%s): %+v", name, dec)
		}
	}
	for _, kind := range []cluster.ActKind{cluster.StopMember, cluster.RemoveMember, cluster.EraseDisk} {
		if dec, a := safety.AnswerYes(settled, cluster.Act{ID: "act", Kind: kind, Member: "c"}); a.Yes || len(dec.Steps) != 0 {
			t.Errorf("an outside primary answered act kind %d: %+v %+v", kind, dec, a)
		}
	}
	if dec := safety.Decide(settled, safety.Hearsay{}); len(dec.Steps) != 1 || dec.Steps[0] != (safety.StepDown{}) {
		t.Fatalf("a settled outside primary did not step down: %+v", dec)
	}
}

// TestARetiredMemberIsNotWaitedFor guards that the platform's word on a gone disk frees a diverged disk to be repaired and changes nothing else: no confirmation, no vote, no repair of a recovery.
func TestARetiredMemberIsNotWaitedFor(t *testing.T) {
	lineage := cluster.Lineage{{Number: 8}, {Number: 9, At: 100}}
	primary := leader(abc, 200)
	primary.Log.Lineage, primary.Log.Term.Term, primary.Memory.Term = lineage, 9, 9
	b := diverged("b", 120, cluster.Lineage{{Number: 8}})
	heard := safety.Hearsay{Peers: []cluster.Status{statusOf(b)}}
	if named, cannot := safety.MayRewind(primary, heard), safety.CannotRewind(primary, heard); len(named) != 0 || !slices.Equal(cannot, []cluster.MemberID{"b"}) {
		t.Fatalf("without the retirement: may %v, cannot %v", named, cannot)
	}

	retire := cluster.Act{ID: "retire-c", Kind: cluster.RetireMember, Member: "c"}
	dec, a := safety.AnswerYes(primary, retire)
	if w, ok := has[safety.Write](dec); a.Yes || !ok || w.Record != (cluster.Retirement{Act: retire.ID, Member: "c"}) {
		t.Fatalf("an unsettled primary did not write the retirement: %+v %+v", dec, a)
	}
	primary.Log.Retired = []cluster.MemberID{"c"}
	if _, a := safety.AnswerYes(primary, retire); !a.Yes {
		t.Fatalf("no once the retirement is on the primary's disk: %+v", a)
	}
	if named, cannot := safety.MayRewind(primary, heard), safety.CannotRewind(primary, heard); !slices.Equal(named, []cluster.MemberID{"b"}) || len(cannot) != 0 {
		t.Fatalf("the retired member was waited for: may %v, cannot %v", named, cannot)
	}

	answering := safety.Hearsay{Peers: append(slices.Clone(heard.Peers), cluster.Status{Member: "c", Cluster: "c", History: cluster.History{Term: 8, End: 90}, Lineage: cluster.Lineage{{Number: 8}}})}
	replica := primary
	replica.Postgres.Replicas = []cluster.Replica{{Member: "c", Flushed: 90}}
	removedC := primary
	removedC.Log.Term.Membership = abcd
	removedC.Log.Change, removedC.Log.ChangeAt = removal(abcd, "c"), 20
	for name, c := range map[string]struct {
		k safety.Knowledge
		h safety.Hearsay
	}{"heard": {primary, answering}, "a replica": {replica, heard}, "removed": {removedC, heard}} {
		if named := safety.MayRewind(c.k, c.h); len(named) != 0 {
			t.Errorf("a retired member %s counted beyond what it holds: %v", name, named)
		}
	}

	if dec := safety.Decide(primary, heard); len(dec.Steps) != 1 || dec.Steps[0] != (safety.Wait{Why: "the term start waits for confirmation by the majority"}) {
		t.Errorf("a retired member confirmed the term start: %+v", dec)
	}
	candidate := fenced(standby("a", abc, 9, 200))
	candidate.Log.Retired, candidate.Memory = []cluster.MemberID{"c"}, cluster.VoteMemory{Term: 10, VotedFor: "a"}
	q, _ := safety.Candidacy(candidate, safety.Hearsay{})
	if _, won := has[safety.Promote](safety.Won(candidate, safety.Hearsay{}, q, nil)); won {
		t.Error("a retired member's vote counted")
	}

	for name, act := range map[string]cluster.Act{
		"a majority retired": {ID: "retire-b", Kind: cluster.RetireMember, Member: "b"},
		"the primary":        {ID: "retire-a", Kind: cluster.RetireMember, Member: "a"},
		"no member":          {ID: "retire-e", Kind: cluster.RetireMember, Member: "e"},
	} {
		if dec, a := safety.AnswerYes(primary, act); a.Yes || len(dec.Steps) != 0 {
			t.Errorf("retiring %s was not refused: %+v %+v", name, dec, a)
		}
	}
	streaming := leader(abc, 200, flushed(150, "c")...)
	if dec, a := safety.AnswerYes(streaming, retire); a.Yes || len(dec.Steps) != 0 {
		t.Errorf("retiring a streaming member was not refused: %+v %+v", dec, a)
	}
}

// TestAHandoverIsTheClustersYes guards that a primary hands over only while every member streams, to another member its log knows, and leaves only once the majority holds the handover in its own term.
func TestAHandoverIsTheClustersYes(t *testing.T) {
	act := cluster.Act{ID: "handover-b", Kind: cluster.HandOver, Member: "b"}
	k := leader(abc, 30, flushed(30, "b", "c")...)
	for why, refused := range map[string]struct {
		k   safety.Knowledge
		act cluster.Act
	}{
		"a non-member":                   {k, cluster.Act{ID: act.ID, Kind: cluster.HandOver, Member: "d"}},
		"the primary itself":             {k, cluster.Act{ID: act.ID, Kind: cluster.HandOver, Member: "a"}},
		"while a member does not stream": {leader(abc, 30, flushed(30, "b")...), act},
	} {
		if d, a := safety.AnswerYes(refused.k, refused.act); a.Yes || len(d.Steps) != 0 {
			t.Errorf("handing over to %s was not refused: %+v %+v", why, d, a)
		}
	}
	d, a := safety.AnswerYes(k, act)
	if w, ok := has[safety.Write](d); a.Yes || !ok || w.Record != (cluster.Handover{Act: act.ID, To: "b"}) {
		t.Fatalf("first ask: %+v %+v", d, a)
	}
	k.Log.Handover, k.Log.HandoverAt, k.Log.End = cluster.Handover{Act: act.ID, To: "b"}, 31, 31
	if _, a := safety.AnswerYes(k, act); a.Yes {
		t.Fatal("yes on an unconfirmed handover")
	}
	if _, stops := has[safety.StepDown](safety.Decide(k, safety.Hearsay{})); stops {
		t.Fatal("stepped down on an unconfirmed handover")
	}
	k.Postgres.Replicas = flushed(31, "b", "c")
	if _, a := safety.AnswerYes(k, act); !a.Yes {
		t.Fatalf("no on a confirmed handover: %+v", a)
	}
	if _, stops := has[safety.StepDown](safety.Decide(k, safety.Hearsay{})); !stops {
		t.Fatal("kept leading on a confirmed handover")
	}

	voted := k
	voted.Memory = cluster.VoteMemory{Term: 9, VotedFor: "a"}
	voted.Log.Lineage = cluster.Lineage{{Number: 8}, {Number: 9, At: 31}}
	if _, stops := has[safety.StepDown](safety.Decide(voted, safety.Hearsay{})); stops {
		t.Fatal("a primary voted in before its own term start is settled stepped down on an older term's handover")
	}
	voted.Log.Add(cluster.TermStart{Cluster: "c", Term: 9, Primary: "a", Membership: abc}, 40)
	voted.Postgres.Replicas = flushed(40, "b", "c")
	if _, stops := has[safety.StepDown](safety.Decide(voted, safety.Hearsay{})); stops || voted.Log.HandedTo() != "" {
		t.Fatalf("a primary of a newer term stepped down or holds a handover to %q", voted.Log.HandedTo())
	}
}

// TestTheNamedCandidateIsNotRefused guards that the member a handover names can be voted in while the others still hear the primary, only that member, and never one behind.
func TestTheNamedCandidateIsNotRefused(t *testing.T) {
	b := standby("b", abc, 8, 100)
	b.Log.Handover, b.Log.HandoverAt = cluster.Handover{Act: "handover-c", To: "c"}, 50
	heard := safety.Hearsay{PrimaryHeard: true}
	named := cluster.AskFirst{Candidate: "c", Term: 9, History: cluster.History{Term: 8, End: 100}}
	if a := safety.AnswerAskFirst(b, heard, named); !a.Yes {
		t.Fatal("refused the named candidate while hearing the primary")
	}
	other := named
	other.Candidate = "a"
	if a := safety.AnswerAskFirst(b, heard, other); a.Yes {
		t.Fatal("said yes to a candidate the handover does not name while hearing the primary")
	}
	behind := named
	behind.History.End = 99
	if a := safety.AnswerAskFirst(b, heard, behind); a.Yes {
		t.Fatal("said yes to a named candidate behind")
	}
}

// TestOnlyTheServingPrimaryIsFollowed guards the serving primary's side of the seam: a slot is made only for an ask with no position, and an ask with a position is answered only from a slot exactly there.
func TestOnlyTheServingPrimaryIsFollowed(t *testing.T) {
	m := members("a", "b", "c")
	k := leader(m, 100, flushed(100, "b", "c")...)
	slot := cluster.FollowerSlot("green", "f0123456789")
	ask := cluster.FollowRequest{Name: "green", Endpoint: "db", Founder: "f0123456789"}
	follow := func(k safety.Knowledge, q cluster.FollowRequest, u cluster.Uncarried) (safety.Decision, cluster.FollowAnswer) {
		k.Uncarried = u
		return safety.AnswerFollow(k, q, "db")
	}

	standby := standby("b", m, 8, 100)
	if _, a := follow(standby, ask, cluster.Uncarried{}); a.Why == "" || a.Term != 0 {
		t.Errorf("a standby: %+v", a)
	}
	follower := leader(m, 100, flushed(100, "b", "c")...)
	follower.Log.Term.Follows = cluster.Follows{Cluster: "old", Term: 3}
	if _, a := follow(follower, ask, cluster.Uncarried{}); !strings.Contains(a.Why, "follows old") {
		t.Errorf("a cluster that follows another: %+v", a)
	}
	elsewhere := ask
	elsewhere.Endpoint = "other"
	if _, a := follow(k, elsewhere, cluster.Uncarried{}); !strings.Contains(a.Why, "endpoint db, not other") {
		t.Errorf("another endpoint: %+v", a)
	}
	for u, why := range map[*cluster.Uncarried]string{
		{NoKey: []string{"public.a", "public.b"}, Unlogged: []string{"public.c"}, LargeObjects: 2}: "cannot be carried row by row: tables without a primary key: public.a, public.b; unlogged tables: public.c; large objects: 2",
		{LargeObjects: 1}: "cannot be carried row by row: large objects: 1",
	} {
		if d, a := follow(k, ask, *u); a.Why != why || len(d.Steps) > 0 {
			t.Errorf("uncarried %+v: %+v", *u, a)
		}
	}

	d, a := follow(k, ask, cluster.Uncarried{})
	if s, ok := has[safety.BeFollowed](d); !ok || s.Slot != slot || a.At != 0 || a.Why != "" || a.Slot != slot || a.Cluster != "c" || a.Term != 8 {
		t.Errorf("no slot, no position: %+v %+v", d, a)
	}
	at := ask
	at.At = 0x5000
	if d, a := follow(k, at, cluster.Uncarried{}); len(d.Steps) > 0 || a.Why != "the slot is gone" {
		t.Errorf("no slot, a position: %+v %+v", d, a)
	}

	k.Postgres.Followers = []cluster.Follower{{Name: "green", Slot: slot, At: 0x5000}}
	if d, a := follow(k, ask, cluster.Uncarried{}); len(d.Steps) > 0 || a.At != 0x5000 || a.Why != "" {
		t.Errorf("a slot, no position: %+v %+v", d, a)
	}
	if d, a := follow(k, at, cluster.Uncarried{}); len(d.Steps) > 0 || a.At != 0x5000 || a.Why != "" {
		t.Errorf("a slot at the position: %+v %+v", d, a)
	}
	at.At = 0x4000
	if d, a := follow(k, at, cluster.Uncarried{}); len(d.Steps) > 0 || a.At != 0 || !strings.Contains(a.Why, "moved") {
		t.Errorf("a slot elsewhere: %+v %+v", d, a)
	}
	at.At = 0x5000
	k.Postgres.Followers[0].Lost = true
	if d, a := follow(k, at, cluster.Uncarried{}); len(d.Steps) > 0 || a.Why != "the slot is gone" {
		t.Errorf("a lost slot: %+v %+v", d, a)
	}

	unfollow := cluster.Act{ID: "unfollow-" + slot, Kind: cluster.Unfollow, Follower: slot}
	d, yes := safety.AnswerYes(k, unfollow)
	if s, ok := has[safety.Unfollow](d); !ok || s.Slot != slot || !yes.Yes {
		t.Errorf("unfollow while the slot is there ends it before the yes: %+v %+v", d, yes)
	}
	k.Postgres.Followers = nil
	if d, yes := safety.AnswerYes(k, unfollow); !yes.Yes || len(d.Steps) > 0 {
		t.Errorf("unfollow once it is gone: %+v %+v", d, yes)
	}
}

// TestABrokenFollowingIsNamed guards that a following that cannot go on is said with its reason, and that the term it began under outlives the log's trimming.
func TestABrokenFollowingIsNamed(t *testing.T) {
	m := members("a", "b", "c")
	k := leader(m, 100, flushed(100, "b", "c")...)
	k.Log.Term.Follows = cluster.Follows{Cluster: "old", Term: 7}
	k.Postgres.Subscription = "mtr_green_f0123456"
	serving := func(term cluster.Term, followers ...cluster.Follower) []cluster.StatusAnswer {
		return []cluster.StatusAnswer{
			{Status: cluster.Status{Member: "y", Cluster: "old", Term: term, Role: cluster.Standby}},
			{Status: cluster.Status{Member: "x", Cluster: "old", Term: term, Role: cluster.Primary}, Followers: followers},
		}
	}
	holding := cluster.Follower{Name: "green", Slot: "mtr_green_f0123456", At: 0x5000, Streaming: true}

	if why := safety.Broken(k, nil); why != "" {
		t.Errorf("unheard: %q", why)
	}
	if why := safety.Broken(k, serving(7, holding)); why != "" {
		t.Errorf("holding: %q", why)
	}
	if why := safety.Broken(standby("b", m, 8, 100), serving(9)); why != "" {
		t.Errorf("a standby: %q", why)
	}
	lost := holding
	lost.Lost = true
	for name, c := range map[string]struct {
		answers []cluster.StatusAnswer
		why     string
	}{
		"newer term": {serving(8), "the primary of old is of term 8, newer than term 7 the following began in"},
		"no slot":    {serving(7), "the cluster it follows no longer holds its slot"},
		"lost slot":  {serving(7, lost), "the cluster it follows no longer holds its slot"},
	} {
		if why := safety.Broken(k, c.answers); why != c.why {
			t.Errorf("%s: %q", name, why)
		}
	}
	conflicted := k
	conflicted.Postgres.Conflicts = 3
	if why := safety.Broken(conflicted, serving(7, holding)); why != "3 changes met a row that was missing, already there or changed in this cluster, which no longer matches the one it follows" {
		t.Errorf("conflicted: %q", why)
	}

	end := 10 + cluster.RepeatEvery
	repeating := leader(m, end, flushed(end, "b", "c")...)
	repeating.Log.Term.Follows = k.Log.Term.Follows
	w, ok := has[safety.Write](safety.Decide(repeating, safety.Hearsay{}))
	if term, isTerm := w.Record.(cluster.TermStart); !ok || !isTerm || term.Follows != k.Log.Term.Follows {
		t.Errorf("repeated term start %+v", w)
	}
}

// TestTheSwitchIsTheServingClustersYes guards that the endpoint is handed over only by a confirmed record of the next number, written only while closed and once the taker's majority holds everything.
func TestTheSwitchIsTheServingClustersYes(t *testing.T) {
	end := 2 * cluster.CloseBehind
	k := leader(abc, end, flushed(end, "b", "c")...)
	k.Log.Term.Number = 2
	slot := "mtr_green_f0123456"
	act := cluster.Act{ID: "switch-green", Kind: cluster.Switch, Follower: slot, To: cluster.Follows{Cluster: "green", Name: "green"}}
	live := cluster.Follower{Name: "green", Slot: slot, At: end - 1000, Streaming: true}
	k.Postgres.Followers = []cluster.Follower{live}
	refused := func(name string, k safety.Knowledge, why string) {
		t.Helper()
		if d, a := safety.AnswerYes(k, act); a.Yes || a.Why != why || len(d.Steps) > 0 {
			t.Errorf("%s: %+v %+v", name, d, a)
		}
	}

	follower := k
	follower.Log.Term.Follows = cluster.Follows{Cluster: "old", Name: "old", Term: 3}
	refused("a cluster that follows", follower, "this cluster follows old itself")
	uncarried := k
	uncarried.Uncarried = cluster.Uncarried{LargeObjects: 1}
	refused("a large object", uncarried, "cannot be carried row by row: large objects: 1")
	for name, f := range map[string][]cluster.Follower{
		"no slot":       nil,
		"not streaming": {{Name: "green", Slot: slot, At: end}},
		"lost":          {{Name: "green", Slot: slot, At: end, Streaming: true, Lost: true}},
	} {
		dead := k
		dead.Postgres.Followers = f
		refused(name, dead, "the following of green is not live")
	}
	behind := k
	behind.Postgres.Followers = []cluster.Follower{{Name: "green", Slot: slot, At: end - cluster.CloseBehind - 1, Streaming: true}}
	refused("far behind", behind, fmt.Sprintf("green is %d bytes behind; the switch waits until it is close", cluster.CloseBehind+1))
	cancelled := k
	cancelled.Closed = safety.Closed{Act: act.ID, Cancelled: true, Why: "green did not confirm within twice primaryLost"}
	refused("just cancelled", cancelled, "cancelled: green did not confirm within twice primaryLost; asked again after twice primaryLost")

	if d, a := safety.AnswerYes(k, act); a.Yes || len(d.Steps) != 1 || d.Steps[0] != (safety.Close{Act: act.ID}) {
		t.Errorf("close behind: closes %+v %+v", d, a)
	}

	closed := k
	closed.Closed = safety.Closed{Act: act.ID, At: end}
	refused("closed, the slot short of the closed position", closed, "waiting until green's majority holds "+end.String())
	waited := closed
	waited.Closed.Waited = true
	if d, a := safety.AnswerYes(waited, act); a.Yes || a.Why != "cancelled: green did not confirm within twice primaryLost" || len(d.Steps) != 1 || d.Steps[0] != (safety.Reopen{Why: "green did not confirm within twice primaryLost"}) {
		t.Errorf("after the wait: reopens %+v %+v", d, a)
	}
	if _, ok := has[safety.Reopen](safety.Decide(waited, safety.Hearsay{})); !ok {
		t.Error("a primary closed past the wait with no switch record does not reopen")
	}
	closedUncarried := closed
	closedUncarried.Uncarried = cluster.Uncarried{LargeObjects: 2}
	closedDead := closed
	closedDead.Postgres.Followers = nil
	for name, k := range map[string]safety.Knowledge{"uncarried": closedUncarried, "not live": closedDead} {
		if d, a := safety.AnswerYes(k, act); a.Yes {
			t.Errorf("refused while closed, %s: yes", name)
		} else if _, ok := has[safety.Reopen](d); !ok {
			t.Errorf("refused while closed, %s: no reopen %+v", name, d)
		}
	}

	other := cluster.Act{ID: "switch-blue", Kind: cluster.Switch, Follower: "mtr_blue_f0123456", To: cluster.Follows{Cluster: "blue", Name: "blue"}}
	if d, a := safety.AnswerYes(closed, other); a.Yes || a.Why != "the cluster is closed for another switch" || len(d.Steps) > 0 {
		t.Errorf("closed for green, a dead switch to blue reopens: %+v %+v", d, a)
	}

	closed.Postgres.Followers = []cluster.Follower{{Name: "green", Slot: slot, At: end, Streaming: true}}
	d, a := safety.AnswerYes(closed, act)
	if w, ok := has[safety.Write](d); a.Yes || !ok || w.Record != (cluster.Switched{To: act.To, Number: 3}) {
		t.Errorf("the slot past the closed position: writes number 3 %+v %+v", d, a)
	}

	decided := closed
	decided.Log.Switched, decided.Log.SwitchedAt = cluster.Switched{To: act.To, Number: 3}, end+100
	refused("the record unconfirmed", decided, "the switch record waits for confirmation")
	decided.Log.End = end + 100
	decided.Postgres.Replicas = flushed(end+100, "b", "c")
	want := cluster.SwitchYes{From: "c", To: "green", Number: 3}
	if d, a := safety.AnswerYes(decided, act); !a.Yes || a.Switch.From != want.From || a.Switch.To != want.To || a.Switch.Number != 3 || len(d.Steps) > 0 {
		t.Errorf("the record confirmed: %+v %+v", d, a)
	}

	next := decided
	next.Self, next.Memory = "b", cluster.VoteMemory{Term: 9, VotedFor: "b"}
	next.Log.Term.Term, next.Log.Term.Primary, next.Log.TermAt, next.Log.End = 9, "b", end+200, end+200
	next.Log.Term.Follows, next.Log.Term.Number = act.To, 3
	next.Log.Switched, next.Log.SwitchedAt = cluster.Switched{}, 0
	next.Log.Lineage = cluster.Lineage{{Number: 9}}
	next.Postgres.Rule = cluster.CommitRule{Primary: "b", Members: abc}
	next.Postgres.Replicas, next.Postgres.Followers = flushed(end+200, "a", "c"), nil
	next.Closed = safety.Closed{}
	if d, a := safety.AnswerYes(next, act); !a.Yes || a.Switch.Number != 3 || len(d.Steps) > 0 {
		t.Errorf("a new primary whose term start repeats the record: %+v %+v", d, a)
	}
}

// TestTheTakerOpensOnlyOnTheYes guards that the taker lets the application in only on the server's yes for a new number, in its order, and only once.
func TestTheTakerOpensOnlyOnTheYes(t *testing.T) {
	end := cluster.Position(0x100000)
	k := leader(abc, end, flushed(end, "b", "c")...)
	k.Log.Term.Follows = cluster.Follows{Cluster: "blue", Name: "blue", Term: 5}
	k.Postgres.Subscription = "mtr_c_f0123456"
	carried := cluster.Carried{Sequences: []cluster.Sequence{{Name: "public.s", Value: 42, Called: true}}}
	q := cluster.OpenRequest{Yes: cluster.SwitchYes{From: "blue", To: "c", Number: 3, Carried: carried}}
	refused := func(name string, k safety.Knowledge, q cluster.OpenRequest, why string) {
		t.Helper()
		if d, a := safety.OpenOn(k, q); !strings.Contains(a.Why, why) || len(d.Steps) > 0 {
			t.Errorf("%s: %+v %+v", name, d, a)
		}
	}

	other := q
	other.Yes.To = "x"
	refused("another cluster's yes", k, other, "not this cluster")
	old := k
	old.Log.Term.Number = 3
	refused("a yes of the number it has", old, q, "the yes for number 3 is old: this cluster's number is 3")
	old.Log.Term.Number = 4
	refused("a yes below its number", old, q, "the yes for number 3 is old: this cluster's number is 4")
	refused("a standby", standby("b", abc, 8, end), q, "settled primary")

	d, a := safety.OpenOn(k, q)
	if len(d.Steps) != 3 || a.Why != "" {
		t.Fatalf("the yes: %+v %+v", d, a)
	}
	level, lok := d.Steps[0].(safety.Level)
	_, eok := d.Steps[1].(safety.EndSubscription)
	w, wok := d.Steps[2].(safety.Write)
	if !lok || len(level.Carried.Sequences) != 1 || !eok || !wok || w.Record != (cluster.Serving{Number: 3}) {
		t.Errorf("then Level and EndSubscription, then Serving: %+v", d.Steps)
	}

	k.Postgres.Subscription = ""
	k.Log.Serving, k.Log.ServingAt = cluster.Serving{Number: 3}, end+10
	k.Log.End = end + 10
	if d, a := safety.OpenOn(k, q); len(d.Steps) > 0 || a.Why != "" {
		t.Errorf("Serving unconfirmed: waits %+v %+v", d, a)
	}
	k.Postgres.Replicas = flushed(end+10, "b", "c")
	d, a = safety.OpenOn(k, q)
	if len(d.Steps) > 0 || a.Why != "" {
		t.Errorf("Serving confirmed: writing nothing %+v %+v", d, a)
	}
}

// TestTheClusterIsOpenOnlyWhereItServes guards that the application is let in on one cluster at most: never while it follows, is closed, or has handed over, and not before its own Serving is confirmed.
func TestTheClusterIsOpenOnlyWhereItServes(t *testing.T) {
	end := cluster.Position(0x100000)
	k := leader(abc, end, flushed(end+10, "b", "c")...)
	k.Log.End = end + 10
	with := func(change func(*safety.Knowledge)) safety.Knowledge {
		c := k
		change(&c)
		return c
	}
	for name, c := range map[string]struct {
		k    safety.Knowledge
		open bool
	}{
		"serving":   {k, true},
		"a standby": {standby("b", abc, 8, end), false},
		"closed":    {with(func(k *safety.Knowledge) { k.Closed = safety.Closed{Act: "switch-green", At: end} }), false},
		"reopened":  {with(func(k *safety.Knowledge) { k.Closed = safety.Closed{Act: "switch-green", Cancelled: true} }), true},
		"switched, unconfirmed": {with(func(k *safety.Knowledge) {
			k.Log.Switched, k.Log.SwitchedAt, k.Log.End = cluster.Switched{To: cluster.Follows{Cluster: "green", Name: "green"}, Number: 1}, end+20, end+20
		}), false},
		"switched, confirmed": {with(func(k *safety.Knowledge) {
			k.Log.Switched, k.Log.SwitchedAt = cluster.Switched{To: cluster.Follows{Cluster: "green", Name: "green"}, Number: 1}, end+10
		}), false},
		"following": {with(func(k *safety.Knowledge) {
			k.Log.Term.Follows = cluster.Follows{Cluster: "blue", Name: "blue", Term: 5}
		}), false},
		"serving, unconfirmed": {with(func(k *safety.Knowledge) {
			k.Log.Serving, k.Log.ServingAt, k.Log.End = cluster.Serving{Number: 1}, end+20, end+20
		}), false},
		"serving, confirmed": {with(func(k *safety.Knowledge) { k.Log.Serving, k.Log.ServingAt = cluster.Serving{Number: 1}, end+10 }), true},
	} {
		if got := safety.Open(c.k); got != c.open {
			t.Errorf("%s: open %v, want %v", name, got, c.open)
		}
	}
}
