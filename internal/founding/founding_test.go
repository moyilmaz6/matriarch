package founding_test

import (
	"errors"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/founding"
)

func members(ids ...cluster.MemberID) cluster.Membership {
	m, err := cluster.NewMembership(ids...)
	if err != nil {
		panic(err)
	}
	return m
}

func empty(id cluster.MemberID) cluster.Status {
	return cluster.Status{Member: id, Role: cluster.Standby}
}

func of(c cluster.ClusterID, id cluster.MemberID) cluster.Status {
	return cluster.Status{Member: id, Cluster: c, Role: cluster.Standby}
}

func reachable() cluster.PlaceState { return cluster.PlaceState{Reachable: true} }

func knowledge(self cluster.MemberID, kind founding.Kind, peers ...cluster.Status) founding.Knowledge {
	intent := founding.Intent{Kind: kind}
	if kind == founding.Recovering {
		intent.Store, intent.RestoreFrom = "s3://store", []string{cluster.Folder("s3://store", "old")}
	}
	return founding.Knowledge{Self: self, Members: 3, Intent: intent, Place: reachable(), Peers: peers}
}

func place(s string, term cluster.Term, end cluster.Position) cluster.Source {
	return cluster.Source{Place: s, Cluster: "old", History: cluster.History{Term: term, End: end},
		Copy: cluster.Copy{Name: "copy", Term: term}}
}

func disk(id cluster.MemberID, term cluster.Term, end cluster.Position) cluster.Source {
	return cluster.Source{Member: id, Cluster: "old", History: cluster.History{Term: term, End: end}}
}

func oldLog(term cluster.Term, end cluster.Position) cluster.Log {
	return cluster.Log{
		Cluster: "old", End: end,
		Term:   cluster.TermStart{Cluster: "old", Term: term, Primary: "a", Membership: members("a", "b", "c")},
		TermAt: 10, Lineage: cluster.Lineage{{Number: term}},
	}
}

func steps(t *testing.T, k founding.Knowledge) []founding.Step {
	t.Helper()
	d, ok := founding.Decide(k)
	if !ok {
		t.Fatalf("not the founding's matter: %+v", k)
	}
	return d.Steps
}

func only[S founding.Step](t *testing.T, got []founding.Step) S {
	t.Helper()
	if len(got) != 1 {
		t.Fatalf("steps %#v, want one %T", got, *new(S))
	}
	s, ok := got[0].(S)
	if !ok {
		t.Fatalf("step %#v, want %T", got[0], *new(S))
	}
	return s
}

func claimed(founder cluster.MemberID, from string) cluster.PlaceState {
	p := reachable()
	p.Identity = cluster.Identity{Cluster: "new", Founder: founder, Membership: members("a", "b", "c"), From: from}
	return p
}

// TestFounderChoice guards that exactly one member founds, and only from the disks the design allows.
func TestFounderChoice(t *testing.T) {
	recovering := func(self cluster.MemberID, log cluster.Log, sources []cluster.Source, peers ...cluster.Status) founding.Knowledge {
		k := knowledge(self, founding.Recovering, peers...)
		k.Log, k.Sources = log, sources
		k.Intent.Declared = []founding.Declaration{{Member: "a", By: "ops"}, {Member: "c", By: "ops"}}
		return k
	}
	restoring := knowledge("a", founding.Restoring, empty("b"), empty("c"))
	restoring.Sources = []cluster.Source{place("s3://old", 7, 100)}
	for _, c := range []struct {
		name    string
		k       founding.Knowledge
		founder cluster.MemberID
		from    string
		claim   bool
		refuse  bool
	}{
		{name: "day one, lowest claims", k: knowledge("a", founding.DayOne, empty("c"), empty("b")), founder: "a", claim: true},
		{name: "day one, not lowest", k: knowledge("b", founding.DayOne, empty("a"), empty("c"))},
		{name: "fewer", k: knowledge("a", founding.DayOne, empty("b"))},
		{name: "more, lowest claims", k: knowledge("a", founding.DayOne, empty("b"), empty("c"), empty("d")), founder: "a", claim: true},
		{name: "foreign disk", k: knowledge("a", founding.DayOne, empty("b"), of("x", "c")), refuse: true},
		{name: "restore", k: restoring, founder: "a", from: "s3://old", claim: true},
		{name: "bad day, best disk founds", k: recovering("b", oldLog(7, 100), []cluster.Source{disk("b", 7, 100), place("s3://old", 6, 900)}, empty("d"), empty("e")),
			founder: "b", from: "b", claim: true},
		{name: "bad day, empty disk waits for the best disk", k: recovering("d", cluster.Log{}, []cluster.Source{disk("b", 7, 100)}, of("old", "b"), empty("e"))},
		{name: "bad day, archive best, lowest empty founds", k: recovering("d", cluster.Log{}, []cluster.Source{disk("b", 6, 100), place("s3://old", 7, 50)}, of("old", "b"), empty("e"), empty("f")),
			founder: "d", from: "s3://old", claim: true},
	} {
		got := steps(t, c.k)
		switch {
		case c.claim:
			id := only[founding.Claim](t, got).Identity
			if id.Founder != c.founder || id.From != c.from || id.Cluster != "" || id.Membership.Size() != 3 || !id.Membership.Contains(c.founder) {
				t.Errorf("%s: claim %+v", c.name, id)
			}
		case c.refuse:
			only[founding.Refuse](t, got)
		default:
			only[founding.Wait](t, got)
		}
	}
}

// TestClaimGrants guards that hearsay only starts a founding and the marker on the place decides who acts.
func TestClaimGrants(t *testing.T) {
	other := knowledge("a", founding.DayOne, empty("b"), empty("c"))
	other.Place = claimed("b", "")
	only[founding.Wait](t, steps(t, other))

	foreign := knowledge("a", founding.Restoring, empty("b"), empty("c"))
	foreign.Sources = []cluster.Source{place("s3://old", 7, 100)}
	foreign.Place = claimed("a", "")
	only[founding.Refuse](t, steps(t, foreign))

	later := knowledge("a", founding.DayOne, empty("b"), empty("c"))
	later.Place = claimed("a", "")
	later.Place.Identity.Until = 42
	only[founding.Refuse](t, steps(t, later))

	own := knowledge("a", founding.DayOne, empty("b"), empty("c"))
	own.Place = claimed("a", "")
	if got := steps(t, own); !reflect.DeepEqual(got, []founding.Step{founding.Create{}}) {
		t.Errorf("own marker: %#v", got)
	}
}

var copy1 = cluster.Copy{Name: "base", Term: 1, Start: 0x1000, End: 0x2000}

func created() cluster.Log {
	return cluster.Log{End: 0x2100, Lineage: cluster.Lineage{{Number: 1}}}
}

func written() cluster.Log {
	return cluster.Log{
		Cluster: "new", End: 0x2200, Lineage: cluster.Lineage{{Number: 1}},
		Term: cluster.TermStart{Cluster: "new", Term: 1, Primary: "a", Membership: members("a", "b", "c")}, TermAt: 0x2180,
	}
}

func founder(log cluster.Log, running bool, copy cluster.Copy) founding.Knowledge {
	k := knowledge("a", founding.DayOne)
	k.Place = claimed("a", "")
	k.Place.Holds.Pending = copy
	k.Log, k.Postgres = log, cluster.PostgresState{Running: running}
	return k
}

// TestResume guards that a founding interrupted at any point resumes without founding twice or publishing a broken seed.
func TestResume(t *testing.T) {
	if got := steps(t, founder(created(), true, cluster.Copy{})); !reflect.DeepEqual(got, []founding.Step{founding.Discard{}, founding.Create{}}) {
		t.Errorf("nothing shipped: %#v", got)
	}
	if got := steps(t, founder(created(), false, copy1)); len(got) != 3 || got[0] != (founding.StartPrivately{}) || got[1] != (founding.Access{}) {
		t.Errorf("copy shipped, stopped before the write: %#v", got)
	} else if _, ok := got[2].(founding.Write); !ok {
		t.Errorf("copy shipped, stopped before the write: %#v", got)
	}
	if got := steps(t, founder(written(), false, copy1)); len(got) != 2 || got[0] != (founding.StartPrivately{}) {
		t.Errorf("written, stopped before publishing: %#v", got)
	} else if _, ok := got[1].(founding.Wait); !ok {
		t.Errorf("written, stopped before publishing: %#v", got)
	}
	shipped := founder(written(), false, cluster.Copy{})
	shipped.Place.Holds.Newest, shipped.Place.Holds.Shipped = copy1, cluster.History{Term: 1, End: 0x2180}
	only[founding.Publish](t, steps(t, shipped))
	only[founding.Refuse](t, steps(t, founder(cluster.Log{}, false, copy1)))
}

func writeOf(t *testing.T, got []founding.Step) cluster.TermStart {
	t.Helper()
	if len(got) != 2 || got[0] != (founding.Access{}) {
		t.Fatalf("steps %#v, want Access then Write", got)
	}
	w, ok := got[1].(founding.Write)
	if !ok {
		t.Fatalf("steps %#v, want Access then Write", got)
	}
	return w.Record
}

// TestAccessBeforeTermStart guards that day one, a restore, a recovery and a resumed founding all make access right before the term start is written.
func TestAccessBeforeTermStart(t *testing.T) {
	restoring := founder(created(), true, copy1)
	restoring.Intent.Kind = founding.Restoring
	restoring.Place.Identity.From = "s3://old"
	restoring.Sources = []cluster.Source{place("s3://old", 7, 100)}
	recovering := founder(created(), true, copy1)
	recovering.Intent = founding.Intent{Kind: founding.Recovering, Declared: []founding.Declaration{{Member: "x", By: "operator"}}}
	recovering.Place.Identity.From = "a"
	for name, k := range map[string]founding.Knowledge{
		"day one":  founder(created(), true, copy1),
		"restore":  restoring,
		"recovery": recovering,
		"resume":   founder(created(), false, copy1),
	} {
		access, write := -1, -1
		for i, s := range steps(t, k) {
			switch s.(type) {
			case founding.Access:
				access = i
			case founding.Write:
				write = i
			}
		}
		if access < 0 || write < 0 || access > write {
			t.Errorf("%s: Access at %d, Write at %d", name, access, write)
		}
	}
}

// TestFounderOrder guards the order that makes the seed fillable: the first copy in the place before the term start, published last, the term equal to the history number.
func TestFounderOrder(t *testing.T) {
	if got := steps(t, founder(cluster.Log{}, false, cluster.Copy{})); !reflect.DeepEqual(got, []founding.Step{founding.Create{}}) {
		t.Fatalf("first round: %#v", got)
	}
	made := founder(created(), true, cluster.Copy{})
	made.Made = true
	if d, _ := founding.Decide(made); len(d.Steps) != 1 || !reflect.DeepEqual(d.Confirmed, cluster.Confirmed{Cluster: "new", History: cluster.History{Term: 1, End: math.MaxUint64}, Lineage: created().Lineage}) {
		t.Fatalf("created, waiting for the first copy: %+v", d)
	} else if _, ok := d.Steps[0].(founding.Wait); !ok {
		t.Fatalf("created, waiting for the first copy: %+v", d)
	}
	w := writeOf(t, steps(t, founder(created(), true, copy1)))
	want := cluster.TermStart{Cluster: "new", Term: 1, Primary: "a", Membership: members("a", "b", "c")}
	if w.Cluster != want.Cluster || w.Term != want.Term || w.Primary != want.Primary || !w.Membership.Equal(want.Membership) {
		t.Fatalf("write %+v", w)
	}
	only[founding.Wait](t, steps(t, founder(written(), true, copy1)))
	shipped := founder(written(), true, cluster.Copy{})
	shipped.Place.Holds.Newest, shipped.Place.Holds.Shipped = copy1, cluster.History{Term: 1, End: 0x2180}
	p := only[founding.Publish](t, steps(t, shipped))
	if p.Founded != (cluster.Founded{Cluster: "new", Term: 1, At: 0x2180, Copy: "base"}) {
		t.Fatalf("publish %+v", p)
	}

	restored := founder(cluster.Log{Cluster: "old", End: 0x9000, Lineage: cluster.Lineage{{Number: 7}, {Number: 8, At: 0x8000}},
		Term: cluster.TermStart{Cluster: "old", Term: 7, Primary: "x", Membership: members("x", "y", "z")}}, true, cluster.Copy{Name: "base", Term: 8, Start: 0x8800, End: 0x8900})
	restored.Intent.Kind = founding.Restoring
	restored.Place.Identity.From = "s3://old"
	restored.Sources = []cluster.Source{place("s3://old", 7, 0x8000)}
	if w := writeOf(t, steps(t, restored)); w.Term != 8 || !w.Membership.Equal(restored.Place.Identity.Membership) {
		t.Fatalf("restored write %+v", w)
	}
}

// TestDone guards that a place is founded for good once its own founded marker is written, whatever the store holds later.
func TestDone(t *testing.T) {
	founded := claimed("a", "")
	founded.Founded = cluster.Founded{Cluster: "new", Term: 1, At: 0x2180, Copy: "base"}
	if !founding.Done(founded) {
		t.Fatal("a place with its own founded marker and no copy that counts is not done")
	}
	noMarker, foreign := founded, founded
	noMarker.Founded = cluster.Founded{}
	foreign.Founded.Cluster = "old"
	for name, p := range map[string]cluster.PlaceState{"no founded marker": noMarker, "another cluster's founded marker": foreign} {
		if founding.Done(p) {
			t.Errorf("%s: done", name)
		}
	}
}

// TestEmptyDiskRebuilds guards that an empty disk rebuilds from the founding only while no primary is heard.
func TestEmptyDiskRebuilds(t *testing.T) {
	k := knowledge("b", founding.DayOne)
	k.Place = claimed("a", "")
	only[founding.Wait](t, steps(t, k))
	k.Place.Founded = cluster.Founded{Cluster: "new", Term: 1, At: 0x2180, Copy: "base"}
	k.Place.Holds.Newest = cluster.Copy{Name: "base", Term: 1}
	k.Place.Holds.Shipped = cluster.History{Term: 1, End: 0x3000}
	only[founding.Rebuild](t, steps(t, k))
	k.Peers = []cluster.Status{{Member: "a", Cluster: "new", Role: cluster.Primary}}
	if _, ok := founding.Decide(k); ok {
		t.Fatal("decided for an empty disk while a primary is heard")
	}
}

// TestChoose guards that a founding starts from the highest term, and going back in time never reads a later copy.
func TestChoose(t *testing.T) {
	far, newer := place("s3://far", 7, 900), place("s3://newer", 8, 10)
	if got, _ := founding.Choose([]cluster.Source{far, newer}, 0); got.Place != "s3://newer" {
		t.Errorf("term did not beat position: %s", got.Place)
	}
	far.Copy.Taken, newer.Copy.Taken = 100, 200
	if got, ok := founding.Choose([]cluster.Source{far, newer, disk("b", 9, 1)}, 150); !ok || got.Place != "s3://far" {
		t.Errorf("until: %+v", got)
	}
}

// TestRecover guards that recovery after a bad day never proceeds without the human's one fact.
func TestRecover(t *testing.T) {
	b := founding.BadDay{
		Membership: members("a", "b", "c"),
		Serving:    []cluster.MemberID{"a"},
		Sources:    []cluster.Source{disk("a", 7, 100), place("s3://old", 7, 50)},
	}
	if o := founding.Recover(b); o.Verdict != founding.Ask || o.Question.Source.Member != "a" {
		t.Fatalf("ask: %+v", o)
	}
	b.Declared = []founding.Declaration{{Member: "a", By: "ops"}, {Member: "c", By: "ops"}}
	if o := founding.Recover(b); o.Verdict != founding.Refused {
		t.Fatalf("a declared member answers: %+v", o)
	}
	b.Declared = []founding.Declaration{{Member: "b", By: "ops"}, {Member: "c", By: "ops"}}
	if o := founding.Recover(b); o.Verdict != founding.Proceed || o.Source.Member != "a" {
		t.Fatalf("proceed: %+v", o)
	}
}

// TestRecoverAsksWhileAMissingMemberIsUndeclared guards that a recovery never drops a disk nobody declared: a silent member may hold writes the source lacks.
func TestRecoverAsksWhileAMissingMemberIsUndeclared(t *testing.T) {
	b := founding.BadDay{
		Membership: members("a", "b", "c", "d", "e"),
		Serving:    []cluster.MemberID{"d"},
		Sources:    []cluster.Source{disk("d", 7, 100)},
		Declared:   []founding.Declaration{{Member: "a", By: "ops"}, {Member: "b", By: "ops"}, {Member: "c", By: "ops"}},
	}
	if o := founding.Recover(b); o.Verdict != founding.Ask {
		t.Fatalf("e neither serves nor is declared: %+v", o)
	}
	b.Declared = append(b.Declared, founding.Declaration{Member: "e", By: "ops"})
	if o := founding.Recover(b); o.Verdict != founding.Proceed || o.Source.Member != "d" {
		t.Fatalf("every missing member declared: %+v", o)
	}
}

// TestShortRestoreWaitsForANewerCopy guards that a restore short of the source's end is not downloaded and restored again every round, and is tried again on a newer full copy.
func TestShortRestoreWaitsForANewerCopy(t *testing.T) {
	k := founder(cluster.Log{End: 0x9000, Lineage: cluster.Lineage{{Number: 7}, {Number: 8, At: 0x7000}}}, false, cluster.Copy{})
	k.Intent.Kind = founding.Restoring
	k.Place.Identity.From = "s3://old"
	k.Sources = []cluster.Source{place("s3://old", 7, 0x8000)}
	k.Short = "copy"
	only[founding.Refuse](t, steps(t, k))

	k.Sources[0].Copy.Name = "newer"
	if got := steps(t, k); !reflect.DeepEqual(got, []founding.Step{founding.Discard{}, founding.Fill{Source: k.Sources[0]}}) {
		t.Errorf("newer copy: %#v", got)
	}
}

// TestFounderTakesTheLowestEmptyDisks guards that more empty disks than needed never stall a founding, and a disk that cannot be read is never taken for an empty one.
func TestFounderTakesTheLowestEmptyDisks(t *testing.T) {
	claimOf := func(k founding.Knowledge) cluster.Identity {
		t.Helper()
		return only[founding.Claim](t, steps(t, k)).Identity
	}
	if id := claimOf(knowledge("a", founding.DayOne, empty("e"), empty("c"), empty("b"), empty("d"))); !id.Membership.Equal(members("a", "b", "c")) {
		t.Errorf("day one with five empty disks: %+v", id)
	}
	only[founding.Wait](t, steps(t, knowledge("c", founding.DayOne, empty("a"), empty("b"), empty("d"))))
	unreadable := empty("b")
	unreadable.Unreadable = true
	if id := claimOf(knowledge("a", founding.DayOne, unreadable, empty("c"), empty("d"))); !id.Membership.Equal(members("a", "c", "d")) {
		t.Errorf("an unreadable disk taken for an empty one: %+v", id)
	}
	only[founding.Wait](t, steps(t, knowledge("a", founding.DayOne, unreadable, empty("c"))))

	k := knowledge("b", founding.Recovering, empty("f"), empty("d"), empty("e"))
	k.Log, k.Sources = oldLog(7, 100), []cluster.Source{disk("b", 7, 100)}
	k.Intent.Declared = []founding.Declaration{{Member: "a", By: "ops"}, {Member: "c", By: "ops"}}
	if id := claimOf(k); id.Founder != "b" || !id.Membership.Equal(members("b", "d", "e")) || id.FromCluster != "old" || id.FromTerm != 7 {
		t.Errorf("a surviving disk with three empty disks: %+v", id)
	}
}

// TestQuestionSaysGoneSilentAndUnreadable guards that the one question tells the human which missing member is which.
func TestQuestionSaysGoneSilentAndUnreadable(t *testing.T) {
	q := founding.Question{
		Gone: []cluster.MemberID{"a"}, Silent: []cluster.MemberID{"b", "d"}, Unreadable: []cluster.MemberID{"c"},
		Unconfirmed: []cluster.MemberID{"b"}, Source: disk("e", 7, 100),
	}.String()
	for _, want := range []string{"confirmed gone: a", "silent: b and d", "cannot be read: c", "b is stopped", "term 7"} {
		if !strings.Contains(q, want) {
			t.Errorf("question %q does not say %q", q, want)
		}
	}
}

// TestRecoverCountsServing guards that a disk that answers but cannot be read neither holds back the question nor refuses the declaration.
func TestRecoverCountsServing(t *testing.T) {
	b := founding.BadDay{Membership: members("a", "b", "c"), Sources: []cluster.Source{place("s3://old", 7, 50)}}
	if o := founding.Recover(b); o.Verdict != founding.Ask {
		t.Fatalf("a and b answer with disks that cannot be read: %+v", o)
	}
	b.Declared = []founding.Declaration{{Member: "a", By: "ops"}, {Member: "b", By: "ops"}, {Member: "c", By: "ops"}}
	if o := founding.Recover(b); o.Verdict != founding.Proceed {
		t.Fatalf("declared members that cannot be read: %+v", o)
	}
	b.Serving = []cluster.MemberID{"a"}
	if o := founding.Recover(b); o.Verdict != founding.Refused {
		t.Fatalf("a declared member serves: %+v", o)
	}
	b.Declared, b.Serving = nil, []cluster.MemberID{"a", "c"}
	if o := founding.Recover(b); o.Verdict != founding.Refused {
		t.Fatalf("a majority serves: %+v", o)
	}
}

// TestASurvivorFoundsOnlyWithItsEmptyDisks guards that a declaration never takes a serving primary out of its work before the platform has added the empty disks.
func TestASurvivorFoundsOnlyWithItsEmptyDisks(t *testing.T) {
	k := knowledge("b", founding.Recovering, empty("d"))
	k.Log, k.Sources = oldLog(7, 100), []cluster.Source{disk("b", 7, 100)}
	k.Postgres = cluster.PostgresState{Running: true, Primary: true}
	k.Intent.Declared = []founding.Declaration{{Member: "a", By: "ops"}, {Member: "c", By: "ops"}}
	if d, ok := founding.Decide(k); ok {
		t.Fatalf("a surviving disk with one empty disk of two founds: %+v", d)
	}
	k.Peers = append(k.Peers, empty("e"))
	only[founding.Claim](t, steps(t, k))
}

// TestAFollowerIsFoundedFromTheSlotOfTheClusterThatServes guards the seam: the founder's disk ends exactly at the slot it was given, in the term it was given, and nothing is filled or subscribed on any other answer.
func TestAFollowerIsFoundedFromTheSlotOfTheClusterThatServes(t *testing.T) {
	const old cluster.ClusterID = "0123456789abcdef0123456789abcdef"
	slot := cluster.FollowAnswer{From: "x", Cluster: old, Term: 7, Address: "10.0.0.9", Slot: "mtr_green_a", At: 0x5000}
	source := place("s3://old", 7, 0x9000)
	source.Cluster, source.Copy.End = old, 0x4000
	ahead := func(id cluster.MemberID) cluster.Status {
		s := of(old, id)
		s.Ahead = true
		return s
	}
	following := func(self cluster.MemberID, log cluster.Log, built bool, peers ...cluster.Status) founding.Knowledge {
		k := knowledge(self, founding.Following, peers...)
		k.Intent.RestoreFrom = []string{cluster.Folder("s3://store", old)}
		k.Sources, k.Log, k.Ahead = []cluster.Source{source}, log, built
		return k
	}
	asks := func(got []founding.Step) bool {
		return slices.ContainsFunc(got, func(s founding.Step) bool { _, ok := s.(founding.AskToFollow); return ok })
	}
	claims := func(got []founding.Step) bool {
		return slices.ContainsFunc(got, func(s founding.Step) bool { _, ok := s.(founding.Claim); return ok })
	}

	if got := steps(t, following("b", cluster.Log{}, false, empty("a"), empty("c"))); asks(got) || claims(got) {
		t.Errorf("not built ahead: %#v", got)
	}
	held := cluster.Log{Cluster: old, End: 0x4800, Lineage: cluster.Lineage{{Number: 7}}}
	if got := steps(t, following("a", held, true, ahead("b"), empty("c"))); asks(got) || claims(got) {
		t.Errorf("one member not built ahead: %#v", got)
	}
	id := only[founding.Claim](t, steps(t, following("a", held, true, ahead("b"), ahead("c")))).Identity
	if id.Founder != "a" || id.From != "s3://old" || id.FromCluster != old || id.FromTerm != 7 || id.TakesOver != "" {
		t.Errorf("claim %+v", id)
	}

	claimedAt := func(shipped cluster.Position, serving cluster.FollowAnswer, log cluster.Log, copy cluster.Copy) founding.Knowledge {
		k := founder(log, log.End != 0, copy)
		k.Intent.Kind, k.Intent.RestoreFrom, k.Made = founding.Following, []string{cluster.Folder("s3://store", old)}, log.End != 0
		k.Place.Identity.From, k.Place.Identity.FromCluster, k.Place.Identity.FromTerm = "s3://old", old, 7
		from := source
		from.History.End = shipped
		k.Sources, k.Followed = []cluster.Source{from}, serving
		return k
	}
	fills := func(got []founding.Step) bool {
		return slices.ContainsFunc(got, func(s founding.Step) bool { _, ok := s.(founding.Fill); return ok })
	}
	if got := steps(t, claimedAt(0x5000, slot, cluster.Log{}, cluster.Copy{})); !asks(got) || fills(got) {
		t.Errorf("not shipped past the slot: %#v", got)
	}
	refused := slot
	refused.At, refused.Why = 0, "cannot be carried row by row: large objects: 1"
	if got := steps(t, claimedAt(0x6000, refused, cluster.Log{}, cluster.Copy{})); !asks(got) || fills(got) || refusal(got) != refused.Why {
		t.Errorf("refused: %#v", got)
	}
	making := slot
	making.At = 0
	if got := steps(t, claimedAt(0x6000, making, cluster.Log{}, cluster.Copy{})); !asks(got) || fills(got) {
		t.Errorf("the slot is being made: %#v", got)
	}
	other := slot
	other.Cluster = "another"
	if got := steps(t, claimedAt(0x6000, other, cluster.Log{}, cluster.Copy{})); fills(got) || refusal(got) != "archive.restoreFrom is not the archive of the cluster it follows" {
		t.Errorf("another cluster's slot: %#v", got)
	}
	got := steps(t, claimedAt(0x6000, slot, cluster.Log{}, cluster.Copy{}))
	if i := slices.IndexFunc(got, func(s founding.Step) bool { _, ok := s.(founding.Fill); return ok }); i < 0 {
		t.Errorf("no fill: %#v", got)
	} else if r := got[i].(founding.Fill); r.Point != (cluster.Point{At: 0x5000}) || r.Source.History != (cluster.History{Term: 7, End: 0x5000}) || r.Source.Place != "s3://old" {
		t.Errorf("fill %+v", r)
	}
	newer := slot
	newer.Term = 8
	restored := cluster.Log{Cluster: old, End: 0x7000, Lineage: cluster.Lineage{{Number: 7}, {Number: 8, At: 0x5000}}}
	copied := cluster.Copy{Name: "base", Term: 8, Start: 0x6000, End: 0x6100}
	for name, k := range map[string]founding.Knowledge{
		"before the restore":   claimedAt(0x6000, newer, cluster.Log{}, cluster.Copy{}),
		"before the subscribe": claimedAt(0x6000, newer, restored, copied),
	} {
		if got := steps(t, k); refusal(got) != "the cluster it follows changed its primary; delete this cluster and found it again" {
			t.Errorf("a newer term heard %s: %#v", name, got)
		}
	}
	moved := slot
	moved.At, moved.Why = 0, "the slot has moved from 0/00005000 to 0/00005800"
	if got := steps(t, claimedAt(0x6000, moved, restored, copied)); refusal(got) != moved.Why {
		t.Errorf("the slot has moved: %#v", got)
	}

	got = steps(t, claimedAt(0x6000, slot, restored, copied))
	want := founding.Subscribe{From: cluster.Upstream{Member: "x", Term: 7, Address: "10.0.0.9"}, Slot: "mtr_green_a", At: 0x5000}
	if len(got) != 4 || got[0] != (founding.StartForMembers{}) || got[1] != want {
		t.Fatalf("after the catch-up: %#v", got)
	}
	if w := writeOf(t, got[2:]); w.Follows != (cluster.Follows{Cluster: old, Term: 7}) || w.Term != 8 {
		t.Errorf("term start %+v", w)
	}
	subscribed := claimedAt(0x6000, cluster.FollowAnswer{}, restored, copied)
	subscribed.Postgres.Subscription = "mtr_green_a"
	if got := steps(t, subscribed); len(got) != 3 || got[0] != (founding.StartForMembers{}) {
		t.Errorf("subscribed before: %#v", got)
	} else if w := writeOf(t, got[1:]); w.Follows != (cluster.Follows{Cluster: old, Term: 7}) {
		t.Errorf("subscribed before, term start %+v", w)
	}
}

func refusal(got []founding.Step) string {
	for _, s := range got {
		if r, ok := s.(founding.Refuse); ok {
			return r.Why
		}
	}
	return ""
}

// TestReaches exists because Postgres promotes silently when a piece is missing, so a disk filled short of its source must never found a cluster.
func TestReaches(t *testing.T) {
	s := cluster.Source{Place: "s3://old", Cluster: "old", History: cluster.History{Term: 7, End: 0x9000}, Last: 0x8000}
	for name, c := range map[string]struct {
		lineage cluster.Lineage
		point   cluster.Point
		refused bool
		short   bool
	}{
		"to the end, begun past the last piece":   {lineage: cluster.Lineage{{Number: 7}, {Number: 8, At: 0x8800}}},
		"to the slot, begun at its position":      {lineage: cluster.Lineage{{Number: 7}, {Number: 8, At: 0x5000}}, point: cluster.Point{At: 0x5000}},
		"no history above the source's":           {lineage: cluster.Lineage{{Number: 7}}, refused: true},
		"to the slot, begun elsewhere":            {lineage: cluster.Lineage{{Number: 7}, {Number: 8, At: 0x5800}}, point: cluster.Point{At: 0x5000}, refused: true},
		"to the end, begun at the last piece":     {lineage: cluster.Lineage{{Number: 7}, {Number: 8, At: 0x8000}}, refused: true, short: true},
		"to the end, begun before the last piece": {lineage: cluster.Lineage{{Number: 7}, {Number: 8, At: 0x6000}}, refused: true, short: true},
	} {
		err := founding.Reaches(cluster.Log{Lineage: c.lineage}, s, c.point, 0)
		if (err != nil) != c.refused || errors.Is(err, cluster.ErrShort) != c.short {
			t.Errorf("%s: %v, want refused %v, short %v", name, err, c.refused, c.short)
		}
	}
}

// TestPublishNeedsAWholeSeed exists because a founding published over a gap after its copy's start leaves a place no member can fill from.
func TestPublishNeedsAWholeSeed(t *testing.T) {
	holed := func(log cluster.Log, gap cluster.Gap) founding.Knowledge {
		k := founder(log, true, cluster.Copy{})
		k.Place.Holds.Newest, k.Place.Holds.Shipped, k.Place.Holds.Gap = copy1, cluster.History{Term: 1, End: 0x2180}, gap
		return k
	}
	after, before := cluster.Gap{Term: 1, From: 0x1800, To: 0x1900}, cluster.Gap{Term: 1, From: 0x800, To: 0x900}

	if got := steps(t, holed(written(), after)); refusal(got) == "" {
		t.Errorf("written, a gap after the copy's start: %#v", got)
	}
	d, _ := founding.Decide(holed(created(), after))
	if slices.ContainsFunc(d.Steps, func(s founding.Step) bool { _, ok := s.(founding.Write); return ok }) || refusal(d.Steps) != "" || d.Confirmed.Empty() {
		t.Errorf("not written, a gap after the copy's start: %+v", d)
	}
	only[founding.Publish](t, steps(t, holed(written(), before)))
}
