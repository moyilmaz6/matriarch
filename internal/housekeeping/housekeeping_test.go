package housekeeping_test

import (
	"slices"
	"strconv"
	"testing"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/housekeeping"
)

func members(ids ...cluster.MemberID) cluster.Membership {
	m, err := cluster.NewMembership(ids...)
	if err != nil {
		panic(err)
	}
	return m
}

func answer(id cluster.MemberID, m cluster.Membership, role cluster.Role) *cluster.StatusAnswer {
	return &cluster.StatusAnswer{
		Status:     cluster.Status{Member: id, Cluster: "c1", Role: role, History: cluster.History{Term: 1, End: 100}, Lineage: cluster.Lineage{{Number: 1}}},
		Membership: m,
	}
}

// without is the membership after id's removal, which lists it as removed.
func without(m cluster.Membership, id cluster.MemberID) cluster.Membership {
	r, err := cluster.Remove(m, id)
	if err != nil {
		panic(err)
	}
	return r.Change.To
}

// empty is the answer of a disk that holds no cluster yet.
func empty(id cluster.MemberID) *cluster.StatusAnswer {
	return &cluster.StatusAnswer{Status: cluster.Status{Member: id, Role: cluster.Standby}}
}

// silent leaves the slot's disk and its note, with no answer.
func silent(k *housekeeping.Knowledge, slot int, note cluster.MemberID) {
	seat(k, slot, nil)
	k.Slots[slot].Member = note
}

// primary is a's answer as primary, reporting the given members as streaming.
func primary(m cluster.Membership, streaming ...cluster.MemberID) *cluster.StatusAnswer {
	a := answer("a", m, cluster.Primary)
	a.Streaming = streaming
	return a
}

// seat puts a running pod on a disk in the slot, placed in a domain of its own, with what its agent said, noted on its claim.
func seat(k *housekeeping.Knowledge, slot int, standing *cluster.StatusAnswer) {
	k.Slots[slot] = housekeeping.Slot{
		Disk: disk(slot), Standing: standing,
		Pod: housekeeping.Pod{Exists: true, Domain: "zone-" + strconv.Itoa(slot)},
	}
	if standing != nil {
		k.Slots[slot].Member = standing.Status.Member
	}
}

// leave puts the slots' claims and pods among those that leave.
func leave(k *housekeeping.Knowledge, slots ...int) {
	for _, slot := range slots {
		k.Slots[slot].Leaving, k.Slots[slot].Pod.Leaving = true, true
	}
}

func disk(slot int) string { return "disk-" + string(rune('0'+slot)) }

func whole(want int) housekeeping.Knowledge {
	return housekeeping.Knowledge{Members: want, Endpoint: housekeeping.EndpointHere, Shared: housekeeping.Shared{MembersService: true, WritersService: true, ReadersService: true, Budget: true, Authority: housekeeping.Made, App: housekeeping.Made, ReplicaCertificates: true}}
}

func erase(id cluster.MemberID, slot int) housekeeping.Take {
	return housekeeping.Take{Act: cluster.Act{ID: "erase-" + string(id), Kind: cluster.EraseDisk, Member: id}, Slot: slot, Disk: disk(slot)}
}

func remove(id cluster.MemberID, slot int) housekeeping.Take {
	t := housekeeping.Take{Act: cluster.Act{ID: "remove-" + string(id), Kind: cluster.RemoveMember, Member: id}, Slot: slot}
	if slot >= 0 {
		t.Disk = disk(slot)
	}
	return t
}

// Why: removing a lost member before its replacement is admitted, or on a silent slot's word, could cost the majority.
func TestLostMemberIsRemovedOnlyAfterItsReplacementAndNeverWhileASlotIsSilent(t *testing.T) {
	abc, abcd := members("a", "b", "c"), members("a", "b", "c", "d")
	k := whole(3)
	seat(&k, 0, answer("a", abc, cluster.Primary))
	seat(&k, 1, answer("b", abc, cluster.Standby))
	seat(&k, 2, answer("d", abc, cluster.Standby))
	if got := housekeeping.Decide(k); got == remove("c", -1) {
		t.Fatal("c removed before its replacement is admitted")
	}
	seat(&k, 0, answer("a", abcd, cluster.Primary))
	seat(&k, 1, answer("b", abcd, cluster.Standby))
	seat(&k, 2, answer("d", abcd, cluster.Standby))
	if got := housekeeping.Decide(k); got != remove("c", -1) {
		t.Fatalf("admitted replacement: got %+v, want the removal of c", got)
	}
	k.Slots[1].Standing = nil
	if got := housekeeping.Decide(k); got == remove("c", -1) {
		t.Fatal("c removed while slot 1 is silent")
	}
}

// Why: a shrink removes only the leaving standbys, lowest slot first and never the primary, and erases only what is removed.
func TestShrinkingRemovesThenErasesAndNeverThePrimary(t *testing.T) {
	abcde, abc := members("a", "b", "c", "d", "e"), without(members("a", "b", "c", "d"), "d")
	k := whole(3)
	for i, id := range []cluster.MemberID{"a", "b", "c", "d"} {
		seat(&k, i, answer(id, abcde, cluster.Standby))
	}
	seat(&k, 4, answer("e", abcde, cluster.Primary))
	leave(&k, 3, 2)
	if got := housekeeping.Decide(k); got != remove("c", -1) {
		t.Fatalf("got %+v, want the removal of c, the leaving standby in the lowest slot, not the primary e", got)
	}
	k = whole(3)
	k.Whole = true
	for i, id := range []cluster.MemberID{"a", "b", "c", "d"} {
		seat(&k, i, answer(id, abc, cluster.Standby))
	}
	seat(&k, 0, answer("a", abc, cluster.Primary))
	if got := housekeeping.Decide(k); got != erase("d", 3) {
		t.Fatalf("got %+v, want the erasure of d", got)
	}
}

// Why: the disks of a cluster never exceed the desired count plus one, so a replacement in flight must not breed more.
func TestNeverMoreDisksThanOneAboveDesired(t *testing.T) {
	abc := members("a", "b", "c")
	k := whole(3)
	seat(&k, 0, answer("a", abc, cluster.Primary))
	seat(&k, 1, answer("b", abc, cluster.Standby))
	seat(&k, 2, answer("d", abc, cluster.Standby))
	seat(&k, 3, nil)
	if got, ok := housekeeping.Decide(k).(housekeeping.CreateDisk); ok {
		t.Fatalf("a disk %+v with four already", got)
	}
}

// Why: a Stale Secret may be remade only while no slot has a disk; a Missing or Behind one is always remade.
func TestStaleSecretsOnlyBeforeADisk(t *testing.T) {
	abc := members("a", "b", "c")
	build := func(disks bool, authority, app housekeeping.Secret) housekeeping.Knowledge {
		k := whole(3)
		k.Shared.Authority, k.Shared.App = authority, app
		if disks {
			seat(&k, 0, answer("a", abc, cluster.Primary))
		}
		return k
	}
	for name, tc := range map[string]struct {
		k    housekeeping.Knowledge
		want housekeeping.Change
	}{
		"stale authority, no disk":    {build(false, housekeeping.Stale, housekeeping.Made), housekeeping.MakeAuthority{}},
		"stale application, no disk":  {build(false, housekeeping.Made, housekeeping.Stale), housekeeping.MakeApp{}},
		"missing authority, a disk":   {build(true, housekeeping.Missing, housekeeping.Made), housekeeping.MakeAuthority{}},
		"missing application, a disk": {build(true, housekeeping.Made, housekeeping.Missing), housekeeping.MakeApp{}},
		"behind application, a disk":  {build(true, housekeeping.Made, housekeeping.Behind), housekeeping.MakeApp{}},
		"stale authority, a disk":     {build(true, housekeeping.Stale, housekeeping.Made), nil},
		"stale application, a disk":   {build(true, housekeeping.Made, housekeeping.Stale), nil},
	} {
		got := housekeeping.Decide(tc.k)
		if tc.want != nil && got != tc.want {
			t.Errorf("%s: got %+v, want %+v", name, got, tc.want)
		}
		switch got.(type) {
		case housekeeping.MakeAuthority, housekeeping.MakeApp:
			if tc.want == nil {
				t.Errorf("%s: got %+v, want neither Secret made again", name, got)
			}
		}
	}
}

// Why: a member is replaced on silence only with two witnesses, its slot and the primary, and a timer only the controller keeps.
func TestSilenceNeedsTwoWitnesses(t *testing.T) {
	abc := members("a", "b", "c")
	k := whole(3)
	seat(&k, 0, primary(abc, "b"))
	seat(&k, 1, answer("b", abc, cluster.Standby))
	silent(&k, 2, "c")
	if got := housekeeping.Look(k).Unheard(); len(got) != 1 || got[0] != "c" {
		t.Fatalf("unheard %v, want c", got)
	}
	if got, ok := housekeeping.Decide(k).(housekeeping.CreateDisk); ok {
		t.Fatalf("a replacement %+v before the timer", got)
	}
	k.Silent = []cluster.MemberID{"c"}
	if got, want := housekeeping.Decide(k), (housekeeping.SetLeaving{Slot: 2, Leaving: true}); got != want {
		t.Fatalf("past the timer: got %+v, want %+v", got, want)
	}
	k.Slots[0].Standing.Streaming = append(k.Slots[0].Standing.Streaming, "c")
	if got := housekeeping.Look(k).Unheard(); len(got) != 0 {
		t.Fatalf("unheard %v while the primary reports c", got)
	}
	k.Slots[0].Standing = answer("a", abc, cluster.Standby)
	if got := housekeeping.Look(k).Unheard(); len(got) != 0 {
		t.Fatalf("unheard %v with no primary known", got)
	}
	if got, ok := housekeeping.Decide(k).(housekeeping.SetLeaving); ok {
		t.Fatalf("a mark %+v with no primary known", got)
	}
	k.Slots[0].Standing = primary(abc, "b")
	leave(&k, 2)
	if got, want := housekeeping.Decide(k), (housekeeping.CreateDisk{Slot: 3}); got != want {
		t.Fatalf("marked: got %+v, want %+v", got, want)
	}
}

// Why: a removed member's disk that keeps its slot must not count as one of the cluster's disks, or it would block a replacement.
func TestSeatedLeftoverIsNoDisk(t *testing.T) {
	abc := without(members("a", "b", "c", "d"), "d")
	for name, leftover := range map[string]*cluster.StatusAnswer{"silent": nil, "answering": answer("d", abc, cluster.Standby)} {
		k := whole(3)
		seat(&k, 0, primary(abc, "b"))
		seat(&k, 1, answer("b", abc, cluster.Standby))
		silent(&k, 2, "c")
		leave(&k, 2)
		k.Silent = []cluster.MemberID{"c"}
		seat(&k, 3, leftover)
		k.Slots[3].Member = "d"
		if got, want := housekeeping.Decide(k), (housekeeping.CreateDisk{Slot: 4}); got != want {
			t.Errorf("%s leftover: got %+v, want %+v", name, got, want)
		}
	}
}

// Why: a removed member's disk is never erased on a note; when its slot is needed it is set aside on a removal's yes.
func TestNeededSlotSetsAsideALeftover(t *testing.T) {
	abc := without(without(without(members("a", "b", "c", "d", "e", "f"), "d"), "e"), "f")
	k := whole(3)
	seat(&k, 0, primary(abc, "b"))
	seat(&k, 1, answer("b", abc, cluster.Standby))
	silent(&k, 2, "c")
	leave(&k, 2)
	k.Silent = []cluster.MemberID{"c"}
	silent(&k, 3, "d")
	seat(&k, 4, answer("e", abc, cluster.Standby))
	silent(&k, 5, "f")
	if got := housekeeping.Decide(k); got != remove("d", 3) {
		t.Fatalf("got %+v, want the removal of d that sets slot 3 aside", got)
	}
}

// Why: only a disk that says itself it was let go may be erased, and only while the cluster is whole.
func TestRemovedMemberAnsweringIsErased(t *testing.T) {
	abcd := members("a", "b", "c", "d")
	abc := without(abcd, "d")
	build := func(slot3 *cluster.StatusAnswer) housekeeping.Knowledge {
		k := whole(3)
		k.Whole = true
		seat(&k, 0, primary(abc, "b", "c"))
		seat(&k, 1, answer("b", abc, cluster.Standby))
		seat(&k, 2, answer("c", abc, cluster.Standby))
		seat(&k, 3, slot3)
		k.Slots[3].Member = "d"
		return k
	}
	if got := housekeeping.Decide(build(answer("d", abc, cluster.Standby))); got != erase("d", 3) {
		t.Fatalf("an answering removed member: got %+v, want its erasure", got)
	}
	notWhole := build(answer("d", abc, cluster.Standby))
	notWhole.Whole = false
	foreign := answer("x", members("x", "y", "z"), cluster.Standby)
	foreign.Status.Cluster = "other"
	marked := answer("d", abc, cluster.Standby)
	marked.Status.Marked = true
	joining := answer("d", abc, cluster.Standby)
	joining.Status.History = cluster.History{}
	for name, k := range map[string]housekeeping.Knowledge{
		"silent":      build(nil),
		"joining":     build(joining),
		"foreign":     build(foreign),
		"marked":      build(marked),
		"not whole":   notWhole,
		"no identity": build(empty("e")),
	} {
		if got, ok := housekeeping.Decide(k).(housekeeping.Take); ok && got.Act.Kind == cluster.EraseDisk {
			t.Errorf("%s: erased %+v", name, got)
		}
	}
}

// Why: a removed member's disk is erased only when the primary's log holds all of the disk's log; a diverged or silent disk is kept for a human.
func TestARemovedDiskIsErasedOnlyWhenThePrimarysLogHoldsIt(t *testing.T) {
	abc := without(members("a", "b", "c", "d"), "d")
	build := func(slot3 *cluster.StatusAnswer) housekeeping.Knowledge {
		k := whole(3)
		k.Whole = true
		p := primary(abc, "b", "c")
		p.Status.History, p.Status.Lineage = cluster.History{Term: 3, End: 120}, cluster.Lineage{{Number: 1}, {Number: 3, At: 80}}
		seat(&k, 0, p)
		seat(&k, 1, answer("b", abc, cluster.Standby))
		seat(&k, 2, answer("c", abc, cluster.Standby))
		seat(&k, 3, slot3)
		k.Slots[3].Member = "d"
		return k
	}
	held := answer("d", abc, cluster.Standby)
	held.Status.History = cluster.History{Term: 1, End: 70}
	diverged := answer("d", abc, cluster.Standby)
	diverged.Status.History = cluster.History{Term: 1, End: 100}
	if got := housekeeping.Decide(build(held)); got != erase("d", 3) {
		t.Fatalf("held: got %+v, want its erasure", got)
	}
	for name, slot3 := range map[string]*cluster.StatusAnswer{"diverged": diverged, "silent": nil} {
		if got, ok := housekeeping.Decide(build(slot3)).(housekeeping.Take); ok && got.Act.Kind == cluster.EraseDisk {
			t.Errorf("%s: erased %+v", name, got)
		}
	}
}

// Why: two silent members of five are replaced one after the other with at most one member above the count, each removal waiting on an admitted replacement.
func TestTwoSilentMembersOfFive(t *testing.T) {
	five := members("a", "b", "c", "d", "e")
	k := whole(5)
	state := func(m cluster.Membership, ids ...cluster.MemberID) {
		for i, id := range ids {
			switch {
			case id == "":
			case i == 0:
				seat(&k, i, primary(m, ids[1:]...))
			case m.Contains(id):
				seat(&k, i, answer(id, m, cluster.Standby))
			default:
				seat(&k, i, answer(id, m, cluster.Standby))
			}
		}
	}
	want := func(step string, want housekeeping.Change) {
		t.Helper()
		if got := housekeeping.Decide(k); got != want {
			t.Fatalf("%s: got %+v, want %+v", step, got, want)
		}
	}
	state(five, "a", "b", "c")
	silent(&k, 3, "d")
	silent(&k, 4, "e")
	k.Silent = []cluster.MemberID{"d", "e"}
	want("mark d", housekeeping.SetLeaving{Slot: 3, Leaving: true})
	leave(&k, 3)
	want("mark e", housekeeping.SetLeaving{Slot: 4, Leaving: true})
	leave(&k, 4)
	want("add", housekeeping.CreateDisk{Slot: 5})
	seat(&k, 5, answer("f", five, cluster.Standby))
	if got, ok := housekeeping.Decide(k).(housekeeping.CreateDisk); ok {
		t.Fatalf("a second disk %+v before f is admitted", got)
	}
	six := members("a", "b", "c", "d", "e", "f")
	state(six, "a", "b", "c", "", "", "f")
	want("remove", remove("d", -1))
	noD := without(six, "d")
	state(noD, "a", "b", "c", "", "", "f")
	want("set aside", remove("d", 3))
	k.Slots[3] = housekeeping.Slot{}
	want("add again", housekeeping.CreateDisk{Slot: 3})
	seven := members("a", "b", "c", "e", "f", "g")
	state(seven, "a", "b", "c", "g", "", "f")
	want("remove again", remove("e", -1))
	if seven.Size() > 6 || six.Size() > 6 {
		t.Fatal("more than one above the count")
	}
}

// Why: a member that asks to be replaced is marked leaving, gets its replacement, and is then the one removed, not another standby.
func TestAskedReplacementRemovesTheAsker(t *testing.T) {
	abc, abcd := members("a", "b", "c"), members("a", "b", "c", "d")
	k := whole(3)
	seat(&k, 0, primary(abc, "b", "c"))
	seat(&k, 1, answer("b", abc, cluster.Standby))
	seat(&k, 2, answer("c", abc, cluster.Standby))
	k.Slots[1].Standing.Status.NeedsReplacing = true
	expect(t, k, housekeeping.SetLeaving{Slot: 1, Leaving: true})
	leave(&k, 1)
	expect(t, k, housekeeping.CreateDisk{Slot: 3})
	seat(&k, 0, primary(abcd, "b", "c", "d"))
	seat(&k, 1, answer("b", abcd, cluster.Standby))
	seat(&k, 2, answer("c", abcd, cluster.Standby))
	seat(&k, 3, answer("d", abcd, cluster.Standby))
	leave(&k, 1)
	expect(t, k, remove("b", -1))
}

// Why: a recovery cuts the declared members off before anything else, then gets its empty disks without any Take, and does nothing without Recover's go.
func TestRecoveryCutsOffThenAddsDisks(t *testing.T) {
	abc := members("a", "b", "c")
	k := whole(3)
	k.Declared = []cluster.MemberID{"b", "c"}
	seat(&k, 0, answer("a", abc, cluster.Standby))
	silent(&k, 1, "b")
	silent(&k, 2, "c")
	switch c := housekeeping.Decide(k).(type) {
	case housekeeping.CutOff, housekeeping.CreateDisk:
		t.Fatalf("%+v without the go", c)
	}
	k.Recovery.Goes = true
	var order []housekeeping.Change
	for range 20 {
		change := housekeeping.Decide(k)
		switch c := change.(type) {
		case housekeeping.CutOff:
			k.Slots[c.Slot] = housekeeping.Slot{}
		case housekeeping.CreateDisk:
			k.Slots[c.Slot].Disk = disk(c.Slot)
		case housekeeping.CreatePod:
			k.Slots[c.Slot].Pod = housekeeping.Pod{Exists: true}
		case housekeeping.Take:
			t.Fatalf("a take %+v during a recovery", c)
		case housekeeping.Wait:
			continue
		}
		order = append(order, change)
	}
	if order[0] != (housekeeping.CutOff{Member: "b", Slot: 1}) || order[1] != (housekeeping.CutOff{Member: "c", Slot: 2}) {
		t.Fatalf("got %+v, want b and then c cut off first", order)
	}
	created := 0
	for _, c := range order {
		if _, ok := c.(housekeeping.CreateDisk); ok {
			created++
		}
	}
	if created != 3 {
		t.Fatalf("got %d disks, want 3 empty disks when the archive founds", created)
	}

	full := whole(3)
	full.Recovery.Goes = true
	survivor := func(id cluster.MemberID) *cluster.StatusAnswer { return answer(id, abc, cluster.Standby) }
	seat(&full, 0, survivor("a"))
	seat(&full, 1, survivor("x"))
	silent(&full, 2, "y")
	full.Slots[2].Standing = nil
	full.Slots[0].Standing.Membership = without(members("a", "b", "c", "y"), "y")
	seat(&full, 3, empty("n1"))
	seat(&full, 4, empty("n2"))
	seat(&full, 5, survivor("z"))
	if got, want := housekeeping.Decide(full), (housekeeping.SetAside{Slot: 2, Why: "its slot is needed for the recovery"}); got != want {
		t.Fatalf("a leftover first: got %+v, want %+v", got, want)
	}
	seat(&full, 2, survivor("w"))
	if got, want := housekeeping.Decide(full), (housekeeping.SetAside{Slot: 5, Why: "its slot is needed for the recovery"}); got != want {
		t.Fatalf("then the survivor in the highest slot: got %+v, want %+v", got, want)
	}
	full.Recovery.Source = "a"
	seat(&full, 4, survivor("v"))
	if got := housekeeping.Decide(full); got != (housekeeping.Wait{Why: "the recovery founds from the disk of a in slot 0 with 1 of 2 empty disks, and no slot can be freed"}) {
		t.Fatalf("a survivor taken while a disk founds: %+v", got)
	}
}

// Why: a disk of another cluster must never lead the view or found a recovery, and the cluster's own best disk must never be set aside for it.
func TestRecoverySourceIsOfTheCluster(t *testing.T) {
	k := whole(3)
	k.Declared = []cluster.MemberID{"b", "c"}
	k.Clusters = []cluster.ClusterID{"c1"}
	k.Recovery.Goes = true
	seat(&k, 0, answer("a", members("a", "b", "c"), cluster.Standby))
	best := answer("r", without(members("a", "b", "c", "r"), "r"), cluster.Standby)
	best.Status.History = cluster.History{Term: 2, End: 50}
	seat(&k, 1, best)
	foreign := answer("f", members("f", "g", "h"), cluster.Primary)
	foreign.Status.Cluster, foreign.Status.History = "c9", cluster.History{Term: 9, End: 900}
	seat(&k, 2, foreign)
	for slot, id := range map[int]cluster.MemberID{3: "d", 4: "e", 5: "g"} {
		seat(&k, slot, answer(id, members("a", "b", "c"), cluster.Standby))
	}
	v := housekeeping.Look(k)
	if v.Cluster != "c1" || v.Primary != nil || !v.Membership.Removed("r") {
		t.Fatalf("the newest view is cluster %s, primary %v, membership %+v; want c1's, with no primary", v.Cluster, v.Primary, v.Membership)
	}
	for _, s := range v.Sources() {
		if s.Cluster != "c1" {
			t.Fatalf("a disk of cluster %s is a source", s.Cluster)
		}
	}
	k.Recovery.Source = "r"
	if got, ok := housekeeping.Decide(k).(housekeeping.Wait); !ok {
		t.Fatalf("got %+v, want a wait: the source's slot is never set aside", housekeeping.Decide(k))
	} else if got.Why != "the recovery founds from the disk of r in slot 1 with 0 of 2 empty disks, and no slot can be freed" {
		t.Fatalf("got %q", got.Why)
	}
}

// Why: the old cluster's disks are set aside only once the recovered cluster is whole, and a disk of any other cluster is only waited on.
func TestOldSurvivorsSetAsideOnceWhole(t *testing.T) {
	xyz := members("x", "y", "z")
	k := whole(3)
	k.Declared = []cluster.MemberID{"b", "c"}
	k.Recovery = housekeeping.Recovery{Claimed: true, Founded: true, Cluster: "c2", From: "c1"}
	of := func(id cluster.MemberID, role cluster.Role) *cluster.StatusAnswer {
		a := answer(id, xyz, role)
		a.Status.Cluster = "c2"
		return a
	}
	seat(&k, 0, of("x", cluster.Primary))
	k.Slots[0].Standing.Streaming = []cluster.MemberID{"y", "z"}
	seat(&k, 1, of("y", cluster.Standby))
	seat(&k, 2, of("z", cluster.Standby))
	seat(&k, 3, answer("a", members("a", "b", "c"), cluster.Standby))
	if got, ok := housekeeping.Decide(k).(housekeeping.Wait); !ok {
		t.Fatalf("not whole: got %+v, want a wait", got)
	}
	k.Whole = true
	if got, ok := housekeeping.Decide(k).(housekeeping.SetAside); !ok || got.Slot != 3 {
		t.Fatalf("whole: got %+v, want slot 3 set aside", got)
	}
	k.Slots[3].Standing.Status.Cluster = "c9"
	if got, ok := housekeeping.Decide(k).(housekeeping.Wait); !ok {
		t.Fatalf("another cluster's disk: got %+v, want a wait", got)
	}
}

// Why: a recovery gets a new authority and password, also when the members founded without the controller; a refused declaration or a retirement never does.
func TestStaleSecretsAtARecovery(t *testing.T) {
	abc := members("a", "b", "c")
	build := func(r housekeeping.Recovery, secret housekeeping.Secret, cluster2 bool) housekeeping.Knowledge {
		k := whole(3)
		k.Declared = []cluster.MemberID{"b", "c"}
		k.Recovery = r
		k.Shared.Authority, k.Shared.App = secret, secret
		seat(&k, 0, answer("a", abc, cluster.Standby))
		if cluster2 {
			k.Slots[0].Standing.Status.Cluster = "c2"
		}
		return k
	}
	for name, tc := range map[string]struct {
		k    housekeeping.Knowledge
		make bool
	}{
		"goes":                     {build(housekeeping.Recovery{Goes: true}, housekeeping.Stale, false), true},
		"claimed":                  {build(housekeeping.Recovery{Claimed: true, Cluster: "c2"}, housekeeping.Stale, false), true},
		"founded without it":       {build(housekeeping.Recovery{Claimed: true, Founded: true, Cluster: "c2", From: "c1"}, housekeeping.Stale, true), true},
		"refused":                  {build(housekeeping.Recovery{}, housekeeping.Stale, false), false},
		"founded by another":       {build(housekeeping.Recovery{Claimed: true, Founded: true, Cluster: "c2", From: "c1"}, housekeeping.Stale, false), false},
		"retirement, day-one mark": {build(housekeeping.Recovery{Claimed: true, Founded: true, Cluster: "c1"}, housekeeping.Made, false), false},
	} {
		got := housekeeping.Decide(tc.k)
		_, made := got.(housekeeping.MakeAuthority)
		if made != tc.make {
			t.Errorf("%s: got %+v, want the authority made again %v", name, got, tc.make)
		}
	}
	k := build(housekeeping.Recovery{Goes: true}, housekeeping.Made, false)
	k.Shared.App = housekeeping.Stale
	if got := housekeeping.Decide(k); got != (housekeeping.MakeApp{}) {
		t.Fatalf("the application's Secret at a recovery: got %+v", got)
	}
}

// Why: a declared member is cut off only once it does not serve, retired only once confirmed gone and while the primary cannot name a disk, and never erased while the cluster is not whole.
func TestDeclaredMemberIsCutOffThenRetired(t *testing.T) {
	abc := members("a", "b", "c")
	k := whole(3)
	k.Declared = []cluster.MemberID{"c"}
	seat(&k, 0, primary(abc))
	k.Slots[0].Standing.Status.CannotRewind = []cluster.MemberID{"b"}
	seat(&k, 1, answer("b", abc, cluster.Standby))
	seat(&k, 2, answer("c", abc, cluster.Standby))
	retire := housekeeping.Take{Act: cluster.Act{ID: "retire-c", Kind: cluster.RetireMember, Member: "c"}, Slot: -1}
	if got := housekeeping.Decide(k); got == retire {
		t.Fatal("c retired while it serves")
	} else if _, ok := got.(housekeeping.CutOff); ok {
		t.Fatalf("c cut off while it serves: %+v", got)
	}
	k.Slots[2].Standing.Status.Exited = "postgres exited: FATAL"
	if got, want := housekeeping.Decide(k), (housekeeping.CutOff{Member: "c", Slot: 2}); got != want {
		t.Fatalf("its Postgres exits at every start: got %+v, want %+v", got, want)
	}
	silent(&k, 2, "c")
	if got, want := housekeeping.Decide(k), (housekeeping.CutOff{Member: "c", Slot: 2}); got != want {
		t.Fatalf("silent: got %+v, want %+v", got, want)
	}
	k.Slots[2] = housekeeping.Slot{}
	if got, want := housekeeping.Decide(k), (housekeeping.CreateDisk{Slot: 2}); got != want {
		t.Fatalf("cut off: got %+v, want %+v", got, want)
	}
	seat(&k, 2, answer("d", abc, cluster.Standby))
	if got := housekeeping.Decide(k); got != retire {
		t.Fatalf("confirmed gone: got %+v, want %+v", got, retire)
	}
	k.Slots[0].Standing.Retired = []cluster.MemberID{"c"}
	seat(&k, 3, answer("e", without(members("a", "b", "c", "e"), "e"), cluster.Standby))
	got := housekeeping.Decide(k)
	if got == retire {
		t.Fatal("c retired again once the primary lists it")
	}
	if take, ok := got.(housekeeping.Take); ok && take.Act.Kind == cluster.EraseDisk {
		t.Fatalf("erased %+v while the cluster is not whole", take)
	}
	k.Slots[0].Standing = answer("a", abc, cluster.Standby)
	k.Slots[0].Standing.Status.CannotRewind = []cluster.MemberID{"b"}
	k.Slots[0].Standing.Retired = nil
	if got := housekeeping.Decide(k); got == retire {
		t.Fatal("c retired with no primary known")
	}
}

// Why: a recovery founds from View.Serving and the cut-off goes by View.Serves, so a declared member whose Postgres exits at every start must be not serving to both, or the recovery is refused while the cut-off goes ahead.
func TestADeclaredMemberThatExitsDoesNotServe(t *testing.T) {
	abc := members("a", "b", "c")
	for _, c := range []struct {
		name   string
		status func(*cluster.Status)
		serves bool
	}{
		{"answering", func(*cluster.Status) {}, true},
		{"marked", func(s *cluster.Status) { s.Marked = true }, true},
		{"its Postgres exits at every start", func(s *cluster.Status) { s.Exited = "postgres exited: FATAL" }, false},
		{"its disk cannot be read", func(s *cluster.Status) { s.Unreadable = true }, false},
	} {
		k := whole(3)
		k.Declared = []cluster.MemberID{"c"}
		seat(&k, 0, primary(abc, "b"))
		seat(&k, 1, answer("b", abc, cluster.Standby))
		seat(&k, 2, answer("c", abc, cluster.Standby))
		c.status(&k.Slots[2].Standing.Status)
		v := housekeeping.Look(k)
		_, cut := housekeeping.Decide(k).(housekeeping.CutOff)
		if v.Serves("c") != c.serves || slices.Contains(v.Serving(), "c") != c.serves || cut == c.serves {
			t.Errorf("%s: Serves %v, in Serving %v, cut off %v; want serving %v", c.name, v.Serves("c"), slices.Contains(v.Serving(), "c"), cut, c.serves)
		}
	}
}

// rolling is a whole cluster of three, every pod ready and started, carrying the shape have while the config asks for want.
func rolling(want, have string) housekeeping.Knowledge {
	abc := members("a", "b", "c")
	k := whole(3)
	k.Whole = true
	seat(&k, 0, primary(abc, "b", "c"))
	seat(&k, 1, answer("b", abc, cluster.Standby))
	seat(&k, 2, answer("c", abc, cluster.Standby))
	for i := range k.Slots[:3] {
		k.Slots[i].Shape = want
		k.Slots[i].Pod.Ready, k.Slots[i].Pod.Started, k.Slots[i].Pod.Shape = true, true, have
	}
	return k
}

func stop(id cluster.MemberID, slot int, shape string) housekeeping.Take {
	return housekeeping.Take{Act: cluster.Act{ID: "stop-" + string(id) + "-" + shape, Kind: cluster.StopMember, Member: id}, Slot: slot}
}

func handover(id cluster.MemberID, shape string) housekeeping.Take {
	return housekeeping.Take{Act: cluster.Act{ID: "handover-" + string(id) + "-" + shape, Kind: cluster.HandOver, Member: id}, Slot: -1}
}

func idle(t *testing.T, k housekeeping.Knowledge, when string) {
	t.Helper()
	if got := housekeeping.Decide(k); got != (housekeeping.Wait{Why: housekeeping.Idle}) {
		t.Fatalf("%s: got %+v", when, got)
	}
}

func expect(t *testing.T, k housekeeping.Knowledge, want housekeeping.Change) {
	t.Helper()
	if got := housekeeping.Decide(k); got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

// Why: a change must never take more than one member out at a time, and the primary, which every write waits on, hands over to its first new member before it stops.
func TestARollHandsOverToItsFirstNewMember(t *testing.T) {
	k := rolling("new", "old")
	k.Whole = false
	idle(t, k, "not whole")
	k.Whole = true
	expect(t, k, stop("b", 1, "new"))
	k.Slots[1].Pod.Deleting = true
	idle(t, k, "a pod being deleted")
	k.Slots[1].Pod = housekeeping.Pod{Exists: true, Shape: "new", Started: true}
	idle(t, k, "a pod just created")
	k.Slots[1].Pod.Ready = true
	k.Whole = false
	idle(t, k, "not whole with a new pod")
	k.Whole = true
	expect(t, k, handover("b", "new"))

	abc := members("a", "b", "c")
	k.Slots[1].Standing = answer("b", abc, cluster.Primary)
	k.Slots[1].Standing.Streaming = []cluster.MemberID{"a", "c"}
	k.Slots[0].Standing = answer("a", abc, cluster.Standby)
	expect(t, k, stop("a", 0, "new"))
	k.Slots[0].Pod.Shape = "new"
	expect(t, k, stop("c", 2, "new"))
	k.Slots[2].Pod.Shape = "new"
	idle(t, k, "every pod has its shape")
}

// Why: a handover that did not hold must stop the roll for a human; asking again by itself would roll the cluster over a version that cannot lead, and a changed shape is a new act that ends the stop.
func TestAHandoverThatDidNotHoldStopsTheRoll(t *testing.T) {
	k := rolling("new", "old")
	k.Slots[0].Standing.Status.History.Term = 2
	k.Slots[0].Standing.Handover = cluster.PastHandover{Act: "handover-b-new", Term: 1}
	k.Slots[1].Pod.Shape = "new"
	idle(t, k, "a handover of an earlier term")
	k.Slots[0].Standing.Handover.Term = 2
	expect(t, k, handover("b", "new"))
	k.Slots[0].Standing.Handover.Term = 1
	k.Slots[1].Shape = "newer"
	k.Slots[1].Pod.Shape = "newer"
	expect(t, k, handover("b", "newer"))
}

// Why: a pod that never ran holds nothing of a member, so it is replaced with no yes; one that did run is stopped only on the yes, and a member the primary does not report is stopped even while the cluster is not whole.
func TestAPodThatNeverStartedIsReplacedWithNoYes(t *testing.T) {
	k := rolling("new", "old")
	k.Slots[1].Pod.Started = false
	if got, want := housekeeping.Decide(k), (housekeeping.DeletePod{Slot: 1}); got != want {
		t.Fatalf("never started: got %+v, want %+v", got, want)
	}
	k.Slots[1].Pod.Started = true
	k.Whole = false
	k.Slots[0].Standing.Streaming = []cluster.MemberID{"c"}
	k.Slots[1].Pod.Ready = false
	if got, want := housekeeping.Decide(k), stop("b", 1, "new"); got != want {
		t.Fatalf("not reported by the primary: got %+v, want %+v", got, want)
	}
	k.Slots[1].Pod.Ready = true
	for name, hold := range map[string]func(*housekeeping.Pod){
		"missing":   func(p *housekeeping.Pod) { *p = housekeeping.Pod{} },
		"deleting":  func(p *housekeeping.Pod) { p.Deleting = true },
		"not ready": func(p *housekeeping.Pod) { p.Ready = false },
	} {
		held := k
		hold(&held.Slots[2].Pod)
		if _, ok := housekeeping.Decide(held).(housekeeping.Take); ok {
			t.Fatalf("stopped while another slot's pod is %s", name)
		}
	}
	k.Slots[1].Member, k.Slots[1].Standing = "", nil
	if got, want := housekeeping.Decide(k), (housekeeping.DeletePod{Slot: 1}); got != want {
		t.Fatalf("neither note nor answer: got %+v, want %+v", got, want)
	}
}

// Why: only the cluster that serves and finds the endpoint nowhere or elsewhere points it, a follower never makes or points anything of it, and a cluster that finds it elsewhere and does not serve changes nothing of it.
func TestTheEndpointIsPointedOnlyByTheClusterThatServes(t *testing.T) {
	m, h, e := housekeeping.Missing, housekeeping.Made, housekeeping.EndpointElsewhere
	for _, c := range []struct {
		name            string
		endpoint        housekeeping.Endpoint
		follows, serves bool
		authority, app  housekeeping.Secret
		want            housekeeping.Change
	}{
		{"nowhere, the Secrets missing", housekeeping.EndpointNowhere, false, false, m, m, housekeeping.PointEndpoint{}},
		{"nowhere, the Secrets made", housekeeping.EndpointNowhere, false, false, h, h, housekeeping.PointEndpoint{}},
		{"here, the authority missing", housekeeping.EndpointHere, false, true, m, m, housekeeping.MakeAuthority{}},
		{"here, the application behind", housekeeping.EndpointHere, false, true, h, housekeeping.Behind, housekeeping.MakeApp{}},
		{"here, the Secrets made", housekeeping.EndpointHere, false, true, h, h, nil},
		{"elsewhere, the Secrets missing", e, false, false, m, m, nil},
		{"elsewhere, a new founding", e, false, false, housekeeping.Stale, housekeeping.Stale, nil},
		{"elsewhere, serving", e, false, true, h, h, housekeeping.PointEndpoint{}},
		{"elsewhere, serving after following", e, true, true, h, h, housekeeping.PointEndpoint{}},
		{"elsewhere, following", e, true, false, m, m, nil},
		{"nowhere, following", housekeeping.EndpointNowhere, true, false, m, m, housekeeping.Wait{Why: "the endpoint points at no cluster; the cluster it follows points it"}},
	} {
		k := whole(3)
		k.Endpoint, k.Follows, k.Serves, k.Shared.Authority, k.Shared.App = c.endpoint, c.follows, c.serves, c.authority, c.app
		got := housekeeping.Decide(k)
		if c.want != nil && got != c.want {
			t.Errorf("%s: got %+v, want %+v", c.name, got, c.want)
		}
		if c.want == nil {
			switch got.(type) {
			case housekeeping.PointEndpoint, housekeeping.MakeAuthority, housekeeping.MakeApp:
				t.Errorf("%s: got %+v, want nothing of the endpoint's", c.name, got)
			}
		}
	}
}

// Why: a following ends only when the cluster that follows is deleted, and the lowest slot goes first.
func TestADeletedFollowerIsUnfollowed(t *testing.T) {
	abc := members("a", "b", "c")
	k := whole(3)
	seat(&k, 0, primary(abc, "b", "c"))
	seat(&k, 1, answer("b", abc, cluster.Standby))
	seat(&k, 2, answer("c", abc, cluster.Standby))
	k.Followers = []housekeeping.Follower{{Slot: "mtr_b_22222222", Name: "b"}, {Slot: "mtr_c_33333333", Name: "c"}}
	if _, ok := housekeeping.Decide(k).(housekeeping.Take); ok {
		t.Fatalf("ended the following of a cluster that exists: %+v", housekeeping.Decide(k))
	}
	k.Followers[0].Gone, k.Followers[1].Gone = true, true
	want := housekeeping.Take{Act: cluster.Act{ID: "unfollow-mtr_b_22222222", Kind: cluster.Unfollow, Follower: "mtr_b_22222222"}, Slot: -1}
	if got := housekeeping.Decide(k); got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

// Why: a Postgres that cannot start is replaced alone only where another member on the config's shape serves and the cause is not a full disk.
func TestAPostgresThatExitsIsReplacedOnlyWhereItsShapeServes(t *testing.T) {
	k := rolling("v", "v")
	for i := range k.Slots[:3] {
		shape := "v" + strconv.Itoa(i)
		k.Slots[i].Shape, k.Slots[i].Pod.Shape = shape, shape
	}
	k.Slots[1].Standing.Status.Exited = "no pg_control"
	expect(t, k, housekeeping.SetLeaving{Slot: 1, Leaving: true})
	k.Slots[1].Standing.DiskSize, k.Slots[1].Standing.DiskUsed = 100, 95
	idle(t, k, "a full disk")
	k.Slots[1].Standing.DiskUsed = 10
	k.Slots[0].Pod.Shape, k.Slots[2].Pod.Shape = "old", "old"
	if _, marks := housekeeping.Decide(k).(housekeeping.SetLeaving); marks {
		t.Fatal("a member is replaced while no other member on the config's shape serves")
	}
	k.Slots[0].Pod.Shape, k.Slots[2].Pod.Shape = "v0", "v2"
	leave(&k, 1)
	expect(t, k, housekeeping.CreateDisk{Slot: 3})
}

// Why: an asker, a silent member and the due rebuild are each marked leaving before any disk is made, and only the marked member is removed once the disk is admitted.
func TestAMemberThatMustBeReplacedIsMarkedLeavingFirst(t *testing.T) {
	abc, abcd := members("a", "b", "c"), members("a", "b", "c", "d")
	for name, tc := range map[string]struct {
		setup func(k *housekeeping.Knowledge)
		slot  int
		id    cluster.MemberID
	}{
		"asker": {func(k *housekeeping.Knowledge) { k.Slots[1].Standing.Status.NeedsReplacing = true }, 1, "b"},
		"silent": {func(k *housekeeping.Knowledge) {
			silent(k, 2, "c")
			k.Silent = []cluster.MemberID{"c"}
		}, 2, "c"},
		"rebuild": {func(k *housekeeping.Knowledge) { k.Rebuild = "c" }, 2, "c"},
	} {
		k := whole(3)
		seat(&k, 0, primary(abc, "b", "c"))
		seat(&k, 1, answer("b", abc, cluster.Standby))
		seat(&k, 2, answer("c", abc, cluster.Standby))
		tc.setup(&k)
		if got, want := housekeeping.Decide(k), (housekeeping.SetLeaving{Slot: tc.slot, Leaving: true}); got != want {
			t.Fatalf("%s: got %+v, want %+v", name, got, want)
		}
		leave(&k, tc.slot)
		if got, want := housekeeping.Decide(k), (housekeeping.CreateDisk{Slot: 3}); got != want {
			t.Fatalf("%s: got %+v, want %+v", name, got, want)
		}
		seat(&k, 0, primary(abcd, "b", "c", "d"))
		seat(&k, 1, answer("b", abcd, cluster.Standby))
		seat(&k, 2, answer("c", abcd, cluster.Standby))
		seat(&k, 3, answer("d", abcd, cluster.Standby))
		if name == "silent" {
			silent(&k, 2, "c")
		}
		leave(&k, tc.slot)
		if got := housekeeping.Decide(k); got != remove(tc.id, -1) {
			t.Fatalf("%s: got %+v, want the removal of %s and nobody else", name, got, tc.id)
		}
	}
}

// seatReplica puts a ready pod on a disk in the replica slot, with what its agent said, noted on its claim.
func seatReplica(k *housekeeping.Knowledge, slot int, standing *cluster.StatusAnswer, domain string) {
	k.ReplicaSlots[slot] = housekeeping.Slot{
		Disk: "replica-" + strconv.Itoa(slot), Standing: standing,
		Pod: housekeeping.Pod{Exists: true, Ready: true, Started: true, Domain: domain},
	}
	if standing != nil {
		k.ReplicaSlots[slot].Member = standing.Status.Member
	}
}

func replicaAnswer(id cluster.MemberID) *cluster.StatusAnswer {
	return &cluster.StatusAnswer{Status: cluster.Status{Member: id, Cluster: "c1", Role: cluster.Standby, History: cluster.History{Term: 1, End: 100}, ServesReads: true}}
}

// Why: a replica disk is erased with no yes, so the erase must follow only a lost replica or a shrink, and a shrink must spread what is left.
func TestAReplicaDiskIsErasedOnlyWhenLostOrBeyondTheCount(t *testing.T) {
	setting := func(domains ...string) housekeeping.Knowledge {
		k := housekeeping.Knowledge{Endpoint: housekeeping.EndpointHere, Shared: housekeeping.Shared{ReplicasService: true, ReadersService: true, Authority: housekeeping.Made, App: housekeeping.Made, ReplicaAsked: true, ReplicaHeld: true}}
		k.Replicas = len(domains)
		for i, domain := range domains {
			seatReplica(&k, i, replicaAnswer(cluster.MemberID("r"+strconv.Itoa(i))), domain)
		}
		return k
	}
	k := setting("z1", "z2")
	idle(t, k, "two read replicas that serve reads")
	k.ReplicaSlots[0].Standing.Status.NeedsReplacing = true
	expect(t, k, housekeeping.EraseUnadmitted{Slot: 0, Replica: true, Member: "r0", Why: "its disk cannot be read"})

	k = setting("z1", "z2")
	k.ReplicaSlots[1].Standing = nil
	k.SilentReplicas = []int{1}
	expect(t, k, housekeeping.EraseUnadmitted{Slot: 1, Replica: true, Member: "r1", Why: "it has been silent past the replacement time"})

	k = setting("z1", "z2", "z1")
	k.Replicas = 2
	expect(t, k, housekeeping.EraseUnadmitted{Slot: 2, Replica: true, Member: "r2", Why: "the install has more read replicas than the 2 it is set to"})
}

// Why: a joiner lost before its admission held a slot forever and left the cluster one member short; its disk is erased with no yes, so the erase must never reach a disk a member might hold.
func TestAJoinerLostBeforeItsAdmissionIsErasedAndReplaced(t *testing.T) {
	abc := members("a", "b", "c")
	setting := func(note cluster.MemberID) housekeeping.Knowledge {
		k := whole(3)
		seat(&k, 0, primary(abc, "b"))
		seat(&k, 1, answer("b", abc, cluster.Standby))
		silent(&k, 2, "c")
		leave(&k, 2)
		k.Silent = []cluster.MemberID{"c"}
		silent(&k, 3, note)
		return k
	}
	for _, note := range []cluster.MemberID{"d", ""} {
		k := setting(note)
		if got := housekeeping.Look(k).UnheardUnadmitted(); !slices.Equal(got, []int{3}) {
			t.Fatalf("note %q: unheard %v, want slot 3", note, got)
		}
		if got, ok := housekeeping.Decide(k).(housekeeping.EraseUnadmitted); ok {
			t.Fatalf("note %q: erased %+v before the timer", note, got)
		}
		k.SilentUnadmitted = []int{3}
		expect(t, k, housekeeping.EraseUnadmitted{Slot: 3, Member: note, Why: "it holds no member and has been silent past the replacement time"})
		k.Slots[3] = housekeeping.Slot{}
		expect(t, k, housekeeping.CreateDisk{Slot: 3})
	}
	for name, change := range map[string]func(*housekeeping.Knowledge){
		"a note of a member": func(k *housekeeping.Knowledge) { k.Slots[3].Member = "c" },
		"a note of a removed member": func(k *housekeeping.Knowledge) {
			k.Slots[0].Standing = primary(without(members("a", "b", "c", "d"), "d"), "b")
		},
		"a note the primary reports": func(k *housekeeping.Knowledge) {
			k.Slots[0].Standing.Streaming = append(k.Slots[0].Standing.Streaming, "d")
		},
		"a member noted nowhere":        func(k *housekeeping.Knowledge) { k.Slots[2].Member = "" },
		"no majority answers":           func(k *housekeeping.Knowledge) { k.Slots[1].Standing = nil },
		"no note and a member unplaced": func(k *housekeeping.Knowledge) { k.Slots[3].Member, k.Slots[2].Member = "", "" },
	} {
		k := setting("d")
		change(&k)
		k.SilentUnadmitted = []int{3}
		if got, erased := housekeeping.Decide(k).(housekeeping.EraseUnadmitted); erased {
			t.Fatalf("%s: erased %+v", name, got)
		}
	}
}

// Why: one instance has a single writer, so no disk or pod is made for its slot while its pod still exists, even terminating, or its old claim remains.
func TestOneInstanceNeverMakesASecondWriter(t *testing.T) {
	for name, slot := range map[string]housekeeping.Slot{
		"a running pod and its disk gone":         {Pod: housekeeping.Pod{Exists: true}},
		"a terminating pod and its disk gone":     {Pod: housekeeping.Pod{Exists: true, Deleting: true}},
		"an ended pod and its disk gone":          {Pod: housekeeping.Pod{Exists: true, Ended: true}},
		"a running pod and its disk lost":         {Disk: disk(0), Lost: true, Pod: housekeeping.Pod{Exists: true}},
		"a terminating pod and its disk lost":     {Disk: disk(0), Lost: true, Pod: housekeeping.Pod{Exists: true, Deleting: true}},
		"a terminating pod on its disk":           {Disk: disk(0), Pod: housekeeping.Pod{Exists: true, Deleting: true}},
		"no pod and its old claim being deleted":  {Going: true},
		"no pod and its old claim lost":           {Disk: disk(0), Lost: true},
		"a terminating pod and a claim going too": {Going: true, Pod: housekeeping.Pod{Exists: true, Deleting: true}},
	} {
		k := whole(1)
		k.Slots[0] = slot
		switch got := housekeeping.Decide(k).(type) {
		case housekeeping.CreateDisk, housekeeping.CreatePod:
			t.Errorf("%s: %+v", name, got)
		}
	}
}
