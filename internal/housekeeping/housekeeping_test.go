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

func without(m cluster.Membership, id cluster.MemberID) cluster.Membership {
	r, err := cluster.Remove(m, id)
	if err != nil {
		panic(err)
	}
	return r.Change.To
}

func empty(id cluster.MemberID) *cluster.StatusAnswer {
	return &cluster.StatusAnswer{Status: cluster.Status{Member: id, Role: cluster.Standby}}
}

func silent(k *housekeeping.Knowledge, slot int, note cluster.MemberID) {
	seat(k, slot, nil)
	k.Slots[slot].Member = note
}

func primary(m cluster.Membership, streaming ...cluster.MemberID) *cluster.StatusAnswer {
	a := answer("a", m, cluster.Primary)
	a.Streaming = streaming
	return a
}

func seat(k *housekeeping.Knowledge, slot int, standing *cluster.StatusAnswer) {
	k.Slots[slot] = housekeeping.Slot{
		Disk: disk(slot), Standing: standing,
		Pod: housekeeping.Pod{Exists: true, Domain: "zone-" + strconv.Itoa(slot)},
	}
	if standing != nil {
		k.Slots[slot].Member = standing.Status.Member
	}
}

func leave(k *housekeeping.Knowledge, slots ...int) {
	for _, slot := range slots {
		k.Slots[slot].Leaving, k.Slots[slot].Pod.Leaving = true, true
	}
}

func disk(slot int) string { return "disk-" + string(rune('0'+slot)) }

func whole(want int) housekeeping.Knowledge {
	return housekeeping.Knowledge{Members: want, Endpoint: housekeeping.EndpointHere, Shared: housekeeping.Shared{MembersService: true, WritersService: true, ReadersService: true, Budget: true, App: housekeeping.Made, Authority: true}}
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

// The application cannot reach its database with the password or the certificate of another one.
func TestTheApplicationSecretIsMadeAgainWhateverItIsBehind(t *testing.T) {
	abc := members("a", "b", "c")
	for secret, want := range map[housekeeping.Secret]bool{housekeeping.Missing: true, housekeeping.Behind: true, housekeeping.Made: false} {
		k := whole(3)
		k.Shared.App = secret
		seat(&k, 0, answer("a", abc, cluster.Primary))
		if _, made := housekeeping.Decide(k).(housekeeping.MakeApp); made != want {
			t.Errorf("secret %v: made again %v, want %v", secret, made, want)
		}
	}
}

// A new disk put on the only machine another copy's disk can use leaves that copy without a place for ever.
func TestANewDiskWaitsForTheCopiesThatHaveTheirMachine(t *testing.T) {
	k := whole(3)
	for i := range 3 {
		seat(&k, i, nil)
		k.Slots[i].Placed = i < 2
		k.Slots[i].Pod = housekeeping.Pod{}
	}
	got, ok := housekeeping.Decide(k).(housekeeping.CreatePod)
	if !ok || got.Slot != 0 {
		t.Fatalf("got %+v, want the pod of slot 0", got)
	}
}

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

// A rebuild that runs out of slots never starts, and one that frees the wrong slot loses the newest writes.
func TestARebuildFreesOnlySlotsItDoesNotRead(t *testing.T) {
	five := members("a", "b", "c", "d", "e")
	old := func(id cluster.MemberID) *cluster.StatusAnswer { return answer(id, five, cluster.Standby) }
	k := whole(5)
	k.Declared = []cluster.MemberID{"c", "d", "data-9"}
	k.Recovery = housekeeping.Recovery{Goes: true, Needs: 4, Waits: []cluster.MemberID{"a", "b"}, Before: []cluster.ClusterID{"c0", "c1"}}
	seat(&k, 0, old("a"))
	seat(&k, 1, old("b"))
	silent(&k, 2, "c")
	seat(&k, 3, old("d"))
	silent(&k, 4, "")
	k.Slots[4].Disk = "data-9"
	earlier := old("z")
	earlier.Status.Cluster, earlier.Status.Stopped = "c0", true
	seat(&k, 5, earlier)
	var aside []int
	for range 40 {
		switch c := housekeeping.Decide(k).(type) {
		case housekeeping.CutOff:
			k.Slots[c.Slot] = housekeeping.Slot{}
			aside = append(aside, c.Slot)
		case housekeeping.SetAside:
			k.Slots[c.Slot] = housekeeping.Slot{}
			aside = append(aside, c.Slot)
		case housekeeping.CreateDisk:
			k.Slots[c.Slot].Disk = disk(c.Slot)
		case housekeeping.CreatePod:
			seat(&k, c.Slot, empty(cluster.MemberID("new-"+disk(c.Slot))))
		}
	}
	if !slices.Equal(aside, []int{2, 3, 4, 5}) {
		t.Fatalf("slots %v were freed, want the declared machines' and the one of a database before that ended", aside)
	}
	if got := housekeeping.Decide(k); got != (housekeeping.Wait{Why: "the database is rebuilt"}) {
		t.Fatalf("with room for it: %+v", got)
	}
	k.Recovery.Late = []int{5}
	if got, ok := housekeeping.Decide(k).(housekeeping.SetAside); !ok || got.Slot != 5 {
		t.Fatalf("a new disk never answered: %+v", got)
	}
}

func TestOldSurvivorsSetAsideOnceWhole(t *testing.T) {
	xyz := members("x", "y", "z")
	k := whole(3)
	k.Recovery.Before = []cluster.ClusterID{"c1"}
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
	k.Slots[1].Standing.Status.NeedsReplacing, k.Slots[2].Pod.Ready = true, false
	if got, want := housekeeping.Decide(k), (housekeeping.DeletePod{Slot: 1}); got != want {
		t.Fatalf("no copy of this database, and another one is not ready: got %+v, want %+v", got, want)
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

func TestTheEndpointIsPointedOnlyByTheClusterThatServes(t *testing.T) {
	m, h, e := housekeeping.Missing, housekeeping.Made, housekeeping.EndpointElsewhere
	for _, c := range []struct {
		name            string
		endpoint        housekeeping.Endpoint
		follows, serves bool
		app             housekeeping.Secret
		want            housekeeping.Change
	}{
		{"nowhere, the Secret missing", housekeeping.EndpointNowhere, false, false, m, housekeeping.PointEndpoint{}},
		{"nowhere, the Secret made", housekeeping.EndpointNowhere, false, false, h, housekeeping.PointEndpoint{}},
		{"here, the application missing", housekeeping.EndpointHere, false, true, m, housekeeping.MakeApp{}},
		{"here, the application behind", housekeeping.EndpointHere, false, true, housekeeping.Behind, housekeeping.MakeApp{}},
		{"here, the Secret made", housekeeping.EndpointHere, false, true, h, nil},
		{"elsewhere, the Secret missing", e, false, false, m, nil},
		{"elsewhere, a new founding", e, false, false, housekeeping.Behind, nil},
		{"elsewhere, serving", e, false, true, h, housekeeping.PointEndpoint{}},
		{"elsewhere, serving after following", e, true, true, h, housekeeping.PointEndpoint{}},
		{"elsewhere, following", e, true, false, m, nil},
		{"nowhere, following", housekeeping.EndpointNowhere, true, false, m, housekeeping.Wait{Why: "the endpoint points at no cluster; the cluster it follows points it"}},
	} {
		k := whole(3)
		k.Endpoint, k.Follows, k.Serves, k.Shared.App = c.endpoint, c.follows, c.serves, c.app
		got := housekeeping.Decide(k)
		if c.want != nil && got != c.want {
			t.Errorf("%s: got %+v, want %+v", c.name, got, c.want)
		}
		if c.want == nil {
			switch got.(type) {
			case housekeeping.PointEndpoint, housekeeping.MakeApp:
				t.Errorf("%s: got %+v, want nothing of the endpoint's", c.name, got)
			}
		}
	}
}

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

func TestAReplicaDiskIsErasedOnlyWhenLostOrBeyondTheCount(t *testing.T) {
	setting := func(domains ...string) housekeeping.Knowledge {
		k := housekeeping.Knowledge{Endpoint: housekeeping.EndpointHere, Shared: housekeeping.Shared{ReplicasService: true, ReadersService: true, App: housekeeping.Made, Authority: true}}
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

func TestOneInstanceNeverMakesASecondWriter(t *testing.T) {
	for name, slot := range map[string]housekeeping.Slot{
		"a running pod and its disk gone":           {Pod: housekeeping.Pod{Exists: true}},
		"a terminating pod and its disk gone":       {Pod: housekeeping.Pod{Exists: true, Deleting: true}},
		"an ended pod and its disk gone":            {Pod: housekeeping.Pod{Exists: true, Ended: true}},
		"a running pod and its disk lost":           {Disk: disk(0), Lost: true, Pod: housekeeping.Pod{Exists: true}},
		"a terminating pod and its disk lost":       {Disk: disk(0), Lost: true, Pod: housekeeping.Pod{Exists: true, Deleting: true}},
		"a terminating pod on its disk":             {Disk: disk(0), Pod: housekeeping.Pod{Exists: true, Deleting: true}},
		"no pod and its old claim being deleted":    {Going: true},
		"no pod and its old claim lost":             {Disk: disk(0), Lost: true},
		"a dead machine's pod and its disk cut off": {Pod: housekeeping.Pod{Exists: true, Kept: true}},
		"a terminating pod and a claim going too":   {Going: true, Pod: housekeeping.Pod{Exists: true, Deleting: true}},
	} {
		k := whole(1)
		k.Slots[0] = slot
		switch got := housekeeping.Decide(k).(type) {
		case housekeeping.CreateDisk, housekeeping.CreatePod:
			t.Errorf("%s: %+v", name, got)
		}
	}
}
