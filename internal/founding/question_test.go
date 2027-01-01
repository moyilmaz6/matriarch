package founding_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/founding"
)

func lost(ids ...cluster.MemberID) cluster.Rebuild {
	first := cluster.Identity{Cluster: "old", Founder: "a", Membership: members("a", "b", "c")}
	return cluster.Rebuild{
		Cluster: "new", After: "old", Answer: cluster.LossAnswer{Question: "k7f2", Lost: ids, By: "ops", Name: "orders"},
		Left: cluster.Left{Last: first, From: []cluster.Begun{{Cluster: "old"}}, Before: []cluster.ClusterID{"old"}, Lost: ids},
	}
}

// answered is an old disk that read the end and stopped.
func answered(id cluster.MemberID, term cluster.Term, end cluster.Position) cluster.Status {
	s := of("old", id)
	s.History, s.Stopped = cluster.History{Term: term, End: end}, true
	return s
}

func rebuilding(self cluster.MemberID, log cluster.Log, waits []cluster.MemberID, peers ...cluster.Status) founding.Knowledge {
	k := knowledge(self, founding.DayOne, peers...)
	k.Log, k.Place.Rebuild, k.Sources = log, lost("z"), []cluster.Source{place("s3://old", 6, 900)}
	k.Place.Rebuild.Answer.Waits = waits
	return k
}

// Each case is the shortest way to lose a confirmed write that the model finds without the rule it is named by.
func TestARebuildTakesTheFurthestHistoryInReach(t *testing.T) {
	half := func(k founding.Knowledge) founding.Knowledge {
		k.Place.Rebuild.Left.Before = append(k.Place.Rebuild.Left.Before, "half")
		k.Place.Rebuild.Left.From = append(k.Place.Rebuild.Left.From, cluster.Begun{Cluster: "half", Term: 7})
		return k
	}
	copied := answered("b", 8, 500)
	copied.Cluster, copied.Lineage = "half", cluster.Lineage{{Number: 7}, {Number: 8, At: 300}}
	behind := copied
	behind.Lineage = cluster.Lineage{{Number: 7}, {Number: 8, At: 90}}
	waiting := []cluster.MemberID{"a", "b"}
	runs := answered("b", 7, 200)
	runs.Stopped = false
	noEnd := rebuilding("d", cluster.Log{}, nil, answered("a", 7, 100), empty("e"), empty("f"))
	noEnd.Place.Rebuild = cluster.Rebuild{}
	noEnd.Place.Identity = lost().Left.Last
	noEnd.Place.Founded = cluster.Founded{Cluster: "old"}

	for name, tc := range map[string]struct {
		k    founding.Knowledge
		from string
	}{
		"endfirst: no end, no rebuild":                      {noEnd, ""},
		"wait: an undeclared machine does not answer":       {rebuilding("a", oldLog(7, 100), waiting, empty("d"), empty("e")), ""},
		"wait: a machine lost its disk after the answer":    {rebuilding("a", oldLog(7, 100), waiting, empty("b"), empty("d"), empty("e")), ""},
		"chooseafter: a machine did not read the end yet":   {rebuilding("a", oldLog(7, 100), waiting, runs, empty("d"), empty("e")), ""},
		"every machine read it, this one is furthest":       {rebuilding("a", oldLog(7, 300), waiting, answered("b", 7, 200), empty("d"), empty("e")), "a"},
		"every machine read it, another is furthest":        {rebuilding("a", oldLog(7, 100), waiting, answered("b", 7, 200), empty("d"), empty("e")), ""},
		"the storage reached further than any disk":         {rebuilding("d", cluster.Log{}, waiting, answered("a", 5, 100), answered("b", 5, 200), empty("e"), empty("f")), "s3://old"},
		"half: an earlier rebuild copied more":              {half(rebuilding("a", oldLog(7, 100), waiting, copied, empty("d"), empty("e"))), ""},
		"half: an earlier rebuild copied less":              {half(rebuilding("a", oldLog(7, 100), waiting, behind, empty("d"), empty("e"))), "a"},
		"a declared machine that came back is never used":   {rebuilding("a", oldLog(7, 100), nil, answered("z", 9, 900), empty("d"), empty("e")), "a"},
		"one machine of a half-built upgrade is never used": {rebuilding("a", oldLog(7, 100), nil, empty("d"), of("upgrade", "u"), empty("e")), "refused"},
		"too few empty disks":                               {rebuilding("a", oldLog(7, 300), waiting, answered("b", 7, 200), empty("d")), ""},
	} {
		got := steps(t, tc.k)
		claim, ok := got[len(got)-1].(founding.Claim)
		switch {
		case tc.from == "refused":
			only[founding.Refuse](t, got)
		case ok != (tc.from != "") || ok && (claim.Identity.From != tc.from || claim.Identity.Cluster != "new" || claim.Identity.TakesOver != "old" || !slices.Equal(claim.Identity.Declared, []cluster.MemberID{"z"})):
			t.Errorf("%s: %+v, want a birth from %q", name, got, tc.from)
		}
	}
}

// With every slot in use a rebuild of five begins smaller; waiting for a fifth empty disk would be for ever.
func TestARebuildBeginsWithTheSlotsThereAre(t *testing.T) {
	two := []cluster.MemberID{"a", "b"}
	for name, tc := range map[string]struct {
		source cluster.Source
		waits  []cluster.MemberID
		want   int
	}{
		"from one of two disks":  {disk("a", 7, 100), two, 4},
		"from the storage":       {place("s3://old", 7, 100), two, 4},
		"from the only disk":     {disk("a", 7, 100), two[:1], 4},
		"from nothing but files": {place("s3://old", 7, 100), nil, 5},
	} {
		if got := founding.Empties(5, tc.source, tc.waits); got != tc.want {
			t.Errorf("%s: %d empty disks, want %d", name, got, tc.want)
		}
	}
}

func lossOf(size int, answering ...founding.Disk) founding.Day {
	ids := []cluster.MemberID{"a", "b", "c", "d", "e"}[:size]
	birth := cluster.Identity{Cluster: "db", Founder: "a", Membership: members(ids...), TakesOver: "before"}
	d := founding.Day{
		Place:  cluster.PlaceState{Reachable: true, Identity: birth, Founded: cluster.Founded{Cluster: "db"}},
		Left:   cluster.Left{Last: birth, From: []cluster.Begun{{Cluster: "db"}}, Before: []cluster.ClusterID{"before", "db"}},
		Stored: []cluster.Source{{Place: "s3://db", Cluster: "db", History: cluster.History{Term: 3, End: 90}, Copy: cluster.Copy{Name: "copy"}}},
		Disks:  answering, Members: birth.Membership,
	}
	if len(answering) == 0 {
		d.Members = cluster.Membership{}
	}
	for _, disk := range answering {
		if disk.Status != nil {
			d.Serving = append(d.Serving, disk.Member)
		}
	}
	return d
}

func answering(id cluster.MemberID, term cluster.Term, end cluster.Position) founding.Disk {
	return founding.Disk{Member: id, Status: &cluster.Status{Member: id, Cluster: "db", TermAt: end - 10, History: cluster.History{Term: term, End: end}, Lineage: cluster.Lineage{{Number: term}}}}
}

func silent(id cluster.MemberID, late bool) founding.Disk {
	return founding.Disk{Member: id, Node: "node-" + string(id), Late: late}
}

// A missing question leaves a lost database down, and a wrong one can make a person give up a machine that holds the newest writes.
func TestEveryLossIsAskedAboutWithEveryMissingMachine(t *testing.T) {
	stays := founding.Disk{Member: "x", Status: &cluster.Status{Member: "x"}}
	handed := lossOf(3, silent("a", true), silent("b", true), answering("c", 3, 100))
	handed.Place.Founded, handed.Place.Identity.Cluster, handed.Place.Identity.Name = cluster.Founded{}, "half", "orders-2"
	handed.Left.Last.Cluster, handed.Away = "db", true
	handed.Beside = []founding.Disk{answering("k", 3, 100), silent("l", true)}
	unborn := lossOf(3, silent("a", true), answering("b", 3, 100))
	unborn.Place = cluster.PlaceState{Reachable: true, Rebuild: lost("c")}
	unborn.Place.Rebuild.Answer.Waits = []cluster.MemberID{"a", "b"}
	emptied := unborn
	emptied.Disks = []founding.Disk{{Member: "a", Status: &cluster.Status{Member: "a"}}, {Member: "b", Status: new(answered("b", 3, 100))}}
	unrepaired := lossOf(3, answering("a", 3, 100), answering("b", 3, 100))
	unrepaired.Unrepaired = []cluster.MemberID{"b"}
	retired := unrepaired
	retired.Retired = []cluster.MemberID{"c"}
	noStorage := lossOf(3)
	noStorage.Stored = nil

	for name, tc := range map[string]struct {
		day  founding.Day
		want string
	}{
		"1 copy, its machine is silent":                                 {lossOf(1, silent("a", true)), "a"},
		"1 copy, its machine is silent since a moment":                  {lossOf(1, silent("a", false)), ""},
		"1 copy, a new disk is there":                                   {lossOf(1, stays), ""},
		"3 copies, one is left":                                         {lossOf(3, answering("a", 3, 100)), "b c"},
		"3 copies, two are left":                                        {lossOf(3, answering("a", 3, 100), answering("b", 3, 100)), ""},
		"3 copies, nobody answers and every disk is gone":               {lossOf(3), "a b c"},
		"3 copies, new empty disks are in their place":                  {lossOf(3, answering("a", 3, 100), stays), "b c"},
		"3 copies, one is silent since a moment":                        {lossOf(3, answering("a", 3, 100), silent("b", false)), ""},
		"unknown: 3 copies, a disk nobody knows is silent too":          {lossOf(3, answering("a", 3, 100), silent("b", true), silent("data-9", true)), "b c data-9"},
		"5 copies, two are left":                                        {lossOf(5, answering("a", 3, 100), answering("b", 3, 100), silent("c", true)), "c d e"},
		"listhalf: handed over, and the next lost two before it opened": {handed, "a b l"},
		"reach: a rebuild that lost a machine it waits for":             {unborn, "a"},
		"reach: a machine that a rebuild waits for lost its disk":       {emptied, "a"},
		"it serves and cannot repair a disk":                            {unrepaired, "c"},
		"it serves and the missing one is given up already":             {retired, ""},
		"no copy and no disk is left":                                   {noStorage, ""},
	} {
		q, asks, _ := founding.Ask(tc.day)
		var missing []string
		for _, id := range q.Missing {
			missing = append(missing, string(id))
		}
		slices.Sort(missing)
		if got := strings.Join(missing, " "); asks != (tc.want != "") || asks && got != tc.want {
			t.Errorf("%s: asks %v about %q, want %q", name, asks, got, tc.want)
		}
		if asks && (strings.Count(q.String(), "recover: {") != 1 || !strings.Contains(q.String(), q.Lines()) || !strings.Contains(q.String(), "switch those machines off")) {
			t.Errorf("%s: %s", name, q)
		}
	}
}

// Rule code: an answer to an earlier question would give up machines that came back, and a code that moves by itself can never be answered.
func TestTheCodeChangesOnlyWhenTheDatabaseDid(t *testing.T) {
	code := func(d founding.Day) string {
		t.Helper()
		q, asks, why := founding.Ask(d)
		if !asks {
			t.Fatalf("not asked: %s", why)
		}
		return q.Code()
	}
	alone := func(change func(*founding.Day, *cluster.Status)) founding.Day {
		d := lossOf(3, answering("a", 3, 100), silent("b", true), silent("c", true))
		change(&d, d.Disks[0].Status)
		return d
	}
	first := code(alone(func(*founding.Day, *cluster.Status) {}))
	for name, change := range map[string]func(*founding.Day, *cluster.Status){
		"the survivor writes on alone":                   func(_ *founding.Day, s *cluster.Status) { s.History.End = 5000 },
		"the storage catches up":                         func(d *founding.Day, _ *cluster.Status) { d.Stored[0].History.End = 95 },
		"Kubernetes names the machines in another order": func(d *founding.Day, _ *cluster.Status) { slices.Reverse(d.Disks) },
		"a new empty disk appears": func(d *founding.Day, _ *cluster.Status) {
			d.Disks = append(d.Disks, founding.Disk{Member: "x", Status: &cluster.Status{Member: "x"}})
		},
		"a machine moves": func(d *founding.Day, _ *cluster.Status) { d.Disks[1].Node = "" },
	} {
		if got := code(alone(change)); got != first {
			t.Errorf("%s: the code went from %s to %s", name, first, got)
		}
	}
	for name, change := range map[string]func(*founding.Day, *cluster.Status){
		"a majority served again and its term start was repeated": func(_ *founding.Day, s *cluster.Status) { s.TermAt, s.History.End = 300, 400 },
		"another primary was elected":                             func(_ *founding.Day, s *cluster.Status) { s.History.Term = 4 },
		"a machine came back with more":                           func(d *founding.Day, _ *cluster.Status) { d.Disks[1] = answering("b", 3, 300); d.Serving = nil },
		"another machine is missing":                              func(d *founding.Day, _ *cluster.Status) { d.Disks = append(d.Disks, silent("data-9", true)) },
		"the members changed":                                     func(d *founding.Day, _ *cluster.Status) { d.Members = members("a", "b", "c", "f") },
		"a rebuild is current": func(d *founding.Day, _ *cluster.Status) {
			d.Place = cluster.PlaceState{Reachable: true, Rebuild: lost("z")}
			d.Place.Rebuild.Answer.Waits = []cluster.MemberID{"a", "b", "c"}
		},
	} {
		if got := code(alone(change)); got == first {
			t.Errorf("%s: the code stayed %s", name, got)
		}
	}
	empty := lossOf(3)
	stored := code(empty)
	empty.Disks, empty.Members = []founding.Disk{answering("x", 3, 90)}, members("a", "b", "c", "f", "g")
	if got := code(empty); got != stored {
		t.Errorf("a new disk was filled from the storage: the code went from %s to %s", stored, got)
	}
	empty.Disks, empty.Stored[0].History.End = nil, 200
	if got := code(empty); got == stored {
		t.Errorf("only the storage is left and a machine that runs stored more: the code stayed %s", got)
	}
}

// Its writes cannot be used, and giving them up without a word would lose them in silence.
func TestTheQuestionSaysWhenAHalfBuiltUpgradeIsAhead(t *testing.T) {
	for end, want := range map[cluster.Position]bool{0: false, 90: false, 200: true} {
		d := lossOf(3, answering("a", 3, 100))
		d.Left.Half = cluster.Half{Cluster: "upgrade", History: cluster.History{Term: 3, End: end}}
		if q, _, _ := founding.Ask(d); strings.Contains(q.String(), "upgrade holds writes up to") != want {
			t.Errorf("at %d: %s", end, q)
		}
	}
}

func TestAnAnswerThatDoesNotFitDoesNothingAndSaysWhy(t *testing.T) {
	q, _, _ := founding.Ask(lossOf(3, answering("a", 3, 100)))
	for name, tc := range map[string]struct {
		given founding.Given
		asks  bool
		says  string
	}{
		"no lines":                       {founding.Given{}, true, ""},
		"it fits":                        {founding.Given{Question: q.Code(), Lost: []string{"c", "b"}, By: "ops"}, true, ""},
		"lines of v0.2.6":                {founding.Given{Lost: []string{"b", "c"}, By: "ops"}, true, "no question's code"},
		"an older question":              {founding.Given{Question: "k7f2", Lost: []string{"b", "c"}, By: "ops"}, true, "the open one is " + q.Code()},
		"it names one that is not asked": {founding.Given{Question: q.Code(), Lost: []string{"a", "b", "c"}, By: "ops"}, true, "the question names b, c"},
		"nothing is asked":               {founding.Given{Question: q.Code(), Lost: []string{"b", "c"}, By: "ops"}, false, "no question " + q.Code() + " is open"},
	} {
		if got := q.Hear(tc.asks, tc.given); (got == "") != (tc.says == "") || !strings.Contains(got, tc.says) {
			t.Errorf("%s: %s", name, fmt.Sprintf("says %q, want %q", got, tc.says))
		}
	}
}
