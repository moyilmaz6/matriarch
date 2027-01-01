package controller

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/founding"
	"github.com/moyilmaz6/matriarch/internal/housekeeping"
	"github.com/moyilmaz6/matriarch/internal/kube"
	"github.com/moyilmaz6/matriarch/internal/rendered"
	"github.com/moyilmaz6/matriarch/internal/report"
)

func TestHolds(t *testing.T) {
	members, err := cluster.NewMembership("a", "b", "c", "old")
	if err != nil {
		t.Fatal(err)
	}
	removal, err := cluster.Remove(members, "old")
	if err != nil {
		t.Fatal(err)
	}
	removed := removal.Change.To
	answer := func(id cluster.MemberID, members cluster.Membership) *cluster.StatusAnswer {
		return &cluster.StatusAnswer{Status: cluster.Status{Member: id}, Membership: members}
	}
	erase := housekeeping.Take{Act: cluster.Act{Kind: cluster.EraseDisk, Member: "old"}, Slot: 2}
	aside := housekeeping.Take{Act: cluster.Act{Kind: cluster.RemoveMember, Member: "old"}, Slot: 2}
	stop := housekeeping.Take{Act: cluster.Act{Kind: cluster.StopMember, Member: "a"}, Slot: 0}
	for name, tc := range map[string]struct {
		take housekeeping.Take
		now  *cluster.StatusAnswer
		want slotAct
	}{
		"erase, silent":               {erase, nil, refuseSlot},
		"erase, another identity":     {erase, answer("new", removed), refuseSlot},
		"erase, no identity yet":      {erase, answer("", removed), refuseSlot},
		"erase, the same":             {erase, answer("old", removed), eraseSlot},
		"set aside, silent":           {aside, nil, setSlotAside},
		"set aside, the same":         {aside, answer("old", removed), setSlotAside},
		"set aside, another identity": {aside, answer("new", removed), refuseSlot},
		"set aside, no identity yet":  {aside, answer("", removed), refuseSlot},
		"stop, silent":                {stop, nil, stopSlot},
		"stop, the same":              {stop, answer("a", removed), stopSlot},
		"stop, another identity":      {stop, answer("b", removed), refuseSlot},
		"stop, no identity yet":       {stop, answer("", removed), refuseSlot},
	} {
		if got := onYes(tc.take, tc.now); got != tc.want {
			t.Errorf("%s: onYes = %v, want %v", name, got, tc.want)
		}
	}
	as := func(id cluster.MemberID, role cluster.Role) *cluster.StatusAnswer {
		return &cluster.StatusAnswer{Status: cluster.Status{Member: id, Role: role}}
	}
	for name, tc := range map[string]struct {
		replica bool
		saw     cluster.MemberID
		now     *cluster.StatusAnswer
		want    bool
	}{
		"replica, silent":               {true, "r", nil, true},
		"replica, the same":             {true, "r", as("r", cluster.Standby), true},
		"replica, never heard, any one": {true, "", as("x", cluster.Standby), true},
		"replica, another identity":     {true, "r", as("x", cluster.Standby), false},
		"joining, silent":               {false, "d", nil, true},
		"joining, the same":             {false, "d", as("d", cluster.Standby), true},
		"joining, as a member held":     {false, "", as("a", cluster.Standby), false},
		"joining, as a member removed":  {false, "", as("old", cluster.Standby), false},
		"joining, another identity":     {false, "d", as("e", cluster.Standby), false},
	} {
		if got := unadmittedStill(housekeeping.EraseUnadmitted{Slot: 1, Replica: tc.replica, Member: tc.saw}, tc.now, removed); got != tc.want {
			t.Errorf("%s: unadmittedStill = %v, want %v", name, got, tc.want)
		}
	}
}

type deleteKube struct {
	Kubernetes
	deleted []string
}

func (k *deleteKube) DeletePod(_ context.Context, name, _ string, _ bool) error {
	k.deleted = append(k.deleted, name)
	return nil
}

func (k *deleteKube) DeleteClaim(_ context.Context, name, _ string) error {
	k.deleted = append(k.deleted, name)
	return nil
}

func TestAnEraseRefusesAnotherClaim(t *testing.T) {
	mounting := func(claim string) kube.Pod {
		return kube.Pod{Meta: kube.Meta{Name: "db-slot-2", UID: "p"}, Spec: kube.PodSpec{Volumes: []kube.Volume{{Name: "data", PersistentVolumeClaim: &kube.ClaimVolume{ClaimName: claim}}}}}
	}
	for name, tc := range map[string]struct {
		seated, mounted, decided string
		refused                  bool
	}{
		"the claim decided for":  {"disk-old", "disk-old", "disk-old", false},
		"a pod on another claim": {"disk-old", "disk-new", "disk-old", true},
		"another claim seated":   {"disk-new", "disk-new", "disk-old", true},
	} {
		recorded := &deleteKube{}
		c := newCluster(rendered.Config{}, nil, recorded, nil, nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
		c.seen.claims[2] = kube.Claim{Meta: kube.Meta{Name: tc.seated, UID: "c"}}
		c.seen.pods[2] = mounting(tc.mounted)
		err := c.erase(t.Context(), 2, false, tc.decided, false)
		if refused := err != nil; refused != tc.refused || refused && len(recorded.deleted) > 0 {
			t.Errorf("%s: err %v, deleted %v; want refused %v and nothing deleted when refused", name, err, recorded.deleted, tc.refused)
		}
	}
}

type lossPlace struct {
	Place
	exists bool
	bodies [][]byte
}

func (a *lossPlace) State(context.Context) (cluster.PlaceState, error) {
	return cluster.PlaceState{Reachable: true, Identity: cluster.Identity{Cluster: "c2", FromCluster: "c1", From: "old", TakesOver: "c1", Declared: []cluster.MemberID{"y", "z"}}, Founded: cluster.Founded{Cluster: "c2"}}, nil
}

func (a *lossPlace) Sources(context.Context, cluster.Moment) ([]cluster.Source, error) {
	return []cluster.Source{{Place: "old", Cluster: "c1", ShippedAt: 5_000_000}}, nil
}

func (a *lossPlace) Stopped(context.Context, cluster.ClusterID) (cluster.Stopped, error) {
	return cluster.Stopped{Answer: cluster.LossAnswer{By: "ops"}}, nil
}

func (a *lossPlace) KeepLoss(_ context.Context, body []byte) (bool, error) {
	if a.exists {
		return false, nil
	}
	a.exists, a.bodies = true, append(a.bodies, body)
	return true, nil
}

type eventKube struct {
	Kubernetes
	events []kube.Event
}

func (k *eventKube) ListClaims(context.Context, kube.Labels) ([]kube.Claim, error) { return nil, nil }

func (k *eventKube) CreateEvent(_ context.Context, e kube.Event) error {
	k.events = append(k.events, e)
	return nil
}

func TestLossIsWrittenOnceWithTheOldClustersUntil(t *testing.T) {
	ids, err := cluster.NewMembership("x", "y", "z")
	if err != nil {
		t.Fatal(err)
	}
	primaryOf := func(c cluster.ClusterID) housekeeping.Knowledge {
		var k housekeeping.Knowledge
		k.Slots[0].Standing = &cluster.StatusAnswer{Status: cluster.Status{Member: "x", Cluster: c, Role: cluster.Primary, History: cluster.History{Term: 1}}, Membership: ids}
		return k
	}
	store, events := &lossPlace{}, &eventKube{}
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	c := newCluster(rendered.Config{}, nil, events, store, nil, nil, quiet)
	lost := time.Unix(100, 0)
	for _, seen := range []struct {
		at time.Time
		of cluster.ClusterID
	}{{lost, "c1"}, {lost.Add(time.Hour), "c2"}} {
		k := primaryOf(seen.of)
		c.judgeDay(&k, &judged{}, seen.at)
	}
	founded := primaryOf("c2")
	c.watch.read.place, _ = store.State(t.Context())
	for range 2 {
		if err := c.keepLoss(t.Context(), founded); err != nil {
			t.Fatal(err)
		}
	}
	restarted := newCluster(rendered.Config{}, nil, events, store, nil, nil, quiet)
	restarted.watch.read.place, _ = store.State(t.Context())
	if err := restarted.keepLoss(t.Context(), founded); err != nil {
		t.Fatal(err)
	}
	if len(store.bodies) != 1 || len(events.events) != 1 || events.events[0].Reason != report.ReasonLoss {
		t.Fatalf("written %d times, said %+v; want once each", len(store.bodies), events.events)
	}
	var loss report.Loss
	if err := json.Unmarshal(store.bodies[0], &loss); err != nil {
		t.Fatal(err)
	}
	if !loss.Until.Equal(lost) || loss.Old != "c1" || loss.Declared[0] != (report.Declaration{Member: "y", By: "ops"}) || !loss.Since.Equal(time.UnixMicro(5_000_000)) {
		t.Fatalf("until %v, old %s, since %v; want until %v, old c1, since the source's last shipping", loss.Until, loss.Old, loss.Since, lost)
	}
}

type lostPlace struct {
	Place
	line    []cluster.Identity
	pending cluster.Rebuild
	held    []cluster.Source
	ends    []cluster.Stopped
	chosen  []cluster.ClusterID
	err     error
}

func (p *lostPlace) Holds(context.Context, cluster.ClusterID) (cluster.Holds, error) {
	return cluster.Holds{}, p.err
}

func (p *lostPlace) Choose(_ context.Context, _ *cluster.Ambiguous, which cluster.ClusterID, _ cluster.LossAnswer) error {
	p.chosen = append(p.chosen, which)
	return nil
}

func (p *lostPlace) Reach(_ context.Context, line []cluster.Identity) (cluster.PlaceState, cluster.Left, []cluster.Source, error) {
	last := line[len(line)-1]
	state := cluster.PlaceState{Reachable: true, Identity: last, Founded: cluster.Founded{Cluster: last.Cluster}}
	if last.Name == "orders-2" {
		state.Founded = cluster.Founded{}
	}
	left := cluster.Left{Last: line[0], From: []cluster.Begun{{Cluster: line[0].Cluster}}}
	for _, b := range line {
		left.Before = append(left.Before, b.Cluster)
	}
	return state, left, p.held, p.err
}

func (p *lostPlace) Stop(_ context.Context, end cluster.Stopped) error {
	p.ends = append(p.ends, end)
	return nil
}

func seenBy(t *testing.T, name string, size int, of cluster.ClusterID, since time.Time, now time.Time, slots ...housekeeping.Slot) *Cluster {
	t.Helper()
	k, day := housekeeping.Knowledge{Members: size}, judged{}
	copy(k.Slots[:], slots)
	c := newCluster(rendered.Config{Config: config.Config{Name: name}}, nil, nil, nil, nil, nil, slog.New(slog.DiscardHandler))
	c.seen.cfg.Timing.ReplaceAfter.Duration = 30 * time.Minute
	for i := range slots {
		c.seen.claims[i] = kube.Claim{Meta: kube.Meta{Name: slots[i].Disk, Annotations: map[string]string{AnnotationUnansweredSince: since.UTC().Format(time.RFC3339)}}}
	}
	c.judgeDay(&k, &day, now)
	c.looked = &looked{view: housekeeping.Look(k), disks: day.disks, whole: k.Whole}
	return c
}

func lostWith(cs ...*Cluster) (*Controller, *lostPlace, line) {
	store := &lostPlace{held: []cluster.Source{{Place: "s/c1", Cluster: "c1", History: cluster.History{Term: 1, End: 50}, Copy: cluster.Copy{Name: "copy"}}}}
	c := &Controller{cfg: config.Config{Name: "orders"}, store: store, runs: map[string]*Cluster{}}
	for _, run := range cs {
		c.runs[run.cfg.Name] = run
	}
	return c, store, line{serving: 1, last: 1, chain: []cluster.Identity{{Cluster: "c1", Name: "orders", Founder: "a"}}}
}

// A false question can make a person give up a working database, and a missing one leaves a lost database down.
func TestOnlyADatabaseThatLostItsMajorityAsksToBeRecovered(t *testing.T) {
	const old = time.Hour
	running := housekeeping.Pod{Exists: true, Started: true}
	unplaced := housekeeping.Slot{Disk: "u", Pod: housekeeping.Pod{Exists: true, Unplaced: "no room"}}
	silent := func(noted cluster.MemberID) housekeeping.Slot {
		return housekeeping.Slot{Disk: "data-" + string(noted), Member: noted, Pod: running}
	}
	for name, tc := range map[string]struct {
		members   []cluster.MemberID
		streaming []cluster.MemberID
		exits     bool
		rest      []housekeeping.Slot
		since     time.Duration
		asks      bool
	}{
		"a new member streams before it is heard, while another exits": {[]cluster.MemberID{"a", "b", "new"}, []cluster.MemberID{"new"}, true, []housekeeping.Slot{silent("")}, 0, false},
		"a new member is not heard and no stream is seen":              {[]cluster.MemberID{"a", "b", "new"}, nil, true, []housekeeping.Slot{silent("")}, 0, false},
		"both standbys stream but only the operator cannot reach them": {[]cluster.MemberID{"a", "b", "c"}, []cluster.MemberID{"b", "c"}, false, []housekeeping.Slot{silent("b"), silent("c")}, old, false},
		"both standbys are silent":                                     {[]cluster.MemberID{"a", "b", "c"}, nil, false, []housekeeping.Slot{silent("b"), silent("c")}, old, true},
		"both standbys are lost and nothing can be placed":             {[]cluster.MemberID{"a", "b", "c"}, nil, false, []housekeeping.Slot{unplaced, unplaced}, 0, true},
		"a new member stays unheard and does not stream":               {[]cluster.MemberID{"a", "b", "new"}, nil, true, []housekeeping.Slot{silent("")}, old, true},
	} {
		ids, err := cluster.NewMembership(tc.members...)
		if err != nil {
			t.Fatal(err)
		}
		answer := func(id cluster.MemberID, role cluster.Role) *cluster.StatusAnswer {
			return &cluster.StatusAnswer{Status: cluster.Status{Member: id, Cluster: "c1", Role: role, History: cluster.History{Term: 1, End: 100}}, Membership: ids}
		}
		primary := answer("a", cluster.Primary)
		primary.Streaming = tc.streaming
		slots := []housekeeping.Slot{{Disk: "data-a", Member: "a", Standing: primary, Pod: running}}
		if tc.exits {
			exits := answer("b", cluster.Standby)
			exits.Status.Exited = "FATAL"
			slots = append(slots, housekeeping.Slot{Disk: "data-b", Member: "b", Standing: exits, Pod: running})
		}
		now := time.Now()
		c, _, at := lostWith(seenBy(t, "orders", 3, "c1", now.Add(-tc.since), now, append(slots, tc.rest...)...))
		r, err := c.recovery(t.Context(), c.cfg, founding.Given{}, at, now)
		if err != nil {
			t.Fatal(err)
		}
		if asks := r.asks != ""; asks != tc.asks {
			t.Errorf("%s: asks %v, want %v: %s", name, asks, tc.asks, r.asks)
		}
	}
}

func TestSilenceIsTimedFromItsLastStart(t *testing.T) {
	c := newCluster(rendered.Config{}, nil, nil, nil, nil, nil, slog.New(slog.DiscardHandler))
	c.seen.cfg.Timing.ReplaceAfter.Duration = time.Minute
	claim, start := kube.Claim{Meta: kube.Meta{Name: "disk"}}, time.Unix(0, 0)
	for _, round := range []struct {
		after        time.Duration
		silent, past bool
	}{{0, true, false}, {59 * time.Second, true, false}, {70 * time.Second, false, false}, {80 * time.Second, true, false}, {139 * time.Second, true, false}, {140 * time.Second, true, true}} {
		c.seen.marks = nil
		if past := c.past(claim, AnnotationSilentSince, round.silent, start.Add(round.after)); past != round.past {
			t.Fatalf("after %v past is %v, want %v", round.after, past, round.past)
		}
		if m := c.seen.marks["disk"]; m != nil {
			claim.Meta = m.want
		}
	}
}

func TestNoKeyIsFreeWhileAnAgentMaySealWithIt(t *testing.T) {
	answer := func(first string, with ...string) *cluster.StatusAnswer {
		return &cluster.StatusAnswer{FirstKey: first, SealingWith: with}
	}
	for name, tc := range map[string]struct {
		standing []*cluster.StatusAnswer
		want     []string
	}{
		"every agent seals with the new key": {[]*cluster.StatusAnswer{answer("new"), answer("new", "new")}, []string{"old"}},
		"a write in flight seals with it":    {[]*cluster.StatusAnswer{answer("new"), answer("new", "old")}, nil},
		"an agent's first key is another":    {[]*cluster.StatusAnswer{answer("new"), answer("old")}, nil},
		"an agent cannot read its key file":  {[]*cluster.StatusAnswer{answer("new"), answer("")}, nil},
		"an agent does not answer":           {[]*cluster.StatusAnswer{answer("new"), nil}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			if got := freeKeys("new", []string{"old"}, tc.standing); !slices.Equal(got, tc.want) {
				t.Fatalf("free %v, want %v", got, tc.want)
			}
		})
	}
}

// A rebuild cannot be undone, so nothing is written before a person had the whole time to take the answer back.
func TestAnAnswerCountsOnlyAfterItsPauseAndForTheCurrentDatabase(t *testing.T) {
	now := time.Now()
	abc, err := cluster.NewMembership("a", "b", "c")
	if err != nil {
		t.Fatal(err)
	}
	survivor := housekeeping.Slot{Disk: "data-a", Member: "a", Pod: housekeeping.Pod{Exists: true, Started: true}, Standing: &cluster.StatusAnswer{
		Status: cluster.Status{Member: "a", Cluster: "c1", History: cluster.History{Term: 1, End: 100}, TermAt: 60}, Membership: abc,
	}}
	silent := housekeeping.Slot{Disk: "data-k", Member: "k", Pod: housekeeping.Pod{Exists: true, Started: true}}
	u := config.Config{Name: "orders"}
	u.Timing.RecoverAfter.Duration = time.Minute
	start := func(upgrading bool) (*Controller, *lostPlace, line) {
		runs := []*Cluster{seenBy(t, "orders", 3, "c1", now.Add(-time.Hour), now, survivor)}
		if upgrading {
			runs = append(runs, seenBy(t, "orders-2", 3, "c2", now.Add(-time.Hour), now, silent))
		}
		c, store, at := lostWith(runs...)
		if upgrading {
			half := cluster.Identity{Cluster: "c2", Name: "orders-2", Founder: "k", FromCluster: "c1", Follows: true, Membership: abc}
			at.chain, at.named = append(at.chain, half), 2
		}
		return c, store, at
	}
	answerTo := func(c *Controller, at line) founding.Given {
		t.Helper()
		r, err := c.recovery(t.Context(), u, founding.Given{}, at, now)
		if err != nil {
			t.Fatal(err)
		}
		given := founding.Given{By: "ops"}
		_, rest, _ := strings.Cut(r.asks, `{question: "`)
		given.Question, rest, _ = strings.Cut(rest, `", lost: ["`)
		rest, _, _ = strings.Cut(rest, `"]`)
		given.Lost = strings.Split(rest, `", "`)
		return given
	}
	type round struct {
		after            int
		lines, restarted bool
		ended            bool
	}
	heard := func(answers bool) *Cluster {
		standing := survivor
		if !answers {
			standing.Standing = nil
		}
		return seenBy(t, "orders", 3, "c1", now, now, standing)
	}
	for name, tc := range map[string]struct {
		upgrading bool
		older     bool
		misses    bool
		rounds    []round
		ends      cluster.ClusterID
	}{
		"left to run out":              {rounds: []round{{0, true, false, false}, {59, true, false, false}, {60, true, false, true}}, ends: "c1"},
		"the lines are removed":        {rounds: []round{{0, true, false, false}, {59, false, false, false}, {60, true, false, false}, {119, true, false, false}}},
		"the survivor misses a round":  {misses: true, rounds: []round{{0, true, false, false}, {59, true, false, false}, {60, true, false, true}}, ends: "c1"},
		"the operator restarts":        {rounds: []round{{0, true, false, false}, {30, true, true, false}, {60, true, false, false}, {90, true, false, true}}, ends: "c1"},
		"code: an older question":      {older: true, rounds: []round{{0, true, false, false}, {300, true, false, false}}},
		"reach: the next one was lost": {upgrading: true, rounds: []round{{0, true, false, false}, {60, true, false, true}}, ends: "c2"},
	} {
		c, store, at := start(tc.upgrading)
		given := answerTo(c, at)
		if tc.older {
			given.Question = "k7f2"
		}
		for _, r := range tc.rounds {
			if r.restarted {
				c.pause = pause{}
			}
			lines := founding.Given{}
			if r.lines {
				lines = given
			}
			if tc.misses {
				whole := c.runs
				c.runs = map[string]*Cluster{"orders": heard(false)}
				if got, err := c.recovery(t.Context(), u, lines, at, now.Add(time.Duration(r.after)*time.Second)); err != nil || got.ended || got.asks+got.note == "" || strings.Contains(got.note, "nothing") {
					t.Errorf("%s, after %d s: %+v %v, want nothing to change", name, r.after, got, err)
				}
				c.runs = whole
			}
			got, err := c.recovery(t.Context(), u, lines, at, now.Add(time.Duration(r.after)*time.Second))
			if err != nil || got.ended != r.ended || got.ended != (len(store.ends) > 0) {
				t.Errorf("%s, after %d s: %+v %v, want an end %v", name, r.after, got, err, r.ended)
			}
			if got.asks == "" && !got.ended {
				t.Errorf("%s, after %d s: nothing is said", name, r.after)
			}
		}
		if tc.ends == "" {
			continue
		}
		end := store.ends[0]
		if end.Cluster != tc.ends || end.HandedTo != after(tc.ends) || end.Answer.By != "ops" || end.Answer.Name != "orders" || end.Answer.Question != given.Question || !slices.Equal(end.Answer.Waits, []cluster.MemberID{"a"}) || end.History.End != 100 {
			t.Errorf("%s: the end is %+v", name, end)
		}
	}

	c, store, at := start(false)
	given := answerTo(c, at)
	store.err = cluster.ErrUnreachable
	if _, err := c.recovery(t.Context(), u, given, at, now.Add(time.Hour)); err == nil || len(store.ends) > 0 {
		t.Errorf("the storage cannot be read: %v, ends %+v", err, store.ends)
	}
}

// Taking the wrong one of two databases gives up everything the right one confirmed.
func TestOnlyAPersonSaysWhichOfTwoDatabasesIsTheCurrentOne(t *testing.T) {
	a := &cluster.Ambiguous{Name: "orders", After: "a", Could: []cluster.ClusterID{"b", "c"}}
	u := config.Config{Name: "orders"}
	u.Timing.RecoverAfter.Duration = time.Minute
	c, store, _ := lostWith()
	hear := func(question string) string {
		t.Helper()
		u.Recover = config.Recover{Question: question, By: "ops"}
		if err := c.ambiguous(t.Context(), u, "", a); err != nil {
			t.Fatal(err)
		}
		return c.choice
	}
	_, rest, _ := strings.Cut(hear(""), `for c, `)
	_, rest, _ = strings.Cut(rest, `{question: "`)
	code, _, _ := strings.Cut(rest, `"`)
	slices.Reverse(a.Could)
	if says := hear("k7f2"); !strings.Contains(says, code) || !strings.Contains(says, "none of these questions is k7f2") || len(store.chosen) > 0 {
		t.Errorf("a code of neither: %s, chosen %v", says, store.chosen)
	}
	if says := hear(code); !strings.Contains(says, "database c is the current one") || len(store.chosen) > 0 {
		t.Errorf("before the pause is over: %s, chosen %v", says, store.chosen)
	}
	c.pause.since = c.pause.since.Add(-time.Minute)
	if hear(code); !slices.Equal(store.chosen, []cluster.ClusterID{"c"}) {
		t.Errorf("chosen %v, want c", store.chosen)
	}
}
