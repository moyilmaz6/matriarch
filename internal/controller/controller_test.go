package controller

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"slices"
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
		c.judgeDay(&k, &badDay{}, seen.at)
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
	if !loss.Until.Equal(lost) || loss.Old != "c1" || !loss.Since.Equal(time.UnixMicro(5_000_000)) {
		t.Fatalf("until %v, old %s, since %v; want until %v, old c1, since the source's last shipping", loss.Until, loss.Old, loss.Since, lost)
	}
}

// A false question can make a person give up a working database, and a missing one leaves a lost database down.
func TestOnlyADatabaseThatLostItsMajorityAsksToBeRecovered(t *testing.T) {
	const old = time.Hour
	running := housekeeping.Pod{Exists: true, Started: true}
	unplaced := housekeeping.Slot{Disk: "d", Pod: housekeeping.Pod{Exists: true, Unplaced: "no room"}}
	silent := func(noted cluster.MemberID) housekeeping.Slot {
		return housekeeping.Slot{Disk: "d", Member: noted, Pod: running}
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
		slots := []housekeeping.Slot{{Disk: "d", Member: "a", Standing: primary, Pod: running}}
		if tc.exits {
			exits := answer("b", cluster.Standby)
			exits.Status.Exited = "FATAL"
			slots = append(slots, housekeeping.Slot{Disk: "d", Member: "b", Standing: exits, Pod: running})
		}
		slots = append(slots, tc.rest...)
		for _, declared := range []bool{false, true} {
			k, day, now := housekeeping.Knowledge{Members: 3}, badDay{}, time.Now()
			copy(k.Slots[:], slots)
			c := newCluster(rendered.Config{}, nil, nil, nil, nil, nil, slog.New(slog.DiscardHandler))
			c.seen.cfg.Timing.ReplaceAfter.Duration = old / 2
			for i := range slots {
				c.seen.claims[i] = kube.Claim{Meta: kube.Meta{Name: "d", Annotations: map[string]string{AnnotationUnansweredSince: now.Add(-tc.since).UTC().Format(time.RFC3339)}}}
			}
			running := cluster.ClusterID("c1")
			if declared {
				running = ""
				for _, id := range tc.members[1:] {
					k.Declared = append(k.Declared, id)
					day.declared = append(day.declared, founding.Declaration{Member: id, By: "ops"})
				}
			}
			c.watch.read = placeRead{places: placesOf(c.seen.cfg, running), at: now, withSources: true, place: cluster.PlaceState{Reachable: true, Identity: cluster.Identity{Cluster: "c1"}}}
			c.judgeDay(&k, &day, now)
			if asks := question(day) != ""; !declared && asks != tc.asks {
				t.Errorf("%s: asks %v, want %v: %s", name, asks, tc.asks, question(day))
			}
			if recovers := k.Recovery.Goes; declared && recovers != (len(tc.streaming) == 0) {
				t.Errorf("%s: declared lost, recovers %v while %v stream", name, recovers, tc.streaming)
			}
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

type configMapKube struct {
	Kubernetes
	written kube.ConfigMap
}

func (k *configMapKube) UpdateConfigMap(_ context.Context, cm kube.ConfigMap) error {
	k.written = cm
	return nil
}

// A rebuild cannot be undone, so no instance may hear of a declaration a person can still cancel.
func TestADeclarationReachesTheInstancesOnlyAfterItsWholeCountdown(t *testing.T) {
	before := config.Default()
	before.Name, before.New, before.Archive.Store = "orders", true, "s"
	declared := before
	declared.New, declared.Recover, declared.Archive.RestoreFrom = false, config.Recover{Lost: []string{"b", "c"}, By: "ops"}, []string{"s/c1"}
	other := declared
	other.Recover.Lost = []string{"b", "d"}
	at := func(seconds int) time.Time { return time.Unix(1_000_000+int64(seconds), 0) }
	type round struct {
		config    config.Config
		does      effect
		restarted bool
		at        int
		told      bool
		cutsOff   bool
	}
	for name, rounds := range map[string][]round{
		"left to run out":            {{declared, effectRebuild, false, 0, false, false}, {declared, effectRebuild, false, 59, false, false}, {declared, effectRebuild, false, 60, true, false}},
		"the operator restarts":      {{declared, effectRebuild, false, 0, false, false}, {declared, effectUnknown, true, 30, false, false}, {declared, effectRebuild, false, 59, false, false}, {declared, effectRebuild, false, 60, true, false}},
		"an answer is missed":        {{declared, effectRebuild, false, 0, false, false}, {declared, effectUnknown, false, 30, false, false}, {declared, effectUnknown, false, 60, false, false}, {declared, effectRebuild, false, 61, true, false}},
		"a member comes back":        {{declared, effectRebuild, false, 0, false, false}, {declared, effectNone, false, 30, false, false}, {declared, effectRebuild, false, 60, false, false}, {declared, effectRebuild, false, 119, false, false}, {declared, effectRebuild, false, 120, true, false}},
		"cancelled, then declared":   {{declared, effectRebuild, false, 0, false, false}, {before, effectRebuild, false, 30, false, false}, {declared, effectRebuild, false, 60, false, false}, {declared, effectRebuild, false, 119, false, false}},
		"another is declared":        {{declared, effectRebuild, false, 0, false, false}, {other, effectRebuild, false, 60, false, false}, {other, effectRebuild, false, 119, false, false}},
		"a disk is given up":         {{declared, effectCutOff, false, 0, false, false}, {declared, effectCutOff, false, 59, false, false}, {declared, effectCutOff, false, 60, false, true}},
		"then a rebuild is possible": {{declared, effectCutOff, false, 0, false, false}, {declared, effectRebuild, false, 60, false, false}, {declared, effectRebuild, false, 119, false, false}},
	} {
		first := objects{n: 1, last: render(before, 1, objects{}, marks{}, ""), cm: &kube.ConfigMap{}}
		for _, r := range rounds {
			k := &configMapKube{written: *first.cm}
			c := &Controller{kube: k, runs: map[string]*Cluster{"orders": {declaredDoes: r.does}}}
			if r.restarted {
				c.runs = nil
			}
			d, err := c.declaration(t.Context(), r.config, first, at(r.at))
			if err != nil {
				t.Fatal(err)
			}
			if told := len(d.runs.Recover.Lost) > 0; told != r.told || d.cutsOff != r.cutsOff {
				t.Errorf("%s: after %d s, told %v and cuts off %v; want %v and %v", name, r.at, told, d.cutsOff, r.told, r.cutsOff)
			}
			first.cm = &k.written
		}
	}
}
