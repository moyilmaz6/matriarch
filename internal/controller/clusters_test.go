package controller

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/housekeeping"
	"github.com/moyilmaz6/matriarch/internal/rendered"
)

// Keeping a build that cannot be finished holds an upgrade up for ever, and removing one the old database handed over to loses the database.
func TestABuildIsReplacedWhenItCannotBeFinishedAndKeptOnceItMayServe(t *testing.T) {
	u := config.Default()
	u.Name, u.New, u.Archive.Store, u.Instances, u.Postgres.Image = "orders", true, "s", 3, "pg:18"
	serves := &cluster.StatusAnswer{Serves: true}
	handed := &cluster.StatusAnswer{Number: 2, Follows: cluster.Follows{Cluster: "b", Name: "orders-2"}}
	birth := cluster.Identity{Name: "orders-2", Cluster: "b", FromCluster: "a", Follows: true, Major: 18}
	const keeps, replaces, waits = "keeps", "replaces", "waits"
	for name, tc := range map[string]struct {
		current cluster.ClusterID
		old     *cluster.StatusAnswer
		build   *Cluster
		named   int
		image   string
		want    string
	}{
		"it is being built": {"a", serves, &Cluster{}, 0, "pg:18", keeps},
		"its source was rebuilt and is not current any more":    {"c", serves, &Cluster{}, 0, "pg:18", replaces},
		"its founding gave up":                                  {"a", serves, &Cluster{gaveUp: "its slot is gone"}, 0, "pg:18", replaces},
		"it lost its founder":                                   {"a", serves, &Cluster{stranded: []string{"x"}}, 0, "pg:18", replaces},
		"the config goes back":                                  {"a", serves, &Cluster{}, 0, "pg:17", replaces},
		"it lost its founder and the old one is silent":         {"a", nil, &Cluster{stranded: []string{"x"}}, 0, "pg:18", waits},
		"it lost its founder and the old one is closed":         {"a", &cluster.StatusAnswer{}, &Cluster{stranded: []string{"x"}}, 0, "pg:18", waits},
		"the old one says it handed over":                       {"a", handed, &Cluster{}, 0, "pg:17", keeps},
		"the old one's end names it, and it lost its founder":   {"a", nil, &Cluster{stranded: []string{"x"}}, 2, "pg:18", keeps},
		"the old one's end names it, and the config is changed": {"a", nil, &Cluster{}, 2, "pg:17", keeps},
	} {
		t.Run(name, func(t *testing.T) {
			u := u
			u.Postgres.Image = tc.image
			old := &Cluster{heard: tc.old}
			old.watch.running = tc.current
			c := &Controller{cfg: u, now: u, runs: map[string]*Cluster{"orders": old, "orders-2": tc.build}, store: storedBirths{births: map[cluster.ClusterID]cluster.Identity{"a": {Cluster: "a", Major: 17}, "c": {Cluster: "c", Major: 17}}}}
			c.probes.majors = map[string]int{"pg:17": 17, "pg:18": 18}
			clusters := map[int]objects{}
			for n, image := range map[int]string{1: "pg:17", 2: "pg:18"} {
				clusters[n] = objects{n: n, name: config.ClusterName("orders", n), pods: 3, ran: true, image: image, last: rendered.Config{Config: u}}
			}
			st, err := c.decide(t.Context(), u, clusters, line{serving: 1, named: tc.named, births: map[int]cluster.Identity{2: birth}})
			if err != nil {
				t.Fatal(err)
			}
			_, runs := st.runs[2]
			_, removed := st.remove[2]
			said := st.parts[1].held != "" || len(st.parts[1].asks) > 0
			if runs != (tc.want != replaces) || removed == runs || said != (tc.want == waits) {
				t.Fatalf("runs %v, removed %v (%s), says %q %q; want it to be %s", runs, removed, st.remove[2].why, st.parts[1].held, st.parts[1].asks, tc.want)
			}
		})
	}
}

// A lower number does not say that a database ended: v0.2.6 could rebuild an old one beside the newest. And a new one still needs the old one until it serves.
func TestAnOldDatabaseIsRemovedOnlyOnceItEndedAndTheNewestServes(t *testing.T) {
	u := config.Default()
	u.Name, u.Archive.Store, u.Instances, u.Postgres.Image = "orders", "s", 3, "pg:18"
	a, b, r := cluster.Identity{Cluster: "a"}, cluster.Identity{Cluster: "b", Name: "orders-2"}, cluster.Identity{Cluster: "r", TakesOver: "a"}
	for name, tc := range map[string]struct {
		at             line
		serves         bool
		removes, tells bool
	}{
		"it ended":                      {line{births: map[int]cluster.Identity{1: a, 2: b}}, true, true, false},
		"the newest does not serve yet": {line{births: map[int]cluster.Identity{1: a, 2: b}}, false, false, false},
		"it took writes, no end":        {line{births: map[int]cluster.Identity{1: r, 2: b}, beside: map[int]cluster.ClusterID{1: "r"}}, true, false, true},
		"its birth cannot be read":      {line{births: map[int]cluster.Identity{1: {}, 2: b}}, true, false, true},
	} {
		tc.at.serving, tc.at.chain = 2, []cluster.Identity{a, b}
		c := &Controller{cfg: u, now: u, runs: map[string]*Cluster{"orders-2": {heard: &cluster.StatusAnswer{Serves: tc.serves}}}, store: storedBirths{births: map[cluster.ClusterID]cluster.Identity{"a": a, "b": b}}}
		c.probes.majors = map[string]int{"pg:18": 18}
		clusters := map[int]objects{}
		for n := range 2 {
			clusters[n+1] = objects{n: n + 1, name: config.ClusterName("orders", n+1), pods: 3, ran: true, image: "pg:18", last: rendered.Config{Config: u}}
		}
		st, err := c.decide(t.Context(), u, clusters, tc.at)
		if err != nil {
			t.Fatal(err)
		}
		if _, removed := st.remove[1]; removed != tc.removes || (st.parts[2].held != "") != tc.tells {
			t.Errorf("%s: removed %v, says %q; want it removed: %v", name, removed, st.parts[2].held, tc.removes)
		}
	}
}

// During an update the pods of v0.2.6 read what this version renders. They refuse a field they do not know, and the lines of an old recovery tell them which database they are.
func TestPodsOfV026GoOnWithTheConfigThisVersionRenders(t *testing.T) {
	const v026 = `{"name":"db","endpoint":"db","new":false,"instances":3,"recover":{"lost":["b","c"],"by":"ops"},"postgres":{"image":"postgres:19.0","storage":"10Gi","storageClass":"","cpu":"1","memory":"2Gi","settings":null,"extensions":null},"archive":{"store":"http://s3.test/bucket","restoreFrom":["http://s3.test/bucket/0123456789abcdef0123456789abcdef"],"restoreUntil":"0001-01-01T00:00:00Z","copyEvery":"24h0m0s","keep":"168h0m0s","hold":"3Gi","credentials":"","key":"k","authority":""},"reads":{"maxLag":"10s"},"replica":{"instances":0,"endpoint":"","writeName":""},"timing":{"primaryLost":"4s","replaceAfter":"30m0s","rebuildEvery":"168h0m0s"},"app":{"passwordSecret":"p"},"certificates":{"issuer":{"name":"i","kind":"Issuer"}},"kubernetes":{"namespace":"","image":"","spreadOver":"topology.kubernetes.io/zone","serviceAccountName":""},"members":"db-members","change":{"built":false,"follows":"","followsMembers":"","takesOver":"","countImage":"","stop":false}}`
	r, err := rendered.Parse([]byte(v026))
	if err != nil {
		t.Fatal(err)
	}
	u := r.Config
	u.New, u.Recover, u.Archive.RestoreFrom, u.Timing.RecoverAfter = true, config.Recover{}, nil, config.Duration{Duration: time.Minute}
	ours, err := json.Marshal(render(u, 1, objects{last: r}, marks{}, ""))
	if err != nil {
		t.Fatal(err)
	}
	if string(ours) != v026 {
		t.Fatalf("this version renders\n%s\nand v0.2.6 rendered\n%s", ours, v026)
	}
}

type storedBirths struct {
	Place
	births map[cluster.ClusterID]cluster.Identity
}

func (s storedBirths) Identity(_ context.Context, id cluster.ClusterID) (cluster.Identity, error) {
	return s.births[id], nil
}

// A wrong number runs an old database's disks in place of the current one's.
func TestABirthIsFoundUnderItsNumberWithOrWithoutItsName(t *testing.T) {
	u := config.Default()
	u.Name, u.Archive.Store = "orders", "s"
	got := numbered(u, map[string]cluster.Identity{
		"first":             {Cluster: "a", Endpoint: "orders"},
		foundingMark(u, 2):  {Cluster: "b", Endpoint: "orders", Follows: true},
		foundingMark(u, 4):  {Cluster: "d", Endpoint: "orders", Name: "orders-4"},
		"another database":  {Cluster: "x", Endpoint: "orders-5", Name: "orders-5"},
		"another database2": {Cluster: "y", Endpoint: "stock", Name: "stock-3"},
	}, nil)
	if len(got) != 2 || got[2].Cluster != "b" || got[4].Cluster != "d" {
		t.Fatalf("numbered %v", got)
	}
	at := line{births: got}
	for want, birth := range map[int]cluster.Identity{
		1: {Cluster: "r", Endpoint: "orders", TakesOver: "a", Declared: []cluster.MemberID{"m"}},
		2: {Cluster: "b"},
		4: {Cluster: "d", Name: "orders-4"},
	} {
		if n := at.number("orders", birth); n != want {
			t.Errorf("%s is number %d, want %d", birth.Cluster, n, want)
		}
	}
}

// Giving up a build that lost nothing builds databases without end.
func TestABuildIsStrandedOnlyByMachinesOfItsOwn(t *testing.T) {
	membership := func(ids ...cluster.MemberID) cluster.Membership {
		m, err := cluster.NewMembership(ids...)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	birth := cluster.Identity{Cluster: "b", FromCluster: "a", Founder: "x", Membership: membership("x", "y", "z")}
	build := func(founded bool, own int, away ...cluster.MemberID) []string {
		k := housekeeping.Knowledge{Members: 3, Clusters: []cluster.ClusterID{"a", "b"}}
		place := cluster.PlaceState{Reachable: true, Identity: birth}
		if founded {
			place.Founded.Cluster = birth.Cluster
		}
		unanswered := map[cluster.MemberID]bool{}
		for i, id := range []cluster.MemberID{"x", "y", "z"} {
			k.Slots[i].Disk, k.Slots[i].Member = "disk-"+string(id), id
			if slices.Contains(away, id) {
				unanswered[id] = true
				continue
			}
			k.Slots[i].Standing = &cluster.StatusAnswer{Status: cluster.Status{Member: id, Cluster: "a"}, Membership: membership("p", "q", "r")}
			if i < own {
				k.Slots[i].Standing = &cluster.StatusAnswer{Status: cluster.Status{Member: id, Cluster: "b"}, Membership: birth.Membership}
			}
		}
		return stranded(k, housekeeping.Look(k), place, unanswered)
	}
	for name, tc := range map[string]struct {
		lost []string
		want bool
	}{
		"its copies still hold the old one's log": {build(true, 0), false},
		"one of them is its own already":          {build(true, 1), false},
		"a copy is away before it is whole":       {build(false, 0, "y"), false},
		"its founder is away before it is whole":  {build(false, 0, "x"), true},
		"its founder is away later":               {build(true, 3, "x"), false},
		"two are away":                            {build(true, 3, "x", "y"), true},
	} {
		if (len(tc.lost) > 0) != tc.want {
			t.Errorf("%s: lost %v, want stranded %v", name, tc.lost, tc.want)
		}
	}
}

// The data of whatever this names is deleted once its keep runs out.
func TestOnlyABuildThatNothingRunsAndNoEndNamesIsAbandoned(t *testing.T) {
	born := func(id cluster.ClusterID) cluster.Identity { return cluster.Identity{Cluster: id} }
	at := line{
		chain:  []cluster.Identity{born("first"), born("serves"), born("named")},
		births: map[int]cluster.Identity{2: born("given up"), 3: born("serves"), 4: born("running"), 5: born("named"), 6: born("ended")},
	}
	begun := map[cluster.ClusterID]cluster.Moment{"given up": 7, "serves": 1, "running": 1, "named": 1, "another database": 1}
	clusters := map[int]objects{4: {n: 4}}
	if got := at.abandoned(clusters, begun); len(got) != 1 || got["given up"] != 7 {
		t.Errorf("abandoned %v", got)
	}
	at.chain = nil
	if got := at.abandoned(clusters, begun); len(got) != 0 {
		t.Errorf("abandoned %v when nothing says which one is current", got)
	}
}
