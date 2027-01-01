package place

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/moyilmaz6/matriarch/internal/chain"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/s3"
	"github.com/moyilmaz6/matriarch/internal/s3/s3test"
)

type noLog struct{ Listing }

func (noLog) Holds(context.Context, string, cluster.Moment) (cluster.Holds, error) {
	return cluster.Holds{}, nil
}

type ledger struct {
	t     *testing.T
	store string
}

func (l ledger) under(mark string) *Place {
	p := placeOf(l.t, Places{Store: l.store, Mark: mark})
	p.listing = noLog{}
	return p
}

func (l ledger) must(err error) {
	l.t.Helper()
	if err != nil {
		l.t.Fatal(err)
	}
}

func (l ledger) claim(b cluster.Identity) {
	l.t.Helper()
	b.Founder, b.Endpoint = "x", cmp.Or(b.Endpoint, "orders")
	l.must(l.under("lines of "+string(b.Cluster)).Claim(l.t.Context(), b))
}

func (l ledger) found(id cluster.ClusterID) {
	l.t.Helper()
	mark := "lines of " + string(id)
	if b, err := l.under("").Claimed(l.t.Context(), string(id)); err != nil || !b.Empty() {
		l.must(err)
		mark = string(id)
	}
	l.must(l.under(mark).Found(l.t.Context(), cluster.Founded{Cluster: id}))
}

// foundOlder is the first copy as v0.2.6 wrote it, with no check and no opening.
func (l ledger) foundOlder(id cluster.ClusterID) {
	l.t.Helper()
	c, err := l.under("").client(l.store)
	l.must(err)
	l.must(writeOnce(l.t.Context(), c.In(string(id)), foundedKey, cluster.Founded{Cluster: id}))
}

func (l ledger) end(id, handedTo cluster.ClusterID) {
	l.t.Helper()
	l.must(l.under("").Stop(l.t.Context(), cluster.Stopped{Cluster: id, HandedTo: handedTo}))
}

func (l ledger) answer(id, next cluster.ClusterID) {
	l.t.Helper()
	l.must(l.under("").Stop(l.t.Context(), cluster.Stopped{Cluster: id, HandedTo: next, Answer: cluster.LossAnswer{Question: "k7f2", Lost: []cluster.MemberID{"b", "c"}, By: "ops", Name: "orders"}}))
}

func (l ledger) rebuild(id, of cluster.ClusterID) {
	l.answer(of, id)
	l.claimRecovery(id, of)
	l.found(id)
}

func (l ledger) forget(id cluster.ClusterID) {
	l.t.Helper()
	c, err := l.under("").client(l.store)
	l.must(err)
	l.must(c.Delete(l.t.Context(), string(id)+"/"+openedKey))
}

func (l ledger) dayOne(id cluster.ClusterID) {
	l.claim(cluster.Identity{Cluster: id})
	l.found(id)
}

func (l ledger) buildUpgrade(id, from cluster.ClusterID) {
	l.claim(cluster.Identity{Cluster: id, FromCluster: from, Follows: true})
	l.found(id)
}

func (l ledger) upgrade(id, from cluster.ClusterID) {
	l.buildUpgrade(id, from)
	l.end(from, id)
}

func (l ledger) claimRecovery(id, of cluster.ClusterID) {
	l.claim(cluster.Identity{Cluster: id, FromCluster: of, TakesOver: of, Declared: []cluster.MemberID{"b", "c"}})
}

func (l ledger) recover(id, of cluster.ClusterID) {
	l.claimRecovery(id, of)
	l.end(of, "")
	l.found(id)
}

func (l ledger) choose(which cluster.ClusterID) {
	l.t.Helper()
	_, err := l.under("").Chain(l.t.Context(), "orders")
	var a *cluster.Ambiguous
	if !errors.As(err, &a) {
		return
	}
	l.must(l.under("").Choose(l.t.Context(), a, which, cluster.LossAnswer{Question: "k7f2", By: "ops"}))
}

func (l ledger) move(id, from, takesOver cluster.ClusterID) {
	l.claim(cluster.Identity{Cluster: id, FromCluster: from, TakesOver: takesOver})
	l.end(takesOver, "")
	l.found(id)
}

// A wrong answer here runs an old database again and leaves the newest one behind.
func TestTheCurrentDatabaseIsFoundFromWhatTheStoreHolds(t *testing.T) {
	for name, tc := range map[string]struct {
		write func(ledger)
		name  string
		want  []cluster.ClusterID
		err   error
	}{
		"nothing": {write: func(ledger) {}},
		"day one before its first copy": {write: func(l ledger) {
			l.claim(cluster.Identity{Cluster: "a"})
		}},
		"day one": {write: func(l ledger) { l.dayOne("a") }, want: []cluster.ClusterID{"a"}},
		"an upgrade is built and has not taken over": {write: func(l ledger) {
			l.dayOne("a")
			l.buildUpgrade("b", "a")
		}, want: []cluster.ClusterID{"a"}},
		"an upgrade was given up and a second one took over": {write: func(l ledger) {
			l.dayOne("a")
			l.buildUpgrade("b", "a")
			l.end("b", "")
			l.upgrade("c", "a")
		}, want: []cluster.ClusterID{"a", "c"}},
		"an upgrade was given up": {write: func(l ledger) {
			l.dayOne("a")
			l.buildUpgrade("b", "a")
			l.end("b", "")
		}, want: []cluster.ClusterID{"a"}},
		"a move is claimed and the old one still serves": {write: func(l ledger) {
			l.dayOne("a")
			l.claim(cluster.Identity{Cluster: "b", FromCluster: "a", TakesOver: "a"})
		}, want: []cluster.ClusterID{"a"}},
		"a move catches up after the old one ended": {write: func(l ledger) {
			l.dayOne("a")
			l.claim(cluster.Identity{Cluster: "b", FromCluster: "a", TakesOver: "a"})
			l.end("a", "")
		}, want: []cluster.ClusterID{"a", "b"}},
		"moved to one copy and back to three": {write: func(l ledger) {
			l.dayOne("a")
			l.move("b", "a", "a")
			l.move("c", "b", "b")
		}, want: []cluster.ClusterID{"a", "b", "c"}},
		"a recovery is claimed and the old one has not ended": {write: func(l ledger) {
			l.dayOne("a")
			l.claimRecovery("b", "a")
		}, want: []cluster.ClusterID{"a"}},
		"recovered, upgraded, recovered": {write: func(l ledger) {
			l.dayOne("a")
			l.recover("b", "a")
			l.upgrade("c", "b")
			l.recover("d", "c")
		}, want: []cluster.ClusterID{"a", "b", "c", "d"}},
		"back to the version before an upgrade": {write: func(l ledger) {
			l.dayOne("a")
			l.upgrade("b", "a")
			l.move("c", "a", "b")
		}, want: []cluster.ClusterID{"a", "b", "c"}},
		"back to the version before an upgrade of one copy": {write: func(l ledger) {
			l.dayOne("a")
			l.move("b", "a", "a")
			l.move("c", "a", "b")
		}, want: []cluster.ClusterID{"a", "b", "c"}},
		"the original of a restore": {write: func(l ledger) {
			l.dayOne("a")
			l.claim(cluster.Identity{Cluster: "b", FromCluster: "a", Endpoint: "orders-back"})
			l.found("b")
		}, want: []cluster.ClusterID{"a"}},
		"a restore under its new name, then recovered": {write: func(l ledger) {
			l.dayOne("a")
			l.claim(cluster.Identity{Cluster: "b", FromCluster: "a", Endpoint: "orders-back"})
			l.found("b")
			l.claim(cluster.Identity{Cluster: "c", FromCluster: "b", TakesOver: "b", Endpoint: "orders-back"})
			l.end("b", "")
			l.found("c")
		}, name: "orders-back", want: []cluster.ClusterID{"b", "c"}},
		"a recovery whose end names it": {write: func(l ledger) {
			l.dayOne("a")
			l.claimRecovery("b", "a")
			l.claimRecovery("c", "a")
			l.end("a", "c")
			l.found("c")
		}, want: []cluster.ClusterID{"a", "c"}},
		"two recoveries were claimed and one got its first copy": {write: func(l ledger) {
			l.dayOne("a")
			l.claimRecovery("b", "a")
			l.recover("c", "a")
		}, want: []cluster.ClusterID{"a", "c"}},
		"an upgrade took over and a recovery of the old one did too": {write: func(l ledger) {
			l.dayOne("a")
			l.upgrade("b", "a")
			l.claimRecovery("c", "a")
			l.foundOlder("c")
		}, err: cluster.ErrAmbiguous},
		"two recoveries were claimed and none got its first copy": {write: func(l ledger) {
			l.dayOne("a")
			l.claimRecovery("b", "a")
			l.claimRecovery("c", "a")
			l.end("a", "")
		}, err: cluster.ErrAmbiguous},
		"the name was born twice": {write: func(l ledger) {
			l.dayOne("a")
			l.dayOne("b")
		}, err: cluster.ErrAmbiguous},
		"the name was born twice and one never got its first copy": {write: func(l ledger) {
			l.claim(cluster.Identity{Cluster: "a"})
			l.dayOne("b")
		}, want: []cluster.ClusterID{"b"}},
		"plannedend: answered, and the next one is not born": {write: func(l ledger) {
			l.dayOne("a")
			l.answer("a", "b")
		}, want: []cluster.ClusterID{"a", "b"}},
		"answered again before the next one was born": {write: func(l ledger) {
			l.dayOne("a")
			l.answer("a", "b")
			l.answer("b", "c")
			l.claimRecovery("c", "b")
		}, want: []cluster.ClusterID{"a", "b", "c"}},
		"chain: rebuilt, upgraded, rebuilt": {write: func(l ledger) {
			l.dayOne("a")
			l.rebuild("b", "a")
			l.upgrade("c", "b")
			l.rebuild("d", "c")
		}, want: []cluster.ClusterID{"a", "b", "c", "d"}},
		"a person said which of two took over": {write: func(l ledger) {
			l.dayOne("a")
			l.upgrade("b", "a")
			l.claimRecovery("c", "a")
			l.foundOlder("c")
			l.choose("c")
			l.choose("b")
		}, want: []cluster.ClusterID{"a", "c"}},
		"a person said which of two is the name's": {write: func(l ledger) {
			l.dayOne("a")
			l.dayOne("b")
			l.choose("b")
		}, want: []cluster.ClusterID{"b"}},
		"the last one ended and nothing came after": {write: func(l ledger) {
			l.dayOne("a")
			l.end("a", "")
		}, err: chain.ErrOver},
		"an end names a database with no record of its birth": {write: func(l ledger) {
			l.dayOne("a")
			l.end("a", "b")
		}, err: cluster.ErrNoCurrent},
	} {
		t.Run(name, func(t *testing.T) {
			server := s3test.NewServer()
			defer server.Close()
			l := ledger{t: t, store: server.URL + "/bucket"}
			tc.write(l)
			if tc.name == "" {
				tc.name = "orders"
			}
			got, err := l.under("").Chain(t.Context(), tc.name)
			if !errors.Is(err, tc.err) {
				t.Fatalf("answers %v, want %v", err, tc.err)
			}
			if ids := idsOf(got); !slices.Equal(ids, tc.want) {
				t.Fatalf("the chain is %v, want %v", ids, tc.want)
			}
		})
	}
}

// Two databases that both took over one are two that both take writes.
func TestADatabaseOpensOnlyOnceTheEndOfTheOneBeforeItAllowsIt(t *testing.T) {
	for name, tc := range map[string]struct {
		before func(ledger)
		opens  bool
	}{
		"it has no end":                   {func(ledger) {}, false},
		"its end names another":           {func(l ledger) { l.end("a", "c") }, false},
		"its end names it":                {func(l ledger) { l.end("a", "b") }, true},
		"its end is older and names none": {func(l ledger) { l.end("a", "") }, true},
	} {
		for how, birth := range map[string]cluster.Identity{
			"upgrade": {Cluster: "b", FromCluster: "a", Follows: true},
			"rebuild": {Cluster: "b", FromCluster: "a", TakesOver: "a"},
		} {
			t.Run(name+", "+how, func(t *testing.T) {
				server := s3test.NewServer()
				defer server.Close()
				l := ledger{t: t, store: server.URL + "/bucket"}
				l.dayOne("a")
				l.claim(birth)
				tc.before(l)
				if err := l.under("").Open(t.Context(), cluster.Opened{Cluster: "b"}); (err == nil) != tc.opens {
					t.Fatalf("opening says %v, want it to open: %v", err, tc.opens)
				}
			})
		}
	}
}

// One damaged record must not take a healthy database out of care, and must not be taken for no record.
func TestABirthThatCannotBeReadStopsOnlyWhatDependsOnIt(t *testing.T) {
	server := s3test.NewServer()
	defer server.Close()
	l := ledger{t: t, store: server.URL + "/bucket"}
	c, err := l.under("").client(l.store)
	l.must(err)
	l.must(c.PutRaw(t.Context(), claimKey("damaged"), []byte("not sealed"), s3.Condition{}))
	if _, err := l.under("").Chain(t.Context(), "orders"); err == nil {
		t.Fatal("no database is found, and nothing says that a birth cannot be read")
	}
	l.dayOne("a")
	got, err := l.under("").Chain(t.Context(), "orders")
	if ids := idsOf(got); err != nil || !slices.Equal(ids, []cluster.ClusterID{"a"}) {
		t.Fatalf("the chain is %v, %v, want a", ids, err)
	}
	r, err := l.under("").Read(t.Context())
	if birth, has := r.Births["damaged"]; err != nil || !has || !birth.Empty() {
		t.Fatalf("births %v, %v, want an empty one where the damaged one is", r.Births, err)
	}
}

func idsOf(births []cluster.Identity) []cluster.ClusterID {
	var ids []cluster.ClusterID
	for _, b := range births {
		ids = append(ids, b.Cluster)
	}
	return ids
}

// Counting a database that never opened makes a loss out of a build; leaving out one that did loses its writes.
func TestADatabaseMayTakeWritesOnlyOnceTheStoreSaysSo(t *testing.T) {
	was := func(b cluster.Identity) cluster.Identity { return b }
	is := func(b cluster.Identity) cluster.Identity { b.Name = "orders-2"; return b }
	first, follower := cluster.Identity{Cluster: "b"}, cluster.Identity{Cluster: "b", FromCluster: "a", Follows: true}
	for name, tc := range map[string]struct {
		write func(ledger)
		want  bool
	}{
		"before its first copy":            {func(l ledger) { l.claim(is(first)) }, false},
		"with its first copy":              {func(l ledger) { l.claim(is(first)); l.found("b") }, true},
		"an upgrade that follows":          {func(l ledger) { l.claim(is(follower)); l.found("b") }, false},
		"an upgrade the old one ended for": {func(l ledger) { l.claim(is(follower)); l.found("b"); l.end("a", "b") }, false},
		"an upgrade that opened": {func(l ledger) {
			l.claim(is(follower))
			l.end("a", "b")
			l.must(l.under("").Open(t.Context(), cluster.Opened{Cluster: "b"}))
		}, true},
		"before the file, its first copy":   {func(l ledger) { l.claim(was(first)); l.found("b"); l.forget("b") }, true},
		"before the file, no copy":          {func(l ledger) { l.claim(was(first)) }, false},
		"before the file, it still follows": {func(l ledger) { l.claim(was(follower)); l.found("b") }, false},
		"before the file, it took over":     {func(l ledger) { l.claim(was(follower)); l.found("b"); l.end("a", "b") }, true},
		"before the file, another took over": {func(l ledger) {
			l.claim(was(follower))
			l.found("b")
			l.end("a", "c")
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			server := s3test.NewServer()
			defer server.Close()
			l := ledger{t: t, store: server.URL + "/bucket"}
			l.claim(cluster.Identity{Cluster: "a"})
			tc.write(l)
			got, err := l.under("").Opened(t.Context(), "b")
			l.must(err)
			if got != tc.want {
				t.Fatalf("opened %v, want %v", got, tc.want)
			}
		})
	}
}
