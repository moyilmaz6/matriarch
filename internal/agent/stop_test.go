package agent_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/moyilmaz6/matriarch/internal/agent"
	"github.com/moyilmaz6/matriarch/internal/cluster"
)

type postgres struct{ agent.Postgres }

func (postgres) Stop(context.Context) error { return nil }

type peers struct{ agent.Peers }

func (peers) Incoming() <-chan cluster.Inbound { return nil }

type rounds struct {
	agent.Role
	round func(context.Context)
}

func (rounds) Open(context.Context) error { return nil }
func (r rounds) Round(ctx context.Context) error {
	r.round(ctx)
	return nil
}
func (rounds) LastWord(context.Context) {}

type folder struct {
	agent.StopPlace
	births map[cluster.ClusterID]cluster.Identity
	ends   map[cluster.ClusterID]cluster.Stopped
	holds  cluster.Holds
	opened bool
	ending cluster.Stopped
	err    error
}

func (f *folder) Identity(_ context.Context, id cluster.ClusterID) (cluster.Identity, error) {
	return f.births[id], f.err
}

func (f *folder) Opened(context.Context, cluster.ClusterID) (bool, error) { return f.opened, f.err }

func (f *folder) Open(_ context.Context, o cluster.Opened) error {
	if f.err == nil && f.ends[f.births[o.Cluster].FromCluster].HandedTo != o.Cluster {
		return errors.New("the end names another")
	}
	if f.opened = f.err == nil; !f.ending.Empty() {
		f.ends[f.ending.Cluster] = f.ending
	}
	return f.err
}

func (f *folder) Stopped(_ context.Context, id cluster.ClusterID) (cluster.Stopped, error) {
	return f.ends[id], f.err
}

func (f *folder) Stop(_ context.Context, s cluster.Stopped) error {
	if _, taken := f.ends[s.Cluster]; taken {
		return cluster.ErrTaken
	}
	f.ends = map[cluster.ClusterID]cluster.Stopped{s.Cluster: s}
	return f.err
}

func (f *folder) Holds(context.Context, cluster.ClusterID) (cluster.Holds, error) {
	return f.holds, f.err
}

// seconds runs a round every second and reads each end again every four.
func seconds(t *testing.T, f *folder, round func(ctx context.Context, second int, s *agent.Stopping)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		body := agent.New(agent.Config{Timers: agent.Timers{Round: time.Second, PrimaryLost: 4 * time.Second}},
			slog.New(slog.NewTextHandler(io.Discard, nil)), agent.SystemClock{}, postgres{}, peers{}, nil)
		stopping := agent.NewStopping(body, f, nil, time.Second, time.Second)
		second := 0
		if err := body.Run(ctx, rounds{round: func(ctx context.Context) {
			round(ctx, second, stopping)
			second++
		}}); err != nil {
			t.Fatal(err)
		}
	})
}

// A database that ended elsewhere while it ran must not go on taking writes, and a store that is silent must not stop one.
func TestTheEndIsReadAgainWhileItRuns(t *testing.T) {
	f := &folder{err: cluster.ErrUnreachable}
	seconds(t, f, func(ctx context.Context, second int, s *agent.Stopping) {
		switch second {
		case 3:
			f.err = nil
		case 6:
			f.err = cluster.ErrUnreachable
		case 12:
			f.err, f.ends = nil, map[cluster.ClusterID]cluster.Stopped{"a": {Cluster: "a", HandedTo: "b"}}
		}
		stopped, known := s.Stopped(ctx, "a")
		switch {
		case second < 3 && known:
			t.Error("its end is known while the store never answered")
		case second == 5 && (stopped || !known):
			t.Errorf("stopped %v, known %v once the store answered that it has no end", stopped, known)
		case second == 11 && (stopped || !known):
			t.Errorf("stopped %v, known %v while the store is silent, want the last answer", stopped, known)
		case second == 14 && !(stopped && s.Ended("a")):
			t.Error("it runs on after its end was written")
		}
	})
}

// Opening earlier takes writes in a database whose start a lost machine would take with it, or beside the old one.
func TestANewDatabaseOpensOnlyOnceTheStoreHoldsItsStart(t *testing.T) {
	start := cluster.History{Term: 3, End: 200}
	copied := cluster.Holds{Newest: cluster.Copy{Name: "first"}, Shipped: start}
	named := func() map[cluster.ClusterID]cluster.Stopped {
		return map[cluster.ClusterID]cluster.Stopped{"a": {Cluster: "a", HandedTo: "b"}}
	}
	for name, tc := range map[string]struct {
		ends  map[cluster.ClusterID]cluster.Stopped
		holds cluster.Holds
		own   cluster.Stopped
		want  bool
	}{
		"it writes the end itself":                     {nil, copied, cluster.Stopped{}, true},
		"the old one ended for another":                {map[cluster.ClusterID]cluster.Stopped{"a": {Cluster: "a", HandedTo: "c"}}, copied, cluster.Stopped{}, false},
		"logonold: the store holds no full copy":       {named(), cluster.Holds{Shipped: start}, cluster.Stopped{}, false},
		"storedfirst: the store is short of its start": {named(), cluster.Holds{Newest: copied.Newest, Shipped: cluster.History{Term: 3, End: 199}}, cluster.Stopped{}, false},
		"ownend: it was replaced while it opened":      {named(), copied, cluster.Stopped{Cluster: "b", HandedTo: "c"}, false},
		"it is named and the store has it":             {named(), copied, cluster.Stopped{}, true},
	} {
		t.Run(name, func(t *testing.T) {
			f := &folder{births: map[cluster.ClusterID]cluster.Identity{"b": {Cluster: "b", FromCluster: "a", Follows: true}}, ends: tc.ends, holds: tc.holds, ending: tc.own}
			opened := false
			stored := tc.want || !tc.own.Empty()
			seconds(t, f, func(ctx context.Context, _ int, s *agent.Stopping) {
				stopped, known := s.Stopped(ctx, "b")
				if known && !s.Opened("b") {
					s.Open(ctx, "b", start, cluster.Stopped{})
				}
				opened = opened || known && !stopped && s.Opened("b")
			})
			if tc.want && f.ends["a"].HandedTo != "b" {
				t.Fatalf("it opened beside an old one whose end says %+v", f.ends["a"])
			}
			if opened != tc.want || f.opened != stored {
				t.Fatalf("opened %v and the store says %v, want %v", opened, f.opened, stored)
			}
		})
	}
}
