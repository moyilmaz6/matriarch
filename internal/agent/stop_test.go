package agent_test

import (
	"context"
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

func TestACloseThatWasCalledOffNeverCounts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	body := agent.New(agent.Config{Timers: agent.Timers{Round: time.Millisecond}}, log, agent.SystemClock{}, postgres{}, peers{}, nil)
	stopping := agent.NewStopping(body, nil, nil, time.Second)

	began, ended := make(chan struct{}), make(chan struct{})
	hangs := func(ctx context.Context) (cluster.Position, error) {
		close(began)
		<-ctx.Done()
		defer close(ended)
		return 100, nil
	}
	closes := func(context.Context) (cluster.Position, error) { return 200, nil }

	var at cluster.Position
	calledOff := false
	if err := body.Run(ctx, rounds{round: func(ctx context.Context) {
		if !calledOff {
			if _, closed := stopping.Close(ctx, hangs); closed {
				t.Error("closed while the close hangs")
			}
			select {
			case <-began:
				stopping.CallOff()
				calledOff = true
			default:
			}
			return
		}
		select {
		case <-ended:
		default:
			return
		}
		var closed bool
		if at, closed = stopping.Close(ctx, closes); closed {
			cancel()
		}
	}}); err != nil {
		t.Fatal(err)
	}
	if at != 200 {
		t.Fatalf("the later stop ended at %d, want 200", at)
	}
}

type folder struct {
	agent.StopPlace
	births map[cluster.ClusterID]cluster.Identity
	ends   map[cluster.ClusterID]cluster.Stopped
	holds  cluster.Holds
	opened bool
	err    error
}

func (f *folder) Identity(_ context.Context, id cluster.ClusterID) (cluster.Identity, error) {
	return f.births[id], f.err
}

func (f *folder) Opened(context.Context, cluster.ClusterID) (bool, error) { return f.opened, f.err }

func (f *folder) Open(context.Context, cluster.Opened) error {
	f.opened = f.err == nil
	return f.err
}

func (f *folder) Stopped(_ context.Context, id cluster.ClusterID) (cluster.Stopped, error) {
	return f.ends[id], f.err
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
		stopping := agent.NewStopping(body, f, nil, time.Second)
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
	named := map[cluster.ClusterID]cluster.Stopped{"a": {Cluster: "a", HandedTo: "b"}}
	for name, tc := range map[string]struct {
		ends  map[cluster.ClusterID]cluster.Stopped
		holds cluster.Holds
		want  bool
	}{
		"the old one has no end":           {nil, copied, false},
		"the old one ended for another":    {map[cluster.ClusterID]cluster.Stopped{"a": {Cluster: "a", HandedTo: "c"}}, copied, false},
		"the store holds no full copy":     {named, cluster.Holds{Shipped: start}, false},
		"the store is short of its start":  {named, cluster.Holds{Newest: copied.Newest, Shipped: cluster.History{Term: 3, End: 199}}, false},
		"it is named and the store has it": {named, copied, true},
	} {
		t.Run(name, func(t *testing.T) {
			f := &folder{births: map[cluster.ClusterID]cluster.Identity{"b": {Cluster: "b", FromCluster: "a", Follows: true}}, ends: tc.ends, holds: tc.holds}
			opened := false
			seconds(t, f, func(ctx context.Context, _ int, s *agent.Stopping) {
				if _, known := s.Stopped(ctx, "b"); known && !s.Opened("b") {
					s.Open(ctx, "b", start)
				}
				opened = s.Opened("b")
			})
			if opened != tc.want || f.opened != tc.want {
				t.Fatalf("opened %v and the store says %v, want %v", opened, f.opened, tc.want)
			}
		})
	}
}
