package agent_test

import (
	"context"
	"io"
	"log/slog"
	"testing"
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

// A close that hangs holds up no round, and once its stop is called off it never says where a later stop ended.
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
