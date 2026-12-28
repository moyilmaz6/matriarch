// Package standin is the synchronous standby of one instance; it confirms log once the store holds it.
package standin

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

const (
	// Postgres's default wal_receiver_status_interval.
	statusEvery = 10 * time.Second
	again       = time.Second
)

type Config struct {
	Socket string
	Port   int
	Fact   func() cluster.Confirmed
}

type Standin struct {
	cfg Config
	log *slog.Logger

	mu       sync.Mutex
	held     cluster.History
	frozen   bool
	received cluster.Position
	moved    chan struct{}
	arrived  chan struct{}
}

func New(cfg Config, log *slog.Logger) *Standin {
	if cfg.Port == 0 {
		cfg.Port = cluster.PostgresPort
	}
	return &Standin{cfg: cfg, log: log.With("component", "standin"), moved: make(chan struct{}, 1), arrived: make(chan struct{}, 1)}
}

func (s *Standin) Hold(h cluster.History) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.frozen || h.Term == s.held.Term && h.End <= s.held.End {
		return
	}
	s.held = h
	signal(s.moved)
}

func (s *Standin) Freeze() cluster.History {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.frozen = true
	return s.held
}

func (s *Standin) Thaw() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.frozen = false
}

func (s *Standin) holds(timeline uint32) cluster.Position {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.held.Term != cluster.Term(timeline) {
		return 0
	}
	return s.held.End
}

func (s *Standin) Arrived() <-chan struct{} { return s.arrived }

func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

func (s *Standin) Received() cluster.Position {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.received
}

func (s *Standin) receive(end cluster.Position, reset bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if reset || end > s.received {
		s.received = end
		signal(s.arrived)
	}
}

var errUnpublished = errors.New("the agent publishes no fact for the history postgres streams on; the stand-in streams only while the cable ships it")

func (s *Standin) published(timeline uint32) bool {
	f := s.cfg.Fact()
	return !f.Empty() && f.History.Term == cluster.Term(timeline)
}

func (s *Standin) Run(ctx context.Context) error {
	said := ""
	for {
		err := s.stream(ctx)
		s.receive(0, true)
		if ctx.Err() != nil {
			return nil
		}
		if err.Error() != said {
			s.log.Info("the stand-in is not connected; it connects again", "err", err)
			said = err.Error()
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(again):
		}
	}
}

func (s *Standin) stream(ctx context.Context) error {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "unix", filepath.Join(s.cfg.Socket, ".s.PGSQL."+strconv.Itoa(s.cfg.Port)))
	if err != nil {
		return err
	}
	defer conn.Close()
	defer context.AfterFunc(ctx, func() { conn.Close() })()
	w := newWire(conn)
	if err := w.startup([][2]string{{"user", "postgres"}, {"replication", "true"}, {"application_name", cluster.StoreStandby}}); err != nil {
		return err
	}
	timeline, flushed, err := w.identify()
	if err != nil {
		return err
	}
	if !s.published(timeline) {
		return errUnpublished
	}
	if err := w.startReplication(flushed, timeline); err != nil {
		return err
	}
	s.receive(flushed, true)
	s.log.Info("the stand-in streams from Postgres", "from", flushed, "timeline", timeline)

	done := make(chan struct{})
	defer close(done)
	messages, failed := make(chan message), make(chan error, 1)
	go func() {
		for {
			m, err := w.read()
			if err != nil {
				failed <- err
				return
			}
			select {
			case messages <- m:
			case <-done:
				return
			}
		}
	}()
	status := time.NewTicker(statusEvery)
	defer status.Stop()
	reported := s.holds(timeline)
	if err := w.status(reported); err != nil {
		return err
	}
	for {
		var report bool
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-failed:
			return err
		case <-s.moved:
			report = s.holds(timeline) != reported
		case <-status.C:
			report = true
		case m := <-messages:
			if report, err = s.take(m); err != nil {
				return err
			}
		}
		if !s.published(timeline) {
			return errUnpublished
		}
		if report {
			reported = s.holds(timeline)
			if err := w.status(reported); err != nil {
				return err
			}
		}
	}
}

func (s *Standin) take(m message) (bool, error) {
	switch m.kind {
	case 'd':
	case 'E':
		return false, serverError(m.body)
	case 'c':
		return false, errors.New("postgres ended the stream")
	default:
		return false, nil
	}
	body := m.body
	switch {
	case len(body) >= 25 && body[0] == 'w':
		start := cluster.Position(be64(body[1:9]))
		s.receive(start+cluster.Position(len(body)-25), false)
		return false, nil
	case len(body) >= 18 && body[0] == 'k':
		return body[17] == 1, nil
	case len(body) == 0:
		return false, errors.New("an empty message in the stream")
	}
	return false, fmt.Errorf("an unknown message %q in the stream", body[0])
}
