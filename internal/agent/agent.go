// Package agent runs beside every Postgres.
package agent

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

type Postgres interface {
	Observe(ctx context.Context) (cluster.PostgresState, error)
	ReadLog(ctx context.Context) (cluster.Log, error)
	ReadLogUntil(ctx context.Context, end cluster.Position) (cluster.Log, error)
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	Settle(ctx context.Context) error
	Follow(ctx context.Context, primary cluster.Upstream) error
	StopFollowing(ctx context.Context) error
	Clone(ctx context.Context, from cluster.Upstream) error
	Discard(ctx context.Context) error
	Access(ctx context.Context, open bool) error
	Disk() (used, size uint64, err error)
	Exited() string
	BeFollowed(ctx context.Context, slot string) error
}

type Peers interface {
	Identify(id cluster.ClusterID)
	Resolve(ctx context.Context) []string
	Announce(ctx context.Context, to []string, status cluster.Status) error
	Ask(ctx context.Context, to []string, message cluster.Message) []cluster.Answer
	AskUntil(ctx context.Context, to []string, message cluster.Message, enough func([]cluster.Answer) bool) []cluster.Answer
	Incoming() <-chan cluster.Inbound
}

type Cable interface {
	Fill(ctx context.Context, f cluster.Fill) (cluster.Copy, error)
	Sealing() (first string, with []string, err error)
	Unopened() string
	Superseded() bool
	Ship()
	CopyAhead(ctx context.Context) error
	Freshness(ctx context.Context, replayed cluster.Position) (cluster.Freshness, error)
}

type Role interface {
	Open(ctx context.Context) error
	Round(ctx context.Context) error
	Receive(ctx context.Context, in cluster.Inbound)
	LastWord(ctx context.Context)
}

type Clock interface {
	Now() time.Time
	After(d time.Duration) <-chan time.Time
}

type SystemClock struct{}

func (SystemClock) Now() time.Time                         { return time.Now() }
func (SystemClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

type Config struct {
	Self    cluster.MemberID
	Timers  Timers
	Address string
}

type Timers struct {
	Round       time.Duration
	PrimaryLost time.Duration
}

type Agent struct {
	cfg   Config
	log   *slog.Logger
	clock Clock
	pg    Postgres
	peers Peers
	cable Cable

	done chan func()
	busy bool
	held bool

	hurry   bool
	hurried time.Time

	said   said
	shared shared
	access access
	store  store
}

type said struct {
	mu   sync.Mutex
	last map[string]string
}

func (s *said) changed(subject, what string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.last[subject] == what {
		return false
	}
	s.last[subject] = what
	return true
}

func ErrText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

type access struct {
	turn    chan struct{}
	mu      sync.Mutex
	open    bool
	decided bool
}

type shared struct {
	mu        sync.Mutex
	confirmed cluster.Confirmed
	write     doorTarget
	read      readDoor
	ready     readiness
}

func New(cfg Config, log *slog.Logger, clock Clock, pg Postgres, peers Peers, cable Cable) *Agent {
	return &Agent{
		cfg: cfg, log: log.With("component", "agent", "member", cfg.Self), clock: clock,
		pg: pg, peers: peers, cable: cable,
		done:   make(chan func()),
		said:   said{last: map[string]string{}},
		access: access{turn: make(chan struct{}, 1)},
	}
}

func (a *Agent) Config() Config                    { return a.cfg }
func (a *Agent) Log() *slog.Logger                 { return a.log }
func (a *Agent) Clock() Clock                      { return a.clock }
func (a *Agent) Peers() Peers                      { return a.peers }
func (a *Agent) Cable() Cable                      { return a.cable }
func (a *Agent) Busy() bool                        { return a.busy }
func (a *Agent) Changed(subject, what string) bool { return a.said.changed(subject, what) }

func (a *Agent) Hold(held bool) { a.held = held }

func (a *Agent) Run(ctx context.Context, role Role) error {
	if err := role.Open(ctx); err != nil {
		return err
	}
	next := a.clock.After(0)
	for {
		select {
		case <-ctx.Done():
			a.stop(context.WithoutCancel(ctx), role)
			return nil
		case in := <-a.peers.Incoming():
			role.Receive(ctx, in)
		case finish := <-a.done:
			finish()
		case <-next:
			err := role.Round(ctx)
			if a.said.changed("round", ErrText(err)) && err != nil {
				a.log.Warn("round failed", "err", err)
			}
			next = a.clock.After(a.pause())
		}
	}
}

// Hurry starts the next round almost at once and ships the log now, because the application waits for what comes next. It lasts no longer than a switch may take to begin and to end.
func (a *Agent) Hurry() {
	a.hurry = true
	a.cable.Ship()
}

func (a *Agent) pause() time.Duration {
	now := a.clock.Now()
	if !a.hurry {
		a.hurried = time.Time{}
	} else if a.hurried.IsZero() {
		a.hurried = now
	}
	hurries := a.hurry && now.Sub(a.hurried) < 4*a.cfg.Timers.PrimaryLost
	a.hurry = false
	if hurries {
		return a.cfg.Timers.Round / 10
	}
	return a.cfg.Timers.Round
}

const stopWithin = 25 * time.Second

func (a *Agent) stop(ctx context.Context, role Role) {
	if a.busy || a.held {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, stopWithin)
	defer cancel()
	if err := a.pg.Stop(ctx); err != nil {
		a.log.Warn("postgres did not stop and ends with the container", "err", err)
		return
	}
	role.LastWord(ctx)
	a.log.Info("postgres stopped")
}

func (a *Agent) Background(ctx context.Context, work func(context.Context) func()) {
	a.busy = true
	a.Confirm(cluster.Confirmed{})
	go func() {
		finish := work(ctx)
		a.Deliver(ctx, func() {
			a.busy = false
			finish()
		})
	}()
}

func (a *Agent) Aside(ctx context.Context, what string, step func(context.Context) error) {
	a.Background(ctx, func(ctx context.Context) func() {
		err := step(ctx)
		return func() {
			if err != nil {
				a.log.Warn(what+" failed", "err", err)
			}
		}
	})
}

func (a *Agent) Deliver(ctx context.Context, finish func()) {
	select {
	case a.done <- finish:
	case <-ctx.Done():
	}
}

func (a *Agent) WithinRound(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, a.cfg.Timers.Round)
}

func (a *Agent) Wait(why string) {
	if a.said.changed("wait", why) && why != "" {
		a.log.Info("waiting", "why", why)
	}
}

func (a *Agent) Exited() string {
	exited := a.pg.Exited()
	if a.said.changed("exited", exited) && exited != "" {
		a.log.Warn("postgres exits at every start", "why", exited)
	}
	return exited
}

func (a *Agent) Confirmed() cluster.Confirmed {
	a.shared.mu.Lock()
	defer a.shared.mu.Unlock()
	return a.shared.confirmed
}

func (a *Agent) Confirm(c cluster.Confirmed) {
	a.shared.mu.Lock()
	defer a.shared.mu.Unlock()
	a.shared.confirmed = c
}
