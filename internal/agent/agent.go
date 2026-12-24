// Package agent is the body every instance runs on beside its Postgres: the one loop, and what a member, one instance and a read replica do the same way.
package agent

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// Postgres is every start, stop and command the agent gives its Postgres. Every start that serves is as a standby; only a founder runs privately, where nobody can reach it.
type Postgres interface {
	// Observe reports a stopped Postgres as Running false, without an error.
	Observe(ctx context.Context) (cluster.PostgresState, error)
	// ReadLog reports an empty disk, and a disk whose log holds no term start yet, as an empty Log, without an error; the latter still carries its End and Lineage.
	ReadLog(ctx context.Context) (cluster.Log, error)
	// ReadLogUntil is ReadLog folded only from what lies at or before end on the disk's own lineage; its End is end.
	ReadLogUntil(ctx context.Context, end cluster.Position) (cluster.Log, error)
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	// Settle stops Postgres and finishes its crash recovery; the disk is intact after it.
	Settle(ctx context.Context) error
	Follow(ctx context.Context, primary cluster.Upstream) error
	StopFollowing(ctx context.Context) error
	Clone(ctx context.Context, from cluster.Upstream) error
	Discard(ctx context.Context) error
	// Access makes the members' role, the application's user and database and the application's password what they should be, the database open to the application or closed; it is safe to call at any time on a primary, and a write that cannot be confirmed fails or waits.
	Access(ctx context.Context, open bool) error
	// Disk is the bytes used and the bytes in all of the data disk.
	Disk() (used, size uint64, err error)
	// Exited is why Postgres exited after a Start when it was never seen running before the next one; empty once it is.
	Exited() string
	// BeFollowed makes the publication, the freeze and the slot of one following, each only when missing; making the slot waits for open transactions.
	BeFollowed(ctx context.Context, slot string) error
}

// Peers talks to the addresses it is handed; Resolve only refreshes them from the name. Ask returns the answers that arrived before ctx ended, AskUntil returns as soon as they are enough. Identify addresses every exchange to the cluster identity given.
type Peers interface {
	Identify(id cluster.ClusterID)
	Resolve(ctx context.Context) []string
	Announce(ctx context.Context, to []string, status cluster.Status) error
	Ask(ctx context.Context, to []string, message cluster.Message) []cluster.Answer
	AskUntil(ctx context.Context, to []string, message cluster.Message, enough func([]cluster.Answer) bool) []cluster.Answer
	Incoming() <-chan cluster.Inbound
}

// Cable fills an empty disk. A fill that stops halfway leaves an empty disk. A rebuild copies directly from a live member when the error wraps cluster.ErrUnreachable or cluster.ErrNoCopy.
type Cable interface {
	Fill(ctx context.Context, f cluster.Fill) (cluster.Copy, error)
	// Sealing is the id of the key the key file puts first and the ids of the keys the writes in flight seal with, read together.
	Sealing() (first string, with []string, err error)
	// Unopened is the object in the store where the log ships from that does not open, at which shipping stops; empty while it ships.
	Unopened() string
	// Superseded is whether the store holds other bytes where this disk's log goes, a fence or another disk's log, or a newer history; once true it stays true.
	Superseded() bool
	Freshness(ctx context.Context, replayed cluster.Position) (cluster.Freshness, error)
}

// Role is what the body runs: Run opens it, has it decide each round and answer each message on the one loop, and gives it the last word once Postgres stopped at the end.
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

// Config: Self is the identity the member's disk holds; Address is the host the others reach it at.
type Config struct {
	Self    cluster.MemberID
	Timers  Timers
	Address string
}

// Timers are derived from the one timing setting by rendered.TimersOf.
type Timers struct {
	Round       time.Duration
	PrimaryLost time.Duration
}

// Agent is the one body every managed Postgres has: the loop, the work off it, the doors and Keep.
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

	said   said
	shared shared
	access access
	store  store
}

// said is what was last said under each subject, so a steady state is said once and again when it changes.
type said struct {
	mu   sync.Mutex
	last map[string]string
}

// changed keeps what is said now under subject and reports whether it differs from what was said last.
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

// access is what Keep and the round share of the application's database: Keep makes it open as the round last decided, only once the round decided it in this primary run; a close takes the turn, so an Access that read the state before it never undoes it.
type access struct {
	turn    chan struct{}
	mu      sync.Mutex
	open    bool
	decided bool
}

// shared is what the cable's writer, Keep and the doors share with Run; confirmed is the fact as last decided.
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

// Hold keeps the end of Run from stopping Postgres while the role holds it, as a founding does.
func (a *Agent) Hold(held bool) { a.held = held }

// Run is the one loop: each round observes, decides and acts; between rounds it answers what the other members ask.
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
			next = a.clock.After(a.cfg.Timers.Round)
		}
	}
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

// Background runs long work off the round goroutine, one piece at a time; its finish runs back on it.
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

// Aside runs one step that can take longer than a round as background work; the next round observes what it did.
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

// WithinRound bounds one call made on the round to the round's time.
func (a *Agent) WithinRound(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, a.cfg.Timers.Round)
}

// Wait says once what the agent waits for, and again when it changes.
func (a *Agent) Wait(why string) {
	if a.said.changed("wait", why) && why != "" {
		a.log.Info("waiting", "why", why)
	}
}

// Exited is why Postgres exits at every start, said once and again when it changes.
func (a *Agent) Exited() string {
	exited := a.pg.Exited()
	if a.said.changed("exited", exited) && exited != "" {
		a.log.Warn("postgres exits at every start", "why", exited)
	}
	return exited
}

// Confirmed is the one fact the cluster publishes, as this member last decided it; the cable ships nothing past it.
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
