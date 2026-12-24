// Package single is a database of one instance, whose commits wait until the store holds their log.
package single

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/moyilmaz6/matriarch/internal/agent"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/founding"
)

// Postgres is the body's Postgres with what only one instance asks of it.
type Postgres interface {
	agent.Postgres
	StartPrimary(ctx context.Context) error
	// Close closes every database to every login but Matriarch's and ends their sessions.
	Close(ctx context.Context) (cluster.Position, error)
	SetStoreRule(ctx context.Context) error
	Write(ctx context.Context, record cluster.Record) error
	Create(ctx context.Context) error
	StartPrivately(ctx context.Context) error
	// Reached is the end of the last whole record the disk holds of history number, while it holds the segment where at lies; zero otherwise.
	Reached(ctx context.Context, number cluster.Term, at cluster.Position) (cluster.Position, error)
	// Older says the data directory is of an older major than the image's programs; Upgrade converts it, unfit naming what the image lacks when it cannot.
	Older() bool
	Upgrade(ctx context.Context) (unfit string, err error)
	// Ahead starts a placed copy privately as a standby that replays the log of place as it is shipped, up to history number highest, checked as an upgrade checks it while it is of the older major: unfit names what the image lacks. CatchUp replays it to point, taking no history above highest, and promotes it.
	Ahead(ctx context.Context, place string, highest cluster.Term) (unfit string, err error)
	CatchUp(ctx context.Context, place string, highest cluster.Term, point cluster.Point) error
	agent.StopLog
}

// Place is the store's markers beside what the store holds; a founding and a restore need it, and an instance that runs on its disk only its own "stopped here" marker.
type Place interface {
	State(ctx context.Context) (cluster.PlaceState, error)
	Sources(ctx context.Context, until cluster.Moment) ([]cluster.Source, error)
	Claim(ctx context.Context, id cluster.Identity) error
	Found(ctx context.Context, f cluster.Founded, stops cluster.ClusterID) error
	agent.StopPlace
}

// Desired reads the config again every round.
type Desired interface {
	Wanted(ctx context.Context) (Wanted, error)
}

// Wanted is what the config asks of one instance: what a founding should do, the store it writes to, and whether it stops here.
type Wanted struct {
	Founding founding.Intent
	Store    string
	Stop     bool
}

// Standin is the synchronous standby the instance's commits wait on; Freeze keeps it from reporting past what it last held, which it returns, until Thaw.
type Standin interface {
	Received() cluster.Position
	Freeze() cluster.History
	Thaw()
}

// Config: PlaceWait bounds one reading of the place.
type Config struct {
	PlaceWait time.Duration
	Desired   Desired
}

// Single is the role of one instance, run on the agent's body: no vote and no peers; a commit gets its yes only once the store holds its log as the instance wrote it, and an instance that meets other bytes where its log goes gives no more yeses.
type Single struct {
	body    *agent.Agent
	base    agent.Config
	cfg     Config
	log     *slog.Logger
	clock   agent.Clock
	pg      Postgres
	cable   agent.Cable
	places  Place
	standin Standin

	wanted     Wanted
	known      cluster.Log
	postgres   cluster.PostgresState
	exited     string
	unreadable bool
	unread     bool
	serves     bool
	open       bool
	founding   foundingState
	stopping   *agent.Stopping
	stop       stop
	place      place
	running    running
}

// running is the cluster the disk's log names as the last round read it; the place reads it off the round, under mu.
type running struct {
	mu sync.Mutex
	id cluster.ClusterID
}

// foundingState is the founding or restore as the last round decided it: on while a founding decides, what it waits for, why it is refused, the copy a fill found short, the copy the last restore filled from, and whether the founder's disk was made in this run.
type foundingState struct {
	on      bool
	waits   string
	refused string
	short   string
	filled  string
	made    bool
	unfit   string
	ahead   bool
}

// stop is the stop the config asks for as this run of the agent made it: closed once the instance is closed to the application and the stand-in frozen at last, what it last reported held.
type stop struct {
	closed bool
	last   cluster.History
}

// place is the place as last read first-hand since the founding last changed; asked counts those changes, so a read started before one is dropped.
type place struct {
	state     cluster.PlaceState
	sources   []cluster.Source
	takesOver cluster.Stopped
	read      bool
	reading   bool
	asked     int
}

func New(body *agent.Agent, cfg Config, pg Postgres, places Place, standin Standin) *Single {
	return &Single{
		body: body, base: body.Config(), cfg: cfg, log: body.Log(), clock: body.Clock(),
		pg: pg, cable: body.Cable(), places: places, standin: standin,
		stopping: agent.NewStopping(body, places, pg, cfg.PlaceWait),
	}
}

func (s *Single) Open(context.Context) error {
	s.log.Info("one instance started")
	return nil
}

func (s *Single) LastWord(context.Context) { s.unserve() }

// Running is the cluster the disk's log names as the last round read it, empty for an empty disk and while a move builds the disk from another cluster: a running cluster's folder is its own, and the founding claim is read only at a founding, with an empty disk or a disk built ahead.
func (s *Single) Running() cluster.ClusterID {
	s.running.mu.Lock()
	defer s.running.mu.Unlock()
	return s.running.id
}

// Flushed is the fact the cable of one instance ships: the fact the last round published, up to the end of the log Postgres has sent the stand-in.
func (s *Single) Flushed() cluster.Confirmed {
	c := s.body.Confirmed()
	c.History.End = min(c.History.End, s.standin.Received())
	return c
}

// Round is one round; while a founding decides, the body leaves Postgres as it is at the end.
func (s *Single) Round(ctx context.Context) error {
	err := s.round(ctx)
	s.body.Hold(s.founding.on)
	return err
}

// round observes and decides: a disk of 3 or 5 is refused, the founding comes first, then an empty disk is restored from the store, and a disk that holds the log runs as the primary on it. The founding's fact stays published while its steps run aside, so the log its stop writes reaches the store and the stand-in lets Postgres stop.
func (s *Single) round(ctx context.Context) error {
	switch w, err := s.cfg.Desired.Wanted(ctx); {
	case err == nil:
		s.want(w)
	case s.wanted.Store == "":
		s.idle()
		return fmt.Errorf("read the config: %w", err)
	default:
		s.log.Warn("config unreadable, keeping the last one", "err", err)
	}
	if s.body.Busy() {
		if !s.founding.on {
			s.idle()
		}
		return nil
	}
	log, state, err := s.observe(ctx)
	s.unreadable = errors.Is(err, cluster.ErrUnreadable)
	if err != nil {
		s.idle()
		return err
	}
	s.known, s.postgres, s.exited = log, state, s.body.Exited()
	s.running.mu.Lock()
	s.running.id = log.Cluster
	if s.building() {
		s.running.id = ""
	}
	s.running.mu.Unlock()
	if m := log.Membership(); m.Size() > 1 && !s.building() {
		s.idle()
		s.founding.on, s.founding.waits = false, ""
		s.refuse(fmt.Sprintf("the disk's log names %d members: one instance never starts or discards a disk of 3 or 5, and a cluster never changes its mode; put instances back to 3 or 5", m.Size()))
		return nil
	}
	if s.cable.Superseded() {
		s.idle()
		if state.Running {
			s.body.Aside(ctx, "stop", s.pg.Stop)
		}
		s.body.Wait("the store holds other bytes where this disk's log goes: this disk never serves again, is kept and is never wiped automatically")
		return nil
	}
	if !s.placeKnown(ctx, log) {
		s.idle()
		s.founding.waits = "reading the place"
		s.body.Wait(s.founding.waits)
		return nil
	}
	if d, ok := founding.Decide(s.foundingKnowledge(log, state)); ok && !rebuilds(d) {
		s.idle()
		s.founding.on = true
		s.founding.waits = waitsFor(d.Steps)
		s.refuse(whyRefused(d.Steps))
		s.found(ctx, d)
		s.body.Confirm(d.Confirmed)
		return nil
	}
	s.founding.on = false
	s.founding.waits = ""
	s.refuse("")
	if s.wanted.Stop && !log.Empty() {
		s.stopHere(ctx, log, state)
		return nil
	}
	if s.stop.closed {
		s.standin.Thaw()
		s.stop = stop{}
	}
	if log.Empty() {
		s.idle()
		s.restore(ctx, log)
		return nil
	}
	return s.run(ctx, log, state)
}

// observe reads the log and then Postgres; a Postgres slower than primaryLost does not answer.
func (s *Single) observe(ctx context.Context) (cluster.Log, cluster.PostgresState, error) {
	ctx, cancel := context.WithTimeout(ctx, s.base.Timers.PrimaryLost)
	defer cancel()
	log, err := s.pg.ReadLog(ctx)
	if err != nil {
		return cluster.Log{}, cluster.PostgresState{}, fmt.Errorf("read log: %w", err)
	}
	state, err := s.pg.Observe(ctx)
	if err != nil {
		return cluster.Log{}, cluster.PostgresState{}, fmt.Errorf("observe postgres: %w", err)
	}
	return log, state, nil
}

// began is whether this instance wrote the term start of the disk's own history: a disk restored from the store has not, and serves only once it is checked against the store.
func (s *Single) began(log cluster.Log) bool {
	return !log.Empty() && log.Term.Term == log.History().Term && log.Term.Primary == s.base.Self
}

// run keeps the disk's Postgres the primary on its own history, once its folder is read not to be stopped here: the store rule is set before it starts, a restored disk is checked against the store before its term start, the term start is repeated every RepeatEvery of log, and the instance serves writes and reads once it began.
func (s *Single) run(ctx context.Context, log cluster.Log, state cluster.PostgresState) error {
	stopped, known := s.stopping.Stopped(ctx, log.Cluster)
	s.unread = !known
	switch {
	case !known:
		s.idle()
		s.body.Wait("reading whether its folder is stopped here")
		return nil
	case stopped:
		s.idle()
		s.body.SetAccess(false)
		s.body.Wait("its folder holds its \"stopped here\" marker: it never lets the application in again")
		return nil
	}
	if !s.began(log) {
		unfit, err := s.reaches(ctx, log)
		if err != nil || unfit != nil {
			s.idle()
		}
		if err != nil {
			return err
		}
		if unfit != nil {
			s.unfit(ctx, unfit)
			return nil
		}
	}
	within, cancel := s.body.WithinRound(ctx)
	defer cancel()
	switch {
	case !state.Running:
		s.idle()
		if err := s.pg.SetStoreRule(within); err != nil {
			return err
		}
		s.body.Aside(ctx, "start", s.pg.StartPrimary)
		return nil
	case !state.Primary:
		s.idle()
		s.body.Wait("postgres recovers before it serves as the primary")
		return nil
	case !s.began(log):
		s.idle()
		return s.writeTermStart(within, log)
	}
	s.body.Confirm(own(log))
	s.open = true
	s.body.SetAccess(true)
	s.serves = true
	s.body.SetWrite(s.base.Address, s.clock.Now())
	s.body.SetRead(true, nil)
	s.body.SetReady(true)
	if log.End-log.TermAt >= cluster.RepeatEvery {
		return s.writeTermStart(within, log)
	}
	return nil
}

func (s *Single) writeTermStart(ctx context.Context, log cluster.Log) error {
	self, err := cluster.NewMembership(s.base.Self)
	if err != nil {
		return err
	}
	number := log.History().Term
	if err := s.pg.Write(ctx, cluster.TermStart{Cluster: log.Cluster, Term: number, Primary: s.base.Self, Membership: self}); err != nil {
		return err
	}
	if !s.began(log) {
		s.log.Info("the instance begins its history", "number", number)
	}
	return nil
}

// stopHere stops the instance the way a member stops: it closes a running Postgres to the application and freezes what the stand-in reports, once, so no write gets its yes past what the stand-in last reported held; the "stopped here" marker is written from a listing taken after that, which reaches it. The disk's own fact stays published, so the cable ships the log the close and the stop write. A Postgres that does not run is not started again.
func (s *Single) stopHere(ctx context.Context, log cluster.Log, state cluster.PostgresState) {
	s.body.Confirm(own(log))
	s.unserve()
	if !s.stop.closed {
		if err := s.body.Close(ctx, func(ctx context.Context) error {
			if !state.Running {
				return nil
			}
			_, err := s.pg.Close(ctx)
			return err
		}); err != nil {
			s.log.Warn("the instance is not closed to the application yet; tried again next round", "err", err)
			return
		}
		s.stop = stop{closed: true, last: s.standin.Freeze()}
		s.log.Info("the instance is closed to the application for its stop", "held", s.stop.last.End)
	}
	s.open = false
	s.body.SetAccess(false)
	s.stopping.Here(ctx, log.Cluster, s.stop.last, "", "its last write that got a yes")
}

// own is the fact of the disk's own history: every position Postgres flushes on it, as far as the stand-in received it.
func own(log cluster.Log) cluster.Confirmed {
	return cluster.Confirmed{Cluster: log.Cluster, History: cluster.History{Term: log.History().Term, End: math.MaxUint64}, Lineage: log.Lineage}
}

// idle is a round where the instance does not serve: it publishes no fact, lets nobody in, and its doors and readiness close.
func (s *Single) idle() {
	s.body.Confirm(cluster.Confirmed{})
	if s.open {
		s.open = false
		s.body.ForgetAccess()
	}
	s.unserve()
}

func (s *Single) unserve() {
	s.serves = false
	s.body.SetWrite("", time.Time{})
	s.body.SetRead(false, nil)
	s.body.SetReady(false)
}

func (s *Single) refuse(why string) {
	if s.body.Changed("founding refused", why) && why != "" {
		s.log.Error("refused; it needs a human", "why", why)
	}
	s.founding.refused = why
}

// Receive answers only the controller's StatusRequest; one instance gives no other answer.
func (s *Single) Receive(_ context.Context, in cluster.Inbound) {
	switch in.Message.(type) {
	case cluster.Status:
	case cluster.StatusRequest:
		in.Reply(s.statusAnswer())
	default:
		in.Reply(nil)
	}
}

// statusAnswer is what the instance knows first-hand; a disk built ahead answers as no cluster's, with no membership: its log is its source's.
func (s *Single) statusAnswer() cluster.StatusAnswer {
	role, lag := cluster.Standby, int64(-1)
	if s.serves {
		role, lag = cluster.Primary, 0
	}
	ahead, own := s.building() && founding.OfSource(s.wanted.Founding, s.known), s.known.Cluster
	if ahead {
		own = ""
	}
	answer := cluster.StatusAnswer{
		Status: cluster.Status{
			Member: s.base.Self, Address: s.base.Address, Cluster: own, Term: s.known.History().Term, Role: role,
			History: s.known.History(), Lineage: s.known.Lineage, Exited: s.exited, ServesReads: s.serves,
			NeedsReplacing: s.unreadable, Unreadable: s.unreadable, Superseded: s.cable.Superseded(), Ahead: s.founding.ahead && s.founding.on,
		},
		Founding:        s.founding.waits,
		Refused:         s.founding.refused,
		Unread:          s.unread,
		Lag:             lag,
		Restart:         s.postgres.Restart,
		Lowered:         s.postgres.Lowered,
		Settings:        s.postgres.Settings,
		SettingsRefused: s.postgres.SettingsRefused,
		Matched:         s.postgres.Matched,
	}
	if !s.unreadable && !ahead {
		answer.Membership = s.known.Membership()
	}
	if s.serves {
		answer.Serves = s.open
		answer.Unopened = s.cable.Unopened()
	}
	if used, size, err := s.pg.Disk(); err == nil {
		answer.DiskUsed, answer.DiskSize = used, size
	}
	if first, with, err := s.cable.Sealing(); err == nil {
		answer.FirstKey, answer.SealingWith = first, with
	}
	return answer
}
