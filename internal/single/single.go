// Package single is a database of one instance, whose commits wait until the store holds their log.
package single

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/moyilmaz6/matriarch/internal/agent"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/founding"
	"github.com/moyilmaz6/matriarch/internal/safety"
)

type Postgres interface {
	agent.Postgres
	StartPrimary(ctx context.Context) error
	SetStoreRule(ctx context.Context) error
	Write(ctx context.Context, record cluster.Record) error
	Create(ctx context.Context) error
	StartPrivately(ctx context.Context) error
	Reached(ctx context.Context, source cluster.History, last cluster.Position) (cluster.Position, error)
	Older() bool
	Upgrade(ctx context.Context) (unfit string, err error)
	Ahead(ctx context.Context, place string, highest cluster.Term) (unfit string, err error)
	CatchUp(ctx context.Context, place string, highest cluster.Term, point cluster.Point) error
	agent.StopLog
}

type Place interface {
	State(ctx context.Context) (cluster.PlaceState, error)
	Sources(ctx context.Context, until cluster.Moment) ([]cluster.Source, error)
	Claim(ctx context.Context, id cluster.Identity) error
	Found(ctx context.Context, f cluster.Founded) error
	agent.StopPlace
}

type Desired interface {
	Wanted(ctx context.Context) (Wanted, error)
}

type Wanted struct {
	Founding founding.Intent
	Store    string
}

type Standin interface {
	Received() cluster.Position
}

type Config struct {
	PlaceWait  time.Duration
	SwitchWait time.Duration
	Desired    Desired
}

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
	serving    agent.Peers
	place      place
	running    running
}

type running struct {
	mu sync.Mutex
	id cluster.ClusterID
}

type foundingState struct {
	on      bool
	waits   string
	refused string
	short   string
	filled  string
	made    bool
	unfit   string
	ahead   bool
	copied  bool
	broken  string
}

type place struct {
	state     cluster.PlaceState
	sources   []cluster.Source
	takesOver cluster.Stopped
	read      bool
	reading   bool
	asked     int
}

func New(body *agent.Agent, cfg Config, pg Postgres, places Place, serving agent.Peers, standin Standin) *Single {
	return &Single{
		body: body, base: body.Config(), cfg: cfg, log: body.Log(), clock: body.Clock(),
		pg: pg, cable: body.Cable(), places: places, serving: serving, standin: standin,
		stopping: agent.NewStopping(body, places, pg, cfg.PlaceWait, cfg.SwitchWait),
	}
}

func (s *Single) Open(context.Context) error {
	s.log.Info("one instance started")
	return nil
}

func (s *Single) LastWord(context.Context) { s.unserve() }

func (s *Single) Running() cluster.ClusterID {
	s.running.mu.Lock()
	defer s.running.mu.Unlock()
	return s.running.id
}

func (s *Single) Flushed() cluster.Confirmed {
	c := s.body.Confirmed()
	c.History.End = min(c.History.End, s.standin.Received())
	return c
}

func (s *Single) Round(ctx context.Context) error {
	if s.stopping.Waits() || !s.place.takesOver.Empty() {
		s.body.Hurry()
	}
	err := s.round(ctx)
	s.body.Hold(s.founding.on)
	return err
}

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
		s.founding.waits = d.Waits()
		why, forGood := d.Refused()
		if s.refuse(why); !forGood {
			why = ""
		}
		s.founding.broken = why
		s.found(ctx, d)
		s.body.Confirm(d.Confirmed)
		return nil
	}
	s.founding.on, s.founding.waits, s.founding.broken = false, "", ""
	s.refuse("")
	if log.Empty() {
		s.idle()
		s.restore(ctx, log)
		return nil
	}
	return s.run(ctx, log, state)
}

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

func (s *Single) began(log cluster.Log) bool {
	return !log.Empty() && log.Term.Term == log.History().Term && log.Term.Primary == s.base.Self
}

func (s *Single) primary() bool {
	return s.postgres.Primary && !s.founding.on && !s.unreadable && !s.cable.Superseded() && s.began(s.known)
}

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
	k := s.knowledge(ctx, log, state)
	if k.Closed.Waited && !k.Closed.Cancelled && log.Serves() {
		s.stopping.Reopen(safety.NotAskedAgain)
		k = s.knowledge(ctx, log, state)
	}
	if !safety.Open(k) || !s.stopping.Opened(log.Cluster) {
		s.body.Hurry()
	}
	switch {
	case log.Handed():
		s.stopping.Forget()
		s.shut()
		if safety.SwitchConfirmed(k) {
			s.stopping.End(ctx, log)
		}
		s.body.Wait("it handed over to " + log.Follows().Name + " and never lets the application in again")
		return nil
	case !safety.Open(k):
		s.shut()
		s.body.Wait("closed to the application for a switch")
		return nil
	case !s.stopping.Opened(log.Cluster):
		s.shut()
		s.stopping.Open(ctx, log.Cluster, cluster.History{Term: log.History().Term, End: log.TermAt}, cluster.Stopped{})
		s.body.Wait("its folder does not say yet that it may take writes")
		return nil
	}
	s.open = true
	s.place.takesOver = cluster.Stopped{}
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
	if err := s.pg.Write(ctx, cluster.TermStart{Cluster: log.Cluster, Term: number, Primary: s.base.Self, Membership: self, Follows: log.Follows(), Number: log.Number()}); err != nil {
		return err
	}
	if !s.began(log) {
		s.log.Info("the instance begins its history", "number", number)
	}
	return nil
}

func (s *Single) knowledge(ctx context.Context, log cluster.Log, state cluster.PostgresState) safety.Knowledge {
	closed := s.stopping.Closed()
	stored := s.stopping.Stored(ctx, log.Cluster, cluster.History{Term: log.History().Term, End: max(log.TermAt, log.SwitchAt(), closed.At)})
	return safety.Knowledge{
		Self: s.base.Self, Cluster: log.Cluster, Memory: cluster.VoteMemory{Term: log.History().Term},
		Log: log, Postgres: state, Members: 1, Closed: closed, Stored: stored,
	}
}

func (s *Single) shut() {
	s.open = false
	s.body.SetAccess(false)
	s.unserve()
}

func own(log cluster.Log) cluster.Confirmed {
	return cluster.Confirmed{Cluster: log.Cluster, History: cluster.History{Term: log.History().Term, End: math.MaxUint64}, Lineage: log.Lineage}
}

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

func (s *Single) Receive(ctx context.Context, in cluster.Inbound) {
	switch m := in.Message.(type) {
	case cluster.Status:
	case cluster.StatusRequest:
		in.Reply(s.statusAnswer())
	case cluster.YesRequest:
		answer, err := s.yes(ctx, m.Act)
		if err != nil {
			answer = cluster.YesAnswer{From: s.base.Self, Act: m.Act, Why: err.Error()}
		}
		in.Reply(answer)
	default:
		in.Reply(nil)
	}
}

var errBusy = errors.New("a founding or a step that takes longer than a round runs; asked again once it is done")

func (s *Single) yes(ctx context.Context, act cluster.Act) (cluster.YesAnswer, error) {
	if act.Kind != cluster.Switch || act.Follower != "" {
		return cluster.YesAnswer{}, errors.New("one instance only hands over to a cluster that takes it over from the store")
	}
	if s.body.Busy() || s.founding.on || !s.stopping.Opened(s.known.Cluster) {
		return cluster.YesAnswer{}, errBusy
	}
	log, state, err := s.observe(ctx)
	if err != nil {
		return cluster.YesAnswer{}, err
	}
	k := s.knowledge(ctx, log, state)
	k.Next = s.stopping.Next(ctx, act.To.Cluster)
	d, answer := safety.AnswerYes(k, act)
	within, cancel := s.body.WithinRound(ctx)
	defer cancel()
	for _, step := range d.Steps {
		switch step := step.(type) {
		case safety.Close:
			s.unserve()
			err = s.stopping.Close(within, step.Act, log.History().Term)
		case safety.Reopen:
			s.stopping.Reopen(step.Why)
		case safety.Write:
			err = s.pg.Write(within, step.Record)
		}
		if err != nil {
			return cluster.YesAnswer{}, fmt.Errorf("%T: %w", step, err)
		}
	}
	s.stopping.Say(answer.Why)
	if answer.Yes {
		s.stopping.Say(fmt.Sprintf("the endpoint is handed to %s under number %d", act.To.Name, answer.Switch.Number))
	}
	return answer, nil
}

func (s *Single) statusAnswer() cluster.StatusAnswer {
	role, lag := cluster.Standby, int64(-1)
	if s.serves || s.primary() {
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
			Stopped: slices.Contains(s.place.state.Rebuild.Left.Before, s.known.Cluster) && !s.postgres.Running && !s.body.Busy(),
		},
		Founding:        s.founding.waits,
		Broken:          s.founding.broken,
		Refused:         s.founding.refused,
		Unread:          s.unread,
		Ended:           s.stopping.Ended(s.known.Cluster),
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
	if s.primary() {
		answer.Follows, answer.Number, answer.Switch = s.known.Follows(), s.known.Number(), s.stopping.Said()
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
