package agent

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/safety"
)

type StopPlace interface {
	Identity(ctx context.Context, id cluster.ClusterID) (cluster.Identity, error)
	Opened(ctx context.Context, id cluster.ClusterID) (bool, error)
	Open(ctx context.Context, o cluster.Opened) error
	Stopped(ctx context.Context, id cluster.ClusterID) (cluster.Stopped, error)
	Holds(ctx context.Context, id cluster.ClusterID) (cluster.Holds, error)
	Stop(ctx context.Context, s cluster.Stopped) error
}

type StopLog interface {
	Close(ctx context.Context) (cluster.Position, error)
	LastRecord(ctx context.Context, number cluster.Term, until cluster.Position) (start, end cluster.Position, err error)
}

type Stopping struct {
	body  *Agent
	place StopPlace
	log   StopLog
	wait  time.Duration
	limit time.Duration

	on      bool
	asking  bool
	waits   bool
	read    cluster.ClusterID
	readAt  time.Time
	opened  cluster.ClusterID
	stopped cluster.ClusterID
	held    cluster.ClusterID
	holds   cluster.Holds
	next    cluster.Identity
	closed  safety.Closed
	since   time.Time
	said    string
	saidAt  time.Time
}

// NewStopping takes how long a step in the store may take, and how long a cluster stays closed for a switch that does not come.
func NewStopping(body *Agent, place StopPlace, log StopLog, wait, limit time.Duration) *Stopping {
	return &Stopping{body: body, place: place, log: log, wait: wait, limit: limit}
}

// Closed is how the cluster is closed for a switch.
func (s *Stopping) Closed() safety.Closed {
	s.closed.Waited = s.closed.Act != "" && s.body.Clock().Now().Sub(s.since) >= s.limit
	if s.closed.Cancelled && s.closed.Waited {
		s.Forget()
	}
	return s.closed
}

func (s *Stopping) Close(ctx context.Context, act string, number cluster.Term) error {
	return s.body.Close(ctx, func(ctx context.Context) error {
		at, err := s.log.Close(ctx)
		if err != nil {
			return err
		}
		last, at, err := s.log.LastRecord(ctx, number, at)
		if err != nil {
			return err
		}
		s.closed, s.since = safety.Closed{Act: act, At: at, Last: last}, s.body.Clock().Now()
		s.body.log.Info("the cluster is closed to the application", "for", act, "at", at)
		return nil
	})
}

func (s *Stopping) Reopen(why string) {
	s.closed, s.since = safety.Closed{Act: s.closed.Act, Cancelled: true, Why: why}, s.body.Clock().Now()
	s.body.log.Info("the switch is cancelled; the cluster serves again", "why", why)
}

// Say is what a hand-over last came to, told for as long as it is fresh.
func (s *Stopping) Say(what string) { s.said, s.saidAt = what, s.body.Clock().Now() }

func (s *Stopping) Said() string {
	if s.body.Clock().Now().Sub(s.saidAt) >= s.body.Config().Timers.PrimaryLost {
		return ""
	}
	return s.said
}

func (s *Stopping) Forget() { s.closed = safety.Closed{} }

func (s *Stopping) Stopped(ctx context.Context, id cluster.ClusterID) (stopped, known bool) {
	switch {
	case id == "":
		return false, false
	case s.stopped == id:
		return true, true
	case s.read == id && s.body.Clock().Now().Sub(s.readAt) < s.body.Config().Timers.PrimaryLost:
		return false, true
	}
	known = s.read == id
	opened := s.opened == id
	s.run(ctx, func(ctx context.Context) (bool, error) {
		if !opened {
			var err error
			if opened, err = s.place.Opened(ctx, id); err != nil {
				return false, err
			}
		}
		stopped, err := s.place.Stopped(ctx, id)
		return stopped.Cluster == id, err
	}, func(stopped bool) {
		s.read, s.readAt = id, s.body.Clock().Now()
		if opened {
			s.opened = id
		}
		if stopped {
			s.stopped = id
			s.body.log.Info("the cluster's folder holds its \"stopped here\" marker: it never lets the application in again")
		}
	}, "read whether the folder is stopped here")
	return false, known
}

func (s *Stopping) Ended(id cluster.ClusterID) bool { return id != "" && s.stopped == id }

func (s *Stopping) Opened(id cluster.ClusterID) bool { return s.opened == id }

var errNoCopy = errors.New("the store holds no full copy of this cluster yet")

// Holds answers what the store held when it was last asked, and asks again while that is not enough.
func (s *Stopping) Holds(ctx context.Context, id cluster.ClusterID, enough func(cluster.Holds) bool) bool {
	if s.held != id {
		s.held, s.holds = id, cluster.Holds{}
	}
	if enough(s.holds) {
		return true
	}
	var holds cluster.Holds
	s.run(ctx, func(ctx context.Context) (_ bool, err error) {
		holds, err = s.place.Holds(ctx, id)
		return true, err
	}, func(bool) {
		if s.held == id {
			s.holds = holds
		}
	}, "read what the store holds of "+string(id))
	return false
}

// Next is the birth of a cluster that asks to be handed over to, once it is read. One that has ended comes after nothing.
func (s *Stopping) Next(ctx context.Context, id cluster.ClusterID) cluster.Identity {
	if id == "" || s.next.Cluster == id {
		return s.next
	}
	var birth cluster.Identity
	s.run(ctx, func(ctx context.Context) (bool, error) {
		end, err := s.place.Stopped(ctx, id)
		if err != nil {
			return false, err
		}
		birth, err = s.place.Identity(ctx, id)
		if !end.Empty() {
			birth = cluster.Identity{}
		}
		birth.Cluster = id
		return true, err
	}, func(bool) { s.next = birth }, "read the birth of "+string(id))
	return cluster.Identity{}
}

// Stored is how far the store holds the log of this history, asked again while it is short of end.
func (s *Stopping) Stored(ctx context.Context, id cluster.ClusterID, end cluster.History) cluster.Position {
	s.Holds(ctx, id, func(h cluster.Holds) bool { return h.Shipped.Term == end.Term && h.Shipped.End >= end.End })
	if s.holds.Shipped.Term != end.Term {
		return 0
	}
	return s.holds.Shipped.End
}

// Open writes that the cluster may take writes, once the end of the one it follows names it and the store holds its log through start.
func (s *Stopping) Open(ctx context.Context, id cluster.ClusterID, start cluster.History, before cluster.Stopped) {
	s.run(ctx, func(ctx context.Context) (bool, error) {
		birth, err := s.place.Identity(ctx, id)
		if err != nil {
			return false, err
		}
		if birth.Follows {
			if err := s.named(ctx, id, birth.FromCluster, before); err != nil {
				return false, err
			}
		}
		holds, err := s.place.Holds(ctx, id)
		switch {
		case err != nil:
			return false, err
		case holds.Newest.Empty():
			return false, errNoCopy
		case holds.Shipped.Behind(start):
			return false, fmt.Errorf("the store holds the log up to %s on history number %d, short of its start at %s", holds.Shipped.End, holds.Shipped.Term, start.End)
		}
		return true, s.place.Open(ctx, cluster.Opened{Cluster: id})
	}, func(bool) {
		s.readAt = time.Time{}
		s.body.log.Info("the store holds all this cluster starts with: it may take writes")
	}, "open")
}

func (s *Stopping) named(ctx context.Context, id, old cluster.ClusterID, before cluster.Stopped) error {
	end, err := s.place.Stopped(ctx, old)
	if err != nil {
		return err
	}
	if end.Empty() {
		if before.Empty() {
			holds, err := s.place.Holds(ctx, old)
			if err != nil {
				return err
			}
			before = cluster.Stopped{Cluster: old, History: holds.Shipped, HandedTo: id}
		}
		if err := s.place.Stop(ctx, before); err != nil && !errors.Is(err, cluster.ErrTaken) {
			return err
		}
	}
	return nil
}

// End writes the end a log that handed over says, or reads it from the log where its record does not say it.
func (s *Stopping) End(ctx context.Context, log cluster.Log) {
	if s.stopped == log.Cluster {
		return
	}
	end := log.Ended()
	s.run(ctx, func(ctx context.Context) (bool, error) {
		if end.Empty() {
			through := cluster.History{Term: log.History().Term, End: max(log.SwitchAt(), log.TermAt)}
			holds, err := s.place.Holds(ctx, log.Cluster)
			switch {
			case err != nil:
				return false, err
			case holds.Shipped.Behind(through):
				return false, fmt.Errorf("the store holds the log up to %s on history number %d, short of the switch at %s", holds.Shipped.End, holds.Shipped.Term, through.End)
			}
			last, at, err := s.log.LastRecord(ctx, through.Term, holds.Shipped.End)
			if err != nil {
				return false, err
			}
			end = cluster.Stopped{Cluster: log.Cluster, History: cluster.History{Term: through.Term, End: at}, Last: last, HandedTo: log.Follows().Cluster}
		}
		return true, s.place.Stop(ctx, end)
	}, func(bool) {
		s.readAt = time.Time{}
		s.body.log.Info("the store holds the end of this cluster", "last", end.Last, "handedTo", end.HandedTo)
	}, "end")
}

// Take asks the cluster this one takes over to hand over to it, and writes its end once it says yes.
func (s *Stopping) Take(ctx context.Context, from Peers, old cluster.ClusterID, to cluster.Follows) {
	if from == nil || s.asking {
		return
	}
	s.asking = true
	from.Identify(old)
	go func() {
		ask, cancel := s.body.WithinRound(ctx)
		defer cancel()
		at := from.Resolve(ask)
		answers := append(from.Ask(ask, at, cluster.YesRequest{Act: SwitchTo(to, "")}), from.Ask(ask, at, cluster.StatusRequest{})...)
		s.body.Deliver(ctx, func() {
			s.asking, s.waits = false, false
			for _, a := range answers {
				if old, ok := a.(cluster.StatusAnswer); ok && old.Status.Role == cluster.Primary && !old.Serves {
					s.waits = true
				}
				if yes, ok := a.(cluster.YesAnswer); ok && yes.Yes && yes.Switch.To == to.Cluster && !yes.Switch.Ended.Empty() {
					s.run(ctx, func(ctx context.Context) (bool, error) { return true, s.place.Stop(ctx, yes.Switch.Ended) }, func(bool) {}, "end the cluster it takes over")
				}
			}
		})
	}()
}

// Waits is whether the cluster that is asked to hand over has closed for it.
func (s *Stopping) Waits() bool { return s.waits }

func SwitchTo(to cluster.Follows, slot string) cluster.Act {
	return cluster.Act{ID: "switch-" + to.Name, Kind: cluster.Switch, Follower: slot, To: to}
}

func (s *Stopping) run(ctx context.Context, do func(context.Context) (bool, error), done func(bool), what string) {
	if s.on {
		return
	}
	s.on = true
	go func() {
		op, cancel := context.WithTimeout(ctx, s.wait)
		defer cancel()
		ok, err := do(op)
		if errors.Is(err, cluster.ErrTaken) {
			err = nil
		}
		s.body.Deliver(ctx, func() {
			s.on = false
			if s.body.Changed(what, ErrText(err)) && err != nil {
				s.body.log.Info("a step in the store waits; tried again next round", "step", what, "why", err)
			}
			if err == nil {
				done(ok)
			}
		})
	}()
}
