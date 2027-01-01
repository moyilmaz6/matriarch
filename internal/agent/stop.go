package agent

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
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
	LastRecord(ctx context.Context, number cluster.Term, until cluster.Position) (start, end cluster.Position, err error)
}

type Stopping struct {
	body  *Agent
	place StopPlace
	log   StopLog
	wait  time.Duration

	on      bool
	read    cluster.ClusterID
	readAt  time.Time
	opened  cluster.ClusterID
	copied  cluster.ClusterID
	stopped cluster.ClusterID
	closing *closing
}

type closing struct {
	cancel context.CancelFunc
	done   bool
	at     cluster.Position
}

func NewStopping(body *Agent, place StopPlace, log StopLog, wait time.Duration) *Stopping {
	return &Stopping{body: body, place: place, log: log, wait: wait}
}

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

func (s *Stopping) Copied(ctx context.Context, id cluster.ClusterID) bool {
	if s.copied != id {
		s.run(ctx, func(ctx context.Context) (bool, error) {
			holds, err := s.place.Holds(ctx, id)
			if err == nil && holds.Newest.Empty() {
				err = errNoCopy
			}
			return true, err
		}, func(bool) { s.copied = id }, "hold a full copy")
	}
	return s.copied == id
}

var errNoCopy = errors.New("the store holds no full copy of this cluster yet")

// Open writes that the cluster may take writes, once the end of the one it follows names it and the store holds its log through start.
func (s *Stopping) Open(ctx context.Context, id cluster.ClusterID, start cluster.History) {
	s.run(ctx, func(ctx context.Context) (bool, error) {
		birth, err := s.place.Identity(ctx, id)
		if err != nil {
			return false, err
		}
		if birth.Follows {
			end, err := s.place.Stopped(ctx, birth.FromCluster)
			if err != nil {
				return false, err
			}
			if end.HandedTo != id {
				return false, fmt.Errorf("the end of %s does not name this cluster", birth.FromCluster)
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

func (s *Stopping) Close(ctx context.Context, do func(context.Context) (cluster.Position, error)) (at cluster.Position, closed bool) {
	if s.closing != nil {
		return s.closing.at, s.closing.done
	}
	op, cancel := context.WithCancel(ctx)
	c := &closing{cancel: cancel}
	s.closing = c
	go func() {
		defer cancel()
		var at cluster.Position
		err := s.body.Close(op, func(ctx context.Context) (err error) {
			at, err = do(ctx)
			return err
		})
		s.body.Deliver(ctx, func() {
			if s.closing != c {
				return
			}
			if err != nil {
				s.closing = nil
				s.body.log.Warn("the cluster is not closed to the application yet; tried again next round", "err", err)
				return
			}
			c.at, c.done = at, true
			s.body.log.Info("the cluster is closed to the application for its stop", "at", at)
		})
	}()
	return 0, false
}

func (s *Stopping) CallOff() {
	if s.closing != nil {
		s.closing.cancel()
		s.closing = nil
	}
}

func (s *Stopping) Here(ctx context.Context, id cluster.ClusterID, through cluster.History, handedTo cluster.ClusterID, what string) {
	if s.stopped == id || s.on {
		return
	}
	var last cluster.Position
	s.run(ctx, func(ctx context.Context) (bool, error) {
		holds, err := s.place.Holds(ctx, id)
		switch {
		case err != nil:
			return false, err
		case holds.Shipped.Behind(through):
			return false, fmt.Errorf("the store holds the log up to %s on history number %d, short of %s at %s", holds.Shipped.End, holds.Shipped.Term, what, through.End)
		}
		start, end, err := s.log.LastRecord(ctx, through.Term, holds.Shipped.End)
		if err != nil {
			return false, err
		}
		last = start
		err = s.place.Stop(ctx, cluster.Stopped{Cluster: id, History: cluster.History{Term: through.Term, End: end}, Last: start, HandedTo: handedTo})
		return err == nil || errors.Is(err, cluster.ErrTaken), err
	}, func(stopped bool) {
		if stopped {
			s.stopped = id
			s.body.log.Info("the cluster stopped here: its folder holds its log through "+what, "last", last)
		}
	}, "stop here")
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
