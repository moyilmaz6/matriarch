package agent

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// StopPlace reads and writes a folder's "stopped here" marker, and what the folder holds.
type StopPlace interface {
	Stopped(ctx context.Context, id cluster.ClusterID) (cluster.Stopped, error)
	Holds(ctx context.Context, id cluster.ClusterID) (cluster.Holds, error)
	Stop(ctx context.Context, s cluster.Stopped) error
}

// StopLog reads where the last whole record of a history that ends at or before until starts and ends, from the disk's own log.
type StopLog interface {
	LastRecord(ctx context.Context, number cluster.Term, until cluster.Position) (start, end cluster.Position, err error)
}

// Stopping is a cluster's stop as its agent knows it: once its own folder holds its "stopped here" marker, read or written by this agent, the cluster never lets the application in again, whatever the config says. One read or write runs at a time, off the round.
type Stopping struct {
	body  *Agent
	place StopPlace
	log   StopLog
	wait  time.Duration

	on      bool
	read    cluster.ClusterID
	stopped cluster.ClusterID
	closing *closing
}

// closing is one close of the cluster to the application for its stop; at is where the log ended once it is done.
type closing struct {
	cancel context.CancelFunc
	done   bool
	at     cluster.Position
}

func NewStopping(body *Agent, place StopPlace, log StopLog, wait time.Duration) *Stopping {
	return &Stopping{body: body, place: place, log: log, wait: wait}
}

// Stopped is whether the folder of cluster id holds its marker, and whether that is known: the marker is read once for each cluster this agent runs, and this agent's own write is known at once.
func (s *Stopping) Stopped(ctx context.Context, id cluster.ClusterID) (stopped, known bool) {
	switch {
	case id == "":
		return false, false
	case s.stopped == id:
		return true, true
	case s.read == id:
		return false, true
	}
	s.run(ctx, func(ctx context.Context) (bool, error) {
		stopped, err := s.place.Stopped(ctx, id)
		return stopped.Cluster == id, err
	}, func(stopped bool) {
		s.read = id
		if stopped {
			s.stopped = id
			s.body.log.Info("the cluster's folder holds its \"stopped here\" marker: it never lets the application in again")
		}
	}, "read whether the folder is stopped here")
	return false, false
}

// Close is where the log ended once the cluster was closed to the application for its stop, and whether it was: do closes it once, off the round, and again next round when it fails.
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

// CallOff forgets the close, one still running too: the next stop closes the cluster again and never counts what this one did.
func (s *Stopping) CallOff() {
	if s.closing != nil {
		s.closing.cancel()
		s.closing = nil
	}
}

// Here writes the marker of cluster id's folder once the store holds its log through through, what names: every write that got its yes is in the folder by then. The marker names the last whole record the store holds of that history, as the disk's own log says where it starts and ends, and handedTo, the cluster a switch handed the endpoint to, empty for every other stop. Whether the folder holds the marker is read again if the stop is called off after this.
func (s *Stopping) Here(ctx context.Context, id cluster.ClusterID, through cluster.History, handedTo cluster.ClusterID, what string) {
	if s.stopped == id || s.on {
		return
	}
	s.read = ""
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
			s.read, s.stopped = id, id
			s.body.log.Info("the cluster stopped here: its folder holds its log through "+what, "last", last)
		}
	}, "stop here")
}

// run does one read or write of the marker off the round, and delivers its outcome to the round.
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
				s.body.log.Info("the stop waits; tried again next round", "step", what, "why", err)
			}
			if err == nil {
				done(ok)
			}
		})
	}()
}
