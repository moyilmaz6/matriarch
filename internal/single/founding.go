package single

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"

	"github.com/moyilmaz6/matriarch/internal/agent"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/founding"
)

// want takes what the config asks now; a changed store or founding forgets the place.
func (s *Single) want(w Wanted) {
	was := s.wanted
	if w.Store != was.Store || w.Founding.Kind != was.Founding.Kind || w.Founding.Until != was.Founding.Until {
		s.place = place{reading: s.place.reading, asked: s.place.asked + 1}
		s.founding.made = false
	}
	s.wanted = w
}

// placeKnown reports whether the place has been read first-hand since the last founding or restore work, when one may concern this disk; it starts a read off the round when it needs one.
func (s *Single) placeKnown(ctx context.Context, log cluster.Log) bool {
	if s.began(log) && (s.wanted.Founding.Kind == founding.None || founding.Done(s.place.state)) {
		return true
	}
	s.readPlace(ctx)
	return s.place.read
}

func (s *Single) readPlace(ctx context.Context) {
	if s.place.reading {
		return
	}
	s.place.reading = true
	asked, intent := s.place.asked, s.wanted.Founding
	go func() {
		read, cancel := context.WithTimeout(ctx, s.cfg.PlaceWait)
		defer cancel()
		state, err := s.places.State(read)
		if err != nil {
			s.log.Warn("the place cannot be read", "err", err)
			state = cluster.PlaceState{}
		}
		var sources []cluster.Source
		if state.Reachable && (intent.Kind == founding.Restoring || intent.Kind == founding.Moving) {
			if sources, err = s.places.Sources(read, intent.Until); err != nil {
				s.log.Warn("the places to restore from cannot be read", "err", err)
			}
		}
		var takesOver cluster.Stopped
		if state.Reachable && intent.TakesOver != "" {
			if takesOver, err = s.places.Stopped(read, intent.TakesOver); err != nil {
				s.log.Warn("the folder the founding takes over cannot be read", "err", err)
			}
		}
		s.body.Deliver(ctx, func() {
			s.place.reading = false
			if asked == s.place.asked {
				s.place.state, s.place.sources, s.place.takesOver, s.place.read = state, sources, takesOver, true
			}
		})
	}()
}

// forget drops the place read, so the next decision reads it again after what was done.
func (s *Single) forget() {
	s.place.read = false
	s.place.asked++
}

func (s *Single) foundingKnowledge(log cluster.Log, state cluster.PostgresState) founding.Knowledge {
	return founding.Knowledge{
		Self: s.base.Self, Members: 1, Intent: s.wanted.Founding, Log: log, Postgres: state,
		Place: s.place.state, Sources: s.place.sources, Made: s.founding.made, Short: s.founding.short,
		Older: s.founding.made && s.pg.Older(), Unfit: s.founding.unfit, Ahead: s.founding.ahead, TakesOver: s.place.takesOver,
	}
}

// building is whether a move is not done yet: its disk holds the log of the cluster it is built from, maybe of the other mode, until its term start.
func (s *Single) building() bool {
	return s.wanted.Founding.Kind == founding.Moving && !founding.Done(s.place.state)
}

// rebuilds is a founding decision to fill an empty disk from a founded place, which one instance does as its restore.
func rebuilds(d founding.Decision) bool {
	return slices.ContainsFunc(d.Steps, func(s founding.Step) bool { _, ok := s.(founding.Rebuild); return ok })
}

// found carries out a founding decision off the round; the place is read again before the next one.
func (s *Single) found(ctx context.Context, d founding.Decision) {
	if !working(d.Steps) {
		for _, step := range d.Steps {
			s.foundStep(ctx, step)
		}
		return
	}
	short, unfit, ahead, asked := s.founding.short, s.founding.unfit, s.founding.ahead, s.place.asked
	s.body.Background(ctx, func(ctx context.Context) func() {
		var err error
		for _, step := range d.Steps {
			switch step := step.(type) {
			case founding.Fill:
				var copy cluster.Copy
				if copy, err = s.fill(ctx, step); errors.Is(err, cluster.ErrShort) {
					short = copy.Name
				}
			case founding.Upgrade:
				var why string
				if why, err = s.pg.Upgrade(ctx); why != "" {
					unfit = why
				}
			case founding.Ahead:
				var why string
				if why, err = s.ahead(ctx, step); err == nil {
					ahead, unfit = why == "", why
				}
			case founding.CatchUp:
				err = s.catchUp(ctx, step)
			default:
				err = s.foundStep(ctx, step)
			}
			if errors.Is(err, cluster.ErrTaken) {
				s.log.Info("the place carries a marker already; the next round reads it")
				err = nil
				break
			}
			if err != nil {
				err = fmt.Errorf("%T: %w", step, err)
				break
			}
		}
		made := err == nil && slices.ContainsFunc(d.Steps, makesDisk)
		return func() {
			s.founding.short, s.founding.unfit, s.founding.ahead = short, unfit, ahead
			if made && asked == s.place.asked {
				s.founding.made = true
			}
			s.forget()
			if err != nil {
				s.log.Warn("founding step failed", "err", err)
			}
		}
	})
}

func working(steps []founding.Step) bool {
	return slices.ContainsFunc(steps, func(s founding.Step) bool {
		switch s.(type) {
		case founding.Wait, founding.Refuse:
			return false
		}
		return true
	})
}

func (s *Single) foundStep(ctx context.Context, step founding.Step) error {
	switch step := step.(type) {
	case founding.Claim:
		return s.claim(ctx, step.Identity)
	case founding.Discard:
		return s.pg.Discard(ctx)
	case founding.Create:
		return s.pg.Create(ctx)
	case founding.StartPrivately:
		return s.pg.StartPrivately(ctx)
	case founding.Hold:
		return s.pg.Stop(ctx)
	case founding.Access:
		return s.pg.Access(ctx, false)
	case founding.Write:
		return s.pg.Write(ctx, step.Record)
	case founding.Publish:
		if err := s.pg.Stop(ctx); err != nil {
			return err
		}
		if err := s.places.Found(ctx, step.Founded, step.Stops); err != nil && !errors.Is(err, cluster.ErrTaken) {
			return err
		}
		return nil
	case founding.Wait:
		s.body.Wait(step.Why)
		return nil
	case founding.Refuse:
		return nil
	}
	return fmt.Errorf("one instance takes no founding step %T", step)
}

// claim mints the cluster's identity at random, like a disk's, and takes the empty place with it.
func (s *Single) claim(ctx context.Context, id cluster.Identity) error {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return fmt.Errorf("new cluster identity: %w", err)
	}
	id.Cluster = cluster.ClusterID(hex.EncodeToString(b))
	return s.places.Claim(ctx, id)
}

// fill has the cable fill the disk for a founding and checks that the stopped disk's log reaches the source's end; it returns the copy it filled from.
func (s *Single) fill(ctx context.Context, f founding.Fill) (cluster.Copy, error) {
	copy, err := s.cable.Fill(ctx, cluster.Fill{Place: f.Source.Place, Highest: f.Source.History.Term, Point: f.Point, Promote: true})
	if err != nil {
		return copy, err
	}
	return copy, s.filledTo(ctx, f.Source, f.Point)
}

// ahead has the cable fill the empty disk from the source's newest copy, and starts it replaying the source's log as it is shipped; unfit names what the image lacks to upgrade it.
func (s *Single) ahead(ctx context.Context, step founding.Ahead) (string, error) {
	if !step.Filled {
		if _, err := s.cable.Fill(ctx, cluster.Fill{Place: step.Source.Place}); err != nil {
			return "", err
		}
	}
	return s.pg.Ahead(ctx, step.Source.Place, step.Source.History.Term)
}

// catchUp replays the held disk built ahead to its point and promotes it, and checks the stopped disk begins its history there.
func (s *Single) catchUp(ctx context.Context, step founding.CatchUp) error {
	if err := s.pg.CatchUp(ctx, step.Source.Place, step.Source.History.Term, step.Point); err != nil {
		return err
	}
	filled, err := s.pg.ReadLog(ctx)
	if err != nil {
		return err
	}
	return founding.Reaches(filled, step.Source, step.Point, 0)
}

// filledTo checks that the stopped disk's log reaches the source's end.
func (s *Single) filledTo(ctx context.Context, source cluster.Source, point cluster.Point) error {
	filled, err := s.pg.ReadLog(ctx)
	if err != nil {
		return err
	}
	reached, err := s.pg.Reached(ctx, source.History.Term, source.Last)
	if err != nil {
		return err
	}
	return founding.Reaches(filled, source, point, reached)
}

func makesDisk(s founding.Step) bool {
	switch s.(type) {
	case founding.Create, founding.Fill, founding.CatchUp:
		return true
	}
	return false
}

// source is the store as the restore of one instance fills from it: its own folder, to its end.
func (s *Single) source() cluster.Source {
	p := s.place.state
	return cluster.Source{
		Place: s.wanted.Store, Cluster: p.Identity.Cluster, History: p.Holds.Shipped,
		Last: p.Holds.Last, ShippedAt: p.Holds.ShippedAt, Copy: p.Holds.Newest, Gap: p.Holds.Gap,
	}
}

// restore fills the empty disk from the store to its end and promotes it onto the next history number; the next rounds check it against the store before it serves. It waits while the store cannot be reached or holds no copy, and is refused when it cannot reach the log the store holds.
func (s *Single) restore(ctx context.Context, log cluster.Log) {
	from := s.source()
	switch {
	case !s.place.state.Reachable:
		s.founding.waits = "the store cannot be reached; the empty disk is restored from it once it can"
	case s.place.state.Identity.Empty() || from.Copy.Empty():
		s.founding.waits = "the store holds no copy that counts to restore the empty disk from"
	case from.Copy.Name == s.founding.short:
		s.refuse(fmt.Sprintf("the restore from copy %s ends short of the store's end; it is tried again when the store has a newer copy", from.Copy.Name))
	case !from.Gap.Empty() && from.Gap.From >= from.History.End:
		s.refuse(fmt.Sprintf("the restore cannot reach the log the store holds past %s: a piece is missing from the store; it is tried again when the store has a newer copy", from.History.End))
	default:
		s.restoreAside(ctx, log, from)
		return
	}
	s.body.Wait(s.founding.waits)
}

func (s *Single) restoreAside(ctx context.Context, log cluster.Log, from cluster.Source) {
	blank := log.End == 0 && len(log.Lineage) == 0
	s.body.Background(ctx, func(ctx context.Context) func() {
		var err error
		if !blank {
			err = s.pg.Discard(ctx)
		}
		var copy cluster.Copy
		if err == nil {
			copy, err = s.cable.Fill(ctx, cluster.Fill{Highest: from.History.Term, Promote: true})
		}
		return func() {
			s.founding.filled = copy.Name
			s.forget()
			switch {
			case errors.Is(err, cluster.ErrUnreachable), errors.Is(err, cluster.ErrNoCopy):
				s.body.Wait("the empty disk waits for a copy in the store to restore from")
			case errors.Is(err, cluster.ErrTaken):
				s.body.Wait("the store's log moved on while the restore began; it begins again from its new end")
			case s.body.Changed("restore", agent.ErrText(err)) && err != nil:
				s.log.Warn("the restore failed; it is tried again next round", "err", err)
			case err == nil:
				s.log.Info("the disk is filled from the store; it is checked against the store's end before it serves", "copy", copy.Name)
			}
		}
	})
}

// reaches checks a disk this instance did not begin, filled from the store, against the store: unfit says why its log is not on a newer history than the store's begun at the end of the store's last whole record; err is a disk that could not be read.
func (s *Single) reaches(ctx context.Context, log cluster.Log) (unfit, err error) {
	if !s.place.state.Reachable {
		return errors.Join(errStoreUnread, cluster.ErrUnreachable), nil
	}
	from := s.source()
	reached, err := s.pg.Reached(ctx, from.History.Term, from.Last)
	if err != nil {
		return nil, err
	}
	return founding.Reaches(log, from, cluster.Point{}, reached), nil
}

var errStoreUnread = errors.New("a disk this instance did not begin waits to be checked against the store")

// unfit keeps a disk that is not checked against the store from serving: it waits while the store cannot be read, and is discarded when it does not reach the store's end, so it is restored again, from a newer copy when it fell short.
func (s *Single) unfit(ctx context.Context, err error) {
	if errors.Is(err, cluster.ErrUnreachable) {
		s.founding.waits = err.Error()
		s.body.Wait(s.founding.waits)
		s.forget()
		return
	}
	if errors.Is(err, cluster.ErrShort) && s.founding.filled != "" {
		s.founding.short = s.founding.filled
	}
	if s.body.Changed("unfit", err.Error()) {
		s.log.Error("the disk does not reach the store's end; it is discarded and restored again", "err", err)
	}
	s.forget()
	s.body.Aside(ctx, "discard", s.pg.Discard)
}

func waitsFor(steps []founding.Step) string {
	for _, s := range steps {
		if w, ok := s.(founding.Wait); ok {
			return w.Why
		}
	}
	return ""
}

func whyRefused(steps []founding.Step) string {
	for _, s := range steps {
		if r, ok := s.(founding.Refuse); ok {
			return r.Why
		}
	}
	return ""
}
