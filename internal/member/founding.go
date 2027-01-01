package member

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/founding"
	"github.com/moyilmaz6/matriarch/internal/safety"
)

func (a *Member) placeKnown(ctx context.Context, log cluster.Log) bool {
	if !log.Empty() && (a.wanted.Founding.Kind == founding.None || founding.Done(a.place.state)) {
		return true
	}
	a.readPlace(ctx)
	return a.place.read
}

func (a *Member) readPlace(ctx context.Context) {
	if a.place.reading {
		return
	}
	a.place.reading = true
	asked, intent := a.place.asked, a.wanted.Founding
	go func() {
		read, cancel := context.WithTimeout(ctx, a.cfg.Timers.PlaceWait)
		defer cancel()
		state, err := a.places.State(read)
		if err != nil {
			a.log.Warn("the place cannot be read", "err", err)
			state = cluster.PlaceState{}
		}
		var sources []cluster.Source
		if state.Reachable && (intent.Kind == founding.Restoring || intent.Kind == founding.Recovering || intent.Kind == founding.Following || intent.Kind == founding.Moving) {
			if sources, err = a.places.Sources(read, intent.Until); err != nil {
				a.log.Warn("the places to restore from cannot be read", "err", err)
			}
		}
		var takesOver cluster.Stopped
		if state.Reachable && intent.TakesOver != "" {
			if takesOver, err = a.places.Stopped(read, intent.TakesOver); err != nil {
				a.log.Warn("the folder the founding takes over cannot be read", "err", err)
			}
		}
		a.body.Deliver(ctx, func() {
			a.place.reading = false
			if asked == a.place.asked {
				a.place.state, a.place.sources, a.place.takesOver, a.place.read = state, sources, takesOver, true
			}
		})
	}()
}

func (a *Member) building() bool {
	k := a.wanted.Founding.Kind
	return (k == founding.Moving || k == founding.Following) && !founding.Done(a.place.state)
}

func (a *Member) foundingKnowledge(k safety.Knowledge, h safety.Hearsay) founding.Knowledge {
	sources := a.place.sources
	if a.wanted.Founding.Kind == founding.Recovering {
		clusters := a.place.state.Identity.Clusters(a.place.sources)
		if !k.Log.Empty() && cluster.Ours(clusters, k.Log.Cluster) {
			sources = append(sources, cluster.Source{Member: a.base.Self, Cluster: k.Log.Cluster, History: k.Log.History()})
		}
		for _, s := range h.Peers {
			if s.Cluster != "" && cluster.Ours(clusters, s.Cluster) {
				sources = append(sources, cluster.Source{Member: s.Member, Cluster: s.Cluster, History: s.History})
			}
		}
	}
	return founding.Knowledge{
		Self: a.base.Self, Members: a.wanted.Members, Intent: a.wanted.Founding,
		Log: k.Log, Postgres: k.Postgres, Place: a.place.state, Sources: sources, Peers: h.Peers, Made: a.founding.made, Short: a.founding.short,
		Followed: a.servingFollow(), Older: a.founding.made && a.pg.Older(), Unfit: a.founding.unfit, Ahead: a.founding.ahead, Copied: a.founding.copied, Uncarried: a.founding.uncarried, TakesOver: a.place.takesOver,
	}
}

func (a *Member) found(ctx context.Context, d founding.Decision) {
	d.Steps = slices.DeleteFunc(slices.Clone(d.Steps), func(s founding.Step) bool {
		switch ask := s.(type) {
		case founding.AskToFollow:
			a.askServing(ctx, cluster.FollowRequest{Name: a.wanted.Name, Endpoint: a.wanted.Endpoint, Founder: a.base.Self, At: ask.At})
			return true
		case founding.AskToTake:
			a.stopping.Take(ctx, a.serving, ask.From, ask.To)
			return true
		}
		return false
	})
	if !d.Works() {
		for _, s := range d.Steps {
			a.foundStep(ctx, s)
		}
		return
	}
	short, unfit, ahead, uncarried, asked := a.founding.short, a.founding.unfit, a.founding.ahead, a.founding.uncarried, a.place.asked
	follows := a.wanted.Founding.Kind == founding.Following
	a.body.Background(ctx, func(ctx context.Context) func() {
		var err error
		for _, s := range d.Steps {
			switch s := s.(type) {
			case founding.Rebuild:
				err = a.body.Rebuild(ctx, s.From)
			case founding.Ahead:
				var why, left string
				if why, left, err = a.ahead(ctx, s, ahead, follows); err == nil {
					ahead, unfit, uncarried = why == "", why, left
				}
			case founding.CatchUp:
				err = a.catchUp(ctx, s)
			case founding.FollowFounder:
				err = a.followFounder(ctx, s)
			case founding.Upgrade:
				var why string
				if why, err = a.pg.Upgrade(ctx); why != "" {
					unfit = why
				}
			case founding.Fill:
				var copy cluster.Copy
				if copy, err = a.fill(ctx, s); errors.Is(err, cluster.ErrShort) {
					short = copy.Name
				}
			default:
				err = a.foundStep(ctx, s)
			}
			if errors.Is(err, cluster.ErrTaken) {
				a.log.Info("the place carries a marker already; the next round reads it")
				err = nil
				break
			}
			if err != nil {
				err = fmt.Errorf("%T: %w", s, err)
				break
			}
		}
		copied := err == nil && slices.Contains(d.Steps, founding.Step(founding.CopyAhead{}))
		made := err == nil && slices.ContainsFunc(d.Steps, makesDisk)
		return func() {
			a.founding.short, a.founding.unfit, a.founding.ahead, a.founding.uncarried = short, unfit, ahead, uncarried
			a.founding.copied = a.founding.copied || copied
			if made && asked == a.place.asked {
				a.founding.made = true
			}
			a.place.read = false
			a.place.asked++
			a.heardServing.follow = cluster.FollowAnswer{}
			if err != nil {
				a.log.Warn("founding step failed", "err", err)
			}
		}
	})
}

func (a *Member) foundStep(ctx context.Context, s founding.Step) error {
	switch s := s.(type) {
	case founding.Claim:
		return a.claim(ctx, s.Identity)
	case founding.Discard:
		return a.pg.Discard(ctx)
	case founding.Create:
		return a.pg.Create(ctx)
	case founding.Promote:
		return a.pg.PromotePrivately(ctx)
	case founding.StartPrivately:
		return a.pg.StartPrivately(ctx)
	case founding.StartForMembers:
		return a.pg.StartForMembers(ctx)
	case founding.CopyAhead:
		return a.cable.CopyAhead(ctx)
	case founding.Hold:
		return a.pg.Stop(ctx)
	case founding.Subscribe:
		return a.pg.Subscribe(ctx, s.From, s.Slot, s.At)
	case founding.Access:
		return a.pg.Access(ctx, false)
	case founding.Write:
		return a.pg.Write(ctx, s.Record)
	case founding.Publish:
		if err := a.pg.Stop(ctx); err != nil {
			return err
		}
		if err := a.places.Found(ctx, s.Founded, s.Stops); err != nil && !errors.Is(err, cluster.ErrTaken) {
			return err
		}
		return nil
	case founding.Wait:
		a.body.Wait(s.Why)
		return nil
	case founding.Refuse, founding.GiveUp:
		return nil
	}
	return fmt.Errorf("unknown founding step %T", s)
}

func (a *Member) claim(ctx context.Context, id cluster.Identity) error {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return fmt.Errorf("new cluster identity: %w", err)
	}
	id.Cluster = cluster.ClusterID(hex.EncodeToString(b))
	return a.places.Claim(ctx, id)
}

func (a *Member) fill(ctx context.Context, s founding.Fill) (cluster.Copy, error) {
	copy, err := a.cable.Fill(ctx, cluster.Fill{Place: s.Source.Place, Highest: s.Source.History.Term, Point: s.Point, Promote: true})
	if err != nil {
		return copy, err
	}
	return copy, a.reaches(ctx, s.Source, s.Point)
}

func (a *Member) reaches(ctx context.Context, source cluster.Source, point cluster.Point) error {
	filled, err := a.pg.ReadLog(ctx)
	if err != nil {
		return err
	}
	reached, err := a.pg.Reached(ctx, source.History, source.Last)
	if err != nil {
		return err
	}
	return founding.Reaches(filled, source, point, reached)
}

func (a *Member) ahead(ctx context.Context, s founding.Ahead, built, follows bool) (unfit, uncarried string, err error) {
	if !built || !follows {
		if !s.Filled {
			if _, err := a.cable.Fill(ctx, cluster.Fill{Place: s.Source.Place}); err != nil {
				return "", "", err
			}
		}
		if unfit, err = a.pg.Ahead(ctx, s.Source.Place, s.Source.History.Term); err != nil || unfit != "" {
			return unfit, "", err
		}
	}
	if follows {
		uncarried, err = a.pg.Carries(ctx, s.Source.Place, s.Source.History.Term, s.Source.Last)
	}
	return "", uncarried, err
}

func (a *Member) catchUp(ctx context.Context, s founding.CatchUp) error {
	if err := a.pg.CatchUp(ctx, s.Source.Place, s.Source.History.Term, s.Point); err != nil {
		return err
	}
	filled, err := a.pg.ReadLog(ctx)
	if err != nil {
		return err
	}
	return founding.Reaches(filled, s.Source, s.Point, 0)
}

func (a *Member) followFounder(ctx context.Context, s founding.FollowFounder) error {
	if err := a.pg.Follow(ctx, s.Founder); err != nil {
		return err
	}
	return a.pg.Start(ctx)
}

func makesDisk(s founding.Step) bool {
	switch s.(type) {
	case founding.Create, founding.Fill, founding.Promote, founding.CatchUp:
		return true
	}
	return false
}
