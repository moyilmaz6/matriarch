package member

import (
	"context"
	"fmt"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/safety"
)

type switching struct {
	acted     bool
	yes       cluster.SwitchYes
	yesAt     time.Time
	refused   string
	refusedAt time.Time
	served    uint64
}

func (a *Member) newPrimaryRun() {
	a.stopping.Forget()
	a.open = false
	a.body.ForgetAccess()
}

func (a *Member) decideOpen(ctx context.Context, k safety.Knowledge) {
	a.unread = false
	stopped := false
	if k.Log.Cluster != "" {
		var known bool
		stopped, known = a.stopping.Stopped(ctx, k.Log.Cluster)
		a.unread = !known && !k.Log.Handed()
	}
	if !k.Postgres.Primary {
		a.newPrimaryRun()
		return
	}
	if k.Log.Handed() {
		a.stopping.Forget()
	}
	open := safety.Open(k) && !stopped && !a.unread
	if open && !a.stopping.Opened(k.Log.Cluster) {
		open = false
		a.stopping.Open(ctx, k.Log.Cluster, cluster.History{Term: k.Log.History().Term, End: max(k.Log.TermAt, k.Log.SwitchAt())}, k.Log.Serving.Ended)
	}
	a.open = open
	a.body.SetAccess(open)
	if n := k.Log.Number(); open && n > a.switching.served {
		a.switching.served = n
		a.log.Info("this cluster serves the endpoint", "number", n)
	}
}

func (a *Member) answerSwitch(ctx context.Context, k safety.Knowledge, act cluster.Act) (cluster.YesAnswer, error) {
	if k.Postgres.Primary && act.Follower != "" {
		uncarried, err := a.uncarried(ctx)
		if err != nil {
			return cluster.YesAnswer{}, err
		}
		k.Uncarried = uncarried
	}
	k.Next = a.stopping.Next(ctx, act.To.Cluster)
	d, yes := safety.AnswerYes(k, act)
	if err := a.carryOutSwitch(ctx, d); err != nil {
		return cluster.YesAnswer{}, err
	}
	if !yes.Yes {
		a.stopping.Say(yes.Why)
		return yes, nil
	}
	if act.Follower != "" {
		carried, err := a.carried(ctx)
		if err != nil {
			return cluster.YesAnswer{}, err
		}
		yes.Switch.Carried = carried
	}
	a.stopping.Say(fmt.Sprintf("the endpoint is handed to %s under number %d", act.To.Name, yes.Switch.Number))
	return yes, nil
}

func (a *Member) openOn(ctx context.Context, k safety.Knowledge, q cluster.OpenRequest) (cluster.OpenAnswer, error) {
	d, answer := safety.OpenOn(k, q)
	if err := a.carryOutSwitch(ctx, d); err != nil {
		return cluster.OpenAnswer{}, err
	}
	switch {
	case answer.Why != "":
		a.stopping.Say(answer.Why)
	case len(d.Steps) > 0:
		a.stopping.Say(fmt.Sprintf("opening on the yes for number %d", q.Yes.Number))
	}
	return answer, nil
}

func (a *Member) carryOutSwitch(ctx context.Context, d safety.Decision) error {
	a.switching.acted = a.switching.acted || len(d.Steps) > 0
	return a.carryOutFirst(ctx, d)
}

func (a *Member) carried(ctx context.Context) (cluster.Carried, error) {
	ctx, cancel := a.body.WithinRound(ctx)
	defer cancel()
	return a.pg.Carried(ctx)
}

func (a *Member) refuseSwitch(why string) {
	if a.body.Changed("switch refused", why) && why != "" {
		a.log.Error("the switch is refused and needs a human", "why", why)
	}
	a.switching.refused, a.switching.refusedAt = why, a.clock.Now()
}

func (a *Member) switchRefused() string {
	if a.clock.Now().Sub(a.switching.refusedAt) >= a.base.Timers.PrimaryLost {
		return ""
	}
	return a.switching.refused
}
