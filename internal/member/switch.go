package member

import (
	"context"
	"fmt"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/safety"
)

// switching is this member's part in a switch: closed is the server's memory for this primary run; acted that a step of the switch was carried out since the round last observed; yes is the driver's last yes from the cluster it follows, kept for PrimaryLost; said is what the switch does or waits for, refused a refusal that needs a human; served is the number whose serving was said.
type switching struct {
	closed    closed
	acted     bool
	yes       cluster.SwitchYes
	yesAt     time.Time
	said      string
	saidAt    time.Time
	refused   string
	refusedAt time.Time
	served    uint64
}

type closed struct {
	act       string
	at        cluster.Position
	since     time.Time
	cancelled bool
	why       string
}

// closedKnowledge is the closed state as the core takes it; a cancel is forgotten once SwitchWait has passed.
func (a *Member) closedKnowledge() safety.Closed {
	c := &a.switching.closed
	waited := a.clock.Now().Sub(c.since) >= a.cfg.Timers.SwitchWait
	if c.cancelled && waited {
		*c = closed{}
	}
	if c.act == "" {
		return safety.Closed{}
	}
	return safety.Closed{Act: c.act, At: c.at, Waited: waited, Cancelled: c.cancelled, Why: c.why}
}

// newPrimaryRun forgets what this primary run decided of the switch, of its stop and of the application's database: a primary change opens the cluster again, unless it is asked to stop or stopped here.
func (a *Member) newPrimaryRun() {
	a.switching.closed = closed{}
	a.stopping.CallOff()
	a.open = false
	a.body.ForgetAccess()
}

// decideOpen keeps the round's Open for Keep, forgets the closed state once the endpoint is handed over, and says once that this cluster serves the endpoint it took. A cluster asked to stop, or whose folder holds its "stopped here" marker or is not read yet, stays closed whatever the core says; a standby reads its folder too, so it can open while the store is down.
func (a *Member) decideOpen(ctx context.Context, k safety.Knowledge) {
	stopped := a.wanted.Stop
	a.unread = false
	if !stopped && !k.Log.Handed() && k.Log.Cluster != "" {
		var known bool
		stopped, known = a.stopping.Stopped(ctx, k.Log.Cluster)
		a.unread = !known
	}
	if !k.Postgres.Primary {
		a.newPrimaryRun()
		return
	}
	if k.Log.Handed() {
		a.switching.closed = closed{}
	}
	open := safety.Open(k) && !stopped && !a.unread
	a.open = open
	a.body.SetAccess(open)
	if n := k.Log.Number(); open && n > a.switching.served {
		a.switching.served = n
		a.log.Info("this cluster serves the endpoint", "number", n)
	}
}

func (a *Member) close(ctx context.Context, act string) error {
	return a.body.Close(ctx, func(ctx context.Context) error {
		at, err := a.pg.Close(ctx)
		if err != nil {
			return err
		}
		a.switching.closed = closed{act: act, at: at, since: a.clock.Now()}
		a.log.Info("the cluster is closed to the application", "for", act, "at", at)
		return nil
	})
}

func (a *Member) reopen(why string) {
	a.switching.closed = closed{act: a.switching.closed.act, since: a.clock.Now(), cancelled: true, why: why}
	a.log.Info("the switch is cancelled; the cluster serves again", "why", why)
}

// answerSwitch is the serving cluster's answer to a switch, carried out before it is given; a yes carries what the rows do not, read again on every yes.
func (a *Member) answerSwitch(ctx context.Context, k safety.Knowledge, act cluster.Act) (cluster.YesAnswer, error) {
	if k.Postgres.Primary {
		uncarried, err := a.uncarried(ctx)
		if err != nil {
			return cluster.YesAnswer{}, err
		}
		k.Uncarried = uncarried
	}
	d, yes := safety.AnswerYes(k, act)
	if err := a.carryOutSwitch(ctx, d); err != nil {
		return cluster.YesAnswer{}, err
	}
	if !yes.Yes {
		a.saySwitch(yes.Why)
		return yes, nil
	}
	carried, err := a.carried(ctx)
	if err != nil {
		return cluster.YesAnswer{}, err
	}
	yes.Switch.Carried = carried
	a.saySwitch(fmt.Sprintf("the endpoint is handed to %s under number %d", act.To.Name, yes.Switch.Number))
	return yes, nil
}

// openOn is the taker's answer to the server's yes, carried out before it is given.
func (a *Member) openOn(ctx context.Context, k safety.Knowledge, q cluster.OpenRequest) (cluster.OpenAnswer, error) {
	d, answer := safety.OpenOn(k, q)
	if err := a.carryOutSwitch(ctx, d); err != nil {
		return cluster.OpenAnswer{}, err
	}
	switch {
	case answer.Why != "":
		a.saySwitch(answer.Why)
	case len(d.Steps) > 0:
		a.saySwitch(fmt.Sprintf("opening on the yes for number %d", q.Yes.Number))
	}
	return answer, nil
}

// carryOutSwitch carries out a step of the switch and marks it, so the round decides on what is true after it.
func (a *Member) carryOutSwitch(ctx context.Context, d safety.Decision) error {
	a.switching.acted = a.switching.acted || len(d.Steps) > 0
	return a.carryOutFirst(ctx, d)
}

func (a *Member) carried(ctx context.Context) (cluster.Carried, error) {
	ctx, cancel := a.body.WithinRound(ctx)
	defer cancel()
	return a.pg.Carried(ctx)
}

func (a *Member) saySwitch(what string) { a.switching.said, a.switching.saidAt = what, a.clock.Now() }

// switchSaid is what the switch did or waited for within the last PrimaryLost.
func (a *Member) switchSaid() string {
	if a.clock.Now().Sub(a.switching.saidAt) >= a.base.Timers.PrimaryLost {
		return ""
	}
	return a.switching.said
}

// refuseSwitch keeps a refusal of the switch that needs a human.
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
