package member

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/founding"
	"github.com/moyilmaz6/matriarch/internal/safety"
)

// heardServing is what the cluster this one follows answered lately: hearsay, kept for PrimaryLost.
type heardServing struct {
	asking   bool
	follow   cluster.FollowAnswer
	followAt time.Time
	statuses map[cluster.MemberID]servingStatus
}

type servingStatus struct {
	answer cluster.StatusAnswer
	at     time.Time
}

// identifyServing addresses the cluster this one follows by its identity once it is known: the claim's FromCluster, then the log's Follows.
func (a *Member) identifyServing(k safety.Knowledge) {
	if a.serving == nil {
		return
	}
	switch {
	case k.Log.Follows().Cluster != "":
		a.serving.Identify(k.Log.Follows().Cluster)
	case a.wanted.Founding.Kind == founding.Following && a.place.state.Identity.FromCluster != "":
		a.serving.Identify(a.place.state.Identity.FromCluster)
	}
}

// askServing asks every member of the cluster this one names, off the round, the asks of one round together and one round at a time; the answers arrive on the round.
func (a *Member) askServing(ctx context.Context, ms ...cluster.Message) {
	if a.serving == nil || a.heardServing.asking {
		return
	}
	a.heardServing.asking = true
	go func() {
		ask, cancel := a.body.WithinRound(ctx)
		defer cancel()
		to := a.serving.Resolve(ask)
		var mu sync.Mutex
		var wg sync.WaitGroup
		var answers []cluster.Answer
		for _, m := range ms {
			wg.Go(func() {
				got := a.serving.Ask(ask, to, m)
				mu.Lock()
				answers = append(answers, got...)
				mu.Unlock()
			})
		}
		wg.Wait()
		a.body.Deliver(ctx, func() {
			a.heardServing.asking = false
			a.hearServing(answers)
		})
	}()
}

// hearServing keeps the best answer to a FollowRequest, the primary's: the newest term, and in it one that is not refused; each member's status answer; and the switch's yes, else what the primary said.
func (a *Member) hearServing(answers []cluster.Answer) {
	now := a.clock.Now()
	var best *cluster.FollowAnswer
	for _, answer := range answers {
		if s, ok := answer.(cluster.StatusAnswer); ok {
			a.heardServing.statuses[s.Status.Member] = servingStatus{answer: s, at: now}
		}
	}
	primary, _ := a.servingPrimary()
	for _, answer := range answers {
		switch answer := answer.(type) {
		case cluster.FollowAnswer:
			if best == nil || cmp.Or(cmp.Compare(answer.Term, best.Term), cmp.Compare(best.Why, answer.Why)) > 0 {
				best = &answer
			}
		case cluster.YesAnswer:
			a.hearSwitchYes(answer, primary.Status.Member)
		}
	}
	if best != nil {
		a.heardServing.follow, a.heardServing.followAt = *best, now
	}
}

func (a *Member) hearSwitchYes(answer cluster.YesAnswer, primary cluster.MemberID) {
	switch {
	case answer.Yes && answer.Switch.Number > 0:
		a.switching.yes, a.switching.yesAt = answer.Switch, a.clock.Now()
	case answer.Yes || answer.From != primary:
	case strings.HasPrefix(answer.Why, "cannot be carried row by row"):
		a.saySwitch(answer.Why)
		a.refuseSwitch("the switch is refused: " + answer.Why)
	default:
		a.saySwitch(answer.Why)
		a.refuseSwitch("")
	}
}

// servingPrimary is the newest primary's status answer of the cluster this one names, heard within PrimaryLost.
func (a *Member) servingPrimary() (cluster.StatusAnswer, bool) {
	var best cluster.StatusAnswer
	found := false
	for _, s := range a.servingStatuses() {
		if s.Status.Role == cluster.Primary && (!found || s.Status.Term > best.Status.Term) {
			best, found = s, true
		}
	}
	return best, found
}

// servingFollow is the answer to the founder's last FollowRequest, zero once it is older than PrimaryLost.
func (a *Member) servingFollow() cluster.FollowAnswer {
	if a.clock.Now().Sub(a.heardServing.followAt) >= a.base.Timers.PrimaryLost {
		return cluster.FollowAnswer{}
	}
	return a.heardServing.follow
}

// servingStatuses are the status answers of the cluster this one follows heard within PrimaryLost.
func (a *Member) servingStatuses() []cluster.StatusAnswer {
	now := a.clock.Now()
	maps.DeleteFunc(a.heardServing.statuses, func(_ cluster.MemberID, s servingStatus) bool { return now.Sub(s.at) >= a.base.Timers.PrimaryLost })
	var answers []cluster.StatusAnswer
	for _, id := range slices.Sorted(maps.Keys(a.heardServing.statuses)) {
		answers = append(answers, a.heardServing.statuses[id].answer)
	}
	return answers
}

// follow is every primary's look at its following, said once per reason when it is broken, and the driver's part in the switch: while it follows, each round it asks the cluster it follows how it stands, together with the switch's yes; once it has handed the endpoint over it stops here at the switch, and while it is asked to stop it stops here at its last write.
func (a *Member) follow(ctx context.Context, k safety.Knowledge) {
	if !k.Postgres.Primary {
		a.body.Changed("following broken", "")
		a.broken = ""
		return
	}
	broken := safety.Broken(k, a.servingStatuses())
	if a.body.Changed("following broken", broken) && broken != "" {
		a.log.Error("the following is broken and needs a human", "why", broken)
	}
	a.broken = broken
	switch {
	case k.Log.Handed():
		a.stopping.Here(ctx, k.Log.Cluster, cluster.History{Term: k.Log.History().Term, End: max(k.Log.SwitchAt(), k.Log.TermAt)}, k.Log.Follows().Cluster, "the switch")
	case a.wanted.Stop:
		a.stopHere(ctx, k)
	case a.serving != nil && !k.Log.Serves():
		a.askServing(ctx, append([]cluster.Message{cluster.StatusRequest{}}, a.takeSwitch(ctx, k, broken)...)...)
	}
}

// takeSwitch is the driver while it follows: it asks for the switch's yes while the following holds, as soon as it is ready, or while that cluster's primary has handed the endpoint to it; it opens on a yes heard within PrimaryLost.
func (a *Member) takeSwitch(ctx context.Context, k safety.Knowledge, broken string) []cluster.Message {
	var asks []cluster.Message
	s, heard := a.servingPrimary()
	if broken == "" || heard && s.Follows.Cluster == k.Log.Cluster && s.Number > k.Log.Number() {
		to := cluster.Follows{Cluster: k.Log.Cluster, Name: a.wanted.Name}
		asks = append(asks, cluster.YesRequest{Act: cluster.Act{ID: "switch-" + a.wanted.Name, Kind: cluster.Switch, Follower: k.Postgres.Subscription, To: to}})
	}
	if a.clock.Now().Sub(a.switching.yesAt) < a.base.Timers.PrimaryLost {
		if _, err := a.openOn(ctx, k, cluster.OpenRequest{Yes: a.switching.yes}); err != nil {
			a.log.Warn("opening on the switch's yes failed; tried again next round", "err", err)
		}
	}
	return asks
}

// stopHere is the primary's part in the stop the controller asks for: it closes the cluster to the application once in this primary run, which needs no yes, and its "stopped here" marker is written once the store holds the log through where the log ended then. A stop is no switch: the core never opens it again, only the stop's end does.
func (a *Member) stopHere(ctx context.Context, k safety.Knowledge) {
	if a.stopAt == 0 {
		err := a.body.Close(ctx, func(ctx context.Context) error {
			at, err := a.pg.Close(ctx)
			if err == nil {
				a.stopAt = at
				a.log.Info("the cluster is closed to the application for its stop", "at", at)
			}
			return err
		})
		if err != nil {
			a.log.Warn("the cluster is not closed to the application yet; tried again next round", "err", err)
			return
		}
	}
	a.stopping.Here(ctx, k.Log.Cluster, cluster.History{Term: k.Log.History().Term, End: a.stopAt}, "", "its last write")
}

// askedToBeFollowed keeps when a following's slot was asked for; Keep makes it while the ask is younger than PrimaryLost.
func (a *Member) askedToBeFollowed(slot string) {
	a.followed.mu.Lock()
	defer a.followed.mu.Unlock()
	a.followed.at[slot] = a.clock.Now()
}

// followings are the followings this primary holds, without one it is still making: asked for, with no usable slot yet.
func (a *Member) followings() []cluster.Follower {
	asked := a.FollowingsAsked()
	return slices.DeleteFunc(slices.Clone(a.known.Postgres.Followers), func(f cluster.Follower) bool { return f.Lost && slices.Contains(asked, f.Slot) })
}

// FollowingsAsked are the slots of the followings asked for within the last PrimaryLost; Keep makes each.
func (a *Member) FollowingsAsked() []string {
	now := a.clock.Now()
	a.followed.mu.Lock()
	defer a.followed.mu.Unlock()
	maps.DeleteFunc(a.followed.at, func(_ string, at time.Time) bool { return now.Sub(at) >= a.base.Timers.PrimaryLost })
	return slices.Sorted(maps.Keys(a.followed.at))
}
