package safety

import (
	"fmt"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

type Closed struct {
	Act               string
	At, Last          cluster.Position
	Waited, Cancelled bool
	Why               string
}

const NotAskedAgain = "the switch was not asked for again within twice primaryLost"

func (c Closed) closed() bool { return c.Act != "" && !c.Cancelled }

// SwitchConfirmed is false while a hand-over is in the log and may still be lost with it.
func SwitchConfirmed(k Knowledge) bool {
	at := k.Log.SwitchAt()
	return at == 0 || confirmedAt(k, at)
}

func Open(k Knowledge) bool {
	return k.Postgres.Primary && !lost(k) && !k.Log.Empty() && k.Log.Serves() && !k.Closed.closed() && SwitchConfirmed(k)
}

func approveSwitch(k Knowledge, act cluster.Act, refuse refusal) (Decision, cluster.YesAnswer) {
	name := act.To.Name
	closed := k.Closed.closed()
	reopen := func(why string) (Decision, cluster.YesAnswer) {
		if closed {
			return refuse(do(Reopen{why}), why)
		}
		return refuse(Decision{}, why)
	}
	f, held := following(k.Postgres.Followers, act.Follower)
	follows := act.Follower != ""
	switch {
	case act.To.Cluster == "" || name == "":
		return refuse(Decision{}, "it names no cluster to switch to")
	case k.Log.Handed() && k.Log.Follows().Cluster == act.To.Cluster:
		return decidedSwitch(k, act, refuse)
	case !k.Log.Serves():
		return refuse(Decision{}, followsItself(k))
	case closed && k.Closed.Act != act.ID:
		return refuse(Decision{}, "the cluster is closed for another switch")
	case k.Next.Cluster != act.To.Cluster:
		return refuse(Decision{}, fmt.Sprintf("the birth of %s is being read", name))
	case k.Next.After() != k.Log.Cluster:
		return reopen(fmt.Sprintf("%s was not born to come after this cluster", name))
	case follows && !carried(k.Uncarried):
		return reopen("cannot be carried row by row: " + uncarriedParts(k.Uncarried))
	case follows && (!held || !f.Streaming):
		return reopen(fmt.Sprintf("the following of %s is not live", name))
	case !closed && follows && k.Log.End > f.At && k.Log.End-f.At > cluster.CloseBehind:
		return refuse(Decision{}, fmt.Sprintf("%s is %d bytes behind; the switch waits until it is close", name, k.Log.End-f.At))
	case !closed && k.Closed.Act == act.ID && k.Closed.Cancelled:
		return refuse(Decision{}, fmt.Sprintf("cancelled: %s; asked again after twice primaryLost", k.Closed.Why))
	case !closed:
		return refuse(do(Close{act.ID}), "the cluster is being closed to the application")
	}
	waits := ""
	switch {
	case k.Stored < k.Closed.At:
		waits = fmt.Sprintf("the storage holds its log up to %s", k.Closed.At)
	case follows && f.At < k.Closed.At:
		waits = fmt.Sprintf("%s's majority holds %s", name, k.Closed.At)
	}
	switch {
	case waits != "" && k.Closed.Waited:
		return reopen("within twice primaryLost it was not so that " + waits)
	case waits != "":
		return refuse(Decision{}, "waiting until "+waits)
	}
	record := cluster.Switched{
		To: cluster.Follows{Cluster: act.To.Cluster, Name: name}, Number: k.Log.Number() + 1,
		End: cluster.History{Term: k.Log.History().Term, End: k.Closed.At}, Last: k.Closed.Last,
	}
	return refuse(do(Write{record}), "the switch record is being written")
}

func decidedSwitch(k Knowledge, act cluster.Act, refuse refusal) (Decision, cluster.YesAnswer) {
	if !SwitchConfirmed(k) {
		return refuse(Decision{}, "the switch record waits for confirmation")
	}
	var d Decision
	yes := cluster.SwitchYes{From: k.Log.Cluster, To: act.To.Cluster, Number: k.Log.Number(), Ended: k.Log.Ended()}
	return d, cluster.YesAnswer{From: k.Self, Term: k.Memory.Term, Act: act, Yes: true, Switch: yes}
}

func OpenOn(k Knowledge, q cluster.OpenRequest) (Decision, cluster.OpenAnswer) {
	var answer cluster.OpenAnswer
	number, n := k.Log.Number(), q.Yes.Number
	serving := k.Log.Serves() && number == n
	switch {
	case !k.Postgres.Primary || lost(k) || !settled(k):
		answer.Why = "only the settled primary of the cluster switched to opens"
	case q.Yes.To != k.Log.Cluster:
		answer.Why = fmt.Sprintf("the yes is for %s, not this cluster", q.Yes.To)
	case n == 0 || n < number || n == number && !serving:
		answer.Why = fmt.Sprintf("the yes for number %d is old: this cluster's number is %d", n, number)
	case serving:
	default:
		return do(Level{q.Yes.Carried}, EndSubscription{}, Write{cluster.Serving{Number: n, Ended: q.Yes.Ended}}), answer
	}
	return Decision{}, answer
}
