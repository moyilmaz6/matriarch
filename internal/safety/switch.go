package safety

import (
	"fmt"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// Closed is a primary run's memory of the one switch it closed the cluster for.
type Closed struct {
	Act               string
	At                cluster.Position
	Waited, Cancelled bool
	Why               string
}

func (c Closed) closed() bool { return c.Act != "" && !c.Cancelled }

func switchConfirmed(k Knowledge) bool {
	at := k.Log.SwitchAt()
	return at == 0 || confirmedAt(k, at)
}

// Open says whether the application is let into its database.
func Open(k Knowledge) bool {
	return k.Postgres.Primary && !lost(k) && !k.Log.Empty() && k.Log.Serves() && !k.Closed.closed() && switchConfirmed(k)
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
	switch {
	case act.To.Cluster == "" || name == "":
		return refuse(Decision{}, "it names no cluster to switch to")
	case k.Log.Handed() && k.Log.Follows().Cluster == act.To.Cluster:
		return decidedSwitch(k, act, refuse)
	case !k.Log.Serves():
		return refuse(Decision{}, followsItself(k))
	case closed && k.Closed.Act != act.ID:
		return refuse(Decision{}, "the cluster is closed for another switch")
	case !carried(k.Uncarried):
		return reopen("cannot be carried row by row: " + uncarriedParts(k.Uncarried))
	case !held || !f.Streaming:
		return reopen(fmt.Sprintf("the following of %s is not live", name))
	case !closed && k.Log.End > f.At && k.Log.End-f.At > cluster.CloseBehind:
		return refuse(Decision{}, fmt.Sprintf("%s is %d bytes behind; the switch waits until it is close", name, k.Log.End-f.At))
	case !closed && k.Closed.Act == act.ID && k.Closed.Cancelled:
		return refuse(Decision{}, fmt.Sprintf("cancelled: %s; asked again after twice primaryLost", k.Closed.Why))
	case !closed:
		return refuse(do(Close{act.ID}), "the cluster is being closed to the application")
	case f.At < k.Closed.At && !k.Closed.Waited:
		return refuse(Decision{}, fmt.Sprintf("waiting until %s's majority holds %s", name, k.Closed.At))
	case f.At < k.Closed.At:
		why := name + " did not confirm within twice primaryLost"
		return refuse(do(Reopen{why}), "cancelled: "+why)
	}
	record := cluster.Switched{To: cluster.Follows{Cluster: act.To.Cluster, Name: name}, Number: k.Log.Number() + 1}
	return refuse(do(Write{record}), "the switch record is being written")
}

func decidedSwitch(k Knowledge, act cluster.Act, refuse refusal) (Decision, cluster.YesAnswer) {
	if !switchConfirmed(k) {
		return refuse(Decision{}, "the switch record waits for confirmation")
	}
	var d Decision
	yes := cluster.SwitchYes{From: k.Log.Cluster, To: act.To.Cluster, Number: k.Log.Number()}
	return d, cluster.YesAnswer{From: k.Self, Term: k.Memory.Term, Act: act, Yes: true, Switch: yes}
}

// OpenOn opens the taker on the server's yes: the sequences and users, then its own Serving record.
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
		return do(Level{q.Yes.Carried}, EndSubscription{}, Write{cluster.Serving{Number: n}}), answer
	}
	return Decision{}, answer
}
