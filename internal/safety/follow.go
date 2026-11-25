package safety

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// AnswerFollow gives the slot's position; with a position asked it answers only from a slot at exactly that position and never makes one.
func AnswerFollow(k Knowledge, q cluster.FollowRequest, endpoint string) (Decision, cluster.FollowAnswer) {
	answer := cluster.FollowAnswer{From: k.Self}
	if !k.Postgres.Primary || lost(k) || !settled(k) {
		answer.Why = "only the settled primary of the cluster that serves is followed"
		return Decision{}, answer
	}
	slot := cluster.FollowerSlot(q.Name, q.Founder)
	answer.Cluster, answer.Term, answer.Slot = k.Log.Cluster, k.Log.History().Term, slot
	f, held := following(k.Postgres.Followers, slot)
	switch {
	case !k.Log.Serves():
		answer.Why = followsItself(k)
	case q.Endpoint != endpoint:
		answer.Why = fmt.Sprintf("this cluster serves the endpoint %s, not %s", endpoint, q.Endpoint)
	case !carried(k.Uncarried):
		answer.Why = "cannot be carried row by row: " + uncarriedParts(k.Uncarried)
	case q.At == 0 && held:
		answer.At = f.At
	case q.At == 0:
		return do(BeFollowed{slot}), answer
	case !held:
		answer.Why = "the slot is gone"
	case f.At != q.At:
		answer.Why = fmt.Sprintf("the slot has moved from %s to %s", q.At, f.At)
	default:
		answer.At = f.At
	}
	return Decision{}, answer
}

// Broken says why a follower's following is broken, empty while it holds or while the cluster it follows is unheard.
func Broken(k Knowledge, answers []cluster.StatusAnswer) string {
	f := k.Log.Follows()
	if f.Term == 0 || k.Postgres.Subscription == "" || !k.Postgres.Primary {
		return ""
	}
	if n := k.Postgres.Conflicts; n > 0 {
		return fmt.Sprintf("%d changes met a row that was missing, already there or changed in this cluster, which no longer matches the one it follows", n)
	}
	var primaries []cluster.StatusAnswer
	for _, a := range answers {
		if a.Status.Role == cluster.Primary && a.Status.Cluster == f.Cluster {
			primaries = append(primaries, a)
		}
	}
	for _, a := range primaries {
		if a.Status.Term > f.Term {
			return fmt.Sprintf("the primary of %s is of term %d, newer than term %d the following began in", f.Cluster, a.Status.Term, f.Term)
		}
	}
	for _, a := range primaries {
		if _, held := following(a.Followers, k.Postgres.Subscription); a.Status.Term == f.Term && !held {
			return "the cluster it follows no longer holds its slot"
		}
	}
	return ""
}

func followsItself(k Knowledge) string {
	f := k.Log.Follows()
	return fmt.Sprintf("this cluster follows %s itself", cmp.Or(f.Name, string(f.Cluster)))
}

func following(followers []cluster.Follower, slot string) (cluster.Follower, bool) {
	i := slices.IndexFunc(followers, func(f cluster.Follower) bool { return f.Slot == slot && !f.Lost })
	if i < 0 {
		return cluster.Follower{}, false
	}
	return followers[i], true
}

func carried(u cluster.Uncarried) bool {
	return len(u.NoKey) == 0 && len(u.Unlogged) == 0 && u.LargeObjects == 0
}

func uncarriedParts(u cluster.Uncarried) string {
	var parts []string
	if len(u.NoKey) > 0 {
		parts = append(parts, "tables without a primary key: "+strings.Join(u.NoKey, ", "))
	}
	if len(u.Unlogged) > 0 {
		parts = append(parts, "unlogged tables: "+strings.Join(u.Unlogged, ", "))
	}
	if u.LargeObjects > 0 {
		parts = append(parts, fmt.Sprintf("large objects: %d", u.LargeObjects))
	}
	return strings.Join(parts, "; ")
}

func approveUnfollow(k Knowledge, act cluster.Act, refuse refusal) (Decision, cluster.YesAnswer) {
	yes := cluster.YesAnswer{From: k.Self, Term: k.Memory.Term, Act: act, Yes: true}
	if _, ok := cluster.ParseFollowerSlot(act.Follower); !ok {
		return refuse(Decision{}, "it names no following's slot")
	}
	switch {
	case slices.ContainsFunc(k.Postgres.Followers, func(f cluster.Follower) bool { return f.Slot == act.Follower }):
		return do(Unfollow{act.Follower}), yes
	}
	return Decision{}, yes
}
