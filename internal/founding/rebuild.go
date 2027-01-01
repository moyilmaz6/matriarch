package founding

import (
	"fmt"
	"slices"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// rebuild founds the database that an answer named in the end of the one before it. That end is written, so nothing here can be taken back.
func rebuild(k Knowledge) Decision {
	r, marker := k.Place.Rebuild, k.Place.Identity
	k.Intent = Intent{Kind: Recovering, Name: r.Answer.Name, Endpoint: k.Intent.Endpoint}
	old := slices.Contains(r.Left.Before, k.Log.Cluster)
	switch {
	case !k.Place.Reachable:
		return wait("the place cannot be reached")
	case !k.Log.Empty() && !old && k.Log.Cluster != marker.Cluster:
		return refuse(fmt.Sprintf("%v: the disk belongs to cluster %s", ErrForeign, k.Log.Cluster))
	case marker.Founder == k.Self:
		return found(k)
	case old && k.Postgres.Running:
		return do(Hold{})
	case marker.Born():
		return wait(fmt.Sprintf("%s rebuilds the database; waiting for its first copy", marker.Founder))
	}
	for _, id := range r.Answer.Waits {
		if !slices.ContainsFunc(disks(k), func(d cluster.Status) bool { return d.Member == id && holds(r.Left, d) }) {
			return wait(fmt.Sprintf("the rebuild waits for %s, whose disk held the database when its question was asked and does not answer with it now", id))
		}
	}
	for _, p := range heard(k) {
		if slices.Contains(r.Left.Before, p.Cluster) && !p.Stopped && !p.Marked && !p.Unreadable {
			return wait(fmt.Sprintf("the rebuild waits until %s has read that its database ended and has stopped", p.Member))
		}
	}
	return claim(k)
}

// Empties is how many empty disks a rebuild begins with. It begins smaller where the machines it waits for hold the slots, and grows afterwards.
func Empties(members int, source cluster.Source, waits []cluster.MemberID) int {
	if source.Member != "" {
		members--
	}
	return min(members, cluster.MaxSlots-len(waits))
}

// sources is everything a founding may take its data from. Only a rebuild takes it from a disk, and one of one instance has all of it in the store.
func sources(k Knowledge) []cluster.Source {
	all, left := slices.Clone(k.Sources), k.Place.Rebuild.Left
	if k.Members == 1 {
		return all
	}
	for _, d := range disks(k) {
		if s, ok := DiskSource(left, d); ok && !slices.Contains(left.Lost, d.Member) {
			all = append(all, s)
		}
	}
	return all
}

func disks(k Knowledge) []cluster.Status {
	return append([]cluster.Status{{Member: k.Self, Cluster: k.Log.Cluster, History: k.Log.History(), Lineage: k.Log.Lineage}}, heard(k)...)
}

func holds(left cluster.Left, d cluster.Status) bool {
	_, ok := DiskSource(left, d)
	return ok
}

// DiskSource is a machine's disk as something to rebuild from.
func DiskSource(left cluster.Left, d cluster.Status) (cluster.Source, bool) {
	reach, ok := left.Holds(d.Cluster, d.History, d.Lineage)
	if d.Cluster == "" || !ok || d.Marked || d.Unreadable || d.History == (cluster.History{}) {
		return cluster.Source{}, false
	}
	return cluster.Source{Member: d.Member, Cluster: d.Cluster, History: d.History, Reach: reach}, true
}
