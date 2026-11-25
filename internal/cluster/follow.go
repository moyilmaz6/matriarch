package cluster

import "strings"

const followerSlotPrefix = "mtr_"

// MaxFollowerName is how long the name of a cluster that follows is: it is part of each database's slot, which names a Postgres slot.
const MaxFollowerName = 40

// Follower is one following as a serving primary sees it: At is the slot's confirmed position, Lost a publication with no usable slot on this primary.
type Follower struct {
	Name, Slot      string
	At              Position
	Streaming, Lost bool
}

// FollowRequest is a follower's founder asking the cluster that serves Endpoint for the slot of its following; with At zero a slot is made, with At set only a slot at exactly At answers.
type FollowRequest struct {
	Name     string
	Endpoint string
	Founder  MemberID
	At       Position
}

// FollowAnswer gives the slot at At on history number Term of the primary at Address, or Why it is refused; neither while the slot is being made.
type FollowAnswer struct {
	From    MemberID
	Cluster ClusterID
	Term    Term
	Address string
	Slot    string
	At      Position
	Why     string
}

func (FollowRequest) message() {}
func (FollowAnswer) answer()   {}

// Uncarried is what a following cannot carry row by row: ordinary tables without a primary key, unlogged tables and large objects.
type Uncarried struct {
	NoKey        []string
	Unlogged     []string
	LargeObjects int
}

// FollowerSlot names the slot and the publication of one founding of a follower.
func FollowerSlot(name string, founder MemberID) string {
	return followerSlotPrefix + strings.ReplaceAll(name, "-", "_") + "_" + string(founder)[:min(8, len(founder))]
}

func ParseFollowerSlot(slot string) (name string, ok bool) {
	rest, ok := strings.CutPrefix(slot, followerSlotPrefix)
	if !ok {
		return "", false
	}
	i := strings.LastIndex(rest, "_")
	if i <= 0 {
		return "", false
	}
	return strings.ReplaceAll(rest[:i], "_", "-"), true
}
