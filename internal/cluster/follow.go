package cluster

import "strings"

const followerSlotPrefix = "mtr_"

const MaxFollowerName = 40

type Follower struct {
	Name, Slot      string
	At              Position
	Streaming, Lost bool
}

type FollowRequest struct {
	Name     string
	Endpoint string
	Founder  MemberID
	At       Position
}

type FollowAnswer struct {
	From    MemberID
	Cluster ClusterID
	Term    Term
	Address string
	Slot    string
	At      Position
	Why     string
	Gone    bool
}

func (FollowRequest) message() {}
func (FollowAnswer) answer()   {}

type Uncarried struct {
	NoKey        []string
	Unlogged     []string
	LargeObjects int
}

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
