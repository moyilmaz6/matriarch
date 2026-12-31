// Package housekeeping decides the controller's next change to pods and disks.
package housekeeping

import (
	"fmt"
	"slices"
	"strings"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

const Slots = 6

type Knowledge struct {
	Members          int
	Declared         []cluster.MemberID
	Slots            [Slots]Slot
	Replicas         int
	ReplicaSlots     [cluster.MaxReplicas]Slot
	Shared           Shared
	Foreign          []string
	Endpoint         Endpoint
	Follows, Serves  bool
	FollowsGone      bool
	Followers        []Follower
	Recovery         Recovery
	Silent           []cluster.MemberID
	SilentUnadmitted []int
	SilentUnknown    []int
	SilentReplicas   []int
	StrayReplicas    []string
	Whole            bool
	Rebuild          cluster.MemberID
	Clusters         []cluster.ClusterID
	Founded          cluster.Membership
	Probe            Probe
	Scratch          Scratch
}

type Scratch struct {
	Due, Exists, Done bool
}

type Probe struct {
	Wanted bool
	Exists bool
	Delete []string
}

type Follower struct {
	Slot, Name string
	Gone       bool
}

type Recovery struct {
	Goes, Claimed, Founded bool
	Source                 cluster.MemberID
	Cluster, From          cluster.ClusterID
}

type Slot struct {
	Pod         Pod
	Disk        string
	DiskMade    cluster.Moment
	Member      cluster.MemberID
	Standing    *cluster.StatusAnswer
	Leaving     bool
	Shape       string
	Restart     string
	Settings    string
	Due         bool
	Issuing     string
	Lost, Going bool
}

type Pod struct {
	Exists   bool
	UID      string
	Ready    bool
	Deleting bool
	Ended    bool
	Leaving  bool
	Domain   string
	Unplaced string
	Kept     bool
	Shape    string
	Started  bool
	Waiting  string
}

func (s Slot) old() bool {
	return s.Disk != "" && s.Pod.Exists && (s.Pod.Shape != s.Shape || s.Restart != "")
}

func (s Slot) onShape() bool {
	return s.Disk != "" && s.Pod.Exists && s.Pod.Shape == s.Shape && s.Restart == ""
}

func (s Slot) current() bool {
	return s.onShape() && s.Standing != nil && s.Standing.Settings == s.Settings
}

func rolled(shape, restart string) string {
	if restart == "" {
		return shape
	}
	return shape + "-" + restart
}

func (s Slot) member() cluster.MemberID {
	if s.Standing != nil && s.Standing.Status.Member != "" {
		return s.Standing.Status.Member
	}
	return s.Member
}

type Shared struct {
	MembersService  bool
	WritersService  bool
	ReadersService  bool
	ReplicasService bool
	Budget          bool
	App             Secret
	Authority       bool
	Password        string
	ReplicaDue      bool
	ReplicaIssuing  string
}

type Secret uint8

const (
	Missing Secret = iota
	Stale
	Behind
	Made
)

type Endpoint uint8

const (
	EndpointNowhere Endpoint = iota
	EndpointHere
	EndpointElsewhere
)

type Change interface{ change() }

type CreateShared struct{}

type PointEndpoint struct{}

type MakeApp struct{}

type IssueReplicaCertificate struct{}

type Issue struct {
	Slot    int
	Replica bool
}

type SetLeaving struct {
	Slot    int
	Leaving bool
}

type CreateDisk struct {
	Slot    int
	Replica bool
}

type CreatePod struct {
	Slot    int
	Disk    string
	Replica bool
}

type Take struct {
	Act  cluster.Act
	Slot int
	Disk string
}

type CutOff struct {
	Member cluster.MemberID
	Slot   int
}

type DeletePod struct {
	Slot    int
	Replica bool
}

type NoteMember struct {
	Slot    int
	Member  cluster.MemberID
	Replica bool
}

type EraseUnadmitted struct {
	Slot    int
	Replica bool
	Member  cluster.MemberID
	Why     string
}

type EraseStray struct{ Disk string }

type SetAside struct {
	Slot int
	Why  string
}

type CreateProbe struct{}

type DeleteProbe struct{ Pod string }

type EraseLost struct{ Slot int }

type CreateScratch struct{}

type DeleteScratch struct{}

type Wait struct{ Why string }

const Idle = "nothing to do"

func (CreateShared) change()            {}
func (PointEndpoint) change()           {}
func (MakeApp) change()                 {}
func (IssueReplicaCertificate) change() {}
func (Issue) change()                   {}
func (SetLeaving) change()              {}
func (CreateDisk) change()              {}
func (CreatePod) change()               {}
func (DeletePod) change()               {}
func (Take) change()                    {}
func (CutOff) change()                  {}
func (NoteMember) change()              {}
func (EraseUnadmitted) change()         {}
func (EraseStray) change()              {}
func (SetAside) change()                {}
func (CreateProbe) change()             {}
func (DeleteProbe) change()             {}
func (EraseLost) change()               {}
func (CreateScratch) change()           {}
func (DeleteScratch) change()           {}
func (Wait) change()                    {}

func Decide(k Knowledge) Change {
	if len(k.Foreign) > 0 {
		return Wait{Why: fmt.Sprintf("%s carries a name of this cluster's but is not Matriarch's", strings.Join(k.Foreign, ", "))}
	}
	if k.Replicas > 0 {
		return replicaInstall(k)
	}
	if !k.Shared.MembersService || !k.Shared.WritersService || !k.Shared.ReadersService || !k.Shared.Budget {
		return CreateShared{}
	}
	if k.Endpoint == EndpointNowhere && k.Follows {
		return Wait{Why: "the endpoint points at no cluster; the cluster it follows points it"}
	}
	if k.Endpoint == EndpointNowhere || k.Endpoint == EndpointElsewhere && k.Serves {
		return PointEndpoint{}
	}
	v := Look(k)
	again := v.disks == 0 || founds(k) || founded(k, v)
	if k.Endpoint == EndpointHere && k.Shared.Authority && (k.Shared.App == Missing || k.Shared.App == Behind || k.Shared.App == Stale && again) {
		if change, ok := app(k); ok {
			return change
		}
	}
	if k.Members == 1 {
		return single(k)
	}
	if change, ok := cutOff(k, v); ok {
		return change
	}
	if change, ok := pods(k.Slots[:], false, k.Probe); ok {
		return change
	}
	if k.Recovery.Goes && !k.Recovery.Founded {
		return recoveryDisks(k, v)
	}
	held := Idle
	if change, why := unadmitted(k, v); change != nil {
		return change
	} else if why != "" {
		held = why
	}
	if change, why := marks(k, v); change != nil {
		return change
	} else if why != "" && held == Idle {
		held = why
	}
	if change, why := disks(k, v); change != nil {
		return change
	} else if why != "" {
		held = why
	}
	if p := v.Primary; p != nil && len(p.Status.CannotRewind) > 0 {
		for _, id := range k.Declared {
			if v.Membership.Contains(id) && v.Gone(id) && !slices.Contains(p.Retired, id) {
				return Take{Act: cluster.Act{ID: "retire-" + string(id), Kind: cluster.RetireMember, Member: id}, Slot: -1}
			}
		}
	}
	if lost, ok := v.lost(); ok {
		switch {
		case v.waitsForSilence():
			held = "waiting for a silent slot before a member is called lost"
		case v.claimed < k.Members && v.Membership.Size() <= k.Members:
			held = "waiting for the replacement of a lost member to be admitted"
		default:
			return remove(lost, -1, "")
		}
	}
	if v.claimed > k.Members {
		if id, ok := v.extra(); ok {
			return remove(id, -1, "")
		}
	}
	if k.Whole {
		for i, s := range k.Slots {
			if a := s.Standing; a != nil && !s.Pod.Deleting && v.Membership.Removed(a.Status.Member) && v.contained(a.Status) {
				id := a.Status.Member
				return Take{Act: cluster.Act{ID: "erase-" + string(id), Kind: cluster.EraseDisk, Member: id}, Slot: i, Disk: s.Disk}
			}
		}
	}
	for i, s := range k.Slots {
		a := s.Standing
		if a == nil || a.Status.Cluster == "" || a.Status.Cluster == v.Cluster {
			continue
		}
		if k.Recovery.From != "" && a.Status.Cluster == k.Recovery.From {
			if k.Whole {
				return SetAside{Slot: i, Why: fmt.Sprintf("a disk of cluster %s, which the cluster was recovered from", a.Status.Cluster)}
			}
			held = fmt.Sprintf("slot %d holds a disk of cluster %s, which the cluster was recovered from; it is set aside once the cluster is whole", i, a.Status.Cluster)
			continue
		}
		held = fmt.Sprintf("slot %d holds a disk of another cluster, %s", i, a.Status.Cluster)
	}
	if f, ok := goneFollower(k); ok {
		return Take{Act: cluster.Act{ID: "unfollow-" + f.Slot, Kind: cluster.Unfollow, Follower: f.Slot}, Slot: -1}
	}
	if change, ok := roll(k, v); ok {
		return change
	}
	return wait(k.Slots[:], false, held)
}

func single(k Knowledge) Change {
	s := k.Slots[0]
	switch {
	case (s.Disk == "" || s.Lost) && s.Pod.Exists && s.Pod.Ended && !s.Pod.Deleting:
		return DeletePod{Slot: 0}
	case (s.Disk == "" || s.Lost) && (s.Pod.Exists || s.Going):
		return wait(k.Slots[:1], false, "the disk of slot 0 is gone; the instance is restored from the store once Kubernetes reports its old pod and disk gone")
	case s.Lost:
		return EraseLost{Slot: 0}
	case s.Disk != "" && s.Standing != nil && s.Standing.Status.Superseded:
		return SetAside{Slot: 0, Why: "its disk lost to another disk's log in the store; it is kept, and the instance is restored from the store"}
	}
	if change, ok := pods(k.Slots[:1], false, k.Probe); ok {
		return change
	}
	switch {
	case s.Disk == "":
		return CreateDisk{Slot: 0}
	case s.old() && !s.Pod.Deleting:
		return DeletePod{Slot: 0}
	case k.Scratch.Done:
		return DeleteScratch{}
	case k.Scratch.Due && !k.Scratch.Exists:
		return CreateScratch{}
	}
	return wait(k.Slots[:1], false, Idle)
}

func app(k Knowledge) (Change, bool) {
	if k.Shared.Password == "" {
		return MakeApp{}, true
	}
	return nil, false
}

func pods(slots []Slot, replica bool, probe Probe) (Change, bool) {
	for i, s := range slots {
		if s.Due && (s.Disk != "" || s.Pod.Exists) {
			return Issue{Slot: i, Replica: replica}, true
		}
	}
	if len(probe.Delete) > 0 {
		return DeleteProbe{Pod: probe.Delete[0]}, true
	}
	if probe.Wanted && !probe.Exists {
		return CreateProbe{}, true
	}
	for i, s := range slots {
		if s.Pod.Exists && (s.Pod.Kept || s.Pod.Ended && !s.Pod.Deleting || s.replaceable()) {
			return DeletePod{Slot: i, Replica: replica}, true
		}
		if s.Disk != "" && !s.Pod.Exists && s.Issuing != "" {
			return Wait{Why: fmt.Sprintf("the certificate of %s is not issued yet: %s", SlotWord(i, replica), s.Issuing)}, true
		}
		if s.Disk != "" && !s.Pod.Exists {
			return CreatePod{Slot: i, Disk: s.Disk, Replica: replica}, true
		}
	}
	for i, s := range slots {
		if s.Disk != "" && s.Standing != nil && s.Standing.Status.Member != "" && s.Standing.Status.Member != s.Member {
			return NoteMember{Slot: i, Member: s.Standing.Status.Member, Replica: replica}, true
		}
	}
	return nil, false
}

func replicaInstall(k Knowledge) Change {
	if !k.Shared.ReplicasService || !k.Shared.ReadersService {
		return CreateShared{}
	}
	switch k.Endpoint {
	case EndpointNowhere:
		return PointEndpoint{}
	case EndpointElsewhere:
		return Wait{Why: "the endpoint's names in this namespace point at another cluster's"}
	}
	switch {
	case k.Shared.ReplicaDue:
		return IssueReplicaCertificate{}
	case k.Shared.ReplicaIssuing != "":
		return Wait{Why: "the read replicas' certificate is not issued yet: " + k.Shared.ReplicaIssuing}
	}
	if k.Shared.App != Made {
		if change, ok := app(k); ok {
			return change
		}
	}
	if change, ok := pods(k.ReplicaSlots[:], true, k.Probe); ok {
		return change
	}
	held := Idle
	if change, why := replicas(k); change != nil {
		return change
	} else if why != "" {
		held = why
	}
	if change, ok := rollReplicas(k); ok {
		return change
	}
	return wait(k.ReplicaSlots[:], true, held)
}

func goneFollower(k Knowledge) (Follower, bool) {
	var lowest Follower
	for _, f := range k.Followers {
		if f.Gone && (lowest.Slot == "" || f.Slot < lowest.Slot) {
			lowest = f
		}
	}
	return lowest, lowest.Slot != ""
}

func (s Slot) replaceable() bool {
	return s.old() && !s.Pod.Deleting && (!s.Pod.Started || s.Member == "" && s.Standing == nil)
}

func roll(k Knowledge, v View) (Change, bool) {
	p := v.Primary
	if p == nil {
		return nil, false
	}
	at := slices.IndexFunc(k.Slots[:], func(s Slot) bool { return s.member() == p.Status.Member })
	if at < 0 {
		return nil, false
	}
	if _, stopped := Stopped(k, v); stopped {
		return nil, false
	}
	standby := func(id cluster.MemberID) bool { return id != p.Status.Member }
	if slot := lowestOld(k, func(id cluster.MemberID) bool {
		return standby(id) && !slices.Contains(p.Streaming, id)
	}); slot >= 0 {
		return stop(k, slot)
	}
	switch primary := k.Slots[at]; {
	case primary.current():
		if !k.Whole {
			return nil, false
		}
		return stop(k, lowestOld(k, standby))
	case primary.old():
		if !k.Whole {
			return nil, false
		}
		if !slices.ContainsFunc(k.Slots[:], Slot.current) {
			return stop(k, lowestOld(k, standby))
		}
		trial := slices.IndexFunc(k.Slots[:], func(s Slot) bool { return s.current() && s.member() != "" && standby(s.member()) })
		if trial < 0 || held(k, -1) {
			return nil, false
		}
		return Take{Act: handover(k.Slots[trial], primary), Slot: -1}, true
	}
	return nil, false
}

func handover(to, from Slot) cluster.Act {
	return cluster.Act{ID: "handover-" + string(to.member()) + "-" + rolled(to.Shape, from.Restart), Kind: cluster.HandOver, Member: to.member()}
}

func Stopped(k Knowledge, v View) (slot int, ok bool) {
	p := v.Primary
	if p == nil {
		return -1, false
	}
	at := slices.IndexFunc(k.Slots[:], func(s Slot) bool { return s.member() == p.Status.Member })
	if at < 0 || !k.Slots[at].old() {
		return -1, false
	}
	slot = slices.IndexFunc(k.Slots[:], func(s Slot) bool {
		return s.current() && s.member() != "" && s.member() != p.Status.Member && p.Handover.Act == handover(s, k.Slots[at]).ID && p.Handover.Term < p.Status.History.Term
	})
	return slot, slot >= 0
}

func stop(k Knowledge, slot int) (Change, bool) {
	if slot < 0 || held(k, slot) {
		return nil, false
	}
	s := k.Slots[slot]
	return Take{Act: cluster.Act{ID: "stop-" + string(s.member()) + "-" + rolled(s.Shape, s.Restart), Kind: cluster.StopMember, Member: s.member()}, Slot: slot}, true
}

func held(k Knowledge, slot int) bool {
	for i, s := range k.Slots {
		if i != slot && s.unready() {
			return true
		}
	}
	return false
}

func (s Slot) unready() bool {
	return s.Disk != "" && (!s.Pod.Exists || s.Pod.Deleting || !s.Pod.Ready)
}

func rollReplicas(k Knowledge) (Change, bool) {
	for i, s := range k.ReplicaSlots {
		if !s.old() || s.Pod.Deleting {
			continue
		}
		if s.Standing != nil && !s.Standing.Status.ServesReads || everyOtherReady(k, i) {
			return DeletePod{Slot: i, Replica: true}, true
		}
	}
	return nil, false
}

func everyOtherReady(k Knowledge, slot int) bool {
	for i, s := range k.ReplicaSlots {
		if i != slot && s.unready() {
			return false
		}
	}
	return true
}

func lowestOld(k Knowledge, of func(cluster.MemberID) bool) int {
	for i, s := range k.Slots {
		if id := s.member(); id != "" && s.old() && !s.Pod.Deleting && of(id) {
			return i
		}
	}
	return -1
}

func founds(k Knowledge) bool {
	return len(k.Declared) > 0 && !k.Recovery.Founded && (k.Recovery.Goes || k.Recovery.Claimed)
}

func founded(k Knowledge, v View) bool {
	return len(k.Declared) > 0 && k.Recovery.Founded && v.Cluster != "" && v.Cluster == k.Recovery.Cluster
}

func cutOff(k Knowledge, v View) (CutOff, bool) {
	for i, s := range k.Slots {
		if s.Disk == "" || !slices.Contains(k.Declared, s.Member) || s.Standing != nil && s.Standing.Status.Member != s.Member {
			continue
		}
		if k.Recovery.Goes || v.Primary != nil && !slices.Contains(k.Declared, v.Primary.Status.Member) && v.Membership.Contains(s.Member) && !v.Serves(s.Member) {
			return CutOff{Member: s.Member, Slot: i}, true
		}
	}
	return CutOff{}, false
}

func recoveryDisks(k Knowledge, v View) Change {
	need, source, from := k.Members, -1, "the archive"
	if id := k.Recovery.Source; id != "" {
		need--
		from = "the disk of " + string(id)
		if source = slices.IndexFunc(k.Slots[:], func(s Slot) bool { return s.Standing != nil && s.Standing.Status.Member == id }); source >= 0 {
			from = fmt.Sprintf("the disk of %s in slot %d", id, source)
		}
	}
	for i, s := range k.Slots {
		if s.old() && !s.Pod.Deleting {
			return DeletePod{Slot: i}
		}
	}
	empty := 0
	for _, s := range k.Slots {
		if emptyDisk(s) {
			empty++
		}
	}
	if empty >= need {
		return wait(k.Slots[:], false, "the recovery founds from "+from)
	}
	if slot, ok := emptySlot(k); ok {
		return CreateDisk{Slot: slot}
	}
	for i, s := range k.Slots {
		if i != source && v.Seated(s) {
			return SetAside{Slot: i, Why: "its slot is needed for the recovery"}
		}
	}
	if k.Recovery.Source == "" {
		for i := Slots - 1; i >= 0; i-- {
			if a := k.Slots[i].Standing; a != nil && a.Status.Cluster != "" && a.Status.Cluster == v.Cluster {
				return SetAside{Slot: i, Why: "its slot is needed for the recovery"}
			}
		}
	}
	return wait(k.Slots[:], false, fmt.Sprintf("the recovery founds from %s with %d of %d empty disks, and no slot can be freed", from, empty, need))
}

func emptyDisk(s Slot) bool {
	if s.Disk == "" {
		return false
	}
	if a := s.Standing; a != nil {
		return a.Status.Cluster == "" && !a.Status.Marked && !a.Status.Unreadable
	}
	return s.Member == ""
}

func (v View) stays(s Slot) bool { return s.Disk != "" && !s.Leaving && !v.Seated(s) }

func answersAsPrimary(s Slot) bool {
	return s.Standing != nil && s.Standing.Status.Role == cluster.Primary
}

func marks(k Knowledge, v View) (change Change, why string) {
	for i, s := range k.Slots {
		if (s.Leaving || s.Pod.Leaving) && answersAsPrimary(s) {
			return SetLeaving{Slot: i, Leaving: false}, ""
		}
	}
	for i, s := range k.Slots {
		if s.Leaving && s.Pod.Exists && !s.Pod.Leaving {
			return SetLeaving{Slot: i, Leaving: true}, ""
		}
	}
	if v.Primary != nil {
		for _, leaves := range []func(Slot) bool{
			func(s Slot) bool {
				return s.Standing != nil && v.Membership.Contains(s.Standing.Status.Member) && v.AsksToBeReplaced(s.Standing.Status.Member)
			},
			func(s Slot) bool { return s.Member != "" && slices.Contains(k.Silent, s.Member) },
			func(s Slot) bool {
				return k.Rebuild != "" && s.Standing != nil && s.Standing.Status.Member == k.Rebuild
			},
		} {
			for i, s := range k.Slots {
				if v.stays(s) && !answersAsPrimary(s) && leaves(s) {
					return SetLeaving{Slot: i, Leaving: true}, ""
				}
			}
		}
		if slices.ContainsFunc(v.Unheard(), v.Gone) {
			for _, i := range k.SilentUnknown {
				if v.stays(k.Slots[i]) {
					return SetLeaving{Slot: i, Leaving: true}, ""
				}
			}
		}
	}
	members, domains, most := 0, map[string]int{}, 0
	for _, s := range k.Slots {
		a := s.Standing
		if !v.stays(s) || a != nil && a.Status.Cluster != "" && a.Status.Cluster != v.Cluster {
			continue
		}
		if a != nil && v.Membership.Contains(a.Status.Member) {
			members++
		}
		if s.Pod.Domain != "" {
			domains[s.Pod.Domain]++
			most = max(most, domains[s.Pod.Domain])
		}
	}
	if members <= k.Members {
		return nil, ""
	}
	slot := -1
	for i, s := range k.Slots {
		if a := s.Standing; v.stays(s) && a != nil && a.Status.Role != cluster.Primary && v.Membership.Contains(a.Status.Member) && most > 0 && domains[s.Pod.Domain] == most {
			slot = i
		}
	}
	if slot < 0 {
		return nil, "waiting for a standby in the fullest domain to answer before the cluster shrinks"
	}
	return SetLeaving{Slot: slot, Leaving: true}, ""
}

func disks(k Knowledge, v View) (change Change, why string) {
	leftovers, staying := 0, 0
	for _, s := range k.Slots {
		if v.Seated(s) {
			leftovers++
		}
		if v.stays(s) {
			staying++
		}
	}
	if staying >= k.Members || v.disks-leftovers > k.Members {
		return nil, ""
	}
	if v.exists && v.unadmitted {
		return nil, "waiting for every member to be admitted before the next disk"
	}
	if slot, ok := emptySlot(k); ok {
		for i, s := range k.Slots {
			if v.stays(s) && (!s.Pod.Exists || s.Pod.Deleting || s.Pod.Domain == "" && s.Member != "") {
				return nil, fmt.Sprintf("waiting for %s's pod to be placed before a new disk is placed", SlotWord(i, false))
			}
		}
		return CreateDisk{Slot: slot}, ""
	}
	for i, s := range k.Slots {
		if v.Seated(s) {
			id := s.Member
			if s.Standing != nil {
				id = s.Standing.Status.Member
			}
			return remove(id, i, s.Disk), ""
		}
	}
	return nil, "no empty slot for the next disk"
}

func replicas(k Knowledge) (change Change, why string) {
	if len(k.StrayReplicas) > 0 {
		return EraseStray{Disk: k.StrayReplicas[0]}, ""
	}
	have, domains, most := 0, map[string]int{}, 0
	for _, s := range k.ReplicaSlots {
		if s.Disk == "" {
			continue
		}
		have++
		if s.Pod.Domain != "" {
			domains[s.Pod.Domain]++
			most = max(most, domains[s.Pod.Domain])
		}
	}
	for i, s := range k.ReplicaSlots {
		if s.Disk == "" {
			continue
		}
		if cause := replicaLost(k, i, s); cause != "" && s.Pod.Deleting && s.Standing != nil {
			why = deleting(i, true)
		} else if cause != "" {
			return EraseUnadmitted{Slot: i, Replica: true, Member: s.member(), Why: cause}, ""
		}
	}
	if have > k.Replicas {
		slot := -1
		for i, s := range k.ReplicaSlots {
			if s.Disk != "" && !s.Pod.Deleting && s.Pod.Domain == "" {
				slot = i
			}
		}
		if slot < 0 {
			for i, s := range k.ReplicaSlots {
				if s.Disk != "" && !s.Pod.Deleting && most > 0 && domains[s.Pod.Domain] == most {
					slot = i
				}
			}
		}
		if slot >= 0 {
			s := k.ReplicaSlots[slot]
			return EraseUnadmitted{Slot: slot, Replica: true, Member: s.member(), Why: fmt.Sprintf("the install has more read replicas than the %d it is set to", k.Replicas)}, ""
		}
		return nil, why
	}
	if have < k.Replicas {
		for i, s := range k.ReplicaSlots {
			if s.Disk == "" && !s.Pod.Exists {
				return CreateDisk{Slot: i, Replica: true}, ""
			}
		}
		return nil, why
	}
	if why != "" {
		return nil, why
	}
	for i, s := range k.ReplicaSlots {
		if s.Disk != "" && (s.Standing == nil || !s.Standing.Status.ServesReads) {
			return nil, fmt.Sprintf("the read replica in %s does not serve reads yet", SlotWord(i, true))
		}
	}
	return nil, ""
}

func unadmitted(k Knowledge, v View) (change Change, why string) {
	for i, s := range k.Slots {
		switch {
		case !slices.Contains(v.silentUnadmitted, i) || !v.unheld(i):
		default:
			return EraseUnadmitted{Slot: i, Member: s.Member, Why: "it holds no member and has been silent past the replacement time"}, ""
		}
	}
	return nil, why
}

func deleting(slot int, replica bool) string {
	return fmt.Sprintf("%s is erased once Kubernetes has deleted its pod", SlotWord(slot, replica))
}

func replicaLost(k Knowledge, slot int, s Slot) string {
	a := s.Standing
	switch {
	case a != nil && a.Status.NeedsReplacing:
		return "its disk cannot be read"
	case a != nil && a.Status.Exited != "" && !Full(a) && ReplicaServesElsewhere(k, slot):
		return "its Postgres exits at every start: " + a.Status.Exited
	case slices.Contains(k.SilentReplicas, slot) && slices.ContainsFunc(k.ReplicaSlots[:], func(s Slot) bool { return s.Standing != nil }):
		return "it has been silent past the replacement time"
	}
	return ""
}

func ReplicaServesElsewhere(k Knowledge, slot int) bool {
	if !k.ReplicaSlots[slot].onShape() {
		return false
	}
	for i, s := range k.ReplicaSlots {
		if i != slot && s.current() && s.Standing != nil && s.Standing.Status.Serves() {
			return true
		}
	}
	return false
}

func (k Knowledge) ServingReplicas() int {
	n := 0
	for _, s := range k.ReplicaSlots {
		if s.Disk != "" && s.Standing != nil && s.Standing.Status.ServesReads {
			n++
		}
	}
	return n
}

func (k Knowledge) LiveMajor() (int, bool) {
	major := 0
	for _, s := range k.ReplicaSlots {
		if s.Disk == "" || s.Standing == nil || s.Standing.LiveMajor == 0 {
			continue
		}
		if major != 0 && major != s.Standing.LiveMajor {
			return 0, false
		}
		major = s.Standing.LiveMajor
	}
	return major, major != 0
}

func (k Knowledge) ReplicasRoll() bool {
	return slices.ContainsFunc(k.ReplicaSlots[:], Slot.old)
}

func (k Knowledge) UnheardReplicas() []int {
	var unheard []int
	for i, s := range k.ReplicaSlots {
		if s.Disk != "" && s.Standing == nil {
			unheard = append(unheard, i)
		}
	}
	return unheard
}

func wait(slots []Slot, replica bool, why string) Wait {
	for i, s := range slots {
		if s.Pod.Unplaced != "" {
			return Wait{Why: fmt.Sprintf("%s cannot be placed: %s", SlotWord(i, replica), s.Pod.Unplaced)}
		}
	}
	for i, s := range slots {
		if s.Pod.Waiting != "" {
			return Wait{Why: fmt.Sprintf("%s cannot start: %s", SlotWord(i, replica), s.Pod.Waiting)}
		}
	}
	return Wait{Why: why}
}

func SlotWord(slot int, replica bool) string {
	if replica {
		return fmt.Sprintf("replica slot %d", slot)
	}
	return fmt.Sprintf("slot %d", slot)
}

func remove(id cluster.MemberID, slot int, disk string) Take {
	return Take{Act: cluster.Act{ID: "remove-" + string(id), Kind: cluster.RemoveMember, Member: id}, Slot: slot, Disk: disk}
}

type View struct {
	Membership       cluster.Membership
	Cluster          cluster.ClusterID
	Primary          *cluster.StatusAnswer
	slots            [Slots]Slot
	clusters         []cluster.ClusterID
	silent           []cluster.MemberID
	silentUnadmitted []int
	silentUnknown    []int
	disks            int
	exists           bool
	claimed          int
	unadmitted       bool
}

func Look(k Knowledge) View {
	v := View{slots: k.Slots, clusters: k.Clusters, silent: k.Silent, silentUnadmitted: k.SilentUnadmitted, silentUnknown: k.SilentUnknown}
	var newest cluster.History
	counts := func(a *cluster.StatusAnswer) bool {
		return a != nil && a.Membership.Size() > 0 && cluster.Ours(k.Clusters, a.Status.Cluster)
	}
	for _, s := range k.Slots {
		if s.Disk != "" {
			v.disks++
		}
		if a := s.Standing; counts(a) && (!v.exists || newest.Behind(a.Status.History)) {
			v.exists, newest, v.Membership, v.Cluster = true, a.Status.History, a.Membership, a.Status.Cluster
		}
	}
	for _, s := range k.Slots {
		if a := s.Standing; counts(a) && a.Status.Role == cluster.Primary && a.Status.History.Term == newest.Term {
			v.Primary, v.Membership, v.Cluster = a, a.Membership, a.Status.Cluster
			break
		}
	}
	for _, id := range v.Membership.Members() {
		if v.Claimed(id) {
			v.claimed++
		}
	}
	for _, s := range k.Slots {
		if a := s.Standing; a != nil && !v.Membership.Contains(a.Status.Member) && !v.Membership.Removed(a.Status.Member) && (a.Status.Cluster == "" || a.Status.Cluster == v.Cluster) {
			v.unadmitted = true
		}
	}
	return v
}

func (v View) Known() bool { return v.exists }

func (v View) Sources() []cluster.Source {
	var sources []cluster.Source
	for _, s := range v.slots {
		if a := s.Standing; a != nil && a.Status.Cluster != "" && cluster.Ours(v.clusters, a.Status.Cluster) {
			sources = append(sources, cluster.Source{Member: a.Status.Member, Cluster: a.Status.Cluster, History: a.Status.History})
		}
	}
	return sources
}

func (v View) Unheard() []cluster.MemberID {
	if v.Primary == nil {
		return nil
	}
	var unheard []cluster.MemberID
	for _, id := range v.Membership.Members() {
		if !slices.Contains(v.Primary.Streaming, id) && !v.Claimed(id) {
			unheard = append(unheard, id)
		}
	}
	return unheard
}

func (v View) UnheardUnadmitted() []int {
	var unheard []int
	for i := range v.slots {
		if v.unheld(i) {
			unheard = append(unheard, i)
		}
	}
	return unheard
}

func (v View) unheld(slot int) bool {
	s, p := v.slots[slot], v.Primary
	id := s.Member
	if p == nil || s.Disk == "" || s.Standing != nil || v.Membership.Contains(id) || v.Membership.Removed(id) || v.claimed < v.Membership.Majority() {
		return false
	}
	if id != "" && (slices.Contains(p.Streaming, id) || v.Claimed(id)) {
		return false
	}
	for _, m := range v.Membership.Members() {
		if !v.Claimed(m) && !slices.ContainsFunc(v.slots[:], func(o Slot) bool { return o.Disk != "" && o.Member == m }) {
			return false
		}
	}
	return true
}

func (v View) Claimed(id cluster.MemberID) bool {
	return slices.ContainsFunc(v.slots[:], func(s Slot) bool { return s.Standing != nil && s.Standing.Status.Member == id })
}

func (v View) streams(id cluster.MemberID) bool {
	return v.Primary != nil && slices.Contains(v.Primary.Streaming, id) && !v.Claimed(id)
}

func (v View) Serves(id cluster.MemberID) bool {
	return v.streams(id) || slices.ContainsFunc(v.slots[:], func(s Slot) bool {
		return s.Standing != nil && s.Standing.Status.Member == id && s.Standing.Status.Serves()
	})
}

func (v View) Serving() []cluster.MemberID {
	var ids []cluster.MemberID
	for _, s := range v.slots {
		if a := s.Standing; a != nil && a.Status.Serves() {
			ids = append(ids, a.Status.Member)
		}
	}
	for _, id := range v.Membership.Members() {
		if v.streams(id) {
			ids = append(ids, id)
		}
	}
	return ids
}

func (v View) Answered() bool {
	return slices.ContainsFunc(v.slots[:], func(s Slot) bool { return s.Standing != nil })
}

func (v View) Unreadable(id cluster.MemberID) bool {
	return slices.ContainsFunc(v.slots[:], func(s Slot) bool {
		return s.Standing != nil && s.Standing.Status.Member == id && s.Standing.Status.Unreadable
	})
}

func (v View) Gone(id cluster.MemberID) bool {
	if v.Claimed(id) || v.streams(id) {
		return false
	}
	for i, s := range v.slots {
		if s.Disk != "" && s.Member == id && (s.Standing == nil || s.Standing.Status.Member == "") || v.mayHold(i) {
			return false
		}
	}
	return true
}

func (v View) mayHold(slot int) bool {
	s := v.slots[slot]
	return s.Disk != "" && s.Member == "" && s.Standing == nil && s.Pod.Started && !slices.Contains(v.silentUnknown, slot)
}

func (v View) Seated(s Slot) bool {
	if s.Disk == "" {
		return false
	}
	if s.Standing != nil {
		return v.Membership.Removed(s.Standing.Status.Member)
	}
	return s.Member != "" && v.Membership.Removed(s.Member)
}

func (v View) contained(s cluster.Status) bool {
	if v.Primary == nil || s.NeedsReplacing || s.Marked || s.Unreadable || s.Cluster != v.Cluster {
		return false
	}
	p := v.Primary.Status
	return s.History != (cluster.History{}) && s.History.End <= p.History.End && p.Lineage.Holds(s.History.Term, s.History.End)
}

func (v View) AsksToBeReplaced(id cluster.MemberID) bool {
	for i, s := range v.slots {
		if a := s.Standing; a != nil && a.Status.Member == id {
			return a.Status.NeedsReplacing || a.Status.Exited != "" && !Full(a) && v.servesElsewhere(s, i)
		}
	}
	return false
}

func (v View) servesElsewhere(slot Slot, except int) bool {
	if !slot.onShape() {
		return false
	}
	for i, s := range v.slots {
		if i != except && s.current() && s.Standing != nil && v.Serves(s.Standing.Status.Member) {
			return true
		}
	}
	return false
}

func Full(a *cluster.StatusAnswer) bool {
	return a.DiskSize > 0 && float64(a.DiskUsed) >= cluster.DiskFull*float64(a.DiskSize)
}

func (v View) lost() (cluster.MemberID, bool) {
	for _, id := range v.Membership.Members() {
		if !v.Claimed(id) && (v.Gone(id) || slices.Contains(v.silent, id)) {
			return id, true
		}
	}
	return "", false
}

func (v View) waitsForSilence() bool {
	for i, s := range v.slots {
		if s.Disk != "" && s.Standing == nil && !v.Seated(s) && !slices.Contains(v.silentUnknown, i) && !(s.Member != "" && slices.Contains(v.silent, s.Member)) {
			return true
		}
	}
	return false
}

func (v View) extra() (cluster.MemberID, bool) {
	for _, s := range v.slots {
		if a := s.Standing; a != nil && s.Leaving && v.Membership.Contains(a.Status.Member) && a.Status.Role != cluster.Primary {
			return a.Status.Member, true
		}
	}
	return "", false
}

func emptySlot(k Knowledge) (int, bool) {
	for i, s := range k.Slots {
		if s.Disk == "" && !s.Pod.Exists {
			return i, true
		}
	}
	return 0, false
}
