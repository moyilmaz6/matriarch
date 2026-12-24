package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/moyilmaz6/matriarch/api/v1alpha1"
	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/endpoint"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/founding"
	"github.com/moyilmaz6/matriarch/internal/housekeeping"
	"github.com/moyilmaz6/matriarch/internal/kube"
	"github.com/moyilmaz6/matriarch/internal/rendered"
	"github.com/moyilmaz6/matriarch/internal/report"
	"github.com/moyilmaz6/matriarch/internal/settings"
	"github.com/moyilmaz6/matriarch/status"
)

const (
	blind          = "no slot answers the controller; the members' state is unknown"
	outsidePrimary = "a disk outside the membership leads until its members hold its log"
	storeUnread    = "the store cannot be read, so the state is unknown and nothing is changed; until it can, a member that restarted does not lead"
	placeUnread    = "the place has not been read yet"
	noReads        = "no standby serves reads, so the read name refuses every connection"
)

// shippedWithin is how long the store may lag the primary's log before the report says the primary does not ship it; the cable ships every second.
const shippedWithin = time.Minute

// diskSpan is how far back a disk's growth is measured, and diskEvery how often a sample is kept.
const (
	diskSpan  = 24 * time.Hour
	diskEvery = 10 * time.Minute
)

type diskSample struct {
	at   time.Time
	used uint64
}

// reporting is what the controller keeps between rounds for its report; staleAfter is two rounds' deadlines of the config read last.
type reporting struct {
	mu         sync.Mutex
	latest     report.Report
	staleAfter time.Duration
	notWhole   time.Time
	disks      map[cluster.MemberID][]diskSample
	lossKept   bool
}

func (c *Cluster) report(k housekeeping.Knowledge, change housekeeping.Change, day badDay) report.Report {
	if c.cfg.Replicas() {
		return c.replicaReport(k, change)
	}
	now := time.Now()
	v := housekeeping.Look(k)
	primary := v.Primary
	doing, why := describe(change)
	var runs map[string]string
	if primary != nil {
		runs = primary.Matched
	}
	round := report.Round{At: now, Config: c.part.config, Whole: k.Whole, Standbys: k.Members - 1, Doing: doing, Why: why, Kept: kept(c.seen.disks), Seated: seated(k, v), Settings: resolved(c.seen.cfg.Config, c.major(), runs)}
	restart := waitsForRestart(k)
	switch checking, ok := c.checking(); {
	case ok:
		round.Doing, round.Why = "checking the image", checking
	case !v.Answered():
		round.Doing, round.Why = "waiting", blind
	case primary == nil && unread(k) != "":
		round.Doing, round.Why = "waiting", unread(k)
	case primary != nil && !v.Membership.Contains(primary.Status.Member):
		round.Doing, round.Why = "waiting", outsidePrimary
	case primary != nil && primary.Switch != "":
		round.Doing, round.Why = "waiting", "the switch: "+primary.Switch
	case c.part.change != "":
		round.Doing, round.Why = "changing", c.part.change
	case round.Why != "":
	case c.counted != "":
		round.Why = c.counted
	case unread(k) != "":
		round.Why = unread(k)
	case len(restart) > 0:
		round.Why = "waits for a restart: " + strings.Join(restart, ", ")
	case !slices.ContainsFunc(k.Slots[:], func(s housekeeping.Slot) bool { return s.Standing != nil && s.Standing.Status.ServesReads }):
		round.Why = noReads
	case !day.placeRead:
		round.Why = placeUnread
	}
	round.Settled = c.settled(k, change, round.Doing, restart)
	asks := append(c.seen.image.asks(), c.part.asks...)
	if ask := question(day); ask != "" {
		asks = append(asks, ask+" Name the ones that are gone for good in recover.lost and say who you are in recover.by.")
	}
	asks = append(asks, notMatriarchs(k)...)
	asks = append(asks, password(k)...)
	asks = append(asks, foreign(k, v.Cluster)...)
	asks = append(asks, unrepairable(k, v)...)
	asks = append(asks, filling(k)...)
	asks = append(asks, refusedSettings(k)...)
	asks = append(asks, exiting(k, v)...)
	asks = append(asks, stoppedRoll(k, v)...)
	asks = append(asks, unopened(primary)...)
	asks = append(asks, followedGone(k, primary)...)
	if primary != nil {
		round.Followers = followers(primary)
		round.Serves, round.Follows = primary.Serves, primary.Follows.Name
		round.Lowered = primary.Lowered
	}
	if day.place.Reachable {
		round.Place = day.place
		if primary != nil && day.place.Holds.Shipped.Behind(primary.Status.History) && now.Sub(time.UnixMicro(int64(day.place.Holds.ShippedAt))) > shippedWithin {
			round.Shipping = "the store holds the log only up to " + time.UnixMicro(int64(day.place.Holds.ShippedAt)).UTC().Format(time.RFC3339)
		}
	}
	round.Question = strings.Join(asks, " ")
	says := refusals(k, v, day)
	if held := c.part.held; held != "" {
		says = append(says, held)
	}
	round.Refusal = strings.Join(says, " ")
	c.watch.mu.Lock()
	round.OldKeys = c.watch.oldKeys
	c.watch.mu.Unlock()

	c.reports.mu.Lock()
	defer c.reports.mu.Unlock()
	round.Numbers = c.reports.numbers(k, primary, day, now)
	c.reports.latest = report.Make(round)
	c.reports.staleAfter = 2 * roundDeadline * c.timers().Round
	return c.reports.latest
}

// settled is whether the round leaves nothing to do for the config: the controller asks nothing of the config's other clusters, the cluster is whole, its one change is to wait with nothing to do, nothing is checked or waited for, and no setting waits for a restart.
func (c *Cluster) settled(k housekeeping.Knowledge, change housekeeping.Change, doing string, restart []string) bool {
	return c.part.settles && k.Whole && change == housekeeping.Change(housekeeping.Wait{Why: housekeeping.Idle}) && doing == "" && len(restart) == 0
}

// resolved is every setting the config gives an instance of the major, Matriarch's as Matriarch sets them in its pod; one a standby must match that runs higher stays at that value: by the primary until a blue-green change, by a read replica as long as its primary runs it.
func resolved(cfg config.Config, major int, runs map[string]string) []status.Setting {
	tls := TLSDir
	if cfg.Replicas() {
		tls = ReplicaCertificateDir
	}
	hold := cfg.Archive.Hold.Bytes
	if cfg.Instances == 1 {
		hold = 0
	}
	machine := settings.Machine{Port: cluster.PostgresPort, Socket: DataDir, TLS: tls, Extensions: RunDir + ":$system", Replication: rendered.TimersOf(cfg.Timing).Replication, Hold: hold, Major: major}
	var all []status.Setting
	for _, s := range settings.Resolve(cfg.Postgres.Settings, cfg.Postgres.CPU, cfg.Postgres.Memory.Bytes, machine) {
		setting := status.Setting{Name: s.Name, Value: s.Value, Origin: s.Origin.String()}
		if runs, ok := runs[s.Name]; ok && slices.Contains(settings.Matched, s.Name) && settings.Above(runs, s.Value) {
			setting.Value, setting.Note = runs, fmt.Sprintf("lowered to %s by your config; takes effect by blue-green", s.Value)
			if cfg.Instances == 1 {
				setting.Note = fmt.Sprintf("lowered to %s by your config; takes effect by a restart", s.Value)
			}
			if cfg.Replicas() {
				setting.Note = fmt.Sprintf("held at %s: a read replica runs it at least as high as its primary", runs)
			}
		}
		all = append(all, setting)
	}
	return all
}

// unread names the slots whose member has not read yet whether this cluster stopped here; empty when every one has.
func unread(k housekeeping.Knowledge) string {
	var slots []string
	for i, s := range k.Slots {
		if s.Standing != nil && s.Standing.Unread {
			slots = append(slots, housekeeping.SlotWord(i, false))
		}
	}
	if len(slots) == 0 {
		return ""
	}
	return fmt.Sprintf("%s cannot lead until the store says whether this cluster was stopped", strings.Join(slots, " and "))
}

// waitsForRestart is every setting a member's or a read replica's Postgres says waits for a restart.
func waitsForRestart(k housekeeping.Knowledge) []string {
	var names []string
	for _, s := range slices.Concat(k.Slots[:], k.ReplicaSlots[:]) {
		if a := s.Standing; a != nil {
			names = append(names, a.Restart...)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// replicaReport is a replica install's report: whole while as many read replicas as it is set to serve reads.
func (c *Cluster) replicaReport(k housekeeping.Knowledge, change housekeeping.Change) report.Report {
	now := time.Now()
	doing, why := describe(change)
	round := report.Round{At: now, Config: c.part.config, Whole: k.Whole, Standbys: k.Replicas, Doing: doing, Why: why, Replicas: true, Serves: k.ServingReplicas() > 0, Settings: resolved(c.seen.cfg.Config, c.major(), replicasRun(k))}
	restart := waitsForRestart(k)
	switch checking, ok := c.checking(); {
	case ok:
		round.Doing, round.Why = "checking the image", checking
	case round.Why != "":
	case len(restart) > 0:
		round.Why = "waits for a restart: " + strings.Join(restart, ", ")
	case !round.Whole && k.ReplicasRoll():
		round.Why = "the read replicas roll to postgres.image " + c.seen.cfg.Postgres.Image
	case !round.Whole:
		round.Why = fmt.Sprintf("%d of the %d read replicas serve reads", k.ServingReplicas(), k.Replicas)
	}
	round.Settled = c.settled(k, change, round.Doing, restart)
	asks := append(c.seen.image.asks(), notMatriarchs(k)...)
	asks = append(asks, password(k)...)
	asks = append(asks, filling(k)...)
	asks = append(asks, refusedSettings(k)...)
	for i, s := range k.ReplicaSlots {
		if a := s.Standing; a != nil && a.Status.Exited != "" && !housekeeping.ReplicaServesElsewhere(k, i) {
			asks = append(asks, fmt.Sprintf("Postgres of the read replica in %s exits at every start: %s. No read replica runs on this version and settings. Set the config back.", housekeeping.SlotWord(i, true), a.Status.Exited))
		}
		if a := s.Standing; a != nil && a.Refused != "" {
			if ask := "The read replicas serve nothing: " + a.Refused + "."; !slices.Contains(asks, ask) {
				asks = append(asks, ask)
			}
		}
	}
	m := c.major()
	if n, ok := k.LiveMajor(); ok && m > 0 && n != m {
		asks = append(asks, fmt.Sprintf("The live folder of endpoint %s is Postgres %d, and postgres.image %s is Postgres %d; the read replicas serve nothing until they run Postgres %d. Set postgres.image to an image of Postgres %d.", c.seen.cfg.EndpointName(), n, c.seen.cfg.Postgres.Image, m, n, n))
	}
	round.Question = strings.Join(asks, " ")

	c.reports.mu.Lock()
	defer c.reports.mu.Unlock()
	round.Numbers = c.reports.numbers(k, nil, badDay{}, now)
	c.reports.latest = report.Make(round)
	c.reports.staleAfter = 2 * roundDeadline * c.timers().Round
	return c.reports.latest
}

// replicasRun is, by name, the highest value the read replicas run of each setting a standby must match.
func replicasRun(k housekeeping.Knowledge) map[string]string {
	runs := map[string]string{}
	for _, s := range k.ReplicaSlots {
		if a := s.Standing; a != nil {
			for name, value := range a.Matched {
				if have, ok := runs[name]; !ok || settings.Above(value, have) {
					runs[name] = value
				}
			}
		}
	}
	return runs
}

// checking is why no pod is made while the config's image is being checked.
func (c *Cluster) checking() (string, bool) {
	if c.seen.image.image == "" || c.seen.image.answer != nil {
		return "", false
	}
	why := fmt.Sprintf("a short pod of %s reports its Postgres major and what it does not know of the settings", c.seen.image.image)
	if c.seen.image.unplaced != "" {
		why += "; it cannot be placed: " + c.seen.image.unplaced
	}
	return why, true
}

func notMatriarchs(k housekeeping.Knowledge) []string {
	if len(k.Foreign) == 0 {
		return nil
	}
	return []string{fmt.Sprintf("%s carries a name of this cluster's but is not Matriarch's. Rename or delete it.", strings.Join(k.Foreign, ", "))}
}

// password says why the admin password cannot be used; the application's Secret waits for it, and the members' pods mount it.
func password(k housekeeping.Knowledge) []string {
	if k.Shared.Password == "" {
		return nil
	}
	return []string{fmt.Sprintf("The admin password cannot be used: %s. Put it in the Secret named in password, under the key %s.", k.Shared.Password, endpoint.KeyPassword)}
}

// question is the bad day's question, with the members whose Postgres exits at every start among those that may be gone.
func question(day badDay) string {
	q := day.question
	if day.outcome.Verdict != founding.Ask {
		return ""
	}
	var exits []string
	for _, e := range day.exiting {
		exits = append(exits, fmt.Sprintf("%s (%s)", e.member, e.why))
	}
	switch {
	case len(q.Gone)+len(q.Silent)+len(q.Unreadable) > 0 && len(exits) > 0:
		return q.Ask(v1alpha1.Declaration) + " Not serving either, as its Postgres exits at every start: " + strings.Join(exits, ", ") + "."
	case len(q.Gone)+len(q.Silent)+len(q.Unreadable) > 0:
		return q.Ask(v1alpha1.Declaration)
	case len(exits) > 0:
		return "Not serving, as its Postgres exits at every start: " + strings.Join(exits, ", ") + ". Which of them are gone for good?"
	}
	return ""
}

// describe says what the change does; a routine change leaves the answer alone, and a wait that has nothing to wait for is not one.
func describe(change housekeeping.Change) (doing, why string) {
	switch change := change.(type) {
	case housekeeping.Wait:
		if change.Why == housekeeping.Idle {
			return "", ""
		}
		return "waiting", change.Why
	case housekeeping.CreateShared:
		return "creating the services", ""
	case housekeeping.PointEndpoint:
		return "pointing the endpoint's names at this cluster", ""
	case housekeeping.MakeApp:
		return "writing the application's Secret", ""
	case housekeeping.IssueReplicaCertificate:
		return "asking cert-manager for the read replicas' certificate", ""
	case housekeeping.CreateDisk:
		return fmt.Sprintf("adding a disk in %s", housekeeping.SlotWord(change.Slot, change.Replica)), ""
	case housekeeping.CreatePod:
		return fmt.Sprintf("starting the pod of %s", housekeeping.SlotWord(change.Slot, change.Replica)), ""
	case housekeeping.DeletePod:
		return fmt.Sprintf("clearing the pod of %s", housekeeping.SlotWord(change.Slot, change.Replica)), ""
	case housekeeping.EraseUnadmitted:
		return fmt.Sprintf("erasing the disk of %s in %s", cmp.Or(string(change.Member), "an unknown instance"), housekeeping.SlotWord(change.Slot, change.Replica)), change.Why
	case housekeeping.EraseStray:
		return "erasing the read replica disk " + change.Disk, "it is outside every slot"
	case housekeeping.CutOff:
		return fmt.Sprintf("cutting off %s in slot %d", change.Member, change.Slot), ""
	case housekeeping.SetAside:
		return fmt.Sprintf("setting aside the disk of slot %d", change.Slot), change.Why
	case housekeeping.CreateProbe:
		return "checking the image", ""
	case housekeeping.DeleteProbe:
		return "clearing the probe pod " + change.Pod, ""
	case housekeeping.EraseLost:
		return fmt.Sprintf("erasing the lost claim of slot %d", change.Slot), "Kubernetes reports its volume gone; the instance is restored from the store on a new disk"
	case housekeeping.CreateScratch:
		return "proving the store's newest copy on a scratch disk", "with one instance there is no standby to rebuild"
	case housekeeping.DeleteScratch:
		return "erasing the scratch disk", "the proof ran"
	case housekeeping.Take:
		switch change.Act.Kind {
		case cluster.StopMember:
			return "stopping " + string(change.Act.Member), ""
		case cluster.HandOver:
			return "handing over to " + string(change.Act.Member), ""
		case cluster.RemoveMember:
			return "removing " + string(change.Act.Member), ""
		case cluster.EraseDisk:
			return "erasing the disk of " + string(change.Act.Member), ""
		case cluster.RetireMember:
			return "retiring " + string(change.Act.Member), ""
		}
	}
	return "", ""
}

func kept(disks []disk) []string {
	var names []string
	for _, d := range disks {
		if d.slot < 0 {
			names = append(names, d.claim)
		}
	}
	return names
}

// seated lists the slots whose disk holds a removed member: it answers as one, or it is silent and its note is one.
func seated(k housekeeping.Knowledge, v housekeeping.View) []string {
	var slots []string
	for i, s := range k.Slots {
		id := s.Member
		if s.Standing != nil {
			id = s.Standing.Status.Member
		}
		if v.Seated(s) {
			slots = append(slots, fmt.Sprintf("slot %d holds the disk of the removed member %s", i, id))
		}
	}
	return slots
}

// foreign is the disks of another cluster, which only a human sorts out; the cluster being recovered from is expected until it is set aside.
func foreign(k housekeeping.Knowledge, own cluster.ClusterID) []string {
	var asks []string
	for i, s := range k.Slots {
		if a := s.Standing; a != nil && a.Status.Cluster != "" && a.Status.Cluster != own && a.Status.Cluster != k.Recovery.From {
			asks = append(asks, fmt.Sprintf("The disk in slot %d belongs to another cluster, %s. Remove it, or set it aside by hand.", i, a.Status.Cluster))
		}
	}
	return asks
}

// unrepairable is the disks the primary cannot rewind while a member of the newest membership does not serve and is not retired.
func unrepairable(k housekeeping.Knowledge, v housekeeping.View) []string {
	primary := v.Primary
	if primary == nil || len(primary.Status.CannotRewind) == 0 {
		return nil
	}
	var absent []cluster.MemberID
	for _, id := range v.Membership.Members() {
		if !v.Serves(id) && !slices.Contains(primary.Retired, id) {
			absent = append(absent, id)
		}
	}
	if len(absent) == 0 {
		return nil
	}
	ask := fmt.Sprintf("The primary cannot repair the disk of %s while %s does not serve. If %s is gone for good, declare it in recover.lost.", names(primary.Status.CannotRewind), names(absent), names(absent))
	for _, s := range k.Slots {
		if a := s.Standing; a != nil && a.Status.Exited != "" && slices.Contains(absent, a.Status.Member) {
			ask += fmt.Sprintf(" Postgres of %s exits at every start: %s.", a.Status.Member, a.Status.Exited)
		}
	}
	return []string{ask}
}

func filling(k housekeeping.Knowledge) []string {
	var asks []string
	for _, slots := range [][]housekeeping.Slot{k.Slots[:], k.ReplicaSlots[:]} {
		for _, s := range slots {
			if a := s.Standing; a != nil && housekeeping.Full(a) {
				asks = append(asks, fmt.Sprintf("The disk of %s is %d%% full. Make the disks larger or free space.", a.Status.Member, a.DiskUsed*100/a.DiskSize))
			}
		}
	}
	return asks
}

// refusedSettings is each member and read replica whose Postgres refused the config's settings, with Postgres's reason; it keeps the settings it last accepted.
func refusedSettings(k housekeeping.Knowledge) []string {
	var asks []string
	for _, slots := range [][]housekeeping.Slot{k.Slots[:], k.ReplicaSlots[:]} {
		for _, s := range slots {
			if a := s.Standing; a != nil && a.SettingsRefused != "" {
				asks = append(asks, fmt.Sprintf("Postgres on %s refuses postgres.settings and keeps the settings it last accepted: %s. Fix postgres.settings.", a.Status.Member, a.SettingsRefused))
			}
		}
	}
	return asks
}

// exiting is the members whose Postgres exits at every start, in Postgres's own words, and that no replacement answers: no other member runs on this version and settings.
func exiting(k housekeeping.Knowledge, v housekeeping.View) []string {
	var asks []string
	for i, s := range k.Slots {
		if a := s.Standing; a != nil && a.Status.Exited != "" && !v.AsksToBeReplaced(a.Status.Member) {
			asks = append(asks, fmt.Sprintf("Postgres of %s in slot %d exits at every start: %s. No member runs on this version and settings. Set the config back.", a.Status.Member, i, a.Status.Exited))
		}
	}
	return asks
}

func stoppedRoll(k housekeeping.Knowledge, v housekeeping.View) []string {
	slot, ok := housekeeping.Stopped(k, v)
	if !ok {
		return nil
	}
	member := k.Slots[slot].Member
	if a := k.Slots[slot].Standing; a != nil {
		member = a.Status.Member
	}
	return []string{fmt.Sprintf("The handover to %s in slot %d did not hold: %s leads. The rollout is stopped. Set the config back, or change it to try again.", member, slot, v.Primary.Status.Member)}
}

// unopened is an object in the store where the primary ships its log from that does not open: no log ships past it until a human acts.
func unopened(primary *cluster.StatusAnswer) []string {
	if primary == nil || primary.Unopened == "" {
		return nil
	}
	return []string{fmt.Sprintf("The store holds %s where the log ships from, and it does not open with your keys, so no log ships past it. Hand in the key that sealed it, or delete it so the cable files that log again from the primary's disk.", primary.Unopened)}
}

// followedGone is the cluster this one follows being deleted while this one does not serve: it covers a taker deleted after the record was confirmed.
func followedGone(k housekeeping.Knowledge, primary *cluster.StatusAnswer) []string {
	if primary == nil || primary.Serves || !k.FollowsGone {
		return nil
	}
	return []string{fmt.Sprintf("This cluster follows %s, which is gone. To serve its endpoint again, found a cluster that restores from this cluster's archive.", primary.Follows.Name)}
}

func followers(primary *cluster.StatusAnswer) []status.Follower {
	var all []status.Follower
	for _, f := range primary.Followers {
		all = append(all, status.Follower{Name: f.Name, BehindBytes: uint64(max(primary.Status.History.End, f.At) - f.At)})
	}
	return all
}

func refusals(k housekeeping.Knowledge, v housekeeping.View, day badDay) []string {
	var says []string
	for _, s := range k.Slots {
		if a := s.Standing; a != nil && a.Refused != "" && !slices.Contains(says, a.Refused) {
			says = append(says, a.Refused)
		}
	}
	for _, id := range k.Declared {
		if v.Membership.Contains(id) && v.Serves(id) {
			says = append(says, fmt.Sprintf("%s is declared gone but still serves. Take it out of recover.lost.", id))
		}
	}
	if day.outcome.Verdict == founding.Refused && day.outcome.Why != "" && !slices.ContainsFunc(says, func(s string) bool { return strings.HasPrefix(s, day.outcome.Why) }) {
		says = append(says, day.outcome.Why+".")
	}
	if why := day.place.Refused; why != "" && !slices.ContainsFunc(says, func(s string) bool { return strings.HasPrefix(s, why) }) {
		says = append(says, why+".")
	}
	return says
}

func names(ids []cluster.MemberID) string {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = string(id)
	}
	return strings.Join(parts, ", ")
}

// numbers reads the promises off the round; one it cannot read is left unknown.
func (r *reporting) numbers(k housekeeping.Knowledge, primary *cluster.StatusAnswer, day badDay, now time.Time) report.Numbers {
	var n report.Numbers
	if k.Whole {
		r.notWhole = time.Time{}
		n.NotWhole = report.Reading[time.Duration]{At: now}
	} else {
		if r.notWhole.IsZero() {
			r.notWhole = now
		}
		n.NotWhole = report.Reading[time.Duration]{Value: now.Sub(r.notWhole), At: now}
	}
	n.Lag = map[cluster.MemberID]report.Reading[time.Duration]{}
	for _, s := range slices.Concat(k.Slots[:], k.ReplicaSlots[:]) {
		if a := s.Standing; a != nil && a.Status.Member != "" && a.Status.Role != cluster.Primary {
			n.Lag[a.Status.Member] = lag(a.Lag, now)
		}
	}
	if primary != nil {
		if place := day.place; place.Reachable {
			var behind time.Duration
			if place.Holds.Shipped.Behind(primary.Status.History) {
				behind = now.Sub(time.UnixMicro(int64(place.Holds.ShippedAt)))
			}
			n.ArchiveBehind = report.Reading[time.Duration]{Value: behind, At: now}
			n.ProvenRestore = report.Reading[time.Time]{Value: provenAt(place.Holds.Proven), At: now}
		}
	}
	n.DiskLeft = r.diskLeft(k, now)
	return n
}

// lag is the instance's own judgment of how far behind it is; a negative one could not be judged and is unknown.
func lag(micros int64, now time.Time) report.Reading[time.Duration] {
	if micros < 0 {
		return report.Reading[time.Duration]{}
	}
	return report.Reading[time.Duration]{Value: time.Duration(micros) * time.Microsecond, At: now}
}

func provenAt(p cluster.Moment) time.Time {
	if p == 0 {
		return time.Time{}
	}
	return time.UnixMicro(int64(p))
}

// diskLeft is the shortest time before a disk, a member's or a read replica's, reaches cluster.DiskFull at the rate it has grown over the last day; a disk not growing has all the time there is.
func (r *reporting) diskLeft(k housekeeping.Knowledge, now time.Time) report.Reading[time.Duration] {
	heard := map[cluster.MemberID][]diskSample{}
	left, any := time.Duration(math.MaxInt64), false
	for _, s := range slices.Concat(k.Slots[:], k.ReplicaSlots[:]) {
		a := s.Standing
		if a == nil || a.DiskSize == 0 {
			continue
		}
		any = true
		id := a.Status.Member
		samples := r.disks[id]
		if len(samples) == 0 || now.Sub(samples[len(samples)-1].at) >= diskEvery {
			samples = append(samples, diskSample{now, a.DiskUsed})
		}
		samples = slices.DeleteFunc(samples, func(s diskSample) bool { return now.Sub(s.at) > diskSpan })
		heard[id] = samples
		full := uint64(cluster.DiskFull * float64(a.DiskSize))
		first := samples[0]
		if span := now.Sub(first.at); span >= diskEvery && a.DiskUsed > first.used {
			rate := float64(a.DiskUsed-first.used) / span.Seconds()
			left = min(left, time.Duration(float64(full-min(a.DiskUsed, full))/rate*float64(time.Second)))
		}
	}
	r.disks = heard
	if !any {
		return report.Reading[time.Duration]{}
	}
	return report.Reading[time.Duration]{Value: left, At: now}
}

// current is the latest report as it stands now: one older than two rounds' deadlines is no longer believed.
func (c *Cluster) current(now time.Time, why string) report.Report {
	c.reports.mu.Lock()
	defer c.reports.mu.Unlock()
	return report.Stale(c.reports.latest, now, cmp.Or(c.reports.staleAfter, 2*roundDeadline*rendered.TimersOf(c.cfg.Timing).Round), why)
}

func (c *Cluster) say(ctx context.Context, event report.Event) {
	tell(ctx, c.kube, c.owner, event, c.log)
}

// tell writes the event about the Postgres object owner.
func tell(ctx context.Context, k Kubernetes, owner kube.ObjectRef, event report.Event, log *slog.Logger) {
	now := time.Now().UTC().Format(time.RFC3339)
	e := kube.Event{
		Meta:           kube.Meta{Namespace: owner.Namespace},
		InvolvedObject: owner,
		Type:           "Normal",
		Reason:         event.Reason,
		Message:        event.Message,
		FirstTimestamp: now,
		LastTimestamp:  now,
		Count:          1,
	}
	if event.Warning {
		e.Type = "Warning"
	}
	e.Source.Component = ManagedBy
	if err := k.CreateEvent(ctx, e); err != nil {
		log.Warn("event is not written", "reason", event.Reason, "err", err)
	}
}

// keepLoss writes the loss report into the store once a recovery has founded the serving folder: only a recovery's claim records the members declared lost. It says the loss only when this call wrote it. Until is the last moment a primary of the old cluster was known, by this controller or by the claims; Since is when the source place last shipped, unknown for a surviving disk.
func (c *Cluster) keepLoss(ctx context.Context, k housekeeping.Knowledge) error {
	c.reports.mu.Lock()
	kept := c.reports.lossKept
	c.reports.mu.Unlock()
	c.watch.mu.Lock()
	read := c.watch.read.place
	c.watch.mu.Unlock()
	if kept || !recovered(read) || housekeeping.Look(k).Cluster != read.Identity.Cluster {
		return nil
	}
	state, err := c.places.State(ctx)
	if err != nil {
		return fmt.Errorf("read the place: %w", err)
	}
	if !recovered(state) || state.Identity.Cluster != read.Identity.Cluster {
		return nil
	}
	sources, err := c.places.Sources(ctx, 0)
	if err != nil {
		return fmt.Errorf("read the places restored from: %w", err)
	}
	claims, err := c.kube.ListClaims(ctx, Selector(c.cfg.Name, ComponentMember))
	if err != nil {
		return fmt.Errorf("list claims: %w", err)
	}
	from, old := state.Identity.From, state.Identity.FromCluster
	until := c.watch.lastPrimary[old]
	for _, claim := range claims {
		if at, of := primaryAt(claim); of == old && at.After(until) {
			until = at
		}
	}
	loss := report.Loss{
		Cut:      cut(k, state),
		Source:   "the surviving disk of " + from,
		Old:      old,
		New:      state.Identity.Cluster,
		Until:    until,
		Declared: []founding.Declaration{},
		SetAside: setAside(claims),
	}
	if i := slices.IndexFunc(sources, func(s cluster.Source) bool { return s.Place == from }); i >= 0 {
		loss.Source = from
		if at := sources[i].ShippedAt; at != 0 {
			loss.Since = time.UnixMicro(int64(at))
		}
	}
	for _, id := range state.Identity.Declared {
		loss.Declared = append(loss.Declared, founding.Declaration{Member: id, By: c.seen.cfg.Recover.By})
	}
	body, err := json.Marshal(loss)
	if err != nil {
		return err
	}
	wrote, err := c.places.KeepLoss(ctx, body)
	if err != nil {
		return err
	}
	c.reports.mu.Lock()
	c.reports.lossKept = true
	c.reports.mu.Unlock()
	if !wrote {
		return nil
	}
	c.say(ctx, report.Event{Warning: true, Reason: report.ReasonLoss, Message: fmt.Sprintf("A recovery founded cluster %s from %s. The loss report is in the store.", loss.New, loss.Source)})
	return nil
}

// recovered is whether the folder was founded by a recovery, whose claim records the members declared lost.
func recovered(place cluster.PlaceState) bool {
	return len(place.Identity.Declared) > 0 && place.Identity.FromCluster != "" && founding.Done(place)
}

// cut is where the founder's log forks into the founding term: the history number it left and where it left it; zero when the founder is not heard.
func cut(k housekeeping.Knowledge, state cluster.PlaceState) cluster.History {
	for _, s := range k.Slots {
		if s.Standing == nil || s.Standing.Status.Member != state.Identity.Founder {
			continue
		}
		lineage := s.Standing.Status.Lineage
		if i := slices.IndexFunc(lineage, func(f cluster.Fork) bool { return f.Number == state.Founded.Term }); i > 0 {
			return cluster.History{Term: lineage[i-1].Number, End: lineage[i].At}
		}
	}
	return cluster.History{}
}

// setAside lists each kept claim with who cut it off or why it was set aside, as the claim says.
func setAside(claims []kube.Claim) []string {
	var lines []string
	for _, claim := range claims {
		a := claim.Meta.Annotations
		for _, reason := range []struct{ key, what string }{{AnnotationCutOff, "cut off by"}, {AnnotationSetAside, "set aside:"}} {
			if value, ok := a[reason.key]; ok {
				lines = append(lines, fmt.Sprintf("%s, member %s, %s %s", claim.Meta.Name, cmp.Or(a[AnnotationMember], "unknown"), reason.what, value))
			}
		}
	}
	return lines
}
