// Package report makes the status from what the controller knows, and the events for what changed in it.
package report

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/founding"
	"github.com/moyilmaz6/matriarch/status"
)

type Answer uint8

const (
	Healthy Answer = iota
	Recovering
	NeedsYou
)

func (a Answer) String() string {
	return [...]string{status.Healthy, status.Recovering, status.NeedsYou}[a]
}

// Recent is how long a reading counts as read recently.
const Recent = time.Minute

// Reading is one measured number; a zero At means it was never measured, which is reported as unknown.
type Reading[T any] struct {
	Value T
	At    time.Time
}

func (r Reading[T]) Known(now time.Time, within time.Duration) bool {
	return !r.At.IsZero() && now.Sub(r.At) <= within
}

// Numbers shows whether each promise is being kept.
type Numbers struct {
	NotWhole      Reading[time.Duration]
	ArchiveBehind Reading[time.Duration]
	ProvenRestore Reading[time.Time]
	Lag           map[cluster.MemberID]Reading[time.Duration]
	DiskLeft      Reading[time.Duration]
}

// A disk is about to fill when it is cluster.DiskFull used, or will be within DiskSoon.
const (
	DiskSoon = 72 * time.Hour
)

// Config is the fingerprint of the config handed over the round was decided from; Settled is whether the round left nothing to do for it.
type Report struct {
	At       time.Time
	Answer   Answer
	Doing    string
	Why      string
	Question string
	Refusal  string
	Config   string
	Settled  bool
	// Kept are the disks kept outside every slot and Seated the slots that hold a removed member's disk; neither changes the answer.
	Kept    []string
	Seated  []string
	Numbers Numbers
	// Serves is whether the application is let in; Follows is the cluster this one follows, empty when it follows none; Followers are the clusters following it.
	Serves    bool
	Follows   string
	Followers []status.Follower
	// OldKeys are the ids of the keys after the first in the key file that no object in the store is sealed with any more: their lines can go.
	OldKeys []string
	// Settings are every Postgres setting with where it came from; Lowered names each database and role with synchronous_commit lowered.
	Settings []status.Setting
	Lowered  []string
}

// Round is what one controller round saw, from which Make forms the report; Place is the configured place as read recently, zero when not. Replicas is a replica install's round, which keeps no archive. Standbys is how many instances report a lag: every member but the primary, or every read replica.
type Round struct {
	At                            time.Time
	Whole                         bool
	Replicas                      bool
	Standbys                      int
	Doing, Why, Question, Refusal string
	Config                        string
	Settled                       bool
	Kept, Seated                  []string
	Shipping                      string
	Serves                        bool
	Follows                       string
	Followers                     []status.Follower
	OldKeys                       []string
	Place                         cluster.PlaceState
	Numbers                       Numbers
	Settings                      []status.Setting
	Lowered                       []string
}

// Loss is written after a majority of disks is lost and kept in the archive; a zero Since or Until means unknown.
type Loss struct {
	Cut      cluster.History        `json:"cut"`
	Source   string                 `json:"source"`
	Old      cluster.ClusterID      `json:"old"`
	New      cluster.ClusterID      `json:"new"`
	Since    time.Time              `json:"since,omitzero"`
	Until    time.Time              `json:"until,omitzero"`
	Declared []founding.Declaration `json:"declared"`
	SetAside []string               `json:"setAside"`
}

// Make never answers healthy about something it has not measured recently, nor while the archive is not written and whole.
func Make(r Round) Report {
	rep := Report{At: r.At, Doing: r.Doing, Why: r.Why, Question: r.Question, Refusal: r.Refusal, Config: r.Config, Kept: r.Kept, Seated: r.Seated, Numbers: r.Numbers, Serves: r.Serves, Follows: r.Follows, Followers: r.Followers, OldKeys: r.OldKeys, Settings: r.Settings, Lowered: r.Lowered}
	unknown := r.Numbers.unknown(r.At, r.Replicas, r.Standbys)
	var archive []string
	if r.Shipping != "" {
		archive = append(archive, "The primary does not ship its log: "+r.Shipping+".")
	}
	if r.Place.Holds.GapCrossed() {
		archive = append(archive, "The archive has a gap after its newest copy, which a restore to the end would cross.")
	}
	if soon := r.Numbers.DiskLeft; soon.Known(r.At, Recent) && soon.Value <= DiskSoon {
		rep.Question = strings.TrimSpace(rep.Question + fmt.Sprintf(" A disk will be full in about %s. Make the disks larger or free space.", soon.Value.Round(time.Hour)))
	}
	switch {
	case rep.Question != "" || rep.Refusal != "":
		rep.Answer = NeedsYou
		rep.Doing = cmp.Or(rep.Doing, "waiting for you")
	case !r.Whole || rep.Doing != "" || rep.Why != "" || len(unknown) > 0 || len(archive) > 0:
		rep.Answer = Recovering
		rep.Doing = cmp.Or(rep.Doing, "waiting")
		if !r.Whole && rep.Why == "" {
			rep.Why = "the cluster is not whole"
		}
		rep.Why = strings.TrimSpace(strings.Join(append([]string{rep.Why}, archive...), " "))
		if len(unknown) > 0 {
			rep.Why = strings.TrimSpace(rep.Why + " Not read recently: " + strings.Join(unknown, ", ") + ".")
		}
	default:
		rep.Answer = Healthy
		rep.Doing, rep.Why = "nothing to do", "everything was read recently and every promise holds"
	}
	rep.Settled = r.Settled && rep.Answer != NeedsYou
	return rep
}

func (n Numbers) unknown(now time.Time, replicas bool, standbys int) []string {
	var names []string
	for _, r := range []struct {
		name    string
		known   bool
		archive bool
	}{
		{"time not whole", n.NotWhole.Known(now, Recent), false},
		{"how far the archive is behind", n.ArchiveBehind.Known(now, Recent), true},
		{"the last proven restore", n.ProvenRestore.Known(now, Recent), true},
		{"the disks", n.DiskLeft.Known(now, Recent), false},
		{"the lag of the instances", len(n.Lag) >= standbys, false},
	} {
		if !r.known && !(replicas && r.archive) {
			names = append(names, r.name)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(n.Lag)) {
		if !n.Lag[id].Known(now, Recent) {
			names = append(names, "the lag of "+string(id))
		}
	}
	return names
}

// NoReport is why nothing is known when the controller cannot say more.
const NoReport = "the controller has made no report lately; the state is unknown"

// Stale is the report as it stands at now: one not made within is no longer believed, and never healthy; why says why none was made.
func Stale(r Report, now time.Time, within time.Duration, why string) Report {
	if r.At.IsZero() || (r.Answer == Healthy || r.Settled) && now.Sub(r.At) > within {
		r.Answer, r.Doing, r.Why, r.Settled = Recovering, "waiting", why, false
	}
	return r
}

// Event is one thing said as a Kubernetes event on the Postgres object.
type Event struct {
	Warning bool
	Reason  string
	Message string
}

// Event reasons.
const (
	ReasonHealthy         = "Healthy"
	ReasonRecovering      = "Recovering"
	ReasonNeedsYou        = "NeedsYou"
	ReasonFoundingRefused = "FoundingRefused"
	ReasonLoss            = "Loss"
	ReasonGivenUp         = "GivenUp"
	ReasonCutOff          = "CutOff"
	ReasonSetAside        = "SetAside"
	ReasonErased          = "Erased"
	ReasonRolled          = "Rolled"
	ReasonHandedOver      = "HandedOver"
	ReasonLeaving         = "Leaving"
	ReasonUnfollowed      = "Unfollowed"
	ReasonEndpointMoved   = "EndpointMoved"
)

// Say is what to say when the report goes from last to now: a change of answer, of question or of a refusal's reason is said once, and nothing else is said again.
func Say(last, now Report) []Event {
	var events []Event
	if last.At.IsZero() || now.Answer != last.Answer || now.Answer == NeedsYou && now.Question != last.Question {
		reason := [...]string{ReasonHealthy, ReasonRecovering, ReasonNeedsYou}[now.Answer]
		events = append(events, Event{Warning: now.Answer == NeedsYou, Reason: reason, Message: now.sentence()})
	}
	if now.Refusal != "" && now.Refusal != last.Refusal {
		events = append(events, Event{Warning: true, Reason: ReasonFoundingRefused, Message: now.Refusal})
	}
	return events
}

func (r Report) sentence() string {
	if r.Answer == NeedsYou {
		return strings.TrimSpace(r.Question + " " + r.Refusal)
	}
	return strings.TrimSpace(r.Doing + ": " + r.Why)
}

// Metric names.
const (
	MetricAnswer         = "matriarch_answer"
	MetricNotWhole       = "matriarch_not_whole_seconds"
	MetricArchiveBehind  = "matriarch_archive_behind_seconds"
	MetricProvenRestore  = "matriarch_proven_restore_age_seconds"
	MetricLag            = "matriarch_lag_seconds"
	MetricDiskLeft       = "matriarch_disk_left_seconds"
	MetricFollowerBehind = "matriarch_follower_behind_bytes"
	MetricServes         = "matriarch_serves"
)

// Label is one label of a metric.
type Label struct{ Name, Value string }

// Labeled is one report and the labels every one of its metrics carries.
type Labeled struct {
	Labels []Label
	Report Report
}

var metrics = []string{MetricAnswer, MetricServes, MetricNotWhole, MetricArchiveBehind, MetricProvenRestore, MetricLag, MetricDiskLeft, MetricFollowerBehind}

// WriteMetrics writes the reports in the Prometheus text format, each metric once with a sample of each report; a number not known recently is left out, never written as zero.
func WriteMetrics(w io.Writer, reports []Labeled, now time.Time) error {
	samples := map[string][]string{}
	for _, l := range reports {
		gauge := func(name string, value float64, extra ...Label) {
			samples[name] = append(samples[name], fmt.Sprintf("%s%s %g", name, labels(slices.Concat(l.Labels, extra)), value))
		}
		r := l.Report
		gauge(MetricAnswer, float64(r.Answer))
		serves := 0.0
		if r.Serves {
			serves = 1
		}
		gauge(MetricServes, serves)
		n := r.Numbers
		if v := n.NotWhole; v.Known(now, Recent) {
			gauge(MetricNotWhole, v.Value.Seconds())
		}
		if v := n.ArchiveBehind; v.Known(now, Recent) {
			gauge(MetricArchiveBehind, v.Value.Seconds())
		}
		if v := n.ProvenRestore; v.Known(now, Recent) && !v.Value.IsZero() {
			gauge(MetricProvenRestore, now.Sub(v.Value).Seconds())
		}
		for _, id := range slices.Sorted(maps.Keys(n.Lag)) {
			if v := n.Lag[id]; v.Known(now, Recent) {
				gauge(MetricLag, v.Value.Seconds(), Label{"member", string(id)})
			}
		}
		if v := n.DiskLeft; v.Known(now, Recent) {
			gauge(MetricDiskLeft, v.Value.Seconds())
		}
		for _, f := range r.Followers {
			gauge(MetricFollowerBehind, float64(f.BehindBytes), Label{"follower", f.Name})
		}
	}
	var b strings.Builder
	for _, name := range metrics {
		if len(samples[name]) == 0 {
			continue
		}
		fmt.Fprintf(&b, "# TYPE %s gauge\n", name)
		for _, sample := range samples[name] {
			b.WriteString(sample + "\n")
		}
	}
	_, err := io.WriteString(w, b.String())
	return err
}

func labels(ls []Label) string {
	if len(ls) == 0 {
		return ""
	}
	pairs := make([]string, len(ls))
	for i, l := range ls {
		pairs[i] = fmt.Sprintf("%s=%q", l.Name, l.Value)
	}
	return "{" + strings.Join(pairs, ",") + "}"
}

// WriteStatus writes the report as JSON; a number not known recently is null.
func WriteStatus(w io.Writer, r Report, now time.Time) error {
	s := status.Status{At: r.At, Answer: r.Answer.String(), Doing: r.Doing, Why: r.Why, Question: r.Question, Refusal: r.Refusal, Config: r.Config, Settled: r.Settled}
	s.Kept, s.Seated = append([]string{}, r.Kept...), append([]string{}, r.Seated...)
	s.Serves, s.Follows, s.OldKeys = r.Serves, r.Follows, append([]string{}, r.OldKeys...)
	s.Followers, s.Settings = append([]status.Follower{}, r.Followers...), append([]status.Setting{}, r.Settings...)
	s.Lowered = append([]string{}, r.Lowered...)
	seconds := func(known bool, d time.Duration) *float64 {
		if !known {
			return nil
		}
		v := d.Seconds()
		return &v
	}
	n := r.Numbers
	s.Numbers.NotWholeSeconds = seconds(n.NotWhole.Known(now, Recent), n.NotWhole.Value)
	s.Numbers.ArchiveBehindSeconds = seconds(n.ArchiveBehind.Known(now, Recent), n.ArchiveBehind.Value)
	s.Numbers.ProvenRestoreAgeSeconds = seconds(n.ProvenRestore.Known(now, Recent) && !n.ProvenRestore.Value.IsZero(), now.Sub(n.ProvenRestore.Value))
	s.Numbers.DiskLeftSeconds = seconds(n.DiskLeft.Known(now, Recent), n.DiskLeft.Value)
	s.Numbers.LagSeconds = map[string]*float64{}
	for id, v := range n.Lag {
		s.Numbers.LagSeconds[string(id)] = seconds(v.Known(now, Recent), v.Value)
	}
	return json.NewEncoder(w).Encode(s)
}
