package report

import (
	"slices"
	"testing"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

var at = time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)

func healthyRound() Round {
	read := func(d time.Duration) Reading[time.Duration] { return Reading[time.Duration]{Value: d, At: at} }
	return Round{At: at, Whole: true, Numbers: Numbers{
		NotWhole:      read(0),
		ArchiveBehind: read(time.Second),
		ProvenRestore: Reading[time.Time]{At: at},
		Lag:           map[cluster.MemberID]Reading[time.Duration]{"b": read(time.Millisecond)},
		DiskLeft:      read(30 * 24 * time.Hour),
	}}
}

// TestMake exists because the operator acts on the three answers: healthy must never be said about what was not read nor about an archive that is not written and whole, and a question, a refusal or a disk the primary cannot repair must always need a human.
func TestMake(t *testing.T) {
	unread := healthyRound()
	unread.Numbers.ArchiveBehind = Reading[time.Duration]{}
	staleLag := healthyRound()
	staleLag.Numbers.Lag = map[cluster.MemberID]Reading[time.Duration]{"b": {At: at.Add(-time.Hour)}}
	filling := healthyRound()
	filling.Numbers.DiskLeft.Value = DiskSoon
	repair := healthyRound()
	repair.Question = "The primary cannot repair the disk of a while b does not serve. If b is gone for good, declare it in recover.lost."
	refused := healthyRound()
	refused.Refusal = "b is declared gone but still serves."
	notWhole := healthyRound()
	notWhole.Whole = false
	outside := healthyRound()
	outside.Doing, outside.Why = "waiting", "a disk outside the membership leads until its members hold its log"
	seated := healthyRound()
	seated.Kept, seated.Seated = []string{"claim"}, []string{"slot 3"}
	blind := Round{At: at, Doing: "waiting", Why: "no slot answers the controller; the members' state is unknown"}
	unshipped := healthyRound()
	unshipped.Shipping = "the archive cannot be read"
	copy := cluster.Copy{Name: "copy", Term: 2, Start: 500}
	crossed := healthyRound()
	crossed.Place = cluster.PlaceState{Reachable: true, Holds: cluster.Holds{Newest: copy, Gap: cluster.Gap{Term: 2, From: 600, To: 700}}}
	history := healthyRound()
	history.Place = cluster.PlaceState{Reachable: true, Holds: cluster.Holds{Newest: copy, Gap: cluster.Gap{Term: 1, From: 100, To: 200}}}
	for name, c := range map[string]struct {
		round Round
		want  Answer
	}{
		"everything read and kept":         {healthyRound(), Healthy},
		"seated and kept change none":      {seated, Healthy},
		"a number not read":                {unread, Recovering},
		"a number read long ago":           {staleLag, Recovering},
		"not whole":                        {notWhole, Recovering},
		"an outside primary leads":         {outside, Recovering},
		"blindness is never healthy":       {blind, Recovering},
		"the primary does not ship":        {unshipped, Recovering},
		"a gap after the newest copy":      {crossed, Recovering},
		"a gap before the newest copy":     {history, Healthy},
		"a disk about to fill":             {filling, NeedsYou},
		"a disk the primary cannot repair": {repair, NeedsYou},
		"a refusal":                        {refused, NeedsYou},
	} {
		if got := Make(c.round); got.Answer != c.want || got.Doing == "" {
			t.Errorf("%s: %s, doing %q, want %s", name, got.Answer, got.Doing, c.want)
		}
	}
	if got := Make(blind); got.Question != "" || got.Refusal != "" {
		t.Errorf("blindness asks %q", got.Question)
	}
	// The orchestration proceeds on settled, so it is never true while a human is needed or the report is old.
	settled := healthyRound()
	settled.Settled = true
	asked := settled
	asked.Question = "Which of a, b are gone for good?"
	soon := settled
	soon.Numbers.DiskLeft.Value = DiskSoon
	for name, c := range map[string]struct {
		report Report
		want   bool
	}{
		"a settled round":                  {Make(settled), true},
		"a settled round that is asked":    {Make(asked), false},
		"a settled round with a disk soon": {Make(soon), false},
		"a settled report gone stale":      {Stale(Make(settled), at.Add(time.Hour), time.Minute, NoReport), false},
	} {
		if c.report.Settled != c.want {
			t.Errorf("%s: settled %t, want %t", name, c.report.Settled, c.want)
		}
	}
}

// TestSayOnce exists because each thing is said as an event once, and again only when it changes.
func TestSayOnce(t *testing.T) {
	healthy := Make(healthyRound())
	asking := healthyRound()
	asking.Question = "Which of a, b are gone for good?"
	refusing := asking
	refusing.Refusal = "a majority serves"
	var reasons []string
	last := Report{}
	for _, r := range []Report{healthy, healthy, Make(asking), Make(asking), Make(refusing), Make(refusing), healthy} {
		for _, e := range Say(last, r) {
			reasons = append(reasons, e.Reason)
		}
		last = r
	}
	want := []string{ReasonHealthy, ReasonNeedsYou, ReasonFoundingRefused, ReasonHealthy}
	if !slices.Equal(reasons, want) {
		t.Errorf("said %v, want %v", reasons, want)
	}
}
