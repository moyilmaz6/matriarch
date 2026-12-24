package member_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moyilmaz6/matriarch/internal/agent"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/member"
)

type clock struct{ ticks chan time.Time }

func (c clock) Now() time.Time                       { return time.Unix(0, 0) }
func (c clock) After(time.Duration) <-chan time.Time { return c.ticks }

type peers struct {
	announced chan cluster.Status
	incoming  chan cluster.Inbound
	asked     chan cluster.Message
	answers   func(cluster.Message) []cluster.Answer
}

func (p peers) Identify(cluster.ClusterID)       {}
func (p peers) Resolve(context.Context) []string { return []string{"m-2"} }
func (p peers) Announce(_ context.Context, _ []string, s cluster.Status) error {
	p.announced <- s
	return nil
}
func (p peers) Ask(_ context.Context, _ []string, m cluster.Message) []cluster.Answer {
	if p.asked != nil {
		p.asked <- m
	}
	if p.answers != nil {
		return p.answers(m)
	}
	return nil
}
func (p peers) AskUntil(ctx context.Context, to []string, m cluster.Message, _ func([]cluster.Answer) bool) []cluster.Answer {
	return p.Ask(ctx, to, m)
}
func (p peers) Incoming() <-chan cluster.Inbound { return p.incoming }

type disk struct{ member.Disk }

func (disk) Vote(context.Context) (cluster.VoteMemory, error) {
	return cluster.VoteMemory{Term: 7}, nil
}
func (disk) Marked(context.Context) (cluster.Log, bool, error)                    { return cluster.Log{}, false, nil }
func (disk) RememberVote(context.Context, cluster.VoteMemory) error               { return nil }
func (disk) RememberAddresses(context.Context, map[cluster.MemberID]string) error { return nil }
func (disk) Addresses(context.Context) (map[cluster.MemberID]string, error) {
	return map[cluster.MemberID]string{"m-3": "m-3"}, nil
}

type place struct{ member.Place }

func (place) State(context.Context) (cluster.PlaceState, error) {
	return cluster.PlaceState{}, cluster.ErrUnreachable
}

func (place) Stopped(context.Context, cluster.ClusterID) (cluster.Stopped, error) {
	return cluster.Stopped{}, cluster.ErrUnreachable
}

type read struct{ place }

func (read) Stopped(context.Context, cluster.ClusterID) (cluster.Stopped, error) {
	return cluster.Stopped{}, nil
}

type cable struct{ agent.Cable }

func (cable) Sealing() (string, []string, error) { return "", nil, nil }

func (cable) Unopened() string { return "" }

func (cable) Superseded() bool { return false }

func (cable) Freshness(context.Context, cluster.Position) (cluster.Freshness, error) {
	return cluster.Freshness{}, cluster.ErrUnreachable
}

type desired int

func (d desired) Wanted(context.Context) (member.Wanted, error) {
	return member.Wanted{Members: int(d)}, nil
}

type rewinding struct {
	member.Postgres
	calls chan<- string
	dry   error
}

func (p rewinding) Observe(context.Context) (cluster.PostgresState, error) {
	return cluster.PostgresState{Running: true}, nil
}

func (p rewinding) Exited() string { return "" }

func (rewinding) Stop(context.Context) error { return nil }

func (p rewinding) ReadLog(context.Context) (cluster.Log, error) {
	return cluster.Log{
		Cluster: "c", End: 60,
		Lineage:   cluster.Lineage{{Number: 1, At: 0}, {Number: 2, At: 50}},
		Histories: []cluster.Term{2},
	}, nil
}

func (p rewinding) ReadLogUntil(_ context.Context, end cluster.Position) (cluster.Log, error) {
	p.calls <- "ReadLogUntil"
	return cluster.Log{Cluster: "c", End: end}, nil
}

func (p rewinding) Settle(context.Context) error {
	p.calls <- "Settle"
	return nil
}

func (p rewinding) DryRewind(context.Context, cluster.Upstream) error {
	p.calls <- "DryRewind"
	return p.dry
}

func (p rewinding) Rewind(context.Context, cluster.Upstream, cluster.Lineage) error {
	p.calls <- "Rewind"
	return nil
}

func (rewinding) Disk() (uint64, uint64, error) { return 0, 0, nil }

type markingDisk struct {
	disk
	calls chan<- string
	kept  *cluster.Log
}

func (markingDisk) RememberAddresses(context.Context, map[cluster.MemberID]string) error { return nil }

func (d markingDisk) Mark(_ context.Context, kept cluster.Log) error {
	*d.kept = kept
	d.calls <- "Mark"
	return nil
}

func (d markingDisk) Unmark(context.Context) error {
	d.calls <- "Unmark"
	return nil
}

// TestADiskIsMarkedOnlyAfterItsSourceAnswered proves a disk is marked, with the log it keeps, only after its source answered and that log was read, the rewind running off the round, and that a marked disk shows no log and still votes by the one it keeps, though that log does not list it.
func TestADiskIsMarkedOnlyAfterItsSourceAnswered(t *testing.T) {
	cases := []struct {
		name     string
		dry      error
		calls    []string
		replaced bool
	}{
		{"source lost", errors.New("source lost"), []string{"Settle", "DryRewind", "Settle", "DryRewind"}, false},
		{"cannot rewind", cluster.ErrCannotRewind, []string{"Settle", "DryRewind"}, true},
		{"source answered", nil, []string{"Settle", "DryRewind", "ReadLogUntil", "Mark", "Rewind", "Unmark"}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			calls := make(chan string)
			var kept cluster.Log
			ticks := make(chan time.Time)
			net := peers{announced: make(chan cluster.Status, 16), incoming: make(chan cluster.Inbound)}
			pg := rewinding{calls: calls, dry: c.dry}
			a := agent.New(agent.Config{Self: "m-1", Address: "m-1", Timers: agent.Timers{Round: time.Second, PrimaryLost: time.Minute}},
				slog.New(slog.NewTextHandler(io.Discard, nil)), clock{ticks}, pg, net, cable{})
			m := member.New(a, member.Config{Desired: desired(3)}, pg, markingDisk{calls: calls, kept: &kept}, place{}, nil, func() {})

			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error)
			go func() { done <- a.Run(ctx, m) }()

			net.incoming <- cluster.Inbound{Message: cluster.Status{
				Member: "m-2", Address: "m-2", Cluster: "c", Role: cluster.Primary,
				History:   cluster.History{Term: 8, End: 100},
				Lineage:   cluster.Lineage{{Number: 1, At: 0}, {Number: 8, At: 40}},
				MayRewind: []cluster.MemberID{"m-1"},
			}}
			replaced := false
			next := func(untilReplaced bool) string {
				timeout := time.After(10 * time.Second)
				for {
					select {
					case call := <-calls:
						return call
					case s := <-net.announced:
						replaced = replaced || s.NeedsReplacing
						if untilReplaced && replaced {
							return ""
						}
					case ticks <- time.Unix(0, 0):
					case <-timeout:
						t.Fatal("the rewind stalled")
					}
				}
			}
			var got []string
			for range c.calls {
				got = append(got, next(false))
			}
			if c.replaced {
				if call := next(true); call != "" {
					got = append(got, call)
				}
			}
			cancel()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, c.calls) {
				t.Fatalf("calls %v, want %v", got, c.calls)
			}
			if c.dry == nil && (kept.Cluster != "c" || kept.End != 40) {
				t.Fatalf("the mark holds %+v, want the log read up to the fork at 40", kept)
			}
			if replaced != c.replaced {
				t.Fatalf("needs replacing %v, want %v", replaced, c.replaced)
			}
		})
	}

	t.Run("marked", func(t *testing.T) {
		calls := make(chan string, 16)
		trio, err := cluster.NewMembership("m-2", "m-3", "m-4")
		if err != nil {
			t.Fatal(err)
		}
		kept := cluster.Log{
			Cluster: "c", End: 50,
			Term:    cluster.TermStart{Cluster: "c", Term: 2, Primary: "m-3", Membership: trio},
			TermAt:  10,
			Lineage: cluster.Lineage{{Number: 2, At: 0}},
		}
		ticks := make(chan time.Time)
		net := peers{announced: make(chan cluster.Status, 16), incoming: make(chan cluster.Inbound)}
		pg := rewinding{calls: calls}
		a := agent.New(agent.Config{Self: "m-1", Address: "m-1", Timers: agent.Timers{Round: time.Second, PrimaryLost: time.Minute}},
			slog.New(slog.NewTextHandler(io.Discard, nil)), clock{ticks}, pg, net, cable{})
		m := member.New(a, member.Config{Desired: desired(3)}, pg, keptDisk{kept: kept}, place{}, nil, func() {})

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error)
		go func() { done <- a.Run(ctx, m) }()

		ticks <- time.Unix(0, 0)
		status := <-net.announced
		if status.Role != cluster.Standby || status.Cluster != "c" || status.History != (cluster.History{}) || len(status.Lineage) != 0 {
			t.Fatalf("a marked disk announced %+v, want a standby of its kept log's cluster with no history and no lineage", status)
		}
		replies := make(chan cluster.Answer, 2)
		net.incoming <- cluster.Inbound{Message: cluster.StatusRequest{}, Reply: func(a cluster.Answer) { replies <- a }}
		if answer := (<-replies).(cluster.StatusAnswer); answer.Membership.Size() != 0 || answer.Status.History != (cluster.History{}) {
			t.Fatalf("a marked disk answered a status request with %+v", answer)
		}
		net.incoming <- cluster.Inbound{
			Message: cluster.VoteRequest{Cluster: "c", Candidate: "m-2", Term: 8, History: cluster.History{Term: 2, End: 50}},
			Reply:   func(a cluster.Answer) { replies <- a },
		}
		if answer := (<-replies).(cluster.VoteAnswer); !answer.Yes {
			t.Fatalf("a marked disk whose kept log does not list it did not vote by the log it keeps: %+v", answer)
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if len(calls) != 0 {
			t.Fatalf("a marked disk's vote and rounds produced %d calls, the first %s", len(calls), <-calls)
		}
	})
}

type keptDisk struct {
	disk
	kept cluster.Log
}

func (d keptDisk) Marked(context.Context) (cluster.Log, bool, error) { return d.kept, true, nil }

type streaming struct{ member.Postgres }

func (streaming) Observe(context.Context) (cluster.PostgresState, error) {
	return cluster.PostgresState{Running: true, Following: "m-2", Streaming: true}, nil
}

func (streaming) Exited() string { return "" }

func (streaming) Stop(context.Context) error { return nil }

func (streaming) ReadLog(context.Context) (cluster.Log, error) {
	trio, err := cluster.NewMembership("m-1", "m-2", "m-3")
	if err != nil {
		return cluster.Log{}, err
	}
	return cluster.Log{
		Cluster: "c", End: 100,
		Term:    cluster.TermStart{Cluster: "c", Term: 8, Primary: "m-2", Membership: trio},
		TermAt:  10,
		Lineage: cluster.Lineage{{Number: 8}},
	}, nil
}

type setClock struct {
	seconds *atomic.Int64
	ticks   chan time.Time
}

func (c setClock) Now() time.Time                       { return time.Unix(c.seconds.Load(), 0) }
func (c setClock) After(time.Duration) <-chan time.Time { return c.ticks }

type handedOver struct {
	member.Postgres
	to cluster.MemberID
}

func (handedOver) Observe(context.Context) (cluster.PostgresState, error) {
	return cluster.PostgresState{Running: true}, nil
}

func (handedOver) Exited() string { return "" }

func (handedOver) Stop(context.Context) error { return nil }

func (p handedOver) ReadLog(context.Context) (cluster.Log, error) {
	log, err := streaming{}.ReadLog(context.Background())
	if p.to != "" {
		log.Handover, log.HandoverAt = cluster.Handover{Act: "handover", To: p.to}, 50
	}
	return log, err
}

// TestTheOthersWaitForTheNamedMember proves the primary's last word ends the wait, but the others than the member a handover names wait HandoverWait from when they last heard it lead, once; another member's word never ends it, and a primary heard afterwards is waited for again.
func TestTheOthersWaitForTheNamedMember(t *testing.T) {
	for _, c := range []struct {
		name  string
		to    cluster.MemberID
		waits bool
	}{{"no handover", "", false}, {"named", "m-1", false}, {"other", "m-3", true}} {
		t.Run(c.name, func(t *testing.T) {
			seconds := new(atomic.Int64)
			net := peers{announced: make(chan cluster.Status, 16), incoming: make(chan cluster.Inbound)}
			pg := handedOver{to: c.to}
			a := agent.New(agent.Config{Self: "m-1", Address: "m-1", Timers: agent.Timers{Round: time.Second, PrimaryLost: 10 * time.Second}},
				slog.New(slog.NewTextHandler(io.Discard, nil)), setClock{seconds: seconds}, pg, net, cable{})
			m := member.New(a, member.Config{Desired: desired(3), Timers: member.Timers{HandoverWait: 20 * time.Second}}, pg, disk{}, place{}, nil, func() {})

			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error)
			go func() { done <- a.Run(ctx, m) }()

			at := func(second int64, member string, role cluster.Role) {
				seconds.Store(second)
				net.incoming <- cluster.Inbound{Message: cluster.Status{
					Member: cluster.MemberID(member), Address: member, Cluster: "c", Term: 8, Role: role,
					History: cluster.History{Term: 8, End: 100}, Lineage: cluster.Lineage{{Number: 8}},
				}}
			}
			primaryHeard := func(second int64) bool {
				seconds.Store(second)
				replies := make(chan cluster.Answer, 1)
				net.incoming <- cluster.Inbound{
					Message: cluster.AskFirst{Candidate: "m-2", Term: 9, History: cluster.History{Term: 8, End: 100}},
					Reply:   func(a cluster.Answer) { replies <- a },
				}
				return !(<-replies).(cluster.AskFirstAnswer).Yes
			}

			primaryHeard(0)
			at(100, "m-2", cluster.Primary)
			if !primaryHeard(100) {
				t.Fatal("the primary just heard is not waited for")
			}
			at(100, "m-4", cluster.Standby)
			if !primaryHeard(100) {
				t.Fatal("a standby status of another member ended the wait")
			}
			at(101, "m-2", cluster.Standby)
			if got := primaryHeard(102); got != c.waits {
				t.Fatalf("after the last word the primary is heard %v, want %v", got, c.waits)
			}
			if c.waits {
				if !primaryHeard(115) {
					t.Fatal("stopped waiting for the named member at PrimaryLost")
				}
				at(118, "m-2", cluster.Standby)
				if !primaryHeard(119) {
					t.Fatal("a repeated last word ended the wait")
				}
				if primaryHeard(120) {
					t.Fatal("still waiting HandoverWait after the primary was last heard leading")
				}
			}
			at(130, "m-2", cluster.Primary)
			if !primaryHeard(131) {
				t.Fatal("a primary heard afterwards is not waited for")
			}

			cancel()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

type readingDesired struct{}

func (readingDesired) Wanted(context.Context) (member.Wanted, error) {
	return member.Wanted{Members: 3, MaxLag: time.Hour}, nil
}

// leading is a primary whose replication view holds itself and a standby that streams.
type leading struct{ member.Postgres }

func (leading) Observe(context.Context) (cluster.PostgresState, error) {
	return cluster.PostgresState{Running: true, Primary: true, Replicas: []cluster.Replica{{Member: "m-1", Streaming: true}, {Member: "m-3", Streaming: true}}}, nil
}

func (leading) Exited() string { return "" }

func (leading) Stop(context.Context) error { return nil }

func (leading) SetCommitRule(context.Context, cluster.CommitRule) error { return nil }

func (leading) ReadLog(context.Context) (cluster.Log, error) {
	return streaming{}.ReadLog(context.Background())
}

// TestTheReadDoorNeverNamesThePrimary proves the read door reaches its own Postgres while it serves reads, else every member whose last status says it serves reads by the host it announced, never a member heard as primary, and a primary never reads from itself.
func TestTheReadDoorNeverNamesThePrimary(t *testing.T) {
	seconds, ticks := new(atomic.Int64), make(chan time.Time, 1)
	net := peers{announced: make(chan cluster.Status, 16), incoming: make(chan cluster.Inbound)}
	a := agent.New(agent.Config{Self: "m-1", Address: "m-1", Timers: agent.Timers{Round: time.Second, PrimaryLost: 10 * time.Second}},
		slog.New(slog.NewTextHandler(io.Discard, nil)), setClock{seconds: seconds, ticks: ticks}, streaming{}, net, cable{})
	m := member.New(a, member.Config{Desired: readingDesired{}}, streaming{}, disk{}, place{}, nil, func() {})

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error)
	go func() { done <- a.Run(ctx, m) }()

	hear := func(second int64, member string, term cluster.Term, role cluster.Role, servesReads bool) {
		seconds.Store(second)
		net.incoming <- cluster.Inbound{Message: cluster.Status{
			Member: cluster.MemberID(member), Address: member, Cluster: "c", Term: term, Role: role, ServesReads: servesReads,
			History: cluster.History{Term: term, End: 100}, Lineage: cluster.Lineage{{Number: 8}},
		}}
	}
	hearsay := func() {
		replies := make(chan cluster.Answer, 1)
		net.incoming <- cluster.Inbound{
			Message: cluster.AskFirst{Candidate: "m-3", Term: 9, History: cluster.History{Term: 8, End: 100}},
			Reply:   func(a cluster.Answer) { replies <- a },
		}
		<-replies
	}

	hear(100, "m-2", 8, cluster.Primary, false)
	hear(100, "m-3", 8, cluster.Standby, true)
	ticks <- time.Unix(100, 0)
	if s := <-net.announced; !s.ServesReads {
		t.Fatalf("announced %+v, want a standby that streams within reads.maxLag to serve reads", s)
	}
	for range 4 {
		if target, ok := a.ReadTarget(); target != "m-1:5432" || !ok {
			t.Fatalf("read target %q %v, want its own", target, ok)
		}
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	net = peers{announced: make(chan cluster.Status, 16), incoming: make(chan cluster.Inbound), asked: make(chan cluster.Message, 16)}
	a = agent.New(agent.Config{Self: "m-1", Address: "m-1", Timers: agent.Timers{Round: time.Second, PrimaryLost: time.Hour}},
		slog.New(slog.NewTextHandler(io.Discard, nil)), clock{ticks}, leading{}, net, cable{})
	m = member.New(a, member.Config{Desired: readingDesired{}}, leading{}, disk{}, place{}, nil, func() {})
	ctx, cancel = context.WithCancel(t.Context())
	go func() { done <- a.Run(ctx, m) }()
	ticks <- time.Unix(0, 0)
	if s := <-net.announced; s.Role != cluster.Primary || s.ServesReads {
		t.Fatalf("announced %+v, want a primary that does not serve reads", s)
	}
	hear(0, "m-2", 8, cluster.Standby, true)
	hear(0, "m-3", 9, cluster.Primary, true)
	hear(0, "m-4", 8, cluster.Standby, false)
	hearsay()
	for range 2 {
		if target, ok := a.ReadTarget(); target != "m-2:5432" || !ok {
			t.Fatalf("a primary's read target is %q %v, want m-2, never itself, m-3 heard as primary or m-4 that does not serve reads", target, ok)
		}
	}
	hear(0, "m-3", 9, cluster.Standby, true)
	hearsay()
	var targets []string
	for range 2 {
		target, _ := a.ReadTarget()
		targets = append(targets, target)
	}
	if slices.Sort(targets); !slices.Equal(targets, []string{"m-2:5432", "m-3:5432"}) {
		t.Fatalf("read targets %v, want both members that serve reads", targets)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

type fencing struct {
	member.Postgres
	fail   error
	fenced *atomic.Bool
	stops  *atomic.Int32
}

func (p fencing) Observe(context.Context) (cluster.PostgresState, error) {
	if p.fenced.Load() {
		return cluster.PostgresState{Running: true}, nil
	}
	return cluster.PostgresState{Running: true, Following: "m-2", Streaming: true}, nil
}

func (p fencing) StopFollowing(context.Context) error {
	p.stops.Add(1)
	if p.fail != nil {
		return p.fail
	}
	p.fenced.Store(true)
	return nil
}

func (fencing) ReadLog(context.Context) (cluster.Log, error) {
	return streaming{}.ReadLog(context.Background())
}
func (fencing) Exited() string                { return "" }
func (fencing) Stop(context.Context) error    { return nil }
func (fencing) Disk() (uint64, uint64, error) { return 0, 0, nil }

type forgetful struct {
	disk
	fail error
}

func (d forgetful) RememberVote(context.Context, cluster.VoteMemory) error { return d.fail }

// A yes given before the vote and the fence are on disk, or a vote asked before the term is, is the one ordering that can give two primaries; a member that leads before it has read that its cluster was not stopped can confirm writes a recovery never sees.
func TestNothingIsSaidBeforeItIsOnDisk(t *testing.T) {
	lost := errors.New("the disk is gone")
	for _, c := range []struct {
		name           string
		remember, stop error
		yes, fenced    bool
	}{
		{"the vote is not remembered", lost, nil, false, false},
		{"the fence fails", nil, lost, false, true},
		{"both are on disk", nil, nil, true, true},
	} {
		t.Run("vote: "+c.name, func(t *testing.T) {
			pg := fencing{fail: c.stop, fenced: new(atomic.Bool), stops: new(atomic.Int32)}
			net := peers{announced: make(chan cluster.Status, 16), incoming: make(chan cluster.Inbound)}
			a := agent.New(agent.Config{Self: "m-1", Address: "m-1", Timers: agent.Timers{Round: time.Second, PrimaryLost: 10 * time.Second}},
				slog.New(slog.DiscardHandler), setClock{seconds: new(atomic.Int64)}, pg, net, cable{})
			m := member.New(a, member.Config{Desired: desired(3)}, pg, forgetful{fail: c.remember}, place{}, nil, func() {})
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error)
			go func() { done <- a.Run(ctx, m) }()

			replies := make(chan cluster.Answer, 1)
			net.incoming <- cluster.Inbound{
				Message: cluster.VoteRequest{Cluster: "c", Candidate: "m-3", Term: 9, History: cluster.History{Term: 8, End: 100}},
				Reply:   func(a cluster.Answer) { replies <- a },
			}
			if answer := (<-replies).(cluster.VoteAnswer); answer.Yes != c.yes {
				t.Fatalf("answered %+v, want yes %v", answer, c.yes)
			}
			if fenced := pg.stops.Load() > 0; fenced != c.fenced {
				t.Fatalf("the fence was tried %v, want %v: a fence comes only after the vote is on disk", fenced, c.fenced)
			}
			cancel()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
	for _, c := range []struct {
		name     string
		remember error
		place    member.Place
		want     []string
	}{
		{"the term is not remembered", lost, read{}, []string{"cluster.AskFirst"}},
		{"the term is on disk", nil, read{}, []string{"cluster.AskFirst", "cluster.VoteRequest"}},
		{"the folder is not read", nil, place{}, nil},
	} {
		t.Run("campaign: "+c.name, func(t *testing.T) {
			fenced := new(atomic.Bool)
			fenced.Store(true)
			seconds, ticks := new(atomic.Int64), make(chan time.Time)
			net := peers{announced: make(chan cluster.Status, 16), incoming: make(chan cluster.Inbound), asked: make(chan cluster.Message, 16),
				answers: func(m cluster.Message) []cluster.Answer {
					if _, ok := m.(cluster.AskFirst); ok {
						return []cluster.Answer{cluster.AskFirstAnswer{From: "m-2", Term: 7, Yes: true}}
					}
					return nil
				}}
			pg := fencing{fenced: fenced, stops: new(atomic.Int32)}
			a := agent.New(agent.Config{Self: "m-1", Address: "m-1", Timers: agent.Timers{Round: time.Second, PrimaryLost: 10 * time.Second}},
				slog.New(slog.DiscardHandler), setClock{seconds: seconds, ticks: ticks}, pg, net, cable{})
			m := member.New(a, member.Config{Desired: desired(3)}, pg, forgetful{fail: c.remember}, c.place, nil, func() {})
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error)
			go func() { done <- a.Run(ctx, m) }()

			replies := make(chan cluster.Answer, 1)
			unread := func() bool {
				net.incoming <- cluster.Inbound{Message: cluster.StatusRequest{}, Reply: func(a cluster.Answer) { replies <- a }}
				return (<-replies).(cluster.StatusAnswer).Unread
			}
			unread()
			seconds.Store(100)
			for tick := 0; tick < 2 || c.want != nil && unread(); tick++ {
				ticks <- time.Unix(100, 0)
				<-net.announced
			}
			unread()
			var asked []string
			for len(net.asked) > 0 {
				asked = append(asked, fmt.Sprintf("%T", <-net.asked))
			}
			if !slices.Equal(asked, c.want) {
				t.Fatalf("the round asked %v, want %v", asked, c.want)
			}
			cancel()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}
