// Package founding decides how a cluster begins.
package founding

import (
	"errors"
	"fmt"
	"slices"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

var ErrForeign = errors.New("belongs to another cluster")

type Kind uint8

const (
	None Kind = iota
	DayOne
	Restoring
	Recovering
	Following
	Moving
)

type Intent struct {
	Kind        Kind
	Name        string
	Until       cluster.Moment
	Named       string
	RestoreFrom []string
	TakesOver   cluster.ClusterID
	Endpoint    string
}

type Knowledge struct {
	Self      cluster.MemberID
	Members   int
	Intent    Intent
	Log       cluster.Log
	Postgres  cluster.PostgresState
	Place     cluster.PlaceState
	Sources   []cluster.Source
	Peers     []cluster.Status
	Made      bool
	Short     string
	Followed  cluster.FollowAnswer
	Older     bool
	Unfit     string
	Ahead     bool
	Copied    bool
	Uncarried string
	TakesOver cluster.Stopped
}

type Decision struct {
	Steps     []Step
	Confirmed cluster.Confirmed
}

func (d Decision) Waits() string {
	for _, s := range d.Steps {
		if w, ok := s.(Wait); ok {
			return w.Why
		}
	}
	return ""
}

// Refused is why the founding stands still, and whether it does for good.
func (d Decision) Refused() (why string, forGood bool) {
	for _, s := range d.Steps {
		switch s := s.(type) {
		case Refuse:
			return s.Why, false
		case GiveUp:
			return s.Why, true
		}
	}
	return "", false
}

// Works is false while every step only says something.
func (d Decision) Works() bool {
	return slices.ContainsFunc(d.Steps, func(s Step) bool {
		switch s.(type) {
		case Wait, Refuse, GiveUp, AskToTake:
			return false
		}
		return true
	})
}

type Step interface{ step() }

type Claim struct{ Identity cluster.Identity }

type Discard struct{}

type Create struct{}

type Fill struct {
	Source cluster.Source
	Point  cluster.Point
}

type Ahead struct {
	Source cluster.Source
	Filled bool
}

// CopyAhead stores what the disk holds, so that the first copy of the new database has little left to store once the old one has closed.
type CopyAhead struct{}

type Hold struct{}

type CatchUp struct {
	Source cluster.Source
	Point  cluster.Point
}

type FollowFounder struct {
	Founder cluster.Upstream
}

type StartForMembers struct{}

type Promote struct{}

type Upgrade struct{}

type StartPrivately struct{}

type Access struct{}

type Write struct{ Record cluster.TermStart }

type Publish struct{ Founded cluster.Founded }

type AskToFollow struct{ At cluster.Position }

type AskToTake struct {
	From cluster.ClusterID
	To   cluster.Follows
}

type Subscribe struct {
	From cluster.Upstream
	Slot string
	At   cluster.Position
}

type Rebuild struct{ From *cluster.Upstream }

type Wait struct{ Why string }

type Refuse struct{ Why string }

// GiveUp is a refusal of a build that can never finish; another one is built.
type GiveUp struct{ Why string }

func (Claim) step()           {}
func (Discard) step()         {}
func (Create) step()          {}
func (Fill) step()            {}
func (Promote) step()         {}
func (Ahead) step()           {}
func (CopyAhead) step()       {}
func (Hold) step()            {}
func (CatchUp) step()         {}
func (FollowFounder) step()   {}
func (StartForMembers) step() {}
func (Upgrade) step()         {}
func (StartPrivately) step()  {}
func (Access) step()          {}
func (Write) step()           {}
func (Publish) step()         {}
func (Rebuild) step()         {}
func (AskToFollow) step()     {}
func (AskToTake) step()       {}
func (Subscribe) step()       {}
func (Wait) step()            {}
func (Refuse) step()          {}
func (GiveUp) step()          {}

func Decide(k Knowledge) (d Decision, ok bool) {
	marker := k.Place.Identity
	claimed := k.Place.Reachable && !marker.Empty()
	switch {
	case k.Intent.Kind == None:
		return Decision{}, false
	case k.Place.Refused != "":
		return refuse(k.Place.Refused), true
	case !k.Place.Rebuild.Empty():
		return rebuild(k), true
	case builds(k) && !Done(k.Place) && (k.Log.Empty() || OfSource(k.Intent, k.Log) || claimed && k.Log.Cluster == marker.Cluster):
		return build(k), true
	case builds(k) && OfSource(k.Intent, k.Log):
		return do(Discard{}), true
	case claimed && marker.Founder == k.Self && !Done(k.Place):
		return found(k), true
	case !emptyDisk(k):
		return Decision{}, false
	case !k.Place.Reachable && primaryHeard(k, ""):
		return Decision{}, false
	case !k.Place.Reachable:
		return wait("the place cannot be reached"), true
	case claimed && primaryHeard(k, marker.Cluster):
		return Decision{}, false
	case marker.Empty():
		return claim(k), true
	case k.Intent.Kind == Restoring && k.Place.Claimed == "":
		return refuse(fmt.Sprintf("the storage already holds a database named %s, and a restore makes a new one: give it a new name", k.Intent.Endpoint)), true
	case Done(k.Place):
		return do(Rebuild{}), true
	}
	if err := checkPlace(k); err != nil {
		return refuse(err.Error()), true
	}
	return wait(fmt.Sprintf("%s founds the cluster; waiting for the place to be founded", marker.Founder)), true
}

func Done(place cluster.PlaceState) bool {
	f := place.Founded
	return place.Reachable && !f.Empty() && f.Cluster == place.Identity.Cluster
}

// Reaches fails when a disk ends short of p: Postgres promotes silently when a piece is missing.
func Reaches(filled cluster.Log, s cluster.Source, p cluster.Point, reached cluster.Position) error {
	var fork cluster.Fork
	if n := len(filled.Lineage); n > 0 {
		fork = filled.Lineage[n-1]
	}
	switch {
	case fork.Number <= s.History.Term:
		return fmt.Errorf("ended on history number %d", fork.Number)
	case p.At != 0 && fork.At != p.At:
		return fmt.Errorf("history number %d begins at %s, not at the slot's position %s", fork.Number, fork.At, p.At)
	case p.Through != 0 && fork.At != s.Stopped.History.End:
		return fmt.Errorf("history number %d begins at %s, not at %s where the last record the source stopped at ends", fork.Number, fork.At, s.Stopped.History.End)
	case p == cluster.Point{} && reached == 0 && fork.At <= s.Last:
		return fmt.Errorf("%w: the log ends at %s, short of the last shipped piece from %s to %s: a piece is missing from the archive", cluster.ErrShort, fork.At, s.Last, s.History.End)
	case p == cluster.Point{} && fork.At < reached:
		return fmt.Errorf("%w: the log ends at %s, short of the last whole record of the source at %s: a piece is missing from the archive", cluster.ErrShort, fork.At, reached)
	}
	return nil
}

type Plan struct {
	From   cluster.Source
	Until  cluster.Moment
	Disks  []cluster.ClusterID
	Before []cluster.ClusterID
	Place  cluster.Identity
}

func Check(p Plan) error {
	if !p.Place.Empty() && (p.Place.From != origin(p.From) || p.Place.Until != p.Until) {
		return fmt.Errorf("%w: the place carries the founding of cluster %s from %q", ErrForeign, p.Place.Cluster, p.Place.From)
	}
	for _, c := range p.Disks {
		if c != "" && c != p.From.Cluster && c != p.Place.Cluster && !slices.Contains(p.Before, c) {
			return fmt.Errorf("%w: a disk belongs to cluster %s", ErrForeign, c)
		}
	}
	return nil
}

func Choose(sources []cluster.Source, until cluster.Moment) (cluster.Source, bool) {
	var best cluster.Source
	found := false
	for _, s := range sources {
		if !qualifies(s, until) {
			continue
		}
		if c := s.Reached().Compare(best.Reached()); !found || c > 0 || c == 0 && origin(s) < origin(best) {
			best, found = s, true
		}
	}
	return best, found
}
