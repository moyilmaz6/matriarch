package cluster

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
)

var ErrNotOurs = errors.New("not a matriarch record")

var ErrRecord = errors.New("invalid record")

const MarkPrefix = "mtr/"

const (
	LogKept     Position = 2 << 30
	RepeatEvery Position = 16 << 20
)

type Record interface {
	kind() string
	validate() error
}

type TermStart struct {
	Cluster    ClusterID
	Term       Term
	Primary    MemberID
	Membership Membership
	Founding   bool         `json:",omitzero"`
	Follows    Follows      `json:",omitzero"`
	Number     uint64       `json:",omitzero"`
	Handover   PastHandover `json:",omitzero"`
}

type PastHandover struct {
	Act  string
	To   MemberID
	Term Term
}

type Follows struct {
	Cluster ClusterID
	Name    string `json:",omitzero"`
	Term    Term
}

type Admission struct{ Change Change }

type MembershipChange struct{ Change Change }

type StopApproval struct {
	Act    string
	Member MemberID
}

type Handover struct {
	Act string
	To  MemberID
}

type Retirement struct {
	Act    string
	Member MemberID
}

// Switched's End is the last record before it, and every write the application had a yes for is before that.
type Switched struct {
	To     Follows
	Number uint64
	End    History  `json:",omitzero"`
	Last   Position `json:",omitzero"`
}

// Serving's Ended is the end of the cluster that handed over, for when that one is lost before it wrote it.
type Serving struct {
	Number uint64
	Ended  Stopped `json:",omitzero"`
}

func (TermStart) kind() string        { return "term" }
func (Switched) kind() string         { return "switched" }
func (Serving) kind() string          { return "serving" }
func (Admission) kind() string        { return "admission" }
func (MembershipChange) kind() string { return "membership" }
func (StopApproval) kind() string     { return "stop" }
func (Retirement) kind() string       { return "retire" }
func (Handover) kind() string         { return "handover" }

func (h Handover) validate() error {
	if h.Act == "" || h.To == "" {
		return fmt.Errorf("%w: handover %+v", ErrRecord, h)
	}
	return nil
}

func (s Switched) validate() error {
	if s.To.Cluster == "" || s.To.Name == "" || s.Number == 0 {
		return fmt.Errorf("%w: switched %+v", ErrRecord, s)
	}
	return nil
}

func (s Serving) validate() error {
	if s.Number == 0 {
		return fmt.Errorf("%w: serving %+v", ErrRecord, s)
	}
	return nil
}

func (s StopApproval) validate() error {
	if s.Act == "" || s.Member == "" {
		return fmt.Errorf("%w: stop approval %+v", ErrRecord, s)
	}
	return nil
}

func (r Retirement) validate() error {
	if r.Act == "" || r.Member == "" {
		return fmt.Errorf("%w: retirement %+v", ErrRecord, r)
	}
	return nil
}

func (t TermStart) validate() error {
	if t.Cluster == "" || t.Term == 0 || t.Primary == "" || t.Membership.Size() == 0 {
		return fmt.Errorf("%w: term start %+v", ErrRecord, t)
	}
	return nil
}

func (a Admission) validate() error {
	id, ok := a.Change.Added()
	if !ok || a.Change.From.Removed(id) || !slices.Equal(a.Change.To.removed, a.Change.From.removed) {
		return fmt.Errorf("%w: an admission adds exactly one member, never a removed one", ErrRecord)
	}
	return nil
}

func (r MembershipChange) validate() error {
	id, ok := r.Change.Removed()
	if !ok || !slices.Equal(r.Change.To.removed, slices.Sorted(slices.Values(append(slices.Clone(r.Change.From.removed), id)))) {
		return fmt.Errorf("%w: a membership change removes exactly one member and remembers it", ErrRecord)
	}
	return nil
}

func (a Admission) Member() MemberID {
	id, _ := a.Change.Added()
	return id
}

func Encode(r Record) (prefix string, payload []byte, err error) {
	if err := r.validate(); err != nil {
		return "", nil, err
	}
	payload, err = json.Marshal(r)
	return MarkPrefix + r.kind(), payload, err
}

func Decode(prefix string, payload []byte) (Record, error) {
	kind, ok := strings.CutPrefix(prefix, MarkPrefix)
	if !ok || kind == "" {
		return nil, ErrNotOurs
	}
	switch kind {
	case TermStart{}.kind():
		return decode[TermStart](payload)
	case Admission{}.kind():
		return decode[Admission](payload)
	case MembershipChange{}.kind():
		return decode[MembershipChange](payload)
	case StopApproval{}.kind():
		return decode[StopApproval](payload)
	case Retirement{}.kind():
		return decode[Retirement](payload)
	case Handover{}.kind():
		return decode[Handover](payload)
	case Switched{}.kind():
		return decode[Switched](payload)
	case Serving{}.kind():
		return decode[Serving](payload)
	}
	return nil, fmt.Errorf("%w: unknown kind %q", ErrRecord, kind)
}

func decode[R Record](payload []byte) (Record, error) {
	var r R
	if err := json.Unmarshal(payload, &r); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrRecord, err)
	}
	return r, r.validate()
}

type Fork struct {
	Number Term
	At     Position
}

type Lineage []Fork

func (l Lineage) Holds(number Term, end Position) bool {
	for i, f := range l {
		if f.Number != number {
			continue
		}
		return i == len(l)-1 || end <= l[i+1].At
	}
	return false
}

func (l Lineage) Skips(number Term) bool {
	return len(l) > 0 && number > l[0].Number && number < l[len(l)-1].Number && !slices.ContainsFunc(l, func(f Fork) bool { return f.Number == number })
}

type Log struct {
	Cluster    ClusterID
	Start      Position
	End        Position
	Term       TermStart
	TermAt     Position
	Change     Change
	ChangeAt   Position
	Stop       StopApproval
	StopAt     Position
	Handover   Handover
	HandoverAt Position
	Switched   Switched
	SwitchedAt Position
	Serving    Serving
	ServingAt  Position
	Retired    []MemberID
	Lineage    Lineage
	Histories  []Term
}

func (l Log) Empty() bool { return l.Cluster == "" }

func (l *Log) Add(r Record, end Position) {
	switch r := r.(type) {
	case TermStart:
		if r.Founding {
			*l = Log{Start: l.Start, End: l.End, Lineage: l.Lineage, Histories: l.Histories}
		}
		if switched := l.Switched.To; l.SwitchedAt > max(l.TermAt, l.ServingAt) && r.Follows.Cluster != switched.Cluster {
			r.Follows = Follows{Cluster: switched.Cluster, Name: switched.Name}
		}
		if l.Term.Term == r.Term || l.ChangeAt > l.forkOf(r.Term) {
			l.Change, l.ChangeAt = Change{}, 0
		}
		if l.Term.Term != r.Term {
			l.Handover, l.HandoverAt = Handover{}, 0
		}
		if h := r.Handover; h.Term == r.Term && l.Handover.Act == "" {
			l.Handover, l.HandoverAt = Handover{Act: h.Act, To: h.To}, end
		}
		l.Term, l.TermAt = r, end
		l.keepRetired()
	case Admission:
		l.Change, l.ChangeAt = r.Change, end
		l.keepRetired()
	case MembershipChange:
		l.Change, l.ChangeAt = r.Change, end
		l.keepRetired()
	case StopApproval:
		l.Stop, l.StopAt = r, end
	case Handover:
		l.Handover, l.HandoverAt = r, end
	case Switched:
		l.Switched, l.SwitchedAt = r, end
	case Serving:
		l.Serving, l.ServingAt = r, end
	case Retirement:
		if !slices.Contains(l.Retired, r.Member) {
			l.Retired = append(slices.Clone(l.Retired), r.Member)
		}
	}
}

func (l *Log) keepRetired() {
	membership := l.Membership()
	l.Retired = slices.DeleteFunc(slices.Clone(l.Retired), func(id MemberID) bool { return !membership.Contains(id) })
}

func (l Log) forkOf(n Term) Position {
	for _, f := range l.Lineage {
		if f.Number == n {
			return f.At
		}
	}
	return l.End
}

func (l Log) HandedTo() MemberID { return l.Handover.To }

func (l Log) LastHandover() PastHandover {
	if l.Handover.Act != "" {
		return PastHandover{Act: l.Handover.Act, To: l.Handover.To, Term: l.Term.Term}
	}
	return l.Term.Handover
}

func (l Log) Follows() Follows {
	switch {
	case l.SwitchedAt > max(l.TermAt, l.ServingAt):
		return Follows{Cluster: l.Switched.To.Cluster, Name: l.Switched.To.Name}
	case l.ServingAt > l.TermAt:
		return Follows{}
	}
	return l.Term.Follows
}

func (l Log) Serves() bool { return l.Follows() == (Follows{}) }

func (l Log) Handed() bool { return !l.Serves() && l.Number() > 0 }

func (l Log) SwitchAt() Position {
	if at := max(l.SwitchedAt, l.ServingAt); at > l.TermAt {
		return at
	}
	return 0
}

// Ended is the end of a cluster that handed over, as its own log says it.
func (l Log) Ended() Stopped {
	if !l.Handed() || l.Switched.To.Cluster != l.Follows().Cluster || l.Switched.Last == 0 {
		return Stopped{}
	}
	return Stopped{Cluster: l.Cluster, History: l.Switched.End, Last: l.Switched.Last, HandedTo: l.Switched.To.Cluster}
}

func (l Log) Number() uint64 { return max(l.Term.Number, l.Switched.Number, l.Serving.Number) }

func (l Log) Holds(end Position) bool { return l.End >= end }

func (l Log) History() History {
	if n := len(l.Lineage); n > 0 {
		return History{Term: l.Lineage[n-1].Number, End: l.End}
	}
	return History{}
}

func (l Log) Membership() Membership {
	if l.ChangeAt > l.TermAt {
		return l.Change.To
	}
	return l.Term.Membership
}

type Replica struct {
	Member    MemberID
	Flushed   Position
	Streaming bool
}

func ReplicaName(id MemberID) string { return string(id) }

func ParseReplicaName(name string) MemberID { return MemberID(name) }

func (r Replica) Holds(end Position) bool { return r.Flushed >= end }

type PostgresState struct {
	Running         bool
	Primary         bool
	Following       string
	Streaming       bool
	Rule            CommitRule
	Replicas        []Replica
	Followers       []Follower
	Subscription    string
	Applying        bool
	Applied         Position
	Conflicts       uint64
	Restart         []string
	Lowered         []string
	Settings        string
	SettingsRefused string
	Matched         map[string]string
	Replayed        Position
	Lag             int64
}

func (s PostgresState) Fenced() bool { return !s.Primary && s.Following == "" && !s.Streaming }
