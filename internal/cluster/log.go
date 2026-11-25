package cluster

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// ErrNotOurs marks a log message that is not a record of Matriarch's: another prefix, or the mark alone; readers skip it.
var ErrNotOurs = errors.New("not a matriarch record")

var ErrRecord = errors.New("invalid record")

// MarkPrefix begins the prefix of every record; alone it is the mark every other transaction Matriarch writes carries.
const MarkPrefix = "mtr/"

// LogKept is the fixed amount of log every member keeps; the term start is repeated every RepeatEvery so one is always on the disk.
const (
	LogKept     Position = 2 << 30
	RepeatEvery Position = 16 << 20
)

type Record interface {
	kind() string
	validate() error
}

// TermStart's Follows is zero while the cluster serves; a follower's repeats the term its following began under.
type TermStart struct {
	Cluster    ClusterID
	Term       Term
	Primary    MemberID
	Membership Membership
	Follows    Follows      `json:",omitzero"`
	Number     uint64       `json:",omitzero"`
	Handover   PastHandover `json:",omitzero"`
}

// PastHandover is the last handover a log holds: its act, the member it names and the term it was written in.
type PastHandover struct {
	Act  string
	To   MemberID
	Term Term
}

// Follows names the cluster a follower follows, by identity and by name, and the term of its primary when the following began.
type Follows struct {
	Cluster ClusterID
	Name    string `json:",omitzero"`
	Term    Term
}

type Admission struct{ Change Change }

type MembershipChange struct{ Change Change }

// StopApproval is the cluster's yes to stopping one member, for the one act the controller named.
type StopApproval struct {
	Act    string
	Member MemberID
}

// Handover is the cluster's yes to the primary stepping down for the one member named, for the one act the controller named.
type Handover struct {
	Act string
	To  MemberID
}

// Retirement is the platform's word, through the primary, that a declared member's disk is gone for good.
type Retirement struct {
	Act    string
	Member MemberID
}

// Switched is the serving cluster's yes to a switch: the endpoint is handed to To, under the switch's Number.
type Switched struct {
	To     Follows
	Number uint64
}

// Serving is the taker's own record that it serves the endpoint under the switch's Number.
type Serving struct{ Number uint64 }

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

// Encode gives the prefix and payload of a record as Postgres carries it in its log.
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

// Fork says that history number Number began at position At.
type Fork struct {
	Number Term
	At     Position
}

// Lineage is the chain of history numbers that leads to a log's end, oldest first.
type Lineage []Fork

// Holds reports whether a log ending at end on history number lies inside this lineage.
func (l Lineage) Holds(number Term, end Position) bool {
	for i, f := range l {
		if f.Number != number {
			continue
		}
		return i == len(l)-1 || end <= l[i+1].At
	}
	return false
}

// Skips reports whether number lies between this lineage's first and last numbers without being on it: a term lost, or one never won.
func (l Lineage) Skips(number Term) bool {
	return len(l) > 0 && number > l[0].Number && number < l[len(l)-1].Number && !slices.ContainsFunc(l, func(f Fork) bool { return f.Number == number })
}

// Log is what the log on a member's disk says, read from the files and never from the running Postgres; each At is where its record ends.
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
	// Histories are the numbers of the disk's real history files; a stub only reserves its number.
	Histories []Term
}

func (l Log) Empty() bool { return l.Cluster == "" }

// Add takes the next record, oldest first; a term start after a Switched it does not repeat carries the Switched's follows.
func (l *Log) Add(r Record, end Position) {
	switch r := r.(type) {
	case TermStart:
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

// forkOf is where history number n began; a number outside the lineage begins past the end.
func (l Log) forkOf(n Term) Position {
	for _, f := range l.Lineage {
		if f.Number == n {
			return f.At
		}
	}
	return l.End
}

// HandedTo is the member the handover in force names: one written in the latest term start's term or repeated by it, void once a newer term starts.
func (l Log) HandedTo() MemberID { return l.Handover.To }

// LastHandover is the last handover the log holds: the one written in its own term first, else the one its term start repeats.
func (l Log) LastHandover() PastHandover {
	if l.Handover.Act != "" {
		return PastHandover{Act: l.Handover.Act, To: l.Handover.To, Term: l.Term.Term}
	}
	return l.Term.Handover
}

// Follows is what the latest of the term start, the Switched and the Serving records says: a term start's Follows, a Switched's To with no term yet, a Serving's none.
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

// Handed says the endpoint is handed to the cluster the log follows: a log follows under a switch number only by a switch record of its own, and a term start repeats both.
func (l Log) Handed() bool { return !l.Serves() && l.Number() > 0 }

// SwitchAt is where the latest switch record ends, 0 once a term start repeats what it says.
func (l Log) SwitchAt() Position {
	if at := max(l.SwitchedAt, l.ServingAt); at > l.TermAt {
		return at
	}
	return 0
}

// Number is the highest switch number on the term start and the switch records, 0 before any switch.
func (l Log) Number() uint64 { return max(l.Term.Number, l.Switched.Number, l.Serving.Number) }

// Holds reports whether this log holds the whole record that ends at end.
func (l Log) Holds(end Position) bool { return l.End >= end }

func (l Log) History() History {
	if n := len(l.Lineage); n > 0 {
		return History{Term: l.Lineage[n-1].Number, End: l.End}
	}
	return History{}
}

// Membership is the latest membership on the disk, confirmed or not.
func (l Log) Membership() Membership {
	if l.ChangeAt > l.TermAt {
		return l.Change.To
	}
	return l.Term.Membership
}

// Replica is one member that follows, in the primary's own replication view.
type Replica struct {
	Member    MemberID
	Flushed   Position
	Streaming bool
}

// ReplicaName is the name a member that follows gives Postgres: its identity.
func ReplicaName(id MemberID) string { return string(id) }

func ParseReplicaName(name string) MemberID { return MemberID(name) }

// Holds reports whether the replica has flushed the whole record that ends at end; a flushed position can sit inside a record.
func (r Replica) Holds(end Position) bool { return r.Flushed >= end }

// PostgresState is what a member's Postgres is doing right now; Replicas leave out every sender of a following.
type PostgresState struct {
	Running      bool
	Primary      bool
	Following    string
	Streaming    bool
	Rule         CommitRule
	Replicas     []Replica
	Followers    []Follower
	Subscription string
	Applying     bool
	Conflicts    uint64
	// Restart are the settings Postgres says wait for a restart, but those it runs from its command line, which a restart gives it again; Lowered, on a primary, each database and role with synchronous_commit lowered.
	Restart []string
	Lowered []string
	// Settings is the hash of the settings Postgres last accepted; SettingsRefused is Postgres's reason for refusing the config's, empty when it did not.
	Settings        string
	SettingsRefused string
	// Matched are the values Postgres runs of the settings a standby must match, by name.
	Matched map[string]string
	// Replayed is where a standby's replay stands; Lag is, while it streams, how many microseconds it is behind what it was streamed, both times the primary's own, -1 when Postgres cannot tell.
	Replayed Position
	Lag      int64
}

func (s PostgresState) Fenced() bool { return !s.Primary && s.Following == "" && !s.Streaming }
