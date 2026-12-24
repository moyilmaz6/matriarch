// Package cluster is the words every other package shares: members and their membership, terms, positions in the log (WAL), and the messages members send. A term is also the number of the history (Postgres timeline) its primary writes.
package cluster

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// ErrUnreadable says the files of the disk, not a passing failure, kept its log from being read.
var ErrUnreadable = errors.New("disk log is unreadable")

// ErrCannotRewind says the log back to the fork point is gone, so the disk is replaced by a new member.
var ErrCannotRewind = errors.New("rewind cannot work")

type Term uint64

func (t Term) Next() Term { return t + 1 }

// MemberID names a member; it belongs to the disk, not to the pod that mounts it.
type MemberID string

type ClusterID string

type Position uint64

// SegmentSize is the size of Postgres's log segments, which Matriarch's initdb never changes.
const SegmentSize = 16 << 20

func (p Position) String() string { return fmt.Sprintf("%X/%08X", uint64(p)>>32, uint32(p)) }

func ParsePosition(s string) (Position, error) {
	hi, lo, ok := strings.Cut(s, "/")
	if !ok {
		return 0, fmt.Errorf("position %q: no slash", s)
	}
	h, err := strconv.ParseUint(hi, 16, 32)
	if err != nil {
		return 0, fmt.Errorf("position %q: %w", s, err)
	}
	l, err := strconv.ParseUint(lo, 16, 32)
	if err != nil {
		return 0, fmt.Errorf("position %q: %w", s, err)
	}
	return Position(h<<32 | l), nil
}

// History is how far a member's log goes: the history number of its end, which is the term, then the end of valid log.
type History struct {
	Term Term
	End  Position
}

func (h History) Compare(o History) int {
	return cmp.Or(cmp.Compare(h.Term, o.Term), cmp.Compare(h.End, o.End))
}

func (h History) Behind(o History) bool { return h.Compare(o) < 0 }

type VoteMemory struct {
	Term     Term
	VotedFor MemberID
}

// Permits reports whether next may replace v: the term never goes back and a vote, once given, never changes.
func (v VoteMemory) Permits(next VoteMemory) bool {
	return next.Term > v.Term || next.Term == v.Term && (v.VotedFor == "" || v.VotedFor == next.VotedFor)
}

var ErrMembership = errors.New("invalid membership")

// Membership is the members plus every member ever removed, which is never admitted again.
type Membership struct{ members, removed []MemberID }

func NewMembership(ids ...MemberID) (Membership, error) { return newMembership(ids, nil) }

func newMembership(ids, removed []MemberID) (Membership, error) {
	m, r := slices.Sorted(slices.Values(ids)), slices.Sorted(slices.Values(removed))
	switch {
	case len(slices.Compact(slices.Clone(m))) != len(m) || len(slices.Compact(slices.Clone(r))) != len(r):
		return Membership{}, fmt.Errorf("%w: a member is listed twice", ErrMembership)
	case len(m) == 0 || len(m) == 2:
		return Membership{}, fmt.Errorf("%w: %d members: one, or three or more", ErrMembership, len(m))
	case slices.Contains(m, "") || slices.Contains(r, ""):
		return Membership{}, fmt.Errorf("%w: an unnamed member", ErrMembership)
	case slices.ContainsFunc(m, func(id MemberID) bool { return slices.Contains(r, id) }):
		return Membership{}, fmt.Errorf("%w: a removed member is listed", ErrMembership)
	}
	return Membership{m, r}, nil
}

func (m Membership) Members() []MemberID { return slices.Clone(m.members) }

func (m Membership) Size() int { return len(m.members) }

func (m Membership) Majority() int { return len(m.members)/2 + 1 }

func (m Membership) Contains(id MemberID) bool {
	_, ok := slices.BinarySearch(m.members, id)
	return ok
}

func (m Membership) Removed(id MemberID) bool {
	_, ok := slices.BinarySearch(m.removed, id)
	return ok
}

func (m Membership) Equal(o Membership) bool {
	return slices.Equal(m.members, o.members) && slices.Equal(m.removed, o.removed)
}

type membershipJSON struct {
	Members []MemberID
	Removed []MemberID `json:",omitempty"`
}

func (m Membership) MarshalJSON() ([]byte, error) {
	return json.Marshal(membershipJSON{m.members, m.removed})
}

func (m *Membership) UnmarshalJSON(b []byte) error {
	var j membershipJSON
	if err := json.Unmarshal(b, &j); err != nil {
		return err
	}
	if len(j.Members) == 0 && len(j.Removed) == 0 {
		*m = Membership{}
		return nil
	}
	parsed, err := newMembership(j.Members, j.Removed)
	*m = parsed
	return err
}

// Change is one membership change: From and To differ by exactly one member.
type Change struct {
	From Membership
	To   Membership
}

func (c Change) Added() (MemberID, bool) { return c.difference(c.To, c.From) }

func (c Change) Removed() (MemberID, bool) { return c.difference(c.From, c.To) }

func (c Change) difference(bigger, smaller Membership) (MemberID, bool) {
	if bigger.Size() != smaller.Size()+1 {
		return "", false
	}
	var extra []MemberID
	for _, id := range bigger.members {
		if !smaller.Contains(id) {
			extra = append(extra, id)
		}
	}
	if len(extra) != 1 {
		return "", false
	}
	return extra[0], true
}

func Admit(current Membership, id MemberID) (Admission, error) {
	to, err := newMembership(append(current.Members(), id), current.removed)
	if err != nil {
		return Admission{}, err
	}
	a := Admission{Change{From: current, To: to}}
	return a, a.validate()
}

func Remove(current Membership, id MemberID) (MembershipChange, error) {
	to, err := newMembership(slices.DeleteFunc(current.Members(), func(m MemberID) bool { return m == id }), append(slices.Clone(current.removed), id))
	if err != nil {
		return MembershipChange{}, err
	}
	r := MembershipChange{Change{From: current, To: to}}
	return r, r.validate()
}

// CommitRule says which standbys confirm a commit: a majority of Members, the primary counting as one only when it is a member.
type CommitRule struct {
	Primary MemberID
	Members Membership
}

func (r CommitRule) Standbys() []MemberID {
	return slices.DeleteFunc(r.Members.Members(), func(m MemberID) bool { return m == r.Primary })
}

func (r CommitRule) Confirmations() int {
	if !r.Members.Contains(r.Primary) {
		return r.Members.Majority()
	}
	return r.Members.Majority() - 1
}

func (r CommitRule) Equal(o CommitRule) bool {
	return r.Primary == o.Primary && slices.Equal(r.Members.members, o.Members.members)
}
