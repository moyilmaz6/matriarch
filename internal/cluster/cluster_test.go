package cluster_test

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// Why: an outside primary's own flush counts for nothing, so it must ask its members for a full majority, and its term start must still be a valid record.
func TestAnOutsidePrimaryNeedsAFullMajority(t *testing.T) {
	for _, c := range []struct {
		primary cluster.MemberID
		members []cluster.MemberID
		want    int
	}{
		{"a", []cluster.MemberID{"a", "b", "c"}, 1},
		{"x", []cluster.MemberID{"a", "b", "c"}, 2},
		{"a", []cluster.MemberID{"a", "b", "c", "d"}, 2},
		{"x", []cluster.MemberID{"a", "b", "c", "d"}, 3},
		{"a", []cluster.MemberID{"a", "b", "c", "d", "e"}, 2},
		{"x", []cluster.MemberID{"a", "b", "c", "d", "e"}, 3},
	} {
		m, err := cluster.NewMembership(c.members...)
		if err != nil {
			t.Fatal(err)
		}
		if got := (cluster.CommitRule{Primary: c.primary, Members: m}).Confirmations(); got != c.want {
			t.Errorf("primary %s of %v: %d confirmations, want %d", c.primary, c.members, got, c.want)
		}
	}
	m, err := cluster.NewMembership("a", "b", "c")
	if err != nil {
		t.Fatal(err)
	}
	prefix, payload, err := cluster.Encode(cluster.TermStart{Cluster: "c1", Term: 4, Primary: "x", Membership: m})
	if err != nil {
		t.Fatalf("a term start naming a primary outside its membership: %v", err)
	}
	if _, err := cluster.Decode(prefix, payload); err != nil {
		t.Fatalf("decoding a term start naming a primary outside its membership: %v", err)
	}
	if _, _, err := cluster.Encode(cluster.TermStart{Cluster: "c1", Term: 4, Membership: m}); err == nil {
		t.Fatal("a term start naming no primary is valid")
	}
}

// Why: the handover in force decides who steps down and whom the others wait for, so it holds only in the term it was written in.
func TestAHandoverIsInForceInItsTerm(t *testing.T) {
	m, err := cluster.NewMembership("a", "b", "c")
	if err != nil {
		t.Fatal(err)
	}
	var l cluster.Log
	l.Add(cluster.TermStart{Cluster: "c1", Term: 4, Primary: "a", Membership: m}, 10)
	l.Add(cluster.Handover{Act: "handover-b", To: "b"}, 20)
	if l.HandedTo() != "b" || l.HandoverAt != 20 {
		t.Fatalf("after the handover is read: handed to %q at %d, want b at 20", l.HandedTo(), l.HandoverAt)
	}
	l.Add(cluster.TermStart{Cluster: "c1", Term: 4, Primary: "a", Membership: m}, 30)
	if l.HandedTo() != "b" {
		t.Fatal("a repeated term start of the same term voided the handover")
	}
	var fromRepeat cluster.Log
	fromRepeat.Add(cluster.TermStart{Cluster: "c1", Term: 4, Primary: "a", Membership: m, Handover: l.LastHandover()}, 30)
	if fromRepeat.HandedTo() != "b" || fromRepeat.HandoverAt != 30 {
		t.Fatalf("a log read from the repeat: handed to %q at %d, want b at 30", fromRepeat.HandedTo(), fromRepeat.HandoverAt)
	}
	l.Add(cluster.TermStart{Cluster: "c1", Term: 5, Primary: "b", Membership: m, Handover: l.LastHandover()}, 40)
	if l.HandedTo() != "" || l.HandoverAt != 0 {
		t.Fatalf("a term start of another term kept the handover to %q at %d", l.HandedTo(), l.HandoverAt)
	}
}

// Why: what the log follows and its switch number decide who serves, so they move only with the switch records and outlive a new term, also one whose writer did not repeat them.
func TestASwitchMovesWhatTheLogFollows(t *testing.T) {
	m, err := cluster.NewMembership("a", "b", "c")
	if err != nil {
		t.Fatal(err)
	}
	var l cluster.Log
	l.Add(cluster.TermStart{Cluster: "blue", Term: 4, Primary: "a", Membership: m}, 10)
	if !l.Serves() || l.Number() != 0 {
		t.Fatalf("before a switch: serves %v, number %d", l.Serves(), l.Number())
	}
	green := cluster.Follows{Cluster: "green", Name: "green"}
	l.Add(cluster.Switched{To: green, Number: 1}, 20)
	if l.Follows() != green || l.Serves() || l.Number() != 1 {
		t.Fatalf("after the switch record: follows %+v, number %d", l.Follows(), l.Number())
	}
	l.Add(cluster.TermStart{Cluster: "blue", Term: 5, Primary: "b", Membership: m}, 30)
	if l.Follows() != green || l.Serves() || l.Number() != 1 {
		t.Fatalf("a new term start that does not repeat the switch voided it: follows %+v, number %d", l.Follows(), l.Number())
	}
	l.Add(cluster.Serving{Number: 2}, 40)
	l.Add(cluster.TermStart{Cluster: "blue", Term: 6, Primary: "c", Membership: m}, 50)
	if !l.Serves() || l.Serving.Number != 2 || l.ServingAt != 40 || l.Number() != 2 {
		t.Fatalf("after serving and a new term: follows %+v, serving %+v at %d, number %d", l.Follows(), l.Serving, l.ServingAt, l.Number())
	}

	prefix, payload, err := cluster.Encode(cluster.TermStart{Cluster: "blue", Term: 7, Primary: "a", Membership: m, Number: 3})
	if err != nil {
		t.Fatal(err)
	}
	r, err := cluster.Decode(prefix, payload)
	if err != nil {
		t.Fatal(err)
	}
	var trimmed cluster.Log
	trimmed.Add(r, 10)
	if trimmed.Number() != 3 {
		t.Fatalf("the term start does not carry the number: %d", trimmed.Number())
	}
}

// Why: the rewind mark is a log kept on the disk; one whose cluster never changed its membership must read back, or a member restarted mid-rewind calls its disk damaged.
func TestALogWithNoMembershipChangeReadsBack(t *testing.T) {
	members, err := cluster.NewMembership("a", "b", "c")
	if err != nil {
		t.Fatal(err)
	}
	kept := cluster.Log{Cluster: "x", Term: cluster.TermStart{Cluster: "x", Term: 3, Primary: "a", Membership: members}}
	data, err := json.Marshal(kept)
	if err != nil {
		t.Fatal(err)
	}
	var read cluster.Log
	if err := json.Unmarshal(data, &read); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(read, kept) {
		t.Fatalf("read %+v, kept %+v", read, kept)
	}
}
