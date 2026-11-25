package postgres

import (
	"io"
	"log/slog"
	"testing"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// TestRuleRoundTrip exists because the commit rule is the safety core, and a drift between formatRule and parseRule would silently zero the rule the core reads back.
func TestRuleRoundTrip(t *testing.T) {
	for name, c := range map[string]struct {
		members       []cluster.MemberID
		primary       cluster.MemberID
		confirmations int
	}{
		"three, the primary listed":     {[]cluster.MemberID{"slot-0", "slot-1", "slot-2"}, "slot-0", 1},
		"five, the primary listed":      {[]cluster.MemberID{"slot-0", "slot-1", "slot-2", "slot-3", "slot-4"}, "slot-3", 2},
		"three, the primary not listed": {[]cluster.MemberID{"slot-0", "slot-1", "slot-2"}, "slot-9", 2},
		"a name that needs quoting":     {[]cluster.MemberID{`a"b`, "slot-1", "slot-2"}, `a"b`, 1},
		"four, the primary not listed":  {[]cluster.MemberID{"slot-0", "slot-1", "slot-2", "slot-3"}, "slot-9", 3},
	} {
		membership, err := cluster.NewMembership(c.members...)
		if err != nil {
			t.Fatal(err)
		}
		rule := cluster.CommitRule{Primary: c.primary, Members: membership}
		if got := rule.Confirmations(); got != c.confirmations {
			t.Errorf("%s: %d confirmations, want %d", name, got, c.confirmations)
		}
		p := New(Config{Member: c.primary}, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if got := p.parseRule(formatRule(rule)); !got.Equal(rule) {
			t.Errorf("%s: parsed %+v from %q, want %+v", name, got, formatRule(rule), rule)
		}
	}
}
