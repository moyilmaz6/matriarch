package authority

import (
	"testing"
	"time"
)

func TestDue(t *testing.T) {
	now := time.Now()
	ca, err := New("c", now)
	if err != nil {
		t.Fatal(err)
	}
	other, err := New("c", now)
	if err != nil {
		t.Fatal(err)
	}
	h := Holder{Name: "slot-0", DNS: []string{"a", "b"}}
	issued, err := ca.Issue(h, now)
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := other.Issue(h, now)
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		cert []byte
		key  []byte
		h    Holder
		at   time.Time
		due  bool
	}{
		"fresh":           {issued.Cert, issued.Key, h, now, false},
		"names reordered": {issued.Cert, issued.Key, Holder{Name: "slot-0", DNS: []string{"b", "a"}}, now, false},
		"past renewal":    {issued.Cert, issued.Key, h, now.Add(RenewAfter + time.Hour), true},
		"other authority": {foreign.Cert, foreign.Key, h, now, true},
		"other name":      {issued.Cert, issued.Key, Holder{Name: "slot-1", DNS: h.DNS}, now, true},
		"other dns":       {issued.Cert, issued.Key, Holder{Name: "slot-0", DNS: []string{"a"}}, now, true},
		"key missing":     {issued.Cert, nil, h, now, true},
		"other key":       {issued.Cert, foreign.Key, h, now, true},
		"unparsable":      {[]byte("x"), issued.Key, h, now, true},
	} {
		if got := ca.Due(c.cert, PublicKey(c.key), c.h, c.at); got != c.due {
			t.Errorf("%s: due = %v, want %v", name, got, c.due)
		}
	}
}
