package authority

import (
	"crypto/x509"
	"testing"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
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

// TestVerify guards the peer check every connection makes: the chain must lead to the kept authority and hold the use asked for, and a read replica's certificate never connects.
func TestVerify(t *testing.T) {
	now := time.Now()
	ca, err := New("c", now)
	if err != nil {
		t.Fatal(err)
	}
	other, err := New("c", now)
	if err != nil {
		t.Fatal(err)
	}
	own, err := ca.Issue(Holder{Name: "slot-0"}, now)
	if err != nil {
		t.Fatal(err)
	}
	var k Keeper
	if err := k.Keep(own); err != nil {
		t.Fatal(err)
	}
	peer := func(a Authority, h Holder) []*x509.Certificate {
		i, err := a.Issue(h, now)
		if err != nil {
			t.Fatal(err)
		}
		c, err := parseCertificate(i.Cert)
		if err != nil {
			t.Fatal(err)
		}
		return []*x509.Certificate{c}
	}
	for name, c := range map[string]struct {
		peer []*x509.Certificate
		use  x509.ExtKeyUsage
		ok   bool
	}{
		"member":            {peer(ca, Holder{Name: "slot-1"}), x509.ExtKeyUsageClientAuth, true},
		"another authority": {peer(other, Holder{Name: "slot-1"}), x509.ExtKeyUsageClientAuth, false},
		"serves only":       {peer(ca, Holder{Name: "door", ServesOnly: true}), x509.ExtKeyUsageClientAuth, false},
		"read replica":      {peer(ca, Holder{Name: cluster.ReplicaCertificate}), x509.ExtKeyUsageServerAuth, false},
		"no certificate":    {nil, x509.ExtKeyUsageServerAuth, false},
	} {
		if err := k.verify(c.peer, c.use); (err == nil) != c.ok {
			t.Errorf("%s: got %v", name, err)
		}
	}
}
