package seal

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"testing"
)

func newKey(t *testing.T) string {
	raw := make([]byte, keySize)
	rand.Read(raw)
	return base64.StdEncoding.EncodeToString(raw)
}

func parse(t *testing.T, lines ...string) Keys {
	var b []byte
	for _, l := range lines {
		b = append(b, l+"\n"...)
	}
	k, err := ParseKeys(b)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// TestOpen guards that an object or frame opens only under the name and offset it was sealed for, with a key the file holds, and that a rotated file still opens what the old key sealed.
func TestOpen(t *testing.T) {
	a, b := newKey(t), newKey(t)
	old, rotated, other := parse(t, a), parse(t, b, a), parse(t, b)
	plain := []byte("the log")
	object := old.Seal("x/1", plain)
	frame := old.SealFrame("x/pack", 64, plain)
	tampered := bytes.Clone(object)
	tampered[len(tampered)-1] ^= 1
	open := func(k Keys, name string, b []byte) ([]byte, KeyID, error) { return k.Open(name, b) }
	openFrame := func(offset uint64) func(Keys, string, []byte) ([]byte, KeyID, error) {
		return func(k Keys, name string, b []byte) ([]byte, KeyID, error) { return k.OpenFrame(name, offset, b) }
	}
	for name, c := range map[string]struct {
		keys Keys
		name string
		b    []byte
		open func(Keys, string, []byte) ([]byte, KeyID, error)
		err  error
	}{
		"object":            {old, "x/1", object, open, nil},
		"object, rotated":   {rotated, "x/1", object, open, nil},
		"another name":      {old, "x/2", object, open, ErrTampered},
		"altered":           {old, "x/1", tampered, open, ErrTampered},
		"not sealed":        {old, "x/1", plain, open, ErrTampered},
		"key not in file":   {other, "x/1", object, open, ErrNotOurKey},
		"frame":             {old, "x/pack", frame, openFrame(64), nil},
		"frame, wrong spot": {old, "x/pack", frame, openFrame(0), ErrTampered},
	} {
		got, id, err := c.open(c.keys, c.name, c.b)
		switch {
		case !errors.Is(err, c.err):
			t.Errorf("%s: got %v, want %v", name, err, c.err)
		case err == nil && (!bytes.Equal(got, plain) || id != old.IDs()[0]):
			t.Errorf("%s: got %q under %s", name, got, id)
		}
	}
	if _, id, err := rotated.Open("x/1", rotated.Seal("x/1", plain)); err != nil || id != other.IDs()[0] {
		t.Errorf("a rotated file seals with %s, %v; want its first key", id, err)
	}
}
