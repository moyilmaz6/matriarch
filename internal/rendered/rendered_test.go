package rendered

import (
	"errors"
	"testing"

	"github.com/moyilmaz6/matriarch/config"
)

// TestParse exists because the agents act on the controller's word from the rendered file, and the split moved it out of the public type.
func TestParse(t *testing.T) {
	data := []byte(`{"name":"db","archive":{"store":"http://s3.test/bucket","key":"k"},"app":{"passwordSecret":"p"},"certificates":{"issuer":{"name":"i"}},"members":"db-members","change":{"follows":"db-2"}}`)
	r, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	if r.Members != "db-members" || r.Change.Follows != "db-2" {
		t.Errorf("members %q, follows %q", r.Members, r.Change.Follows)
	}
	if _, err := config.Parse(data); !errors.Is(err, config.ErrInvalid) {
		t.Errorf("a config handed over with a change: %v", err)
	}
}
