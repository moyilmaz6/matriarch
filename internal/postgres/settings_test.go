package postgres

import (
	"os"
	"path/filepath"
	"testing"
)

// A primary that keeps the higher value it was built with is replaced by another built the same way, without end.
func TestANewPrimaryStartsOnWhatTheConfigAsksFor(t *testing.T) {
	const memory = 1 << 30
	yours := map[string]string{"max_connections": "60", "work_mem": "8MB"}
	p, _ := disk(t, nil, nil)
	p.cfg.Settings = func() (map[string]string, string, int64, error) { return yours, "1", memory, nil }
	file := func() map[string]string {
		have, err := os.ReadFile(filepath.Join(p.cfg.Data, settingsFile))
		if err != nil {
			t.Fatal(err)
		}
		return values(parsed(string(have)))
	}

	old := map[string]int64{"max_connections": 200, "max_prepared_transactions": 50}
	if err := p.matchSettings(old); err != nil {
		t.Fatal(err)
	}
	if got := file(); got["max_connections"] != "200" || got["max_prepared_transactions"] != "50" {
		t.Fatalf("a disk that follows starts on %v, short of what its primary ran", got)
	}
	if err := p.lowerSettings(old); err != nil {
		t.Fatal(err)
	}
	if got := file(); got["max_connections"] != "200" {
		t.Fatalf("a disk whose log still needs 200 connections starts on %v", got)
	}
	if err := p.lowerSettings(nil); err != nil {
		t.Fatal(err)
	}
	got := file()
	if _, set := got["max_prepared_transactions"]; got["max_connections"] != "60" || set || got["work_mem"] != "8MB" {
		t.Fatalf("the new primary starts on %v, want what the config asks for", got)
	}
}
