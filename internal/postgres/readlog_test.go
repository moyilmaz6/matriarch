package postgres

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

func TestALogFileBeingRestoredIsNotAnUnreadableDisk(t *testing.T) {
	const missing = `echo 'pg_waldump: error: could not locate WAL file "000000010000000000000003"' >&2; exit 1`
	for name, c := range map[string]struct {
		files      []string
		status     int
		unreadable bool
	}{
		"replaced before it is listed":    {files: []string{restoredFile}, status: 0},
		"replaced after it is listed":     {files: []string{"000000010000000000000003"}, status: 0},
		"left behind by a stopped server": {files: []string{restoredFile}, status: pgCtlNotRunning, unreadable: true},
		"no log files":                    {status: 0, unreadable: true},
	} {
		t.Run(name, func(t *testing.T) {
			p, _ := disk(t, nil, c.files)
			p.cfg.Bin = t.TempDir()
			for program, script := range map[string]string{
				"pg_controldata": `echo "Bytes per WAL segment: 16777216"; echo "WAL block size: 8192"; echo "Latest checkpoint's TimeLineID: 1"`,
				"pg_ctl":         fmt.Sprintf("exit %d", c.status),
				"pg_waldump":     missing,
			} {
				if err := os.WriteFile(filepath.Join(p.cfg.Bin, program), []byte("#!/bin/sh\n"+script+"\n"), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.MkdirAll(p.path("global"), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p.path("global", "pg_control"), nil, 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := p.ReadLog(t.Context())
			if err == nil || errors.Is(err, cluster.ErrUnreadable) != c.unreadable {
				t.Fatalf("unreadable should be %v: %v", c.unreadable, err)
			}
		})
	}
}
