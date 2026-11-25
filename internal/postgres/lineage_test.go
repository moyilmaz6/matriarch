package postgres

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/moyilmaz6/matriarch/internal/cable"
	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// TestKeepLineage exists because a rewind and the start after it delete files on a disk, and a wrong deletion loses log no rewind can bring back.
func TestKeepLineage(t *testing.T) {
	const size = 1 << 24
	primary := cluster.Lineage{{Number: 1}, {Number: 2, At: 3 * size}, {Number: 4, At: 5*size + size/2}}
	histories := map[string]string{
		"00000002.history": "1\t0/3000000\tno recovery target specified\n",
		"00000003.history": "1\t0/3000000\tno recovery target specified\n2\t0/4800000\tno recovery target specified\n",
		"00000004.history": "1\t0/3000000\tno recovery target specified\n2\t0/5800000\tno recovery target specified\n",
		"00000005.history": cable.StubHistory,
		"00000006.history": "1\t0/3000000\tno recovery target specified\n",
	}

	t.Run("rewind", func(t *testing.T) {
		segments := []string{
			"000000010000000000000002", "000000010000000000000003", "000000020000000000000003", "000000020000000000000004",
			"000000020000000000000005", "000000040000000000000005", "000000030000000000000006",
		}
		p, wal := disk(t, histories, segments)
		rewindAndStart(t, p, size, primary)
		want := []string{
			"00000002.history", "00000003.history", "00000004.history",
			"000000010000000000000002", "000000020000000000000003", "000000020000000000000004",
			"000000040000000000000005", "000000030000000000000006",
		}
		if got := names(t, wal); !slices.Equal(got, sorted(want)) {
			t.Fatalf("pg_wal holds %v, want %v", got, sorted(want))
		}
		if b, _ := os.ReadFile(filepath.Join(wal, "00000003.history")); string(b) != cable.StubHistory {
			t.Fatalf("the skipped history holds %q, want the stub", b)
		}
	})

	t.Run("the fork's segment stays without the new number's file, and the skipped term is reserved", func(t *testing.T) {
		segments := []string{"000000020000000000000004", "000000020000000000000005"}
		p, wal := disk(t, nil, segments)
		rewindAndStart(t, p, size, primary)
		want := sorted(append([]string{"00000003.history"}, segments...))
		if got := names(t, wal); !slices.Equal(got, want) {
			t.Fatalf("pg_wal holds %v, want %v", got, want)
		}
		if b, _ := os.ReadFile(filepath.Join(wal, "00000003.history")); string(b) != cable.StubHistory {
			t.Fatalf("the skipped history holds %q, want the stub", b)
		}
	})

	t.Run("no log files", func(t *testing.T) {
		p, wal := disk(t, histories, nil)
		if err := p.keepLineage(size, primary); err != nil {
			t.Fatal(err)
		}
		if got := names(t, wal); len(got) != len(histories) {
			t.Fatalf("pg_wal holds %v, want every history kept", got)
		}
	})
}

func rewindAndStart(t *testing.T, p *Postgres, size uint64, lineage cluster.Lineage) {
	if err := p.keepLineage(size, lineage); err != nil {
		t.Fatal(err)
	}
	files, err := p.listWAL(size)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.keepHistories(files, lineage); err != nil {
		t.Fatal(err)
	}
}

func disk(t *testing.T, histories map[string]string, segments []string) (*Postgres, string) {
	data := t.TempDir()
	wal := filepath.Join(data, "pg_wal")
	if err := os.MkdirAll(filepath.Join(wal, "archive_status"), 0o700); err != nil {
		t.Fatal(err)
	}
	for name, content := range histories {
		if err := os.WriteFile(filepath.Join(wal, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range segments {
		if err := os.WriteFile(filepath.Join(wal, name), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return New(Config{Data: data}, slog.New(slog.NewTextHandler(io.Discard, nil))), wal
}

func names(t *testing.T, wal string) []string {
	entries, err := os.ReadDir(wal)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, e := range entries {
		if !e.IsDir() {
			got = append(got, e.Name())
		}
	}
	return sorted(got)
}

func sorted(s []string) []string {
	s = slices.Clone(s)
	slices.Sort(s)
	return s
}
