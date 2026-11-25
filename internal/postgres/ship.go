package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"

	"github.com/moyilmaz6/matriarch/internal/cable"
	"github.com/moyilmaz6/matriarch/internal/cluster"
)

const cableSlot = "cable"

// Release lets Postgres remove log before upTo and makes the cable's slot when it is missing or lost; the primary holds the log up to Config.Hold.
func (p *Postgres) Release(ctx context.Context, upTo cluster.Position) error {
	return wrap("release", p.release(ctx, upTo))
}

const reserveSQL = `SELECT pg_create_physical_replication_slot(:'slot', true) WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = :'slot');`

const holdSQL = `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = :'slot' AND wal_status = 'lost';
` + reserveSQL + `
SELECT pg_replication_slot_advance(slot_name, :'upto') FROM pg_replication_slots WHERE slot_name = :'slot' AND restart_lsn < :'upto';`

func (p *Postgres) release(ctx context.Context, upTo cluster.Position) error {
	recovery, err := p.query(ctx, "SELECT pg_is_in_recovery();")
	if err != nil {
		return err
	}
	if recovery != "f" {
		return errors.New("not primary")
	}
	_, err = p.query(ctx, holdSQL, "slot="+cableSlot, "upto="+upTo.String())
	return err
}

// SegmentSize is the log's segment size, a fact of the database system, read once for each data directory.
func (p *Postgres) SegmentSize(ctx context.Context) (uint64, error) {
	if size := p.segment.Load(); size != 0 {
		return size, nil
	}
	l, err := p.layout(ctx)
	if err != nil {
		return 0, wrap("segment size", err)
	}
	p.segment.Store(l.segment)
	return l.segment, nil
}

// Flushed is how far the primary's log is on its disk.
func (p *Postgres) Flushed(ctx context.Context) (cluster.Position, error) {
	out, err := p.query(ctx, "SELECT pg_current_wal_flush_lsn();")
	if err != nil {
		return 0, wrap("flushed", err)
	}
	return cluster.ParsePosition(strings.TrimSpace(out))
}

// LogBytes reads the log bytes [from, to) from the file of history number in pg_wal; the range lies inside one segment.
func (p *Postgres) LogBytes(ctx context.Context, number cluster.Term, from, to cluster.Position) ([]byte, error) {
	size, err := p.SegmentSize(ctx)
	if err != nil {
		return nil, err
	}
	if from >= to || uint64(from)/size != uint64(to-1)/size {
		return nil, fmt.Errorf("log bytes: %s to %s is not inside one segment", from, to)
	}
	name := segmentFile(uint32(number), uint64(from)/size, size)
	f, err := os.Open(p.path("pg_wal", name))
	if err != nil {
		return nil, wrap("log bytes", err)
	}
	defer f.Close()
	b := make([]byte, to-from)
	if _, err := f.ReadAt(b, int64(uint64(from)%size)); err != nil {
		return nil, wrap("log bytes", fmt.Errorf("%s: %w", name, err))
	}
	return b, nil
}

// History reads the history file of history number as Postgres wrote it; a stub this agent wrote in its place is fs.ErrNotExist.
func (p *Postgres) History(ctx context.Context, number cluster.Term) ([]byte, error) {
	name := fmt.Sprintf("%08X.history", uint64(number))
	b, err := os.ReadFile(p.path("pg_wal", name))
	if err == nil && bytes.Equal(b, []byte(cable.StubHistory)) {
		err = fmt.Errorf("%s is a stub: %w", name, fs.ErrNotExist)
	}
	if err != nil {
		return nil, wrap("history", err)
	}
	return b, nil
}

func segmentFile(tli uint32, number, size uint64) string {
	perLog := (uint64(1) << 32) / size
	return fmt.Sprintf("%08X%08X%08X", tli, number/perLog, number%perLog)
}
