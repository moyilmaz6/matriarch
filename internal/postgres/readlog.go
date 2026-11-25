package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// ReadLog reads pg_wal with pg_waldump and never asks Postgres. A directory without a control file, also a copy cut off halfway, and a restored copy not yet started are an empty Log; a log without a term start is an empty Log that carries End and Lineage; files that keep the log from being read are cluster.ErrUnreadable, and any other failure is a plain error.
func (p *Postgres) ReadLog(ctx context.Context) (cluster.Log, error) {
	log, err := p.readLog(ctx, 0)
	if err != nil {
		return cluster.Log{}, fmt.Errorf("read log: %w", err)
	}
	return log, nil
}

// ReadLogUntil is ReadLog folded only from the records that end at or before end on the disk's own lineage, with no fork at or past end in the lineage; its End is end.
func (p *Postgres) ReadLogUntil(ctx context.Context, end cluster.Position) (cluster.Log, error) {
	if end == 0 {
		return cluster.Log{}, nil
	}
	log, err := p.readLog(ctx, end)
	if err != nil {
		return cluster.Log{}, fmt.Errorf("read log until %s: %w", end, err)
	}
	return log, nil
}

// Reached is the end of the last whole record this disk holds of history number, read with pg_waldump, while it holds that history's segment where at lies, which a fill's replay keeps once it fetched it; zero otherwise.
func (p *Postgres) Reached(ctx context.Context, number cluster.Term, at cluster.Position) (cluster.Position, error) {
	l, err := p.layout(ctx)
	if err != nil {
		return 0, fmt.Errorf("read the log reached: %w", err)
	}
	files, err := p.listWAL(l.segment)
	if err != nil {
		return 0, fmt.Errorf("read the log reached: %w", err)
	}
	on := files.onTimeline(uint32(number))
	if !slices.ContainsFunc(on, func(s segment) bool {
		return s.start(l.segment) <= at && at < s.start(l.segment)+cluster.Position(l.segment)
	}) {
		return 0, nil
	}
	end, found, err := p.endOfLog(ctx, on, l)
	if err != nil || !found {
		return 0, err
	}
	return end, nil
}

// LastRecord is the last whole record of history number that ends at or before until, read with pg_waldump from the disk's own pg_wal: where it starts and where it ends.
func (p *Postgres) LastRecord(ctx context.Context, number cluster.Term, until cluster.Position) (start, end cluster.Position, err error) {
	l, err := p.layout(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("read the last record: %w", err)
	}
	files, err := p.listWAL(l.segment)
	if err != nil {
		return 0, 0, fmt.Errorf("read the last record: %w", err)
	}
	on := before(files.onTimeline(uint32(number)), l.segment, until)
	for i := len(on) - 1; i >= 0; i-- {
		out, err := p.dump(ctx, on[i], on[len(on)-1], "", until)
		if err != nil {
			return 0, 0, fmt.Errorf("read the last record: %w", err)
		}
		found := false
		for line := range strings.Lines(out) {
			at, length, ok, err := recordOf(line)
			if err != nil {
				return 0, 0, fmt.Errorf("read the last record: %w", err)
			}
			if e := l.end(at, length); ok && e <= until {
				start, end, found = at, e, true
			}
		}
		if found {
			return start, end, nil
		}
	}
	return 0, 0, fmt.Errorf("no whole record of history number %d ends at or before %s on the disk", number, until)
}

func (p *Postgres) readLog(ctx context.Context, until cluster.Position) (cluster.Log, error) {
	if _, err := os.Stat(p.path("global", "pg_control")); errors.Is(err, os.ErrNotExist) {
		return cluster.Log{}, nil
	} else if err != nil {
		return cluster.Log{}, err
	}
	l, err := p.layout(ctx)
	if err != nil {
		return cluster.Log{}, err
	}
	files, err := p.listWAL(l.segment)
	if err != nil {
		return cluster.Log{}, err
	}
	if len(files.segments) == 0 {
		if _, err := os.Stat(p.path("backup_label")); err == nil {
			return cluster.Log{}, nil
		}
		return cluster.Log{}, fmt.Errorf("%w: no log files", cluster.ErrUnreadable)
	}
	top, lineage, err := p.ownTimeline(ctx, files, l)
	if err != nil {
		return cluster.Log{}, err
	}
	end := until
	if until != 0 {
		lineage = slices.DeleteFunc(slices.Clone(lineage), func(f cluster.Fork) bool { return f.At >= until })
		top = uint32(lineage[len(lineage)-1].Number)
	} else {
		var found bool
		if end, found, err = p.endOfLog(ctx, files.onTimeline(top), l); err != nil {
			return cluster.Log{}, err
		} else if !found {
			return cluster.Log{}, fmt.Errorf("%w: no valid record in any log file", cluster.ErrUnreadable)
		}
	}
	on := files.onTimeline(top)
	batches, err := p.findRecords(ctx, files, l, lineage, until)
	if err != nil {
		return cluster.Log{}, err
	}
	if err := syncFrom(p.path("pg_wal"), on, l.segment, end); err != nil {
		return cluster.Log{}, err
	}
	if !slices.ContainsFunc(batches, holdsTermStart) {
		return cluster.Log{End: end, Lineage: lineage}, nil
	}
	histories, err := p.realHistories(files)
	if err != nil {
		return cluster.Log{}, err
	}
	if until != 0 {
		histories = slices.DeleteFunc(histories, func(h cluster.Term) bool { return uint32(h) > top })
	}
	log := cluster.Log{End: end, Start: oldestKept(files, l.segment, lineage, end), Lineage: lineage, Histories: histories}
	for _, batch := range batches {
		for _, r := range batch {
			log.Add(r.record, r.end)
		}
	}
	log.Cluster = log.Term.Cluster
	return log, nil
}

func syncFrom(dir string, on []segment, size uint64, end cluster.Position) error {
	for _, s := range on {
		if s.start(size)+cluster.Position(size) < end {
			continue
		}
		f, err := os.Open(filepath.Join(dir, s.name))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		err = f.Sync()
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (p *Postgres) ownTimeline(ctx context.Context, files walFiles, l layout) (uint32, []cluster.Fork, error) {
	field, err := p.controlField(ctx, "Latest checkpoint's TimeLineID")
	if err != nil {
		return 0, nil, err
	}
	checkpointed, err := strconv.ParseUint(field, 10, 32)
	if err != nil {
		return 0, nil, fmt.Errorf("pg_controldata: checkpoint timeline: %w", err)
	}
	for top := files.top(); ; {
		lineage, err := p.lineage(files, top)
		if err != nil {
			return 0, nil, err
		}
		n := len(lineage)
		below := files.below(top)
		if n < 2 || below == 0 || uint64(top) <= checkpointed {
			return top, lineage, nil
		}
		parent := files.onTimeline(uint32(lineage[n-2].Number))
		if len(parent) == 0 {
			return top, lineage, nil
		}
		end, found, err := p.endOfLog(ctx, parent, l)
		if err != nil {
			return 0, nil, err
		}
		if !found || end <= lineage[n-1].At {
			return top, lineage, nil
		}
		top = below
	}
}

func (p *Postgres) endOfLog(ctx context.Context, on []segment, l layout) (cluster.Position, bool, error) {
	for i := len(on) - 1; i >= 0; i-- {
		out, err := p.dump(ctx, on[i], on[len(on)-1], "", 0)
		if err != nil {
			return 0, false, err
		}
		end, found, err := lastRecordEnd(out, l)
		if err != nil || found {
			return end, found, err
		}
	}
	return 0, false, nil
}

func (p *Postgres) findRecords(ctx context.Context, files walFiles, l layout, lineage []cluster.Fork, until cluster.Position) ([][]loggedRecord, error) {
	most := int(cluster.LogKept/cluster.Position(l.segment)) + 2
	var batches [][]loggedRecord
	for i := len(lineage) - 1; i >= 0; i-- {
		stop := until
		if i < len(lineage)-1 {
			stop = lineage[i+1].At
		}
		on := before(files.onTimeline(uint32(lineage[i].Number)), l.segment, stop)
		batch, found, err := p.window(ctx, on, most, stop, l)
		if err != nil {
			return nil, err
		}
		batches = append([][]loggedRecord{batch}, batches...)
		if found {
			break
		}
	}
	return batches, nil
}

func (p *Postgres) window(ctx context.Context, on []segment, most int, stop cluster.Position, l layout) ([]loggedRecord, bool, error) {
	var batch []loggedRecord
	for w := 1; len(on) > 0; w *= 2 {
		w = min(w, len(on), most)
		out, err := p.dump(ctx, on[len(on)-w], on[len(on)-1], "LogicalMessage", stop)
		if err != nil {
			return nil, false, err
		}
		if batch, err = p.messages(out, l, on[0].timeline); err != nil {
			return nil, false, err
		}
		if holdsTermStart(batch) {
			return batch, true, nil
		}
		if w == len(on) || w == most {
			break
		}
	}
	return batch, false, nil
}

func holdsTermStart(batch []loggedRecord) bool {
	return slices.ContainsFunc(batch, func(r loggedRecord) bool { _, ok := r.record.(cluster.TermStart); return ok })
}

func before(on []segment, size uint64, stop cluster.Position) []segment {
	if stop == 0 {
		return on
	}
	return slices.DeleteFunc(slices.Clone(on), func(s segment) bool { return s.start(size) >= stop })
}

func oldestKept(files walFiles, size uint64, lineage []cluster.Fork, end cluster.Position) cluster.Position {
	have := map[segment]bool{}
	for _, s := range files.segments {
		have[segment{timeline: s.timeline, number: s.number}] = true
	}
	n := uint64(end-1) / size
	for n > 0 && have[segment{timeline: numberOf(lineage, size, n-1), number: n - 1}] {
		n--
	}
	return cluster.Position(n * size)
}
