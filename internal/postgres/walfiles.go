package postgres

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/moyilmaz6/matriarch/internal/cable"
	"github.com/moyilmaz6/matriarch/internal/cluster"
)

type segment struct {
	timeline uint32
	number   uint64
	name     string
}

func (s segment) start(size uint64) cluster.Position { return cluster.Position(s.number * size) }

// Postgres restores a log file under this name, removes the file it replaces, and only then gives it its own name.
const restoredFile = "RECOVERYXLOG"

type walFiles struct {
	segments  []segment
	histories map[uint32]string
	restoring bool
}

func (p *Postgres) listWAL(size uint64) (walFiles, error) {
	entries, err := os.ReadDir(p.path("pg_wal"))
	if err != nil {
		return walFiles{}, err
	}
	files := walFiles{histories: map[uint32]string{}}
	for _, e := range entries {
		if e.Name() == restoredFile {
			files.restoring = true
			continue
		}
		if tli, ok := strings.CutSuffix(e.Name(), ".history"); ok && len(tli) == 8 {
			if n, err := strconv.ParseUint(tli, 16, 32); err == nil {
				files.histories[uint32(n)] = e.Name()
			}
			continue
		}
		if s, ok := parseSegment(e.Name(), size); ok {
			files.segments = append(files.segments, s)
		}
	}
	return files, nil
}

func parseSegment(name string, size uint64) (segment, bool) {
	if len(name) != 24 {
		return segment{}, false
	}
	tli, err1 := strconv.ParseUint(name[:8], 16, 32)
	log, err2 := strconv.ParseUint(name[8:16], 16, 32)
	seg, err3 := strconv.ParseUint(name[16:], 16, 32)
	if err1 != nil || err2 != nil || err3 != nil {
		return segment{}, false
	}
	return segment{timeline: uint32(tli), number: log*((1<<32)/size) + seg, name: name}, true
}

func (f walFiles) onTimeline(tli uint32) []segment {
	var on []segment
	for _, s := range f.segments {
		if s.timeline == tli {
			on = append(on, s)
		}
	}
	slices.SortFunc(on, func(a, b segment) int { return cmp.Compare(a.number, b.number) })
	return on
}

func (f walFiles) top() uint32 {
	var top uint32
	for _, s := range f.segments {
		top = max(top, s.timeline)
	}
	return top
}

func (f walFiles) below(tli uint32) uint32 {
	var below uint32
	for _, s := range f.segments {
		if s.timeline < tli {
			below = max(below, s.timeline)
		}
	}
	return below
}

func numberOf(lineage []cluster.Fork, size, n uint64) uint32 {
	i := len(lineage) - 1
	for i > 0 && lineage[i].At >= cluster.Position((n+1)*size) {
		i--
	}
	return uint32(lineage[i].Number)
}

func (p *Postgres) controlData(ctx context.Context) (map[string]string, error) {
	out, err := p.run(ctx, command{name: "pg_controldata", args: []string{"-D", p.cfg.Data}})
	if err != nil && ctx.Err() == nil && exitCode(err) > 0 {
		return nil, fmt.Errorf("%w: %w", cluster.ErrUnreadable, err)
	}
	if err != nil {
		return nil, err
	}
	fields := map[string]string{}
	for line := range strings.Lines(out) {
		if name, value, ok := strings.Cut(line, ":"); ok {
			fields[name] = strings.TrimSpace(value)
		}
	}
	return fields, nil
}

func (p *Postgres) controlField(ctx context.Context, name string) (string, error) {
	fields, err := p.controlData(ctx)
	if err != nil {
		return "", err
	}
	v, ok := fields[name]
	if !ok {
		return "", fmt.Errorf("pg_controldata: no %q", name)
	}
	return v, nil
}

type layout struct{ segment, block uint64 }

const (
	shortPageHeader = 24
	longPageHeader  = 40
)

func (p *Postgres) layout(ctx context.Context) (layout, error) {
	fields, err := p.controlData(ctx)
	if err != nil {
		return layout{}, err
	}
	segment, err := strconv.ParseUint(fields["Bytes per WAL segment"], 10, 64)
	if err != nil {
		return layout{}, fmt.Errorf("pg_controldata: segment size: %w", err)
	}
	block, err := strconv.ParseUint(fields["WAL block size"], 10, 64)
	if err != nil {
		return layout{}, fmt.Errorf("pg_controldata: block size: %w", err)
	}
	if segment == 0 || block == 0 {
		return layout{}, fmt.Errorf("%w: pg_controldata: segment size %d, block size %d", cluster.ErrUnreadable, segment, block)
	}
	return layout{segment: segment, block: block}, nil
}

func (l layout) end(at cluster.Position, length uint64) cluster.Position {
	pos, left := uint64(at), length
	for room := l.block - pos%l.block; left > room; room = l.block - pos%l.block {
		left -= room
		pos += room
		if pos%l.segment == 0 {
			pos += longPageHeader
		} else {
			pos += shortPageHeader
		}
	}
	return cluster.Position((pos + left + 7) &^ 7)
}

func (p *Postgres) historyOf(name string) ([]cluster.Fork, bool, error) {
	return readHistory(p.path("pg_wal", name))
}

func readHistory(path string) ([]cluster.Fork, bool, error) {
	name := filepath.Base(path)
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, false, err
	}
	var ended []cluster.Fork
	stub := false
	for line := range bytes.Lines(b) {
		fields := strings.Split(strings.TrimSpace(string(line)), "\t")
		if len(fields) < 2 {
			continue
		}
		tli, err := strconv.ParseUint(fields[0], 10, 32)
		if err != nil {
			return nil, false, fmt.Errorf("%w: %s: %w", cluster.ErrUnreadable, name, err)
		}
		at, err := cluster.ParsePosition(fields[1])
		if err != nil {
			return nil, false, fmt.Errorf("%w: %s: %w", cluster.ErrUnreadable, name, err)
		}
		stub = len(fields) > 2 && fields[2] == cable.StubReason
		ended = append(ended, cluster.Fork{Number: cluster.Term(tli), At: at})
	}
	return ended, stub, nil
}

func (p *Postgres) lineage(files walFiles, top uint32) ([]cluster.Fork, error) {
	name, ok := files.histories[top]
	if !ok {
		return []cluster.Fork{{Number: cluster.Term(top)}}, nil
	}
	ended, _, err := p.historyOf(name)
	if err != nil {
		return nil, err
	}
	var forks []cluster.Fork
	var began cluster.Position
	for _, e := range ended {
		forks = append(forks, cluster.Fork{Number: e.Number, At: began})
		began = e.At
	}
	return append(forks, cluster.Fork{Number: cluster.Term(top), At: began}), nil
}

func (p *Postgres) realHistories(files walFiles) ([]cluster.Term, error) {
	var histories []cluster.Term
	for tli, name := range files.histories {
		_, stub, err := p.historyOf(name)
		if err != nil {
			return nil, err
		}
		if !stub {
			histories = append(histories, cluster.Term(tli))
		}
	}
	slices.Sort(histories)
	return histories, nil
}
