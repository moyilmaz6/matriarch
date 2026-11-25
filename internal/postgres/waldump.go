package postgres

import (
	"cmp"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

var (
	recordLine  = regexp.MustCompile(`len \(rec/tot\):\s+\d+/\s*(\d+),.*?lsn: ([0-9A-F]+/[0-9A-F]+)`)
	messageLine = regexp.MustCompile(`lsn: ([0-9A-F]+/[0-9A-F]+),.*prefix "([^"]*)"; payload \(\d+ bytes\):\s*([0-9A-F ]*)$`)
	unreadable  = []string{"could not open", "could not read", "Permission denied", "No such file", "could not stat"}
)

func (p *Postgres) dump(ctx context.Context, first, last segment, rmgr string, stop cluster.Position) (string, error) {
	args := []string{"-p", p.path("pg_wal"), "-t", strconv.FormatUint(uint64(first.timeline), 10)}
	if rmgr != "" {
		args = append(args, "-r", rmgr)
	}
	if stop != 0 {
		args = append(args, "-e", stop.String())
	}
	out, err := p.run(ctx, command{name: "pg_waldump", args: append(args, first.name, last.name)})
	if err == nil || ctx.Err() != nil || exitCode(err) <= 0 {
		return out, err
	}
	for _, marker := range unreadable {
		if strings.Contains(err.Error(), marker) {
			return "", err
		}
	}
	return out, nil
}

var (
	txLine     = regexp.MustCompile(`^rmgr: (\S+)\s.*?tx:\s+(\d+),.*?desc: (.*)$`)
	commitDesc = regexp.MustCompile(`^COMMIT(?:_PREPARED (\d+):)? (\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d+)? [^;\s]+)`)
	subxacts   = regexp.MustCompile(`; subxacts:((?: \d+)+)`)
	relation   = regexp.MustCompile(`\brel:? \d+/\d+/(\d+)`)
	// statistics are the files initdb gives pg_statistic, pg_statistic_ext_data and their indexes: all an analyze writes, beside its in-place update of pg_class.
	statistics = []string{"2619", "2696", "3429", "3433"}
)

// written is what the records of one transaction id the count read carry.
type written uint8

const (
	marked written = 1 << iota
	analyzed
	changed
)

// Count reads the log of history number from from to to, along the histories it lies on, and counts the application's commits from where the cluster took the endpoint: from to its term start, or past its Serving record when it opened by a switch. A commit counts when it ends a transaction that has an id, carries no message of Matriarch's and wrote more than statistics; From is when the first of them committed, by pg_waldump's clock, which runs in UTC. fetch puts the log file of that name into dir, the history file first.
func (p *Postgres) Count(ctx context.Context, dir string, number cluster.Term, from, to cluster.Position, fetch func(name string) error) (cluster.GivenUp, error) {
	lineage := cluster.Lineage{{Number: number}}
	if number > 1 {
		name := fmt.Sprintf("%08X.history", uint32(number))
		if err := fetch(name); err != nil {
			return cluster.GivenUp{}, err
		}
		ended, _, err := readHistory(filepath.Join(dir, name))
		if err != nil {
			return cluster.GivenUp{}, err
		}
		lineage = nil
		var began cluster.Position
		for _, e := range ended {
			lineage, began = append(lineage, cluster.Fork{Number: e.Number, At: began}), e.At
		}
		lineage = append(lineage, cluster.Fork{Number: number, At: began})
	}
	var given cluster.GivenUp
	seen := map[string]written{}
	for i, f := range lineage {
		start, end := max(from, f.At), to
		if i+1 < len(lineage) {
			end = min(end, lineage[i+1].At)
		}
		if start >= end {
			continue
		}
		first := segmentFile(uint32(f.Number), uint64(start)/cluster.SegmentSize, cluster.SegmentSize)
		for n := uint64(start) / cluster.SegmentSize; n <= uint64(end-1)/cluster.SegmentSize; n++ {
			if err := fetch(segmentFile(uint32(f.Number), n, cluster.SegmentSize)); err != nil {
				return cluster.GivenUp{}, err
			}
		}
		out, err := p.run(ctx, command{name: "pg_waldump", args: []string{"-p", dir, "-t", strconv.FormatUint(uint64(f.Number), 10), "-s", start.String(), "-e", end.String()}})
		if err != nil {
			if reached, _ := readTo(out, filepath.Join(dir, first)); reached < end {
				return cluster.GivenUp{}, fmt.Errorf("count the commits on history number %d: the log read ends at %s, short of %s: %w", f.Number, reached, end, err)
			}
		}
		for line := range strings.Lines(out) {
			m := txLine.FindStringSubmatch(strings.TrimSpace(line))
			if m == nil {
				continue
			}
			rmgr, xid, desc := m[1], m[2], m[3]
			switch rmgr {
			case "Transaction":
			case "XLOG", "Standby":
				continue
			case "LogicalMessage":
				message := messageLine.FindStringSubmatch(strings.TrimSpace(line))
				if message == nil || !strings.HasPrefix(message[2], cluster.MarkPrefix) {
					seen[xid] |= changed
					continue
				}
				seen[xid] |= marked
				if serving(message[2], message[3]) {
					given = cluster.GivenUp{}
				}
				continue
			default:
				seen[xid] |= wrote(desc, line)
				continue
			}
			commit := commitDesc.FindStringSubmatch(desc)
			if commit == nil {
				continue
			}
			top, ids := cmp.Or(commit[1], xid), []string{}
			if subs := subxacts.FindStringSubmatch(desc); subs != nil {
				ids = strings.Fields(subs[1])
			}
			var all written
			for _, x := range append(ids, top) {
				all |= seen[x]
			}
			if top == "0" || all&marked != 0 || all&(analyzed|changed) == analyzed {
				continue
			}
			if given.Commits == 0 {
				at, err := time.Parse("2006-01-02 15:04:05.999999 MST", commit[2])
				if err != nil {
					return cluster.GivenUp{}, fmt.Errorf("the time of the commit of transaction %s: %w", top, err)
				}
				given.From = cluster.Moment(at.UnixMicro())
			}
			given.Commits++
		}
	}
	return given, nil
}

// wrote is what a record changes: only the statistics, in-place pg_class included, or anything else.
func wrote(desc, line string) written {
	if strings.HasPrefix(desc, "INPLACE") {
		return analyzed
	}
	rels := relation.FindAllStringSubmatch(line, -1)
	if len(rels) == 0 || slices.ContainsFunc(rels, func(r []string) bool { return !slices.Contains(statistics, r[1]) }) {
		return changed
	}
	return analyzed
}

// serving is whether a message of Matriarch's is the Serving record a cluster writes when it opens on a switch.
func serving(prefix, payload string) bool {
	b, err := hex.DecodeString(strings.ReplaceAll(payload, " ", ""))
	if err != nil {
		return false
	}
	r, err := cluster.Decode(prefix, b)
	_, ok := r.(cluster.Serving)
	return err == nil && ok
}

// readTo is where the last whole record pg_waldump printed ends, with the page size read from the long header that begins the log file path.
func readTo(out, path string) (cluster.Position, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	header := make([]byte, longPageHeader)
	if _, err := io.ReadFull(f, header); err != nil {
		return 0, err
	}
	l := layout{segment: cluster.SegmentSize, block: uint64(binary.LittleEndian.Uint32(header[36:]))}
	if l.block == 0 {
		return 0, fmt.Errorf("%w: log file %s gives no page size", cluster.ErrUnreadable, path)
	}
	end, _, err := lastRecordEnd(out, l)
	return end, err
}

func lastRecordEnd(out string, l layout) (cluster.Position, bool, error) {
	var end cluster.Position
	var found bool
	for line := range strings.Lines(out) {
		at, length, ok, err := recordOf(line)
		if err != nil {
			return 0, false, err
		}
		if ok {
			end, found = l.end(at, length), true
		}
	}
	return end, found, nil
}

func recordOf(line string) (at cluster.Position, length uint64, ok bool, err error) {
	m := recordLine.FindStringSubmatch(line)
	if m == nil {
		return 0, 0, false, nil
	}
	if length, err = strconv.ParseUint(m[1], 10, 64); err != nil {
		return 0, 0, false, err
	}
	if at, err = cluster.ParsePosition(m[2]); err != nil {
		return 0, 0, false, err
	}
	return at, length, true, nil
}

type loggedRecord struct {
	record cluster.Record
	end    cluster.Position
}

// messages are the records in pg_waldump's output of one timeline that were written in the postgres database; one of Matriarch's prefixes from another database is skipped before its payload counts.
func (p *Postgres) messages(out string, l layout, timeline uint32) ([]loggedRecord, error) {
	r := walReader{dir: p.path("pg_wal"), l: l, timeline: timeline, files: map[uint64]*os.File{}}
	defer r.close()
	var found []loggedRecord
	for line := range strings.Lines(out) {
		m := messageLine.FindStringSubmatch(strings.TrimSpace(line))
		if m == nil {
			continue
		}
		payload, err := hex.DecodeString(strings.ReplaceAll(m[3], " ", ""))
		if err != nil {
			return nil, fmt.Errorf("payload: %w", err)
		}
		record, decoded := cluster.Decode(m[2], payload)
		if errors.Is(decoded, cluster.ErrNotOurs) {
			continue
		}
		at, length, ok, err := recordOf(line)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("record at %s: no length", m[1])
		}
		database, err := r.database(at, length)
		if err != nil {
			return nil, fmt.Errorf("record at %s: %w", m[1], err)
		}
		if database != cluster.RecordDatabase {
			p.foreignRecord(at, m[2], database)
			continue
		}
		if decoded != nil {
			return nil, fmt.Errorf("record at %s: %w", m[1], decoded)
		}
		found = append(found, loggedRecord{record, l.end(at, length)})
	}
	return found, nil
}

// foreignRecord logs a record from another database once, by its position.
func (p *Postgres) foreignRecord(at cluster.Position, prefix string, database uint32) {
	for seen := p.foreign.Load(); uint64(at) > seen; seen = p.foreign.Load() {
		if p.foreign.CompareAndSwap(seen, uint64(at)) {
			p.log.Warn("a record written in another database than postgres is not Matriarch's; skipped", "at", at, "prefix", prefix, "database", database)
			return
		}
	}
}

// The parts of a logical message's record ahead of its main data, as Postgres lays them out.
const (
	recordHeader     = 24
	recordRmgr       = 17
	logicalMessage   = 21
	blockOrigin      = 0xFD
	blockTopXID      = 0xFC
	blockDataShort   = 0xFF
	blockDataLong    = 0xFE
	messageHeadBytes = recordHeader + 3 + 5 + 5 + 4
)

// walReader reads a record's bytes from the log files of one timeline, passing over the page headers between them.
type walReader struct {
	dir      string
	l        layout
	timeline uint32
	files    map[uint64]*os.File
}

func (r *walReader) close() {
	for _, f := range r.files {
		f.Close()
	}
}

// database is the OID of the database a logical message's record was written in: xl_logical_message's dbId, the first four bytes of its main data.
func (r *walReader) database(at cluster.Position, length uint64) (uint32, error) {
	b, err := r.read(at, min(length, messageHeadBytes))
	if err != nil {
		return 0, err
	}
	if len(b) < recordHeader {
		return 0, fmt.Errorf("the record is %d bytes, shorter than its header", len(b))
	}
	if total := binary.LittleEndian.Uint32(b); uint64(total) != length {
		return 0, fmt.Errorf("the record's header gives %d bytes, pg_waldump %d", total, length)
	}
	if b[recordRmgr] != logicalMessage {
		return 0, fmt.Errorf("the record's resource manager is %d, not a logical message's", b[recordRmgr])
	}
	pos := recordHeader
	for data := false; !data; {
		if pos >= len(b) {
			return 0, errors.New("the record ends before its main data")
		}
		switch b[pos] {
		case blockOrigin:
			pos += 1 + 2
		case blockTopXID:
			pos += 1 + 4
		case blockDataShort:
			pos, data = pos+1+1, true
		case blockDataLong:
			pos, data = pos+1+4, true
		default:
			return 0, fmt.Errorf("the record holds block %d, which a logical message does not", b[pos])
		}
	}
	if pos+4 > len(b) {
		return 0, errors.New("the record ends before its database")
	}
	return binary.LittleEndian.Uint32(b[pos:]), nil
}

func (r *walReader) read(at cluster.Position, n uint64) ([]byte, error) {
	out := make([]byte, 0, n)
	pos := uint64(at)
	for left := n; left > 0; {
		if pos%r.l.block == 0 {
			if pos%r.l.segment == 0 {
				pos += longPageHeader
			} else {
				pos += shortPageHeader
			}
		}
		take := min(left, r.l.block-pos%r.l.block)
		f, err := r.file(pos / r.l.segment)
		if err != nil {
			return nil, err
		}
		b := make([]byte, take)
		if _, err := f.ReadAt(b, int64(pos%r.l.segment)); err != nil {
			return nil, err
		}
		out, pos, left = append(out, b...), pos+take, left-take
	}
	return out, nil
}

func (r *walReader) file(number uint64) (*os.File, error) {
	if f, ok := r.files[number]; ok {
		return f, nil
	}
	per := (1 << 32) / r.l.segment
	f, err := os.Open(filepath.Join(r.dir, fmt.Sprintf("%08X%08X%08X", r.timeline, number/per, number%per)))
	if err != nil {
		return nil, err
	}
	r.files[number] = f
	return f, nil
}
