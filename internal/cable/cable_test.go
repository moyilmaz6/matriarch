package cable

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/s3"
	"github.com/moyilmaz6/matriarch/internal/s3/s3test"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

// TestFetchLogRefusesBeforeTheStore exists because a disk takes no history above its own from the store, and a bad name must never reach it.
func TestFetchLogRefusesBeforeTheStore(t *testing.T) {
	c := New(Config{}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	const noPlace = "not a place, so reaching the store is an error of another kind"
	for name, tc := range map[string]struct {
		file    string
		highest cluster.Term
		refused bool
	}{
		"a history above the highest":   {"00000005.history", 3, true},
		"a name with a slash":           {"../00000001.history", 3, true},
		"a name too short":              {"0001", 3, true},
		"a history at the highest":      {"00000003.history", 3, false},
		"a history, none being highest": {"00000009.history", 0, false},
		"a piece of a higher number":    {"000000090000000000000001", 3, false},
	} {
		err := c.FetchLog(context.Background(), noPlace, tc.file, "unused", 16<<20, tc.highest, true, false)
		if refused := errors.Is(err, ErrNotInPlace); refused != tc.refused || err == nil {
			t.Errorf("%s: %v, want refused %v", name, err, tc.refused)
		}
	}
}

// TestFetchLogKeepsAStandbyOffAShortSegment guards that a standby never gets a segment whose pieces end before its history number begins: Postgres then stops at every start, and with every standby stopped no write is confirmed again.
func TestFetchLogKeepsAStandbyOffAShortSegment(t *testing.T) {
	server := s3test.NewServer()
	defer server.Close()
	keys, err := seal.ParseKeys([]byte(base64.StdEncoding.EncodeToString(make([]byte, 32))))
	if err != nil {
		t.Fatal(err)
	}
	creds := aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: "key", SecretAccessKey: "secret"}, nil
	})
	c := New(Config{Credentials: creds, Keys: func() (seal.Keys, error) { return keys, nil }}, nil, slog.New(slog.DiscardHandler))
	place := server.URL + "/bucket/0123456789abcdef0123456789abcdef"
	store, err := c.client(place)
	if err != nil {
		t.Fatal(err)
	}
	ctx, name := t.Context(), segmentFile(3, 0, uint64(seg))
	const reached, began = cluster.Position(0x1000), cluster.Position(0x1800)
	file := func(key string, plain []byte) {
		if err := putOnce(ctx, store, key, plain, false); err != nil {
			t.Fatal(err)
		}
	}
	served := func(strict bool) bool {
		err := c.FetchLog(ctx, place, name, filepath.Join(t.TempDir(), "RECOVERYXLOG"), uint64(seg), 3, strict, false)
		if err != nil && !errors.Is(err, ErrNotInPlace) {
			t.Fatal(err)
		}
		return err == nil
	}
	file(pieceKey(Piece{Number: 3, Segment: name}), make([]byte, reached))
	if served(false) || !served(true) {
		t.Error("before history 3 is in the store, its short segment is for a restore only")
	}
	file(historyKey(3, 2, began), compress([]byte("2\t0/1800\n")))
	if served(false) {
		t.Error("a standby got a segment that ends before history 3 begins")
	}
	file(pieceKey(Piece{Number: 3, Segment: name, From: reached}), make([]byte, began-reached))
	if !served(false) {
		t.Error("a standby did not get a segment that reaches history 3")
	}
}

const seg = cluster.Position(16 << 20)

var day0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func day(n int) cluster.Moment { return moment(day0.AddDate(0, 0, n)) }

// sizes is the size of each object a test names, as the store lists it.
var sizes = map[string]int64{}

func pieceIn(number cluster.Term, from, to cluster.Position) string {
	p := Piece{Number: number, Segment: segmentFile(number, from-from%seg, uint64(seg)), From: from, Seal: from%seg == 0 && to-from == seg}
	sizes[pieceKey(p)] = int64(to-from) + int64(seal.ObjectOverhead)
	return pieceKey(p)
}

// logOf is history 1's log from from to to: a seal for each whole segment and a piece for each part of one.
func logOf(from, to cluster.Position) []string {
	var keys []string
	for at := from; at < to; {
		end := min(to, at-at%seg+seg)
		keys = append(keys, pieceIn(1, at, end))
		at = end
	}
	return keys
}

type testCopy struct {
	started    cluster.Moment
	start, end cluster.Position
	packs      []Pack
}

func (c testCopy) key() string {
	return manifestKey(momentName(c.started), 1, c.start, c.end, c.started+1)
}

// listOf settles one listing of keys, each finished copy's manifest naming the packs of copies.
func listOf(copies []testCopy, keys ...[]string) listing {
	var objects []s3.Object
	for _, key := range slices.Concat(keys...) {
		objects = append(objects, s3.Object{Key: key, Modified: day0, Size: sizes[key]})
	}
	l := read(objects)
	for _, e := range l.copies {
		i := slices.IndexFunc(copies, func(c testCopy) bool { return momentName(c.started) == e.copy.Name })
		if !e.finished || e.filed || i < 0 {
			continue
		}
		m := Manifest{Term: e.copy.Term, Start: e.copy.Start, End: e.copy.End, Taken: e.copy.Taken}
		for _, p := range copies[i].packs {
			m.Packs = append(m.Packs, p.Name())
		}
		body, _ := m.Encode()
		parsed, err := parseManifest(compress(body), e.copy)
		e.packs, e.read = parsed.Packs, err == nil
	}
	l.settle()
	return l
}

// TestCounts exists because a fill trusts the listing alone, so a copy whose packs or log the place does not hold from its first segment must never count.
func TestCounts(t *testing.T) {
	pack := Pack{Copy: day(1)}
	c := testCopy{started: day(1), start: seg + 0x100, end: seg + 0x2000, packs: []Pack{pack}}
	for name, tc := range map[string]struct {
		keys   [][]string
		counts bool
	}{
		"its packs and its log from its segment start": {keys: [][]string{logOf(0, 3*seg), {c.key(), packKey(pack)}}, counts: true},
		"a pack missing":              {keys: [][]string{logOf(0, 3*seg), {c.key()}}},
		"a pack filed":                {keys: [][]string{logOf(0, 3*seg), {c.key(), packKey(pack), deletedPackKey(pack)}}},
		"a gap inside its log":        {keys: [][]string{logOf(0, seg+0x1000), logOf(seg+0x1800, 3*seg), {c.key(), packKey(pack)}}},
		"its log only from its start": {keys: [][]string{logOf(c.start, 3*seg), {c.key(), packKey(pack)}}},
	} {
		l := listOf([]testCopy{c}, tc.keys...)
		if counts := len(l.counting()) == 1; counts != tc.counts {
			t.Errorf("%s: counts %v, want %v", name, counts, tc.counts)
		}
	}
}

// TestDeletes exists because a deletion cannot be undone: it must never take what the newest copy that counts or a copy still being taken needs, nor a marker or history file, and it must file what it deletes first.
func TestDeletes(t *testing.T) {
	oldPack, shared, newestPack, runningPack := Pack{Copy: day(1)}, Pack{Copy: day(1), Seq: 1}, Pack{Copy: day(20)}, Pack{Copy: day(25)}
	old := testCopy{started: day(1), start: seg + 0x100, end: seg + 0x2000, packs: []Pack{oldPack, shared}}
	newest := testCopy{started: day(20), start: 3*seg + 0x100, end: 3*seg + 0x2000, packs: []Pack{newestPack, shared}}
	markers := []string{"identity.json", "founded.json", "loss.json", historyKey(2, 1, 5*seg)}
	covered := []string{pieceIn(1, 3*seg, 3*seg+0x100), pieceIn(1, 3*seg+0x100, 4*seg)}
	l := listOf([]testCopy{old, newest},
		logOf(0, 4*seg+0x1000), covered, markers,
		[]string{old.key(), newest.key()},
		[]string{packKey(oldPack), packKey(shared), packKey(newestPack), packKey(runningPack)})
	filings, keys := l.deletions(day0.AddDate(0, 0, 30), 7*24*time.Hour)

	for _, key := range slices.Concat([]string{newest.key(), packKey(newestPack), packKey(shared), packKey(runningPack)}, logOf(3*seg, 4*seg+0x1000), markers) {
		if slices.Contains(keys, key) {
			t.Errorf("deletes %s, which a kept copy or a copy still being taken needs, or a marker", key)
		}
	}
	for _, key := range slices.Concat([]string{old.key(), packKey(oldPack)}, logOf(0, 3*seg), covered) {
		if !slices.Contains(keys, key) {
			t.Errorf("keeps %s, which no kept copy needs", key)
		}
	}
	for _, key := range keys {
		if !filed(key, filings) && !slices.Contains(covered, key) {
			t.Errorf("deletes %s unfiled", key)
		}
	}
}

func filed(key string, filings []string) bool {
	if name, _, ok := copyOf(key); ok {
		return slices.Contains(filings, deletedCopyKey(name))
	}
	if p, ok := packKeyOf(key); ok {
		return slices.Contains(filings, deletedPackKey(p))
	}
	if p, ok := pieceOf(key); ok {
		if p.Seal {
			p, _ = sealAt(p, uint64(seg))
		}
		return slices.ContainsFunc(filings, func(f string) bool {
			number, from, to, ok := deletedLogOf(f)
			return ok && filedRange{number: number, from: from, to: to}.covers(p)
		})
	}
	return false
}

// TestAListingWithAHoleShipsOnlyToTheHole exists because the listing never says log is shipped, or a copy counts, when the store cannot serve that log.
func TestAListingWithAHoleShipsOnlyToTheHole(t *testing.T) {
	pack, across := Pack{Copy: day(1)}, Pack{Copy: day(2)}
	newest := testCopy{started: day(1), start: seg + 0x100, end: seg + 0x2000, packs: []Pack{pack}}
	for name, tc := range map[string]struct {
		keys []string
		hole cluster.Gap
	}{
		"a piece missing between two pieces of an unfinished segment": {
			keys: slices.Concat(logOf(0, 2*seg), []string{pieceIn(1, 2*seg, 2*seg+0x1000), pieceIn(1, 2*seg+0x2000, 2*seg+0x3000)}),
			hole: cluster.Gap{Term: 1, From: 2*seg + 0x1000, To: 2*seg + 0x2000},
		},
		"a whole segment missing": {
			keys: slices.Concat(logOf(0, 2*seg), logOf(3*seg, 3*seg+0x1000)),
			hole: cluster.Gap{Term: 1, From: 2 * seg, To: 3 * seg},
		},
	} {
		crossing := testCopy{started: day(2), start: tc.hole.From - 0x100, end: tc.hole.To + 0x100, packs: []Pack{across}}
		l := listOf([]testCopy{newest, crossing}, tc.keys, []string{newest.key(), crossing.key(), packKey(pack), packKey(across)})
		h := l.at(0)
		if h.Shipped.End != tc.hole.From || h.Gap != tc.hole || h.Newest.Name != momentName(newest.started) || len(l.counting()) != 1 {
			t.Errorf("%s: shipped to %X, gap %+v, newest %q, %d copies count; want shipped to %X, gap %+v, only %q counting",
				name, h.Shipped.End, h.Gap, h.Newest.Name, len(l.counting()), tc.hole.From, tc.hole, momentName(newest.started))
		}
	}
}

// TestDeletionKeepsEveryLogAKeptCopyNeeds exists because a kept copy's log is never deleted.
func TestDeletionKeepsEveryLogAKeptCopyNeeds(t *testing.T) {
	const log1 = cluster.Position(1) << 32
	pack := Pack{Copy: day(1)}
	kept := testCopy{started: day(1), start: log1 + 3*seg + 5<<20, end: log1 + 3*seg + 6<<20, packs: []Pack{pack}}
	var pieces []string
	for at := log1; at < log1+5*seg; at += 4 << 20 {
		pieces = append(pieces, pieceIn(1, at, at+4<<20))
	}
	seals := logOf(log1, log1+5*seg)
	for _, tc := range []struct {
		name      string
		keys      []string
		firstSize int64
	}{
		{"pieces only", pieces, sizes[pieces[0]]},
		{"seals only", seals, sizes[seals[0]]},
		{"seals only, the first not opening", seals, 0},
	} {
		sizes[tc.keys[0]] = tc.firstSize
		l := listOf([]testCopy{kept}, tc.keys, []string{kept.key(), packKey(pack)})
		if len(l.counting()) != 1 {
			t.Errorf("%s: the kept copy does not count", tc.name)
			continue
		}
		_, keys := l.deletions(day0.AddDate(0, 0, 2), 24*time.Hour)
		for _, key := range keys {
			if p, ok := pieceAt(s3.Object{Key: key, Size: sizes[key]}, uint64(seg)); ok && p.To > segmentStart(kept.start) {
				t.Errorf("%s: deletes %s, log from %X to %X, which the copy starting at %X needs", tc.name, key, p.From, p.To, kept.start)
			}
		}
	}
}
