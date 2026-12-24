package cable

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/moyilmaz6/matriarch/internal/atomicfile"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/s3"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

const rejoinWait = 2 * time.Second

// ErrSilent is a store that did not answer within rejoinWait.
var ErrSilent = errors.New("the store does not answer")

// StubReason marks the history file of a number a lineage skips.
const StubReason = "stub"

// StubHistory is the history file of a number a lineage skips: Postgres finds the number taken and looks past it.
const StubHistory = "1\t0/00000000\t" + StubReason + "\n"

// FetchLog serves the segment or history file Postgres asks for from the folder at place (the cluster's own when empty), no history file above highest unless it is zero: a segment's seal, else its pieces joined from its start up to the first hole, zero-padded to size; unless strict, pieces only when pg_wal beside to holds no file of that name, since Postgres prefers what it fetches over its own. Unless strict each request is one attempt, given up with ErrSilent when the store does not answer within rejoinWait. A read replica's disk needs no decision of the cluster and its own log is disposable: it is served every history, the stub for a number the folder skips, and pieces whatever pg_wal holds.
func (c *Cable) FetchLog(ctx context.Context, place, name, to string, size uint64, highest cluster.Term, strict, replica bool) error {
	number, start, history, ok := parseName(name, size)
	if !ok {
		return fmt.Errorf("fetch %q: not a segment or history file: %w", name, ErrNotInPlace)
	}
	if history && highest > 0 && number > highest && !replica {
		return fmt.Errorf("fetch %q: above the highest history %d: %w", name, highest, ErrNotInPlace)
	}
	place, err := c.place(ctx, place)
	if err != nil {
		return err
	}
	client, err := c.client(place)
	if err != nil {
		return err
	}
	if !strict {
		client = client.Once()
	}
	var served []byte
	switch {
	case history:
		served, err = historyFile(ctx, client, strict, number)
		if replica && errors.Is(err, s3.ErrNotFound) {
			served, err = skipped(ctx, client, strict, number, err)
		}
	case size == 0:
		return fmt.Errorf("fetch %s: no segment size", name)
	default:
		_, held := os.Stat(filepath.Join(filepath.Dir(to), name))
		served, err = segment(ctx, client, strict, strict || replica || errors.Is(held, fs.ErrNotExist), number, name, start, size)
	}
	if err != nil {
		return failed(fmt.Errorf("fetch %s from %s: %w", name, place, notInPlace(err)))
	}
	return atomicfile.Write(to, bytes.NewReader(served), 0o600)
}

// History is the history file of history number in the folder at place, as Postgres wrote it; s3.ErrNotFound while the folder holds none.
func (c *Cable) History(ctx context.Context, place string, number cluster.Term) ([]byte, error) {
	client, err := c.client(place)
	if err != nil {
		return nil, err
	}
	body, err := historyFile(ctx, client.Once(), false, number)
	return body, failed(err)
}

func historyFile(ctx context.Context, client *seal.Store, patient bool, number cluster.Term) ([]byte, error) {
	key, _, err := historyIn(ctx, client, patient, number)
	if err != nil {
		return nil, err
	}
	stored, err := getPatiently(ctx, client, patient, key)
	if err != nil {
		return nil, err
	}
	return decompress(stored)
}

// historyIn is the key of the history file of history number and where that number began.
func historyIn(ctx context.Context, client *seal.Store, patient bool, number cluster.Term) (string, cluster.Position, error) {
	objects, err := patiently(ctx, patient, func(ctx context.Context) ([]s3.Object, error) {
		return client.List(ctx, logDir+term(number)+"/"+term(number)+historyPart+"-")
	})
	if err != nil {
		return "", 0, err
	}
	key, began := "", cluster.Position(0)
	for _, o := range objects {
		if fork, _, ok := historyOf(o.Key); ok && fork.Number == number {
			key, began = o.Key, fork.At
		}
	}
	if key == "" {
		return "", 0, fmt.Errorf("no history file %s: %w", term(number), s3.ErrNotFound)
	}
	return key, began, nil
}

// skipped is the stub for a history number the folder skips, one below a history file it holds, so Postgres looking for the latest history passes the gap as it does on a disk that holds the stub; missing otherwise. A history file lists first in its number's directory, so each directory above number is asked for its first key only.
func skipped(ctx context.Context, client *seal.Store, patient bool, number cluster.Term, missing error) ([]byte, error) {
	for after := logDir + term(number) + "/~"; ; {
		o, err := patiently(ctx, patient, func(ctx context.Context) (s3.Object, error) { return client.First(ctx, logDir, after) })
		switch {
		case errors.Is(err, s3.ErrNotFound):
			return nil, missing
		case err != nil:
			return nil, err
		case o.Key <= after:
			return nil, fmt.Errorf("the store listed %s, not past %s", o.Key, after)
		}
		if _, _, ok := historyOf(o.Key); ok {
			return []byte(StubHistory), nil
		}
		dir, _, _ := strings.Cut(strings.TrimPrefix(o.Key, logDir), "/")
		after = max(logDir+dir+"/~", o.Key)
	}
}

// segment serves the segment at start: its seal, else its pieces joined from its start up to the first hole, each ending where its size says; unless patient, only pieces that reach where number began, since a standby that takes a shorter file stops for good: it never goes back to an older history number for the log between; when patient, a listed piece that is gone sends it to list the segment once more, since a seal may have replaced that piece.
func segment(ctx context.Context, client *seal.Store, patient, pieces bool, number cluster.Term, name string, start cluster.Position, size uint64) ([]byte, error) {
	for again := patient; ; again = false {
		objects, err := patiently(ctx, patient, func(ctx context.Context) ([]s3.Object, error) {
			return client.List(ctx, logPrefix(number, name))
		})
		if err != nil {
			return nil, err
		}
		var listed []Piece
		for _, o := range objects {
			if p, ok := pieceAt(o, size); ok && p.Number == number && p.Segment == name {
				listed = append(listed, p)
			}
		}
		spans := SegmentPieces(listed, cluster.Lineage{{Number: number}}, start, size)
		switch {
		case len(spans) == 0:
			return nil, fmt.Errorf("no piece begins the segment: %w", s3.ErrNotFound)
		case !pieces && !spans[0].Piece.Seal:
			return nil, fmt.Errorf("the segment is not sealed: %w", s3.ErrNotFound)
		}
		if !patient && !spans[0].Piece.Seal && number > 1 {
			_, began, err := historyIn(ctx, client, patient, number)
			if err != nil {
				return nil, err
			}
			if end := spans[len(spans)-1].To; end < began {
				return nil, fmt.Errorf("the pieces end at %s, before history %d begins at %s: %w", end, number, began, s3.ErrNotFound)
			}
		}
		data, err := getPieces(ctx, client, patient, spans)
		if again && errors.Is(err, s3.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		return Assemble(start, size, spans, data)
	}
}

func getPieces(ctx context.Context, client *seal.Store, patient bool, spans []Span) ([][]byte, error) {
	data := make([][]byte, len(spans))
	err := parallel(ctx, fetchers, len(spans), func(ctx context.Context, i int) error {
		p := spans[i].Piece
		key := pieceKey(p)
		stored, err := getPatiently(ctx, client, patient, key)
		if err != nil || !p.Seal {
			data[i] = stored
			return err
		}
		if data[i], err = decompress(stored); err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		return nil
	})
	return data, err
}

// patiently runs one request; unless patient, it is given up with ErrSilent when the store does not answer within rejoinWait.
func patiently[T any](ctx context.Context, patient bool, do func(context.Context) (T, error)) (T, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	if !patient {
		timer := time.AfterFunc(rejoinWait, func() { cancel(ErrSilent) })
		defer timer.Stop()
	}
	got, err := do(ctx)
	return got, silent(ctx, err)
}

func silent(ctx context.Context, err error) error {
	if err != nil && context.Cause(ctx) == ErrSilent {
		return fmt.Errorf("%w: %w", ErrSilent, err)
	}
	return err
}

// getPatiently reads and opens key; unless patient, the request is given up with ErrSilent when the store does not answer within rejoinWait, and the body is read without that bound.
func getPatiently(ctx context.Context, client *seal.Store, patient bool, key string) ([]byte, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var timer *time.Timer
	if !patient {
		timer = time.AfterFunc(rejoinWait, func() { cancel(ErrSilent) })
	}
	body, err := client.GetRaw(ctx, key)
	if timer != nil {
		timer.Stop()
	}
	if err != nil {
		return nil, silent(ctx, err)
	}
	defer body.Close()
	sealed, err := io.ReadAll(body)
	if err != nil {
		return nil, err
	}
	plain, _, err := client.Open(key, sealed)
	return plain, err
}

// parseName reads the name Postgres asks for: a 24-digit segment file name, or a history file. Without a size a segment's start is unknown and left 0.
func parseName(name string, size uint64) (number cluster.Term, start cluster.Position, history, ok bool) {
	if digits, isHistory := strings.CutSuffix(name, historyPart); isHistory {
		n, ok := upperHex(digits, 8)
		return cluster.Term(n), 0, true, ok
	}
	if len(name) != segmentName {
		return 0, 0, false, false
	}
	tli, ok1 := upperHex(name[:8], 8)
	log, ok2 := upperHex(name[8:16], 8)
	seg, ok3 := upperHex(name[16:], 8)
	if !ok1 || !ok2 || !ok3 {
		return 0, 0, false, false
	}
	if size == 0 {
		return cluster.Term(tli), 0, false, true
	}
	return cluster.Term(tli), cluster.Position((log*((1<<32)/size) + seg) * size), false, true
}

func upperHex(s string, width int) (uint64, bool) {
	if len(s) != width || strings.Trim(s, "0123456789ABCDEF") != "" {
		return 0, false
	}
	v, err := strconv.ParseUint(s, 16, 64)
	return v, err == nil
}
