package cable

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/s3"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

// isFence is whether a listed object is a piece that holds no log: the fence a restore puts where the log of the disk it replaces goes next.
func isFence(o s3.Object) bool {
	p, ok := pieceOf(o.Key)
	return ok && !p.Seal && o.Size <= int64(seal.ObjectOverhead)
}

// data is whether a listed object is data of a folder, not a mark of the chain: a piece that is no fence, a copy's file, a pack, a proof or a filing.
func data(o s3.Object) bool {
	if p, ok := pieceOf(o.Key); ok {
		return p.Seal || !isFence(o)
	}
	if _, _, ok := copyOf(o.Key); ok {
		return true
	}
	if _, ok := packKeyOf(o.Key); ok {
		return true
	}
	if _, ok := proofKeyOf(o.Key); ok {
		return true
	}
	if _, ok := deletedCopyOf(o.Key); ok {
		return true
	}
	if _, _, _, ok := deletedLogOf(o.Key); ok {
		return true
	}
	_, ok := deletedPackOf(o.Key)
	return ok
}

// manifest is whether a listed object is a copy's manifest.
func manifest(o s3.Object) bool {
	_, file, ok := copyOf(o.Key)
	if !ok {
		return false
	}
	_, ok = manifestOf(file)
	return ok
}

// Delete deletes from the cluster's folder what no kept copy needs, filing each deletion before it; only the controller runs it.
func (c *Cable) Delete(ctx context.Context) error {
	place, err := c.place(ctx, "")
	if err != nil {
		return err
	}
	client, err := c.client(place)
	if err != nil {
		return err
	}
	l, err := c.list(ctx, place)
	if err != nil {
		return err
	}
	filings, keys := l.deletions(time.Now(), c.cfg.Keep)
	for _, key := range filings {
		if err := putOnce(ctx, client, key, nil, false); err != nil {
			return failed(fmt.Errorf("file %s: %w", key, err))
		}
	}
	for _, key := range keys {
		if err := client.Delete(ctx, key); err != nil && !errors.Is(err, s3.ErrNotFound) {
			return failed(err)
		}
	}
	if len(keys) > 0 {
		c.log.Info("deleted what no kept copy needs", "filed", len(filings), "deleted", len(keys))
	}
	return nil
}

// DeleteFolders deletes the data of each stopped folder whose keep has run out by the store's own time since its stop: its copies, log, packs, proofs and filings, every copy's manifest first so none counts once its deletion began. Its markers, history files and fences stay, so the chain of claims and markers stays whole. A folder that holds no "stopped here" marker is never touched; only the controller runs it.
func (c *Cable) DeleteFolders(ctx context.Context, stopped map[cluster.ClusterID]cluster.Moment) error {
	store, err := c.store(c.cfg.Store())
	if err != nil {
		return err
	}
	now, err := store.Now(ctx)
	if err != nil {
		return failed(err)
	}
	cutoff := moment(now.Add(-c.cfg.Keep))
	for _, id := range slices.Sorted(maps.Keys(stopped)) {
		if stopped[id] >= cutoff {
			continue
		}
		folder := store.In(string(id))
		objects, err := folder.List(ctx, "")
		if err != nil {
			return failed(fmt.Errorf("list %s: %w", id, err))
		}
		if !slices.ContainsFunc(objects, func(o s3.Object) bool { return o.Key == stoppedMarker }) {
			continue
		}
		var doomed []s3.Object
		for _, manifests := range []bool{true, false} {
			for _, o := range objects {
				if data(o) && manifest(o) == manifests {
					doomed = append(doomed, o)
				}
			}
		}
		for _, o := range doomed {
			if err := folder.Delete(ctx, o.Key); err != nil && !errors.Is(err, s3.ErrNotFound) {
				return failed(err)
			}
		}
		if len(doomed) > 0 {
			c.log.Info("deleted the data of a stopped folder, its keep run out", "cluster", id, "deleted", len(doomed))
		}
	}
	return nil
}

// deletions is what Delete files and then deletes. It keeps the newest copy that counts, the copies taken within keep, the copies waiting for their log, and a copy that never finished until a newer copy counts; the log from the segment the oldest kept copy starts in; and every pack of a kept or unfinished copy or named by a kept copy. Pieces a seal covers go without filing, since the seal holds their log.
func (l *listing) deletions(now time.Time, keep time.Duration) (filings, keys []string) {
	newest := l.at(0).Newest
	if newest.Empty() {
		return nil, nil
	}
	started := l.copies[slices.IndexFunc(l.copies, func(e *entry) bool { return e.copy.Name == newest.Name })].started
	cutoff := moment(now.Add(-keep))
	var kept []*entry
	alive := map[cluster.Moment]bool{}
	gone := map[cluster.Moment]bool{}
	for _, e := range l.copies {
		var goes bool
		switch {
		case e.filed:
			goes = true
		case e.copy.Name == newest.Name || e.waiting:
		case !e.finished:
			goes = started > e.started
		default:
			goes = e.copy.Taken < cutoff
		}
		if !goes {
			alive[e.started] = true
			if e.finished {
				kept = append(kept, e)
			}
			continue
		}
		gone[e.started] = true
		if !e.filed {
			filings = append(filings, deletedCopyKey(e.copy.Name))
		}
		keys = append(keys, e.keys...)
	}
	f, k := l.logDeletions(kept)
	filings, keys = append(filings, f...), append(keys, k...)
	f, k = l.packDeletions(kept, alive, gone, started)
	filings, keys = append(filings, f...), append(keys, k...)
	var newestProof cluster.Moment
	for _, p := range l.proofs {
		newestProof = max(newestProof, p.at)
	}
	for _, p := range l.proofs {
		if p.at < newestProof {
			keys = append(keys, p.key)
		}
	}
	return filings, keys
}

type firstSegment struct {
	number  cluster.Term
	segment string
}

// logDeletions is the log before the segment the oldest kept copy starts in, filed by history number, and the pieces a seal covers; the first segment of every history number that has a history file stays, filed never.
func (l *listing) logDeletions(kept []*entry) (filings, keys []string) {
	oldest := segmentStart(slices.MinFunc(kept, func(x, y *entry) int { return cmp.Compare(x.copy.Start, y.copy.Start) }).copy.Start)
	spans := map[cluster.Term]filedRange{}
	first := map[firstSegment]bool{}
	for n, f := range l.forks {
		first[firstSegment{n, segmentFile(n, segmentStart(f.At), cluster.SegmentSize)}] = true
	}
	for _, p := range l.pieces {
		switch {
		case first[firstSegment{p.Number, p.Segment}]:
		case p.To <= oldest:
			keys = append(keys, p.key)
			if p.filed {
				continue
			}
			s, ok := spans[p.Number]
			if !ok {
				s = filedRange{number: p.Number, from: p.From, to: p.To}
			}
			s.from, s.to = min(s.from, p.From), max(s.to, p.To)
			spans[p.Number] = s
		case !p.filed && l.sealed(p.Piece):
			keys = append(keys, p.key)
		}
	}
	for _, number := range slices.Sorted(maps.Keys(spans)) {
		s := spans[number]
		filings = append(filings, deletedLogKey(s.number, s.from, s.to))
	}
	return filings, keys
}

// sealed is whether a piece other than its segment's seal is held by that seal, listed and not filed.
func (l *listing) sealed(p Piece) bool {
	return !p.Seal && slices.ContainsFunc(l.pieces, func(h held) bool { return h.Seal && sameSegment(h.Piece, p) && !h.filed })
}

// packDeletions is every pack no kept copy names whose copy started before the newest copy that counts and is gone or listed by its packs alone; such a copy is filed with them. Nothing goes while a kept copy's manifest is unread.
func (l *listing) packDeletions(kept []*entry, alive, gone map[cluster.Moment]bool, started cluster.Moment) (filings, keys []string) {
	named := map[string]bool{}
	for _, e := range kept {
		if !e.read {
			return nil, nil
		}
		for _, name := range e.packs {
			named[name] = true
		}
	}
	unlisted := map[cluster.Moment]bool{}
	for _, name := range slices.Sorted(maps.Keys(l.packs)) {
		p := l.packs[name]
		switch {
		case named[name] || alive[p.Copy] || p.Copy > started:
			continue
		case !gone[p.Copy] && !unlisted[p.Copy]:
			unlisted[p.Copy] = true
			filings = append(filings, deletedCopyKey(momentName(p.Copy)))
		}
		if !l.filedPacks[name] {
			filings = append(filings, deletedPackKey(p))
		}
		keys = append(keys, packKey(p))
	}
	return filings, keys
}
