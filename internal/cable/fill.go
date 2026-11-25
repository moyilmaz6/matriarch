package cable

import (
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

const labelFile = "backup_label"

// need is one place a block goes: a file of the copy at an offset.
type need struct {
	file   int
	offset int64
	hash   [32]byte
}

// ranged is one ranged read of a pack: frames that lie next to each other.
type ranged struct {
	pack      Pack
	from, to  uint32
	locations []Location
}

// Fill fills an empty disk with the newest copy that counts at f.Point and returns it; a fill that fails leaves an empty disk, a copy at fault in the store carries a note, and a copy that cannot be got wraps cluster.ErrUnreachable.
func (c *Cable) Fill(ctx context.Context, f cluster.Fill) (cluster.Copy, error) {
	inStore := f.Place == ""
	place, err := c.place(ctx, f.Place)
	if err != nil {
		return cluster.Copy{}, err
	}
	client, err := c.client(place)
	if err != nil {
		return cluster.Copy{}, err
	}
	l, err := c.list(ctx, place)
	if err != nil {
		return cluster.Copy{}, err
	}
	copy, ok := choose(l.counting(), f.Point)
	if !ok {
		return cluster.Copy{}, fmt.Errorf("fill from %s: %w", place, cluster.ErrNoCopy)
	}
	m, err := l.manifest(ctx, client, copy.Name)
	if err != nil {
		return cluster.Copy{}, fmt.Errorf("fill from copy %s of %s: %w", copy.Name, place, err)
	}
	if err := c.pg.Empty(ctx); err != nil {
		return cluster.Copy{}, fmt.Errorf("fill from copy %s of %s: %w", copy.Name, place, err)
	}
	if inStore && f.Promote {
		if err := c.fence(ctx, client, place, l, f.Highest); err != nil {
			return cluster.Copy{}, fmt.Errorf("fill from copy %s of %s: %w", copy.Name, place, err)
		}
	}
	c.log.Info("filling the disk", "place", place, "copy", copy.Name)
	if err := c.fill(ctx, client, place, copy.Name, m, f, inStore); err != nil {
		err = failed(fmt.Errorf("fill from copy %s of %s: %w", copy.Name, place, err))
		if inStore && ctx.Err() == nil && errors.Is(err, ErrBadCopy) {
			c.note(ctx, client, copy, err)
		}
		return cluster.Copy{}, errors.Join(err, c.pg.Discard(context.WithoutCancel(ctx)))
	}
	if inStore {
		if err := putOnce(ctx, client, proofKey(moment(time.Now()), copy.Name), nil, false); err != nil {
			c.log.Warn("the fill is not filed as a proof", "copy", copy.Name, "err", err)
		}
	}
	return copy, nil
}

// fence puts an empty piece where the log the store holds goes next, so the disk this one replaces cannot ship past it, and is cluster.ErrTaken when the store's end is not highest's or moves meanwhile.
func (c *Cable) fence(ctx context.Context, client *seal.Store, place string, l listing, highest cluster.Term) error {
	held := l.holds.Shipped
	if held.Term != highest {
		return fmt.Errorf("the store's log moved on to history %d: %w", held.Term, cluster.ErrTaken)
	}
	start := held.End - held.End%cluster.SegmentSize
	key := pieceKey(cutPiece(l.chain, cluster.SegmentSize, start, held.End, held.End))
	if err := putOnce(ctx, client, key, nil, false); errors.Is(err, ErrDiffers) {
		return fmt.Errorf("%s holds log: %w", key, cluster.ErrTaken)
	} else if err != nil {
		return err
	}
	again, err := c.list(ctx, place)
	if err != nil {
		return err
	}
	if again.holds.Shipped != held {
		return fmt.Errorf("the store's end moved from %d to %d: %w", held.End, again.holds.Shipped.End, cluster.ErrTaken)
	}
	return nil
}

func (c *Cable) fill(ctx context.Context, client *seal.Store, place, name string, m Manifest, f cluster.Fill, inStore bool) error {
	control, err := c.fetchCopy(ctx, client, name, m)
	if err != nil {
		return err
	}
	if err := c.pg.Placed(ctx, control); err != nil {
		return err
	}
	if f.Promote {
		return c.pg.Replay(ctx, place, f.Highest, f.Point, inStore)
	}
	return nil
}

// choose is the newest of copies, oldest first, that a fill to p can use.
func choose(copies []cluster.Copy, p cluster.Point) (cluster.Copy, bool) {
	for _, copy := range slices.Backward(copies) {
		if (p.At == 0 || copy.End <= p.At) && (p.Until == 0 || copy.Taken <= p.Until) {
			return copy, true
		}
	}
	return cluster.Copy{}, false
}

// fetchCopy writes the copy into the empty data directory, every block fetched in parallel and checked against its hash, and returns the control file instead of writing it, so a copy cut off halfway never looks like a cluster.
func (c *Cable) fetchCopy(ctx context.Context, client *seal.Store, name string, m Manifest) ([]byte, error) {
	for _, f := range m.Files {
		if !filepath.IsLocal(filepath.FromSlash(f.Path)) || f.Path == labelFile {
			return nil, badCopy(f.Path, "is not a file of a data directory")
		}
	}
	lists := make([][]listEntry, len(m.Files))
	err := parallel(ctx, fetchers, len(m.Files), func(ctx context.Context, i int) error {
		f := m.Files[i]
		if fs.FileMode(f.Mode).IsDir() {
			return nil
		}
		entries, _, err := readList(ctx, client, name, f)
		if err != nil {
			return err
		}
		if want := (f.Size + BlockSize - 1) / BlockSize; int64(len(entries)) != want {
			return badCopy(f.Path, fmt.Sprintf("has %d blocks in its list, not %d", len(entries), want))
		}
		lists[i] = entries
		return nil
	})
	if err != nil {
		return nil, err
	}
	var control []byte
	needs := map[Location][]need{}
	for i, f := range m.Files {
		mode := fs.FileMode(f.Mode)
		switch {
		case mode.IsDir():
			err = os.MkdirAll(c.local(f.Path), mode.Perm()|0o700)
		case !mode.IsRegular():
			err = badCopy(f.Path, "is neither a file nor a directory")
		case f.Path == controlPath:
			control = make([]byte, f.Size)
		default:
			err = c.create(f.Path, f.Size, mode.Perm())
		}
		if err != nil {
			return nil, err
		}
		for j, e := range lists[i] {
			needs[e.At] = append(needs[e.At], need{file: i, offset: int64(j) * BlockSize, hash: e.Hash})
		}
	}
	if control == nil {
		return nil, badCopy(controlPath, "is missing")
	}
	ranges := rangesOf(needs)
	err = parallel(ctx, fetchers, len(ranges), func(ctx context.Context, i int) error {
		return c.fetchRange(ctx, client, m.Files, ranges[i], needs, control)
	})
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(c.local(labelFile), m.Label, 0o600); err != nil {
		return nil, err
	}
	return control, nil
}

func (c *Cable) local(slashPath string) string {
	return filepath.Join(c.cfg.Data, filepath.FromSlash(slashPath))
}

func (c *Cable) create(slashPath string, size int64, perm fs.FileMode) error {
	full := c.local(slashPath)
	if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(full, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		return err
	}
	if err := f.Truncate(size); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// rangesOf groups the frames needed into ranged reads of their packs, joining frames that lie next to each other up to maxRange.
func rangesOf(needs map[Location][]need) []ranged {
	locations := make([]Location, 0, len(needs))
	for at := range needs {
		locations = append(locations, at)
	}
	slices.SortFunc(locations, func(x, y Location) int {
		return cmp.Or(cmp.Compare(x.Pack.Copy, y.Pack.Copy), cmp.Compare(x.Pack.Seq, y.Pack.Seq), cmp.Compare(x.Offset, y.Offset))
	})
	var ranges []ranged
	for _, at := range locations {
		if n := len(ranges); n > 0 {
			last := &ranges[n-1]
			if last.pack == at.Pack && last.to == at.Offset && at.Offset+at.Length-last.from <= maxRange {
				last.to = at.Offset + at.Length
				last.locations = append(last.locations, at)
				continue
			}
		}
		ranges = append(ranges, ranged{pack: at.Pack, from: at.Offset, to: at.Offset + at.Length, locations: []Location{at}})
	}
	return ranges
}

// fetchRange reads one range of a pack and writes each of its blocks wherever the copy needs it.
func (c *Cable) fetchRange(ctx context.Context, client *seal.Store, files []File, r ranged, needs map[Location][]need, control []byte) error {
	bad := func(n need, why string) error {
		return badCopy(files[n.file].Path, fmt.Sprintf("block %d %s", n.offset/BlockSize, why))
	}
	stored, err := getRange(ctx, client, r.pack, r.from, r.to)
	if errors.Is(err, ErrNotInPlace) {
		return bad(needs[r.locations[0]][0], "is in a pack the place does not hold")
	}
	if err != nil {
		return err
	}
	keys, err := client.Keys()
	if err != nil {
		return err
	}
	open := map[int]*os.File{}
	defer func() {
		for _, f := range open {
			f.Close()
		}
	}()
	for _, at := range r.locations {
		opened, _, err := keys.OpenFrame(client.Name(packKey(r.pack)), uint64(at.Offset), stored[at.Offset-r.from:at.Offset-r.from+at.Length])
		if err != nil {
			return bad(needs[at][0], fmt.Sprintf("is in a frame that does not open: %v", err))
		}
		plain, err := decompress(opened)
		if err != nil {
			return bad(needs[at][0], "does not decompress")
		}
		hash := sha256.Sum256(plain)
		for _, n := range needs[at] {
			f := files[n.file]
			if hash != n.hash || int64(len(plain)) != min(BlockSize, f.Size-n.offset) {
				return bad(n, "differs from its hash")
			}
			if f.Path == controlPath {
				copy(control[n.offset:], plain)
				continue
			}
			w, ok := open[n.file]
			if !ok {
				if w, err = os.OpenFile(c.local(f.Path), os.O_WRONLY, 0); err != nil {
					return err
				}
				open[n.file] = w
			}
			if _, err := w.WriteAt(plain, n.offset); err != nil {
				return err
			}
		}
	}
	for i, f := range open {
		delete(open, i)
		if err := f.Close(); err != nil {
			return err
		}
	}
	return nil
}

// getRange reads the bytes from from to to of a pack; a pack the place does not hold, or holds shorter, is ErrNotInPlace.
func getRange(ctx context.Context, client *seal.Store, p Pack, from, to uint32) ([]byte, error) {
	key := packKey(p)
	stored, err := client.GetRange(ctx, key, int64(from), int64(to-from))
	if err != nil {
		return nil, failed(notInPlace(err))
	}
	if len(stored) != int(to-from) {
		return nil, fmt.Errorf("%s holds %d bytes from %d, not %d: %w", key, len(stored), from, to-from, ErrNotInPlace)
	}
	return stored, nil
}

func badCopy(path, why string) error { return fmt.Errorf("%s %s: %w", path, why, ErrBadCopy) }

// note files beside the copy that a fill could not use it, so the copy no longer counts and the writer takes a fresh one.
func (c *Cable) note(ctx context.Context, client *seal.Store, copy cluster.Copy, why error) {
	body := fmt.Appendf(nil, "%s could not use copy %s: %v\n", c.cfg.Self, copy.Name, why)
	if err := putOnce(ctx, client, noteKey(copy.Name), body, false); err != nil && !errors.Is(err, ErrDiffers) {
		c.log.Warn("the copy a fill could not use carries no note", "copy", copy.Name, "err", err)
		return
	}
	c.log.Warn("a fill could not use the copy; its note asks for a fresh one", "copy", copy.Name, "err", why)
}
