package cable

import (
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

const controlPath = "global/pg_control"

var (
	excludedContents = []string{"pg_stat_tmp", "pg_replslot", "pg_dynshmem", "pg_notify", "pg_serial", "pg_snapshots", "pg_subtrans"}
	excludedFiles    = []string{
		"postgresql.auto.conf.tmp", "current_logfiles.tmp", "backup_label", "tablespace_map", "backup_manifest",
		"postmaster.pid", "postmaster.opts",
	}
	excludedPrefixes = []string{"pg_internal.init", "pgsql_tmp"}
	databaseDir      = regexp.MustCompile(`^base/[0-9]+$`)
	temporary        = regexp.MustCompile(`^t[0-9]+_[0-9]+`)
	errOlderKey      = errors.New("sealed with an older key")
)

func (b BadPage) Error() string {
	return fmt.Sprintf("copy %s: %s block %d: %s", b.Copy, b.Path, b.Block, b.Why)
}

type item struct {
	path    string
	mode    fs.FileMode
	segment uint64
	checked bool
}

type scanned struct {
	item
	vanished bool
	size     int64
	hashes   [][32]byte
	refs     []ref
}

type base struct {
	blocks map[[32]byte]Location
	lists  map[[32]byte]Location
}

func (c *Cable) takeCopy(ctx context.Context, place string, client *seal.Store, why string, done chan<- error) {
	started := moment(time.Now())
	name := momentName(started)
	c.log.Info("taking a copy", "copy", name, "why", why)
	key, err := c.take(ctx, place, client, started)
	var bad BadPage
	switch {
	case errors.As(err, &bad):
		c.log.Error("a page failed its checksum; the copy does not count", "copy", name, "file", bad.Path, "block", bad.Block, "why", bad.Why)
		if err := putOnce(ctx, client, noteKey(name), fmt.Appendf(nil, "%s read a bad page: %v\n", c.cfg.Self, bad), false); err != nil {
			c.log.Warn("the copy with a bad page carries no note", "copy", name, "err", failed(err))
		}
	case err == nil:
		c.log.Info("the copy is in the store; it counts once its log is shipped", "copy", name, "manifest", key)
	}
	done <- err
}

func (c *Cable) take(ctx context.Context, place string, client *seal.Store, started cluster.Moment) (string, error) {
	name := momentName(started)
	if err := noTablespaces(c.cfg.Data); err != nil {
		return "", err
	}
	client, keys, done, err := c.sealer(client)
	if err != nil {
		return "", err
	}
	defer done()
	reuse, err := c.base(ctx, place, client, keys.IDs()[0])
	if err != nil {
		return "", err
	}
	start, err := c.pg.BeginBackup(ctx)
	if err != nil {
		return "", err
	}
	ended := false
	defer func() {
		if !ended {
			c.pg.EndBackup(context.WithoutCancel(ctx))
		}
	}()
	files, packs, _, err := c.upload(ctx, client, keys, started, start.Start, reuse)
	if err != nil {
		return "", err
	}
	ended = true
	end, err := c.pg.EndBackup(ctx)
	if err != nil {
		return "", err
	}
	m := Manifest{
		System: start.System, Term: end.Term, Start: start.Start, End: end.End, Taken: moment(time.Now()),
		Label: end.Label, Files: files, Packs: packs,
	}
	body, err := m.Encode()
	if err != nil {
		return "", err
	}
	key := manifestKey(name, m.Term, m.Start, m.End, m.Taken)
	return key, putOnce(ctx, client, key, body, true)
}

// CopyAhead stores the blocks of a disk that is at rest, so that the first copy its database takes stores only what changed since. It is no copy itself.
func (c *Cable) CopyAhead(ctx context.Context) error {
	place, err := c.place(ctx, "")
	if err != nil {
		return err
	}
	client, err := c.client(place)
	if err != nil {
		return err
	}
	l, err := c.list(ctx, place)
	if err != nil || l.copiedAhead() != nil {
		return err
	}
	client, keys, done, err := c.sealer(client)
	if err != nil {
		return err
	}
	defer done()
	started := moment(time.Now())
	files, packs, stored, err := c.upload(ctx, client, keys, started, math.MaxUint64, base{})
	if err != nil {
		return err
	}
	c.ahead.Store(&stored)
	body, err := Manifest{Files: files, Packs: packs}.Encode()
	if err != nil {
		return err
	}
	return putOnce(ctx, client, copyDir(momentName(started))+copyAhead, body, true)
}

func (c *Cable) upload(ctx context.Context, client *seal.Store, keys seal.Keys, started cluster.Moment, start cluster.Position, reuse base) ([]File, []string, base, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	name := momentName(started)
	items, control, err := walkData(c.cfg.Data)
	if err != nil {
		return nil, nil, base{}, err
	}
	packs := newPacker(ctx, cancel, client, keys, started)
	defer func() {
		cancel(nil)
		packs.puts.Wait()
	}()
	reads := make([]scanned, len(items)+1)
	err = parallel(ctx, runtime.GOMAXPROCS(0), len(items), func(ctx context.Context, i int) error {
		r, err := c.scan(ctx, items[i], name, start, reuse, packs)
		reads[i] = r
		return err
	})
	if err != nil {
		return nil, nil, base{}, err
	}
	if reads[len(items)], err = c.scan(ctx, control, name, start, reuse, packs); err != nil {
		return nil, nil, base{}, err
	}
	if reads[len(items)].vanished {
		return nil, nil, base{}, errors.New("the control file vanished")
	}
	if err := packs.flush(); err != nil {
		return nil, nil, base{}, err
	}
	reads = slices.DeleteFunc(reads, func(r scanned) bool { return r.vanished })
	named, stored := map[string]bool{}, base{blocks: map[[32]byte]Location{}, lists: map[[32]byte]Location{}}
	files := make([]File, len(reads))
	lists := make([]ref, len(reads))
	for i, r := range reads {
		files[i] = File{Path: r.path, Size: r.size, Mode: uint32(r.mode)}
		if r.mode.IsDir() {
			continue
		}
		entries := make([]listEntry, len(r.refs))
		for j, b := range r.refs {
			entries[j] = listEntry{Hash: r.hashes[j], At: packs.location(b)}
			stored.blocks[entries[j].Hash] = entries[j].At
			if b.pack < 0 {
				named[b.at.Pack.Name()] = true
			}
		}
		list := encodeList(entries)
		files[i].List = sha256.Sum256(list)
		if at, ok := reuse.lists[files[i].List]; ok {
			lists[i] = ref{pack: -1, at: at}
			named[at.Pack.Name()] = true
		} else {
			lists[i] = packs.add(files[i].List, list)
		}
	}
	if err := packs.flush(); err != nil {
		return nil, nil, base{}, err
	}
	for i, r := range reads {
		if !r.mode.IsDir() {
			files[i].At = packs.location(lists[i])
			stored.lists[files[i].List] = files[i].At
		}
	}
	for _, pack := range packs.sealed {
		named[pack.Name()] = true
	}
	return files, slices.Sorted(maps.Keys(named)), stored, nil
}

func (c *Cable) base(ctx context.Context, place string, client *seal.Store, sealing seal.KeyID) (base, error) {
	l, err := c.list(ctx, place)
	if err != nil {
		return base{}, err
	}
	var newest cluster.Copy
	var m Manifest
	if counting := l.counting(); len(counting) > 0 {
		newest = slices.MaxFunc(counting, func(x, y cluster.Copy) int {
			return cmp.Or(cmp.Compare(x.Taken, y.Taken), cmp.Compare(x.Name, y.Name))
		})
		m, err = l.manifest(ctx, client, newest.Name)
	} else if e := l.copiedAhead(); e != nil {
		if stored := c.ahead.Swap(nil); stored != nil {
			return *stored, nil
		}
		newest = e.copy
		m, err = readManifest(ctx, client, e.ahead, e.copy)
	}
	if err != nil || len(m.Files) == 0 {
		return base{}, err
	}
	b := base{blocks: map[[32]byte]Location{}, lists: map[[32]byte]Location{}}
	var mu sync.Mutex
	err = parallel(ctx, fetchers, len(m.Files), func(ctx context.Context, i int) error {
		f := m.Files[i]
		if fs.FileMode(f.Mode).IsDir() {
			return nil
		}
		entries, id, err := readList(ctx, client, newest.Name, f)
		if err != nil {
			return err
		}
		if id != sealing {
			return errOlderKey
		}
		mu.Lock()
		defer mu.Unlock()
		b.lists[f.List] = f.At
		for _, e := range entries {
			b.blocks[e.Hash] = e.At
		}
		return nil
	})
	switch {
	case errors.Is(err, errOlderKey):
		c.log.Info("the newest copy is sealed with an older key; the copy stores every block under the new one", "base", newest.Name)
		return base{}, nil
	case errors.Is(err, ErrBadCopy):
		c.log.Warn("the newest copy's block lists cannot be read; the copy stores every block", "base", newest.Name, "err", err)
		return base{}, nil
	}
	return b, err
}

func walkData(root string) (items []item, control item, err error) {
	err = filepath.WalkDir(root, func(full string, d fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, full)
		if err != nil || rel == "." {
			return err
		}
		rel = filepath.ToSlash(rel)
		dir, name := path.Split(rel)
		dir = strings.TrimSuffix(dir, "/")
		skip := func() error {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if slices.Contains(excludedFiles, name) ||
			slices.ContainsFunc(excludedPrefixes, func(p string) bool { return strings.HasPrefix(name, p) }) {
			return skip()
		}
		if dir == "pg_wal" {
			if d.IsDir() {
				items = append(items, item{path: rel, mode: fs.ModeDir | 0o700})
			}
			return skip()
		}
		if d.Type()&fs.ModeSymlink != 0 {
			if rel != "pg_wal" {
				return fmt.Errorf("the data directory holds %s, a link", rel)
			}
			items = append(items, item{path: rel, mode: fs.ModeDir | 0o700})
			entries, err := os.ReadDir(full)
			if err != nil {
				return err
			}
			for _, e := range entries {
				if info, err := os.Stat(filepath.Join(full, e.Name())); err == nil && info.IsDir() {
					items = append(items, item{path: rel + "/" + e.Name(), mode: fs.ModeDir | 0o700})
				}
			}
			return nil
		}
		info, err := d.Info()
		if errors.Is(err, fs.ErrNotExist) {
			return skip()
		}
		if err != nil {
			return err
		}
		if d.IsDir() {
			items = append(items, item{path: rel, mode: info.Mode()})
			if rel == "pg_tblspc" {
				if err := noTablespaces(root); err != nil {
					return err
				}
			}
			if slices.Contains(excludedContents, rel) {
				return filepath.SkipDir
			}
			return nil
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("the data directory holds %s, neither a file nor a directory", rel)
		}
		if databaseDir.MatchString(dir) && (temporary.MatchString(name) || unlogged(full, name)) {
			return nil
		}
		it := item{path: rel, mode: info.Mode()}
		it.segment, it.checked = segmentOf(dir, name)
		if rel == controlPath {
			control = it
			return nil
		}
		items = append(items, it)
		return nil
	})
	if err == nil && control.path == "" {
		err = errors.New("the data directory holds no control file")
	}
	return items, control, err
}

func noTablespaces(root string) error {
	entries, err := os.ReadDir(filepath.Join(root, "pg_tblspc"))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return err
	case len(entries) > 0:
		return ErrTablespaces
	}
	return nil
}

func unlogged(full, name string) bool {
	m := relationFile.FindStringSubmatch(name)
	if m == nil || m[2] == "init" {
		return false
	}
	number := name[:strings.IndexFunc(name+"_", func(r rune) bool { return r < '0' || r > '9' })]
	_, err := os.Stat(filepath.Join(filepath.Dir(full), number+"_init"))
	return err == nil
}

func (c *Cable) scan(ctx context.Context, it item, name string, start cluster.Position, reuse base, packs *packer) (scanned, error) {
	r := scanned{item: it}
	if it.mode.IsDir() {
		return r, nil
	}
	f, err := os.Open(filepath.Join(c.cfg.Data, filepath.FromSlash(it.path)))
	if errors.Is(err, fs.ErrNotExist) {
		r.vanished = true
		return r, nil
	}
	if err != nil {
		return r, err
	}
	defer f.Close()
	buf := make([]byte, BlockSize)
	for {
		if err := ctx.Err(); err != nil {
			return r, context.Cause(ctx)
		}
		n, err := io.ReadFull(f, buf)
		if n > 0 {
			block := buf[:n]
			if it.checked {
				if err := scrub(f, block, r.size, it, name, start); err != nil {
					return r, err
				}
			}
			hash := sha256.Sum256(block)
			if at, ok := reuse.blocks[hash]; ok {
				r.refs = append(r.refs, ref{pack: -1, at: at})
			} else {
				r.refs = append(r.refs, packs.add(hash, block))
			}
			r.hashes = append(r.hashes, hash)
			r.size += int64(n)
		}
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			break
		}
		if err != nil {
			return r, err
		}
	}
	return r, nil
}

func scrub(f *os.File, block []byte, offset int64, it item, name string, start cluster.Position) error {
	again := make([]byte, pageSize)
	for at := 0; at+pageSize <= len(block); at += pageSize {
		page := block[at : at+pageSize]
		number := blockOf(it.segment, offset+int64(at))
		if pageFails(page, uint32(number), start) == "" {
			continue
		}
		n, err := f.ReadAt(again, offset+int64(at))
		if n < pageSize {
			if err == nil || errors.Is(err, io.EOF) {
				continue
			}
			return err
		}
		if why := pageFails(again, uint32(number), start); why != "" {
			return BadPage{Copy: name, Path: it.path, Block: number, Why: why}
		}
		copy(page, again)
	}
	return nil
}

func parallel(ctx context.Context, workers, n int, do func(ctx context.Context, i int) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var next atomic.Int64
	var wg sync.WaitGroup
	for range min(workers, n) {
		wg.Go(func() {
			for {
				i := int(next.Add(1) - 1)
				if i >= n || ctx.Err() != nil {
					return
				}
				if err := do(ctx, i); err != nil {
					cancel(err)
					return
				}
			}
		})
	}
	wg.Wait()
	return context.Cause(ctx)
}
