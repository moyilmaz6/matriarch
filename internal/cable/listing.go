package cable

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/s3"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

// held is one piece or seal as the listing gives it.
type held struct {
	Piece
	key      string
	modified cluster.Moment
	filed    bool
}

type filedRange struct {
	number   cluster.Term
	from, to cluster.Position
}

func (f filedRange) covers(p Piece) bool {
	return f.number == p.Number && f.from <= p.From && p.To <= f.to
}

type proof struct {
	key string
	at  cluster.Moment
}

type entry struct {
	copy     cluster.Copy
	started  cluster.Moment
	keys     []string
	manifest string
	packs    []string
	read     bool
	finished bool
	note     bool
	filed    bool
	counts   bool
	waiting  bool
}

// run is a stretch of log the place holds without a hole along a lineage.
type run struct{ from, to cluster.Position }

// shipment is a piece or seal of the run the shipped log ends with, along the highest history, with the store's own time of it.
type shipment struct {
	from, to cluster.Position
	at       cluster.Moment
}

// listing is one listing of a place, read by the names and the manifests they name.
type listing struct {
	pieces     []held
	forks      map[cluster.Term]cluster.Fork
	parents    map[cluster.Term]cluster.Term
	copies     []*entry
	packs      map[string]Pack
	filedPacks map[string]bool
	filedLog   []filedRange
	proofs     []proof

	chain     cluster.Lineage
	runs      []run
	gaps      []cluster.Gap
	shipped   []shipment
	holds     cluster.Holds
	newestAll *entry
	stopped   bool
}

// manifests holds the packs each manifest read names, by place and key; a manifest is written once, so it is read once, and an unreadable one is held as not read.
type manifests struct {
	sync.Mutex
	read map[string]named
}

type named struct {
	packs  []string
	read   bool
	system uint64
}

// Holds reads what the folder at place holds, with the newest copies taken at or before until (any when zero).
func (c *Cable) Holds(ctx context.Context, place string, until cluster.Moment) (cluster.Holds, error) {
	l, err := c.list(ctx, place)
	if err != nil {
		return cluster.Holds{}, err
	}
	return l.at(until), nil
}

// Freshness reads how far a replay at replayed is behind the cluster's own folder, refused with ErrStopped once the folder holds a "stopped here" marker, so no reading makes an instance fresh against a stopped folder.
func (c *Cable) Freshness(ctx context.Context, replayed cluster.Position) (cluster.Freshness, error) {
	place, err := c.place(ctx, "")
	if err != nil {
		return cluster.Freshness{}, err
	}
	l, err := c.list(ctx, place)
	if err != nil {
		return cluster.Freshness{}, err
	}
	if l.stopped {
		return cluster.Freshness{}, fmt.Errorf("%s: %w", place, ErrStopped)
	}
	client, err := c.client(place)
	if err != nil {
		return cluster.Freshness{}, err
	}
	now, err := client.Now(ctx)
	if err != nil {
		return cluster.Freshness{}, failed(fmt.Errorf("read the time of %s: %w", place, err))
	}
	return l.freshness(replayed, moment(now)), nil
}

func (l *listing) freshness(replayed cluster.Position, now cluster.Moment) cluster.Freshness {
	f := cluster.Freshness{Shipped: l.holds.Shipped, Lag: -1}
	if replayed >= f.Shipped.End {
		f.Lag = 0
		return f
	}
	first := cluster.Moment(-1)
	for _, s := range l.shipped {
		if s.from <= replayed && replayed < s.to && (first < 0 || s.at < first) {
			first = s.at
		}
	}
	if first >= 0 {
		f.Lag = int64(max(now-first, 0))
	}
	return f
}

func (c *Cable) list(ctx context.Context, place string) (listing, error) {
	client, err := c.client(place)
	if err != nil {
		return listing{}, err
	}
	objects, err := client.List(ctx, "")
	if err != nil {
		return listing{}, failed(fmt.Errorf("list %s: %w", place, err))
	}
	l := read(objects)
	if err := c.readManifests(ctx, client, place, &l); err != nil {
		return listing{}, failed(fmt.Errorf("list %s: %w", place, err))
	}
	l.settle()
	return l, nil
}

func read(objects []s3.Object) listing {
	l := listing{forks: map[cluster.Term]cluster.Fork{}, parents: map[cluster.Term]cluster.Term{}, packs: map[string]Pack{}, filedPacks: map[string]bool{}}
	copies := map[string]*entry{}
	filedCopies := map[string]bool{}
	for _, o := range objects {
		if p, ok := pieceAt(o, cluster.SegmentSize); ok {
			l.pieces = append(l.pieces, held{Piece: p, key: o.Key, modified: moment(o.Modified)})
		} else if fork, parent, ok := historyOf(o.Key); ok {
			l.forks[fork.Number], l.parents[fork.Number] = fork, parent
		} else if name, file, ok := copyOf(o.Key); ok {
			e, ok := copies[name]
			if !ok {
				started, _ := parseMoment(name)
				e = &entry{copy: cluster.Copy{Name: name}, started: started}
				copies[name] = e
			}
			e.keys = append(e.keys, o.Key)
			if file == copyNote {
				e.note = true
			} else if h, ok := manifestOf(file); ok {
				e.finished, e.manifest = true, o.Key
				e.copy.Term, e.copy.Start, e.copy.End, e.copy.Taken = h.Term, h.Start, h.End, h.Taken
			}
		} else if p, ok := packKeyOf(o.Key); ok {
			l.packs[p.Name()] = p
		} else if at, ok := proofKeyOf(o.Key); ok {
			l.proofs = append(l.proofs, proof{key: o.Key, at: at})
		} else if name, ok := deletedCopyOf(o.Key); ok {
			filedCopies[name] = true
		} else if number, from, to, ok := deletedLogOf(o.Key); ok {
			l.filedLog = append(l.filedLog, filedRange{number: number, from: from, to: to})
		} else if p, ok := deletedPackOf(o.Key); ok {
			l.filedPacks[p.Name()] = true
		} else if o.Key == stoppedMarker {
			l.stopped = true
		}
	}
	for name, e := range copies {
		e.filed = filedCopies[name]
		l.copies = append(l.copies, e)
	}
	slices.SortFunc(l.copies, func(x, y *entry) int {
		return cmp.Or(cmp.Compare(x.copy.Taken, y.copy.Taken), cmp.Compare(x.started, y.started))
	})
	for i := range l.pieces {
		l.pieces[i].filed = l.isFiled(l.pieces[i].Piece)
	}
	return l
}

// readManifests reads the packs named by the manifest of every finished copy not filed, each key once for good; one that was altered is held as not read, and one sealed with a key the key file does not hold is not read while it does not.
func (c *Cable) readManifests(ctx context.Context, client *seal.Store, place string, l *listing) error {
	where := place + "\n"
	listed := map[string]bool{}
	for _, e := range l.copies {
		if !e.finished || e.filed {
			continue
		}
		key := where + e.manifest
		listed[key] = true
		c.manifests.Lock()
		n, ok := c.manifests.read[key]
		c.manifests.Unlock()
		if !ok {
			body, err := getAll(ctx, client, e.manifest)
			if errors.Is(err, s3.ErrNotFound) || errors.Is(err, seal.ErrNotOurKey) {
				continue
			}
			if err != nil && !errors.Is(err, seal.ErrTampered) {
				return fmt.Errorf("read %s: %w", e.manifest, err)
			}
			var m Manifest
			if err == nil {
				m, err = parseManifest(body, e.copy)
			}
			n = named{packs: m.Packs, read: err == nil, system: m.System}
			c.manifests.Lock()
			c.manifests.read[key] = n
			c.manifests.Unlock()
		}
		e.packs, e.read, e.copy.System = n.packs, n.read, n.system
	}
	c.manifests.Lock()
	defer c.manifests.Unlock()
	for key := range c.manifests.read {
		if strings.HasPrefix(key, where) && !listed[key] {
			delete(c.manifests.read, key)
		}
	}
	return nil
}

// parseManifest is the manifest a body holds; one that does not say what its key says is not the copy's.
func parseManifest(body []byte, c cluster.Copy) (Manifest, error) {
	plain, err := decompress(body)
	if err != nil {
		return Manifest{}, err
	}
	m, err := ParseManifest(plain)
	if err != nil {
		return Manifest{}, err
	}
	if m.Term != c.Term || m.Start != c.Start || m.End != c.End || m.Taken != c.Taken {
		return Manifest{}, fmt.Errorf("the manifest of copy %s does not say what its key says", c.Name)
	}
	return m, nil
}

// settle reads the listing: the shipped log ends with the run that holds the newest copy that counts, or with the first run when none counts, so a hole after that copy is where it ends.
func (l *listing) settle() {
	var present []Piece
	var highest cluster.Term
	for _, p := range l.pieces {
		if !p.filed {
			present = append(present, p.Piece)
			highest = max(highest, p.Number)
		}
	}
	if len(present) > 0 {
		l.chain = l.lineage(highest)
	}
	l.runs = l.apart(walk(l.chain, present))
	for i := 1; i < len(l.runs); i++ {
		from, to := l.runs[i-1].to, l.runs[i].from
		l.gaps = append(l.gaps, cluster.Gap{Term: termAt(l.chain, to), From: from, To: to})
	}
	if n := len(l.gaps); n > 0 {
		l.holds.Gap = l.gaps[n-1]
	}
	for _, p := range l.proofs {
		l.holds.Proven = max(l.holds.Proven, p.at)
	}
	newest := 0
	for _, e := range l.copies {
		if !e.finished || e.filed {
			continue
		}
		l.newestAll = e
		from := segmentStart(e.copy.Start)
		usable := e.read && !e.note && l.packsHeld(e) && !l.needsFiled(from, e.copy.End) && !l.gapInside(from, e.copy.End) &&
			(len(l.runs) == 0 || l.runs[0].from <= from) && l.mayReach(e.copy)
		i := l.runOf(from, e.copy.End)
		e.counts = usable && l.onChain(e.copy.Term) && i >= 0
		e.waiting = usable && !e.counts
		if e.counts {
			newest = i
		}
	}
	if len(l.runs) > 0 {
		end := l.runs[newest].to
		found := false
		for _, p := range l.pieces {
			from, to, ok := along(l.chain, p.Piece)
			if !ok || p.filed || from < l.runs[newest].from || to > end {
				continue
			}
			l.shipped = append(l.shipped, shipment{from: from, to: to, at: p.modified})
			if to == end && (!found || from < l.holds.Last) {
				l.holds.Last, l.holds.ShippedAt, found = from, p.modified, true
			}
		}
		l.holds.Shipped = cluster.History{Term: highest, End: end}
	}
}

// apart is runs without the kept first segment of a history that no log joins, which is no part of the log the place holds.
func (l *listing) apart(runs []run) []run {
	var whole []run
	for i, r := range runs {
		first := slices.ContainsFunc(l.chain[min(1, len(l.chain)):], func(f cluster.Fork) bool {
			return r.from == segmentStart(f.At) && r.to <= r.from+cluster.SegmentSize
		})
		if i == len(runs)-1 || !first {
			whole = append(whole, r)
		}
	}
	return whole
}

func sameSegment(x, y Piece) bool { return x.Number == y.Number && x.Segment == y.Segment }

func (l *listing) isFiled(p Piece) bool {
	return slices.ContainsFunc(l.filedLog, func(f filedRange) bool { return f.covers(p) })
}

func (l *listing) lineage(highest cluster.Term) cluster.Lineage {
	var chain cluster.Lineage
	for n := highest; ; {
		fork, ok := l.forks[n]
		if !ok {
			chain = append(chain, cluster.Fork{Number: n})
			break
		}
		chain = append(chain, fork)
		parent := l.parents[n]
		if parent >= n {
			break
		}
		n = parent
	}
	slices.Reverse(chain)
	return chain
}

func segmentStart(at cluster.Position) cluster.Position {
	return at - at%cluster.SegmentSize
}

func (l *listing) onChain(number cluster.Term) bool {
	return slices.ContainsFunc(l.chain, func(f cluster.Fork) bool { return f.Number == number })
}

// mayReach is whether no later history forks before the copy's end.
func (l *listing) mayReach(c cluster.Copy) bool {
	i := slices.IndexFunc(l.chain, func(f cluster.Fork) bool { return f.Number == c.Term })
	switch {
	case i < 0:
		return len(l.chain) == 0 || c.Term > l.chain[len(l.chain)-1].Number
	case i == len(l.chain)-1:
		return true
	}
	return c.End <= l.chain[i+1].At
}

// runOf is the index of the run that holds the log from from to to, -1 when none does.
func (l *listing) runOf(from, to cluster.Position) int {
	return slices.IndexFunc(l.runs, func(r run) bool { return r.from <= from && to <= r.to })
}

func (l *listing) gapInside(from, to cluster.Position) bool {
	return slices.ContainsFunc(l.gaps, func(g cluster.Gap) bool { return g.From < to && g.To > from })
}

func (l *listing) needsFiled(from, to cluster.Position) bool {
	return slices.ContainsFunc(l.filedLog, func(f filedRange) bool {
		return l.onChain(f.number) && f.to > from && f.from < to
	})
}

// packsHeld is whether every pack a copy's manifest names is listed and not filed.
func (l *listing) packsHeld(e *entry) bool {
	return !slices.ContainsFunc(e.packs, func(name string) bool {
		_, listed := l.packs[name]
		return !listed || l.filedPacks[name]
	})
}

func (l *listing) at(until cluster.Moment) cluster.Holds {
	h := l.holds
	for _, e := range l.copies {
		if until != 0 && e.copy.Taken > until {
			continue
		}
		if e.counts {
			h.Newest = e.copy
		}
		if e.waiting {
			h.Pending = e.copy
		}
	}
	if !h.Pending.Empty() && h.Pending.Taken < h.Newest.Taken {
		h.Pending = cluster.Copy{}
	}
	return h
}

// counting is every copy that counts, oldest first.
func (l *listing) counting() []cluster.Copy {
	var copies []cluster.Copy
	for _, e := range l.copies {
		if e.counts {
			copies = append(copies, e.copy)
		}
	}
	return copies
}

// manifest reads the whole manifest of the copy named name, which this listing read as saying what its key says.
func (l *listing) manifest(ctx context.Context, client *seal.Store, name string) (Manifest, error) {
	i := slices.IndexFunc(l.copies, func(e *entry) bool { return e.copy.Name == name })
	if i < 0 || !l.copies[i].read {
		return Manifest{}, fmt.Errorf("the manifest of copy %s is not read", name)
	}
	e := l.copies[i]
	body, err := getAll(ctx, client, e.manifest)
	if err != nil {
		return Manifest{}, failed(fmt.Errorf("read %s: %w", e.manifest, notInPlace(err)))
	}
	return parseManifest(body, e.copy)
}

// shipFrom is where shipping begins from shipped, an end of the log the place holds: that end when this disk's lineage holds it, else the fork away from it; when nothing is shipped along the lineage, the start of the newest finished copy's segment if the lineage holds that copy's start, else 0, nothing to ship. A cut inside a segment that the pieces of the history number whose file holds it do not hold from its start goes back to that start, so that file's pieces hold the segment whole.
func (l *listing) shipFrom(lineage cluster.Lineage, size uint64, shipped cluster.History) cluster.Position {
	if size == 0 {
		return 0
	}
	var cut cluster.Position
	if shipped != (cluster.History{}) {
		if lineage.Holds(shipped.Term, shipped.End) {
			cut = shipped.End
		} else if i := slices.IndexFunc(lineage, func(f cluster.Fork) bool { return f.Number > shipped.Term }); i >= 0 {
			cut = min(lineage[i].At, shipped.End)
		}
	}
	if cut == 0 {
		if e := l.newestAll; e != nil && lineage.Holds(e.copy.Term, e.copy.Start) {
			return e.copy.Start - e.copy.Start%cluster.Position(size)
		}
		return 0
	}
	start := cut - cut%cluster.Position(size)
	file := fileOf(lineage, start, size)
	var own []Piece
	for _, p := range l.pieces {
		if p.Number == file && !p.filed {
			own = append(own, p.Piece)
		}
	}
	if cut > start && !slices.ContainsFunc(walk(cluster.Lineage{{Number: file}}, own), func(r run) bool { return r.from <= start && cut <= r.to }) {
		return start
	}
	return cut
}

// last is where the log the place holds ends along its highest history, past every hole.
func (l *listing) last() cluster.History {
	h := l.holds.Shipped
	if n := len(l.runs); n > 0 {
		h.End = l.runs[n-1].to
	}
	return h
}

// heldAt is the piece or seal of p's segment, not filed, that the listing holds from p's start, the seal first.
func (l *listing) heldAt(p Piece) (held, bool) {
	var found held
	ok := false
	for _, h := range l.pieces {
		if !h.filed && sameSegment(h.Piece, p) && h.From == p.From && (!ok || h.Seal) {
			found, ok = h, true
		}
	}
	return found, ok
}

// copyDue says why a copy is due; before the place is founded only when none counts or a gap follows the newest.
func (l *listing) copyDue(every time.Duration, now time.Time, founded bool) string {
	h := l.at(0)
	switch {
	case !h.Pending.Empty():
		return ""
	case h.Newest.Empty():
		return "no copy counts"
	case h.GapCrossed():
		return "a gap in the log follows the newest copy"
	case !founded:
		return ""
	case l.newestAll != nil && l.newestAll.note:
		return "a fill could not use the newest copy"
	case every > 0 && now.Sub(time.UnixMicro(int64(h.Newest.Taken))) >= every:
		return "the newest copy is old"
	}
	return ""
}

// walk joins the pieces along the lineage into the stretches of log they hold.
func walk(lineage cluster.Lineage, pieces []Piece) []run {
	var spans []run
	for _, p := range pieces {
		if from, to, ok := along(lineage, p); ok {
			spans = append(spans, run{from, to})
		}
	}
	slices.SortFunc(spans, func(x, y run) int { return cmp.Compare(x.from, y.from) })
	var runs []run
	for _, s := range spans {
		if n := len(runs); n > 0 && s.from <= runs[n-1].to {
			runs[n-1].to = max(runs[n-1].to, s.to)
			continue
		}
		runs = append(runs, s)
	}
	return runs
}

// termAt is the history number a log ending at end is on: the newest the lineage holds there.
func termAt(lineage cluster.Lineage, end cluster.Position) cluster.Term {
	if len(lineage) == 0 {
		return 0
	}
	t := lineage[0].Number
	for _, f := range lineage {
		if f.At <= end {
			t = f.Number
		}
	}
	return t
}
