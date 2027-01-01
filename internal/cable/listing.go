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
	ahead    string
	packs    []string
	read     bool
	finished bool
	note     bool
	filed    bool
	counts   bool
	waiting  bool
}

type run struct{ from, to cluster.Position }

type shipment struct {
	from, to cluster.Position
	at       cluster.Moment
}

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

type manifests struct {
	sync.Mutex
	read map[string]named
}

type named struct {
	packs  []string
	read   bool
	system uint64
}

func (c *Cable) Holds(ctx context.Context, place string, until cluster.Moment) (cluster.Holds, error) {
	l, err := c.list(ctx, place)
	if err != nil {
		return cluster.Holds{}, err
	}
	return l.at(until), nil
}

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
			} else if file == copyAhead {
				e.ahead = o.Key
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
		l.holds.Shipped, l.holds.Lineage = cluster.History{Term: highest, End: end}, l.chain
	}
}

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

func (l *listing) counting() []cluster.Copy {
	var copies []cluster.Copy
	for _, e := range l.copies {
		if e.counts {
			copies = append(copies, e.copy)
		}
	}
	return copies
}

func (l *listing) manifest(ctx context.Context, client *seal.Store, name string) (Manifest, error) {
	i := slices.IndexFunc(l.copies, func(e *entry) bool { return e.copy.Name == name })
	if i < 0 || !l.copies[i].read {
		return Manifest{}, fmt.Errorf("the manifest of copy %s is not read", name)
	}
	return readManifest(ctx, client, l.copies[i].manifest, l.copies[i].copy)
}

func readManifest(ctx context.Context, client *seal.Store, key string, copy cluster.Copy) (Manifest, error) {
	body, err := getAll(ctx, client, key)
	if err != nil {
		return Manifest{}, failed(fmt.Errorf("read %s: %w", key, notInPlace(err)))
	}
	return parseManifest(body, copy)
}

func (l *listing) copiedAhead() *entry {
	if i := slices.IndexFunc(l.copies, func(e *entry) bool { return e.ahead != "" && !e.filed }); i >= 0 {
		return l.copies[i]
	}
	return nil
}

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

func (l *listing) last() cluster.History {
	h := l.holds.Shipped
	if n := len(l.runs); n > 0 {
		h.End = l.runs[n-1].to
	}
	return h
}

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
