package cable

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/s3"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

const (
	logDir       = "log/"
	copiesDir    = "copies/"
	packsDir     = "packs/"
	provenDir    = "proven/"
	deletedDir   = "deleted/"
	historyPart  = ".history"
	compressed   = ".zst"
	uncompressed = ".raw"
	copyManifest = "manifest-"
	copyNote     = "note"
	copyAhead    = "ahead" + compressed
	segmentName  = 24
	momentLayout = "20060102T150405.000000Z"
)

type Piece struct {
	Number   cluster.Term
	Segment  string
	From, To cluster.Position
	Seal     bool
}

type manifestHead struct {
	Term       cluster.Term
	Start, End cluster.Position
	Taken      cluster.Moment
}

func term(t cluster.Term) string         { return fmt.Sprintf("%08X", uint64(t)) }
func position(p cluster.Position) string { return fmt.Sprintf("%016X", uint64(p)) }
func momentName(m cluster.Moment) string {
	return time.UnixMicro(int64(m)).UTC().Format(momentLayout)
}

func parseTerm(s string) (cluster.Term, bool) {
	n, err := strconv.ParseUint(s, 16, 32)
	return cluster.Term(n), err == nil && len(s) == 8
}

func parsePosition(s string) (cluster.Position, bool) {
	n, err := strconv.ParseUint(s, 16, 64)
	return cluster.Position(n), err == nil && len(s) == 16
}

func parseMoment(s string) (cluster.Moment, bool) {
	t, err := time.Parse(momentLayout, s)
	return moment(t), err == nil
}

// pieceKey is log/<T>/<segment name>-<FROM>.raw, stored uncompressed, and a seal's key for a seal.
func pieceKey(p Piece) string {
	if p.Seal {
		return sealKey(p.Number, p.Segment)
	}
	return logPrefix(p.Number, p.Segment) + "-" + position(p.From) + uncompressed
}

// sealKey is log/<T>/<segment name>.zst.
func sealKey(number cluster.Term, segment string) string {
	return logPrefix(number, segment) + compressed
}

// historyKey is log/<T>/<T>.history-<PARENT>-<AT>.zst.
func historyKey(number, parent cluster.Term, at cluster.Position) string {
	return logDir + term(number) + "/" + term(number) + historyPart + "-" + term(parent) + "-" + position(at) + compressed
}

func logPrefix(number cluster.Term, segment string) string {
	return logDir + term(number) + "/" + segment
}

func copyDir(name string) string { return copiesDir + name + "/" }
func noteKey(name string) string { return copyDir(name) + copyNote }

// manifestKey is copies/<started>/manifest-<T>-<START>-<END>-<taken>.zst: the copy finished, and was taken at the moment it carries.
func manifestKey(name string, t cluster.Term, start, end cluster.Position, taken cluster.Moment) string {
	return copyDir(name) + copyManifest + term(t) + "-" + position(start) + "-" + position(end) + "-" + momentName(taken) + compressed
}

func packKey(p Pack) string { return packsDir + p.Name() + compressed }

func proofKey(at cluster.Moment, name string) string { return provenDir + momentName(at) + "-" + name }

func deletedCopyKey(name string) string { return deletedDir + copiesDir + name }

func deletedLogKey(number cluster.Term, from, to cluster.Position) string {
	return deletedDir + logDir + term(number) + "/" + position(from) + "-" + position(to)
}

func deletedPackKey(p Pack) string { return deletedDir + packsDir + p.Name() }

func pieceOf(key string) (Piece, bool) {
	dir, rest, ok := strings.Cut(strings.TrimPrefix(key, logDir), "/")
	if !ok || !strings.HasPrefix(key, logDir) || strings.Contains(rest, historyPart) {
		return Piece{}, false
	}
	p := Piece{Seal: true}
	var okF bool
	p.Segment, okF = strings.CutSuffix(rest, compressed)
	if name, isPiece := strings.CutSuffix(rest, uncompressed); isPiece {
		var from string
		p.Segment, from, _ = strings.Cut(name, "-")
		p.Seal = false
		p.From, okF = parsePosition(from)
	}
	if len(p.Segment) != segmentName || !strings.HasPrefix(p.Segment, dir) {
		return Piece{}, false
	}
	number, okT := parseTerm(dir)
	_, okN := upperHex(p.Segment[len(dir):], 16)
	p.Number = number
	return p, okT && okN && okF
}

func pieceAt(o s3.Object, size uint64) (Piece, bool) {
	p, ok := pieceOf(o.Key)
	switch {
	case !ok:
		return Piece{}, false
	case p.Seal:
		return sealAt(p, size)
	}
	start := p.From - p.From%cluster.Position(size)
	p.To = p.From + cluster.Position(max(o.Size-int64(seal.ObjectOverhead), 0))
	return p, p.From < p.To && p.To <= start+cluster.Position(size) && p.Segment == segmentFile(p.Number, start, size)
}

func sealAt(p Piece, size uint64) (Piece, bool) {
	_, start, _, ok := parseName(p.Segment, size)
	p.From, p.To = start, start+cluster.Position(size)
	return p, ok && segmentFile(p.Number, start, size) == p.Segment
}

func historyOf(key string) (cluster.Fork, cluster.Term, bool) {
	dir, rest, ok := strings.Cut(strings.TrimPrefix(key, logDir), "/")
	if !ok || !strings.HasPrefix(key, logDir) || !strings.HasPrefix(rest, dir+historyPart+"-") || !strings.HasSuffix(rest, compressed) {
		return cluster.Fork{}, 0, false
	}
	fields := strings.Split(strings.TrimSuffix(strings.TrimPrefix(rest, dir+historyPart+"-"), compressed), "-")
	if len(fields) != 2 {
		return cluster.Fork{}, 0, false
	}
	number, okT := parseTerm(dir)
	parent, okP := parseTerm(fields[0])
	at, okA := parsePosition(fields[1])
	return cluster.Fork{Number: number, At: at}, parent, okT && okP && okA
}

func copyOf(key string) (name, file string, ok bool) {
	name, file, ok = strings.Cut(strings.TrimPrefix(key, copiesDir), "/")
	_, started := parseMoment(name)
	return name, file, ok && strings.HasPrefix(key, copiesDir) && started && !strings.Contains(file, "/")
}

func manifestOf(file string) (manifestHead, bool) {
	body, ok := strings.CutPrefix(file, copyManifest)
	body, okZ := strings.CutSuffix(body, compressed)
	fields := strings.Split(body, "-")
	if !ok || !okZ || len(fields) != 4 {
		return manifestHead{}, false
	}
	t, okT := parseTerm(fields[0])
	start, okS := parsePosition(fields[1])
	end, okE := parsePosition(fields[2])
	taken, okK := parseMoment(fields[3])
	return manifestHead{Term: t, Start: start, End: end, Taken: taken}, okT && okS && okE && okK
}

func packOf(name string) (Pack, bool) {
	started, seq, ok := strings.Cut(name, "-")
	m, okM := parseMoment(started)
	n, err := strconv.ParseUint(seq, 16, 32)
	return Pack{Copy: m, Seq: uint32(n)}, ok && okM && err == nil && len(seq) == 8
}

func packKeyOf(key string) (Pack, bool) {
	name, ok := strings.CutPrefix(key, packsDir)
	name, okZ := strings.CutSuffix(name, compressed)
	p, okP := packOf(name)
	return p, ok && okZ && okP
}

func proofKeyOf(key string) (cluster.Moment, bool) {
	at, _, ok := strings.Cut(strings.TrimPrefix(key, provenDir), "-")
	m, okM := parseMoment(at)
	return m, ok && strings.HasPrefix(key, provenDir) && okM
}

func deletedCopyOf(key string) (string, bool) {
	name, ok := strings.CutPrefix(key, deletedDir+copiesDir)
	return name, ok && name != "" && !strings.Contains(name, "/")
}

func deletedLogOf(key string) (number cluster.Term, from, to cluster.Position, ok bool) {
	rest, okP := strings.CutPrefix(key, deletedDir+logDir)
	dir, span, okD := strings.Cut(rest, "/")
	first, last, okR := strings.Cut(span, "-")
	number, okT := parseTerm(dir)
	from, okF := parsePosition(first)
	to, okE := parsePosition(last)
	return number, from, to, okP && okD && okR && okT && okF && okE
}

func deletedPackOf(key string) (Pack, bool) {
	name, ok := strings.CutPrefix(key, deletedDir+packsDir)
	p, okP := packOf(name)
	return p, ok && okP
}
