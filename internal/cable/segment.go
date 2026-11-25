package cable

import (
	"fmt"
	"slices"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// Span is the part [From, To) of a piece's bytes that serves a segment.
type Span struct {
	Piece    Piece
	From, To cluster.Position
}

// SegmentPieces chooses what serves the segment at start along a lineage that ends on the history number asked for: its seal when listed, else pieces joined from the segment's start up to the first hole; nothing when no piece starts it.
func SegmentPieces(pieces []Piece, lineage cluster.Lineage, start cluster.Position, size uint64) []Span {
	end := start + cluster.Position(size)
	file := cutPiece(lineage, size, start, start, end)
	if i := slices.IndexFunc(pieces, func(p Piece) bool { return p.Seal && sameSegment(p, file) }); i >= 0 {
		return []Span{{Piece: pieces[i], From: start, To: end}}
	}
	var spans []Span
	for at := start; at < end; {
		best := Span{From: at, To: at}
		for _, p := range pieces {
			if from, to, ok := along(lineage, p); ok && from <= at && min(to, end) > best.To {
				best = Span{Piece: p, From: at, To: min(to, end)}
			}
		}
		if best.To == at {
			break
		}
		spans, at = append(spans, best), best.To
	}
	return spans
}

// Assemble lays the spans' bytes into one segment, zero-padded to size; data holds each span's whole piece.
func Assemble(start cluster.Position, size uint64, spans []Span, data [][]byte) ([]byte, error) {
	if len(data) != len(spans) {
		return nil, fmt.Errorf("%d pieces for %d spans", len(data), len(spans))
	}
	segment := make([]byte, size)
	at := start
	for i, s := range spans {
		p := s.Piece
		switch {
		case uint64(len(data[i])) != uint64(p.To-p.From):
			return nil, fmt.Errorf("piece %s holds %d bytes", pieceKey(p), len(data[i]))
		case s.From != at || s.From < p.From || s.To > p.To || s.To > start+cluster.Position(size) || s.To <= s.From:
			return nil, fmt.Errorf("piece %s does not follow on at %s", pieceKey(p), at)
		}
		copy(segment[s.From-start:], data[i][s.From-p.From:s.To-p.From])
		at = s.To
	}
	return segment, nil
}

// cutPiece is the piece [from, to) of the segment at start, cut from the file of the history number the lineage holds it in.
func cutPiece(lineage cluster.Lineage, size uint64, start, from, to cluster.Position) Piece {
	number := fileOf(lineage, start, size)
	return Piece{Number: number, Segment: segmentFile(number, start, size), From: from, To: to}
}

// fileOf is the history number whose file holds the segment at start: the newest the lineage holds before the segment ends.
func fileOf(lineage cluster.Lineage, start cluster.Position, size uint64) cluster.Term {
	last := start + cluster.Position(size) - 1
	var number cluster.Term
	for i, f := range lineage {
		if i == 0 || f.At <= last {
			number = f.Number
		}
	}
	return number
}

// segmentFile is the name Postgres gives the file of history number's segment at start.
func segmentFile(number cluster.Term, start cluster.Position, size uint64) string {
	n, perLog := uint64(start)/size, (uint64(1)<<32)/size
	return fmt.Sprintf("%08X%08X%08X", uint64(number), n/perLog, n%perLog)
}

// along is the part of a piece that lies along the lineage: a piece of a history number the lineage holds, up to where the next one begins.
func along(lineage cluster.Lineage, p Piece) (from, to cluster.Position, ok bool) {
	i := slices.IndexFunc(lineage, func(f cluster.Fork) bool { return f.Number == p.Number })
	if i < 0 {
		return 0, 0, false
	}
	to = p.To
	if i+1 < len(lineage) {
		to = min(to, lineage[i+1].At)
	}
	return p.From, to, p.From < to
}
