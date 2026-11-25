package cable

import (
	"encoding/binary"
	"fmt"
	"regexp"
	"strconv"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

const (
	pageSize        = 8192
	relationSegment = 131072
)

var checksumBaseOffsets = [32]uint32{
	0x5B1F36E9, 0xB8525960, 0x02AB50AA, 0x1DE66D2A,
	0x79FF467A, 0x9BB9F8A3, 0x217E7CD2, 0x83E13D2C,
	0xF8D4474F, 0xE39EB970, 0x42C6AE16, 0x993216FA,
	0x7B093B5D, 0x98DAFF3C, 0xF718902A, 0x0B1C9CDB,
	0xE58F764B, 0x187636BC, 0x5D7B3BB1, 0xE73DE7DE,
	0x92BEC979, 0xCCA6C0B2, 0x304A0979, 0x85AA43D4,
	0x783125BB, 0x6CA8EAA2, 0xE407EAC6, 0x4B5CFC3E,
	0x9FBF8C76, 0x15CA20BE, 0xF2CA9FD3, 0x959BD756,
}

// checksumPage is Postgres's pg_checksum_page over a page of a little-endian disk.
func checksumPage(page []byte, block uint32) uint16 {
	sums := checksumBaseOffsets
	mix := func(j int, v uint32) {
		t := sums[j] ^ v
		sums[j] = t*16777619 ^ t>>17
	}
	for i := 0; i < pageSize/(4*len(sums)); i++ {
		for j := range sums {
			at := (i*len(sums) + j) * 4
			v := binary.LittleEndian.Uint32(page[at:])
			if at == 8 {
				v &^= 0xFFFF
			}
			mix(j, v)
		}
	}
	for range 2 {
		for j := range sums {
			mix(j, 0)
		}
	}
	var result uint32
	for _, s := range sums {
		result ^= s
	}
	result ^= block
	return uint16(result%65535 + 1)
}

func pageLSN(page []byte) cluster.Position {
	return cluster.Position(uint64(binary.LittleEndian.Uint32(page[0:]))<<32 | uint64(binary.LittleEndian.Uint32(page[4:])))
}

func allZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

// pageFails is why a page fails its check, empty when it passes or is not checked: all zeros, never initialized (pd_upper 0), or written at or after start.
func pageFails(page []byte, block uint32, start cluster.Position) string {
	if allZero(page) || binary.LittleEndian.Uint16(page[14:]) == 0 || pageLSN(page) >= start {
		return ""
	}
	want, have := checksumPage(page, block), binary.LittleEndian.Uint16(page[8:])
	if want == have {
		return ""
	}
	return fmt.Sprintf("checksum %04X, the page says %04X", want, have)
}

var relationFile = regexp.MustCompile(`^[0-9]+(_(fsm|vm|init))?(\.([0-9]+))?$`)

// segmentOf is the segment number of a relation file Postgres checksums, false for any other file.
func segmentOf(dir, name string) (uint64, bool) {
	if dir != "global" && !databaseDir.MatchString(dir) {
		return 0, false
	}
	m := relationFile.FindStringSubmatch(name)
	if m == nil {
		return 0, false
	}
	if m[4] == "" {
		return 0, true
	}
	n, err := strconv.ParseUint(m[4], 10, 32)
	return n, err == nil
}

// blockOf is the block number Postgres gives the page at offset of a file of segment segno.
func blockOf(segno uint64, offset int64) uint64 {
	return segno*relationSegment + uint64(offset)/pageSize
}
