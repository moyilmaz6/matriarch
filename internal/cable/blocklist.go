package cable

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/s3"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

const (
	listMagic = "MTRL1"
	entrySize = 32 + 8 + 4 + 4 + 4
)

// listEntry is one block of a file: the hash of its bytes and the frame that holds them.
type listEntry struct {
	Hash [32]byte
	At   Location
}

func encodeList(entries []listEntry) []byte {
	b := make([]byte, 0, len(listMagic)+len(entries)*entrySize)
	b = append(b, listMagic...)
	for _, e := range entries {
		b = append(b, e.Hash[:]...)
		b = binary.BigEndian.AppendUint64(b, uint64(e.At.Pack.Copy))
		b = binary.BigEndian.AppendUint32(b, e.At.Pack.Seq)
		b = binary.BigEndian.AppendUint32(b, e.At.Offset)
		b = binary.BigEndian.AppendUint32(b, e.At.Length)
	}
	return b
}

func parseList(b []byte) ([]listEntry, error) {
	rest, ok := bytes.CutPrefix(b, []byte(listMagic))
	if !ok || len(rest)%entrySize != 0 {
		return nil, errors.New("not a block list")
	}
	entries := make([]listEntry, len(rest)/entrySize)
	for i := range entries {
		e := rest[i*entrySize:]
		copy(entries[i].Hash[:], e[:32])
		entries[i].At.Pack = Pack{Copy: cluster.Moment(binary.BigEndian.Uint64(e[32:])), Seq: binary.BigEndian.Uint32(e[40:])}
		entries[i].At.Offset = binary.BigEndian.Uint32(e[44:])
		entries[i].At.Length = binary.BigEndian.Uint32(e[48:])
	}
	return entries, nil
}

// readList reads file f's block list in copy name, checked against its hash, and the key that sealed it; a missing pack or a list that does not match is ErrBadCopy.
func readList(ctx context.Context, store *seal.Store, name string, f File) ([]listEntry, seal.KeyID, error) {
	plain, id, err := frame(ctx, store, f.At)
	if errors.Is(err, s3.ErrNotFound) {
		return nil, id, fmt.Errorf("copy %s: %s: the pack of its block list is missing: %w", name, f.Path, ErrBadCopy)
	}
	if err != nil {
		return nil, id, err
	}
	if sha256.Sum256(plain) != f.List {
		return nil, id, fmt.Errorf("copy %s: %s: its block list's hash differs: %w", name, f.Path, ErrBadCopy)
	}
	entries, err := parseList(plain)
	if err != nil {
		return nil, id, fmt.Errorf("copy %s: %s: %w: %w", name, f.Path, err, ErrBadCopy)
	}
	return entries, id, nil
}

// frame opens and decompresses the frame at; a frame that does not open or decompress is ErrBadCopy.
func frame(ctx context.Context, store *seal.Store, at Location) ([]byte, seal.KeyID, error) {
	opened, id, err := store.GetFrame(ctx, packKey(at.Pack), int64(at.Offset), int64(at.Length))
	if unopened(err) {
		return nil, id, fmt.Errorf("%w: %w", err, ErrBadCopy)
	}
	if err != nil {
		return nil, id, err
	}
	plain, err := decompress(opened)
	if err != nil {
		return nil, id, fmt.Errorf("pack %s at %d: %w: %w", at.Pack.Name(), at.Offset, err, ErrBadCopy)
	}
	return plain, id, nil
}
