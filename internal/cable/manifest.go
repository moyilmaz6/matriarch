package cable

import (
	"encoding/json"
	"fmt"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// Pack is one pack of the place, named by the copy that wrote it and its number there.
type Pack struct {
	Copy cluster.Moment
	Seq  uint32
}

func (p Pack) Name() string { return fmt.Sprintf("%s-%08X", momentName(p.Copy), p.Seq) }

// Location is the place of one zstd frame in a pack.
type Location struct {
	Pack           Pack
	Offset, Length uint32
}

// File is one file of a copy: List is the hash of its block list and At the frame that holds it.
type File struct {
	Path string
	Size int64
	Mode uint32
	List [32]byte
	At   Location
}

// Manifest is a copy as its object in the place holds it, JSON before zstd; Packs is the name of every pack it names.
type Manifest struct {
	Version    int
	System     uint64
	Term       cluster.Term
	Start, End cluster.Position
	Taken      cluster.Moment
	Label      []byte
	Files      []File
	Packs      []string
}

const manifestVersion = 1

func (m Manifest) Encode() ([]byte, error) {
	m.Version = manifestVersion
	return json.Marshal(m)
}

func ParseManifest(b []byte) (Manifest, error) {
	var m Manifest
	if err := json.Unmarshal(b, &m); err != nil {
		return Manifest{}, err
	}
	if m.Version != manifestVersion {
		return Manifest{}, fmt.Errorf("manifest version %d, not %d", m.Version, manifestVersion)
	}
	return m, nil
}
