package cable

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/s3"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

// ref is where a block or block list is stored: a frame of the pack this copy seals as number pack, or with pack -1 a frame the place already holds.
type ref struct {
	pack int
	at   Location
}

// packed is one frame of the open pack: where it lies sealed and its zstd bytes.
type packed struct {
	at    Location
	frame []byte
}

// packer packs zstd frames, each sealed at its offset with the copy's keys, into packs of about PackSize, named by the copy's started moment in sequence, and puts each once, a few at a time; every frame is stored once per copy. A put the place refuses stops the copy.
type packer struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	store  *seal.Store
	keys   seal.Keys
	copy   cluster.Moment
	mu     sync.Mutex
	pack   []byte
	frames []packed
	sealed []Pack
	stored map[[32]byte]ref
	slots  chan struct{}
	puts   sync.WaitGroup
}

func newPacker(ctx context.Context, cancel context.CancelCauseFunc, store *seal.Store, keys seal.Keys, started cluster.Moment) *packer {
	return &packer{
		ctx: ctx, cancel: cancel, store: store, keys: keys, copy: started,
		stored: map[[32]byte]ref{}, slots: make(chan struct{}, uploads),
	}
}

// add stores the bytes whose hash is hash as one frame, unless this copy stored them already.
func (p *packer) add(hash [32]byte, plain []byte) ref {
	p.mu.Lock()
	r, ok := p.stored[hash]
	p.mu.Unlock()
	if ok {
		return r
	}
	frame := compress(plain)
	p.mu.Lock()
	defer p.mu.Unlock()
	if r, ok := p.stored[hash]; ok {
		return r
	}
	if len(p.pack) > 0 && len(p.pack)+len(frame)+seal.FrameOverhead > PackSize {
		p.seal()
	}
	offset := len(p.pack)
	sealed := p.keys.SealFrame(p.store.Name(packKey(Pack{Copy: p.copy, Seq: uint32(len(p.sealed))})), uint64(offset), frame)
	r = ref{pack: len(p.sealed), at: Location{Offset: uint32(offset), Length: uint32(len(sealed))}}
	p.pack = append(p.pack, sealed...)
	p.frames = append(p.frames, packed{at: r.at, frame: frame})
	p.stored[hash] = r
	return r
}

// seal puts the open pack; it waits for a free upload while holding the packer, so reading never runs far ahead of the store.
func (p *packer) seal() {
	body, frames := p.pack, p.frames
	pack := Pack{Copy: p.copy, Seq: uint32(len(p.sealed))}
	p.sealed, p.pack, p.frames = append(p.sealed, pack), nil, nil
	select {
	case p.slots <- struct{}{}:
	case <-p.ctx.Done():
		return
	}
	p.puts.Go(func() {
		defer func() { <-p.slots }()
		if err := p.put(packKey(pack), body, frames); err != nil {
			p.cancel(err)
		}
	})
}

// put files a pack if absent; a pack already there counts as filed when each of its frames opens to this pack's frame at the same place, and is ErrDiffers otherwise.
func (p *packer) put(key string, body []byte, frames []packed) error {
	err := p.store.PutRaw(p.ctx, key, body, s3.IfAbsent)
	if !errors.Is(err, s3.ErrExists) {
		return err
	}
	raw, err := p.store.GetRaw(p.ctx, key)
	if err != nil {
		return err
	}
	defer raw.Close()
	held, err := io.ReadAll(raw)
	if err != nil {
		return err
	}
	if len(held) != len(body) {
		return fmt.Errorf("%s: %w", key, ErrDiffers)
	}
	for _, f := range frames {
		plain, _, err := p.keys.OpenFrame(p.store.Name(key), uint64(f.at.Offset), held[f.at.Offset:f.at.Offset+f.at.Length])
		if err != nil || !bytes.Equal(plain, f.frame) {
			return fmt.Errorf("%s at %d: %w", key, f.at.Offset, ErrDiffers)
		}
	}
	return nil
}

// flush seals the open pack and waits until every sealed pack is in the place.
func (p *packer) flush() error {
	p.mu.Lock()
	if len(p.pack) > 0 {
		p.seal()
	}
	p.mu.Unlock()
	p.puts.Wait()
	return context.Cause(p.ctx)
}

// location is where r is stored, once its pack is sealed.
func (p *packer) location(r ref) Location {
	p.mu.Lock()
	defer p.mu.Unlock()
	if r.pack >= 0 {
		r.at.Pack = p.sealed[r.pack]
	}
	return r.at
}
