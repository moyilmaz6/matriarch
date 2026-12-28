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

type ref struct {
	pack int
	at   Location
}

type packed struct {
	at    Location
	frame []byte
}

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

func (p *packer) flush() error {
	p.mu.Lock()
	if len(p.pack) > 0 {
		p.seal()
	}
	p.mu.Unlock()
	p.puts.Wait()
	return context.Cause(p.ctx)
}

func (p *packer) location(r ref) Location {
	p.mu.Lock()
	defer p.mu.Unlock()
	if r.pack >= 0 {
		r.at.Pack = p.sealed[r.pack]
	}
	return r.at
}
