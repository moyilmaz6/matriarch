package cable

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/s3"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

// sealers holds the key that sealed each object written once, by place and key; such an object is never sealed again, so its head is read once.
type sealers struct {
	sync.Mutex
	read map[string]seal.KeyID
}

// inFlight counts, by key id, the writes of this cable that sealed or will seal with that key and have not ended.
type inFlight struct {
	sync.Mutex
	writes map[seal.KeyID]int
}

// Sealing is the id of the key the key file puts first and the ids of the keys this cable's writes in flight seal with, read together.
func (c *Cable) Sealing() (string, []string, error) {
	c.inFlight.Lock()
	defer c.inFlight.Unlock()
	keys, err := c.cfg.Keys()
	if err != nil {
		return "", nil, err
	}
	var with []string
	for id := range c.inFlight.writes {
		with = append(with, id.String())
	}
	slices.Sort(with)
	return keys.IDs()[0].String(), with, nil
}

// sealer pins the keys as they are now for one write and holds the one that seals in Sealing until done; it reads and holds the key at once, so no answer misses it.
func (c *Cable) sealer(client *seal.Store) (*seal.Store, seal.Keys, func(), error) {
	c.inFlight.Lock()
	defer c.inFlight.Unlock()
	keys, err := client.Keys()
	if err != nil {
		return nil, seal.Keys{}, nil, err
	}
	id := keys.IDs()[0]
	c.inFlight.writes[id]++
	done := sync.OnceFunc(func() {
		c.inFlight.Lock()
		defer c.inFlight.Unlock()
		if c.inFlight.writes[id]--; c.inFlight.writes[id] == 0 {
			delete(c.inFlight.writes, id)
		}
	})
	return client.With(keys), keys, done, nil
}

func (c *Cable) file(ctx context.Context, client *seal.Store, key string, plain []byte) error {
	pinned, _, done, err := c.sealer(client)
	if err != nil {
		return err
	}
	defer done()
	return putOnce(ctx, pinned, key, plain, true)
}

// Reseal writes every history file, fence, and piece and seal of a history's first segment the store holds, in every folder, again under the key that seals now, their content unchanged; while the key file holds one key it does nothing. Only the controller runs it.
func (c *Cable) Reseal(ctx context.Context) error {
	client, keys, err := c.rotating()
	if err != nil || len(keys.IDs()) < 2 {
		return err
	}
	objects, err := client.List(ctx, "")
	if err != nil {
		return failed(fmt.Errorf("list %s: %w", c.cfg.Store(), err))
	}
	first := map[string]map[firstSegment]bool{}
	for _, o := range objects {
		folder, name, _ := strings.Cut(o.Key, "/")
		if fork, _, ok := historyOf(name); ok {
			if first[folder] == nil {
				first[folder] = map[firstSegment]bool{}
			}
			first[folder][firstSegment{fork.Number, segmentFile(fork.Number, segmentStart(fork.At), cluster.SegmentSize)}] = true
		}
	}
	for _, o := range objects {
		folder, name, _ := strings.Cut(o.Key, "/")
		_, _, history := historyOf(name)
		p, piece := pieceOf(name)
		kept := piece && first[folder][firstSegment{p.Number, p.Segment}]
		if !history && !kept && !isFence(s3.Object{Key: name, Size: o.Size}) {
			continue
		}
		resealed, err := client.Reseal(ctx, o.Key)
		if errors.Is(err, s3.ErrNotFound) {
			continue
		}
		if err != nil {
			return failed(err)
		}
		if resealed {
			c.sealers.Lock()
			delete(c.sealers.read, c.cfg.Store()+"\n"+o.Key)
			c.sealers.Unlock()
			c.log.Info("an object is sealed again under the new key", "key", o.Key)
		}
	}
	return nil
}

// OldKeys are the id of the first key and the ids of the keys after it that no object the store holds, in any folder, needs any more: none whose content is read is sealed with them. None while the key file holds one key.
func (c *Cable) OldKeys(ctx context.Context) (string, []string, error) {
	client, keys, err := c.rotating()
	if err != nil || len(keys.IDs()) < 2 {
		return "", nil, err
	}
	store := c.cfg.Store()
	objects, err := client.List(ctx, "")
	if err != nil {
		return "", nil, failed(fmt.Errorf("list %s: %w", store, err))
	}
	where := store + "\n"
	listed := map[string]bool{}
	used := map[seal.KeyID]bool{}
	for _, o := range objects {
		if !needed(inFolder(o.Key)) {
			continue
		}
		key := where + o.Key
		once := writtenOnce(inFolder(o.Key))
		c.sealers.Lock()
		id, ok := c.sealers.read[key]
		c.sealers.Unlock()
		if !ok || !once {
			id, err = client.KeyOf(ctx, o.Key)
			if errors.Is(err, s3.ErrNotFound) {
				continue
			}
			if err != nil {
				return "", nil, failed(fmt.Errorf("read the head of %s: %w", o.Key, err))
			}
		}
		if once {
			listed[key] = true
			c.sealers.Lock()
			c.sealers.read[key] = id
			c.sealers.Unlock()
		}
		used[id] = true
	}
	c.sealers.Lock()
	for key := range c.sealers.read {
		if strings.HasPrefix(key, where) && !listed[key] {
			delete(c.sealers.read, key)
		}
	}
	c.sealers.Unlock()
	var old []string
	for _, id := range keys.IDs()[1:] {
		if !used[id] {
			old = append(old, id.String())
		}
	}
	return keys.IDs()[0].String(), old, nil
}

func (c *Cable) rotating() (*seal.Store, seal.Keys, error) {
	client, err := c.store(c.cfg.Store())
	if err != nil {
		return nil, seal.Keys{}, err
	}
	keys, err := client.Keys()
	return client, keys, err
}

// inFolder is a key of the store past its folder, the name the cable files it by.
func inFolder(key string) string {
	_, name, _ := strings.Cut(key, "/")
	return name
}

// needed is an object whose content is read; a filing, a proof and a note say what they say by their names alone.
func needed(key string) bool {
	if _, ok := proofKeyOf(key); ok {
		return false
	}
	if _, ok := deletedCopyOf(key); ok {
		return false
	}
	if _, _, _, ok := deletedLogOf(key); ok {
		return false
	}
	if _, ok := deletedPackOf(key); ok {
		return false
	}
	_, file, ok := copyOf(key)
	return !ok || file != copyNote
}

// writtenOnce is a needed object the cable writes once and never again: a piece, a seal, a manifest or a pack, not a history file or a marker.
func writtenOnce(key string) bool {
	if _, ok := pieceOf(key); ok {
		return true
	}
	if _, _, ok := copyOf(key); ok {
		return true
	}
	_, ok := packKeyOf(key)
	return ok
}
