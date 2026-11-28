package seal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/moyilmaz6/matriarch/internal/s3"
)

// Store seals every object it puts and opens every object it gets, by its key relative to the store path; packs go raw, sealed frame by frame by the caller. A store seen from a folder takes and lists keys inside it, and seals them by their name in the store.
type Store struct {
	client *s3.Client
	keys   func() (Keys, error)
	folder string
}

// New takes keys as a function so the key file is read as it is at each use.
func New(client *s3.Client, keys func() (Keys, error)) *Store {
	return &Store{client: client, keys: keys}
}

// Once is the store making one attempt at each request.
func (s *Store) Once() *Store { return &Store{client: s.client.Once(), keys: s.keys, folder: s.folder} }

// With is the store sealing and opening with keys as given, not as the key file is at each use.
func (s *Store) With(keys Keys) *Store {
	return &Store{client: s.client, keys: func() (Keys, error) { return keys, nil }, folder: s.folder}
}

// In is the store seen from folder, a key prefix inside the store path.
func (s *Store) In(folder string) *Store {
	return &Store{client: s.client, keys: s.keys, folder: s.Name(folder)}
}

// Name is key as the store path names it, the name every seal is made with.
func (s *Store) Name(key string) string {
	if s.folder == "" {
		return key
	}
	return s.folder + "/" + key
}

func (s *Store) Keys() (Keys, error) { return s.keys() }

func (s *Store) Put(ctx context.Context, key string, plain []byte, cond s3.Condition) error {
	keys, err := s.keys()
	if err != nil {
		return err
	}
	name := s.Name(key)
	return s.client.Put(ctx, name, keys.Seal(name, plain), cond)
}

// Get is the plaintext of key and the key that sealed it; that key's id comes with ErrNotOurKey too.
func (s *Store) Get(ctx context.Context, key string) ([]byte, KeyID, error) {
	plain, id, _, err := s.get(ctx, s.Name(key))
	return plain, id, err
}

func (s *Store) get(ctx context.Context, name string) ([]byte, KeyID, string, error) {
	body, etag, err := s.client.GetETag(ctx, name)
	sealed, err := readAll(name, body, err)
	if err != nil {
		return nil, KeyID{}, "", err
	}
	plain, id, err := s.open(name, sealed)
	return plain, id, etag, err
}

// Open is the plaintext of an object read raw, with the keys as they are now.
func (s *Store) Open(key string, sealed []byte) ([]byte, KeyID, error) {
	return s.open(s.Name(key), sealed)
}

func (s *Store) open(name string, sealed []byte) ([]byte, KeyID, error) {
	keys, err := s.keys()
	if err != nil {
		return nil, KeyID{}, err
	}
	return keys.Open(name, sealed)
}

func (s *Store) PutRaw(ctx context.Context, key string, body []byte, cond s3.Condition) error {
	return s.client.Put(ctx, s.Name(key), body, cond)
}

// GetRaw is the body of key as the store holds it, not opened.
func (s *Store) GetRaw(ctx context.Context, key string) (io.ReadCloser, error) {
	return s.client.Get(ctx, s.Name(key))
}

// GetRange is length raw bytes of key from offset; fewer when the object ends before.
func (s *Store) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return s.getRange(ctx, s.Name(key), offset, length)
}

func (s *Store) getRange(ctx context.Context, name string, offset, length int64) ([]byte, error) {
	body, err := s.client.GetRange(ctx, name, offset, length)
	return readAll(name, body, err)
}

func readAll(key string, body io.ReadCloser, err error) ([]byte, error) {
	if err != nil {
		return nil, err
	}
	defer body.Close()
	b, err := io.ReadAll(body)
	if err != nil {
		return nil, fmt.Errorf("%w: read %s: %w", s3.ErrUnreachable, key, err)
	}
	return b, nil
}

// GetFrame is the plaintext of the frame of pack key at offset, length bytes sealed, and the key that sealed it.
func (s *Store) GetFrame(ctx context.Context, key string, offset, length int64) ([]byte, KeyID, error) {
	keys, err := s.keys()
	if err != nil {
		return nil, KeyID{}, err
	}
	name := s.Name(key)
	sealed, err := s.getRange(ctx, name, offset, length)
	if err != nil {
		return nil, KeyID{}, err
	}
	if int64(len(sealed)) != length {
		return nil, KeyID{}, fmt.Errorf("%s holds %d bytes from %d, not %d: %w", name, len(sealed), offset, length, s3.ErrNotFound)
	}
	return keys.OpenFrame(name, uint64(offset), sealed)
}

// List is every object under prefix, its key inside the folder.
func (s *Store) List(ctx context.Context, prefix string) ([]s3.Object, error) {
	objects, err := s.client.List(ctx, s.Name(prefix))
	if err != nil || s.folder == "" {
		return objects, err
	}
	for i := range objects {
		objects[i].Key = strings.TrimPrefix(objects[i].Key, s.folder+"/")
	}
	return objects, nil
}

// First is the first object under prefix whose key sorts after after, its key inside the folder.
func (s *Store) First(ctx context.Context, prefix, after string) (s3.Object, error) {
	o, err := s.client.First(ctx, s.Name(prefix), s.Name(after))
	if err == nil && s.folder != "" {
		o.Key = strings.TrimPrefix(o.Key, s.folder+"/")
	}
	return o, err
}

// Now is the store's own time.
func (s *Store) Now(ctx context.Context) (time.Time, error) { return s.client.Now(ctx) }

func (s *Store) Delete(ctx context.Context, key string) error {
	return s.client.Delete(ctx, s.Name(key))
}

// Reseal writes key again under the first key, only over the object it read; false when the first key sealed it already.
func (s *Store) Reseal(ctx context.Context, key string) (bool, error) {
	keys, err := s.keys()
	if err != nil {
		return false, err
	}
	name := s.Name(key)
	plain, id, etag, err := s.get(ctx, name)
	if err != nil {
		return false, err
	}
	if id == keys.IDs()[0] {
		return false, nil
	}
	if etag == "" {
		return false, fmt.Errorf("reseal %s: the store gave no ETag", name)
	}
	err = s.client.Put(ctx, name, keys.Seal(name, plain), s3.IfMatch(etag))
	if errors.Is(err, s3.ErrExists) {
		now, nowID, _, readErr := s.get(ctx, name)
		if readErr == nil && nowID == keys.IDs()[0] && bytes.Equal(now, plain) {
			return true, nil
		}
	}
	if err != nil {
		return false, fmt.Errorf("reseal %s: %w", name, err)
	}
	return true, nil
}

// KeyOf is the key that sealed an object, or a pack's first frame, read from its head alone.
func (s *Store) KeyOf(ctx context.Context, key string) (KeyID, error) {
	keys, err := s.keys()
	if err != nil {
		return KeyID{}, err
	}
	head, err := s.getRange(ctx, s.Name(key), 0, int64(objectHead))
	if err != nil {
		return KeyID{}, err
	}
	return keys.keyOf(head), nil
}
