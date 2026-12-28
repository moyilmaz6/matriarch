package cable

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/moyilmaz6/matriarch/internal/s3"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

func putOnce(ctx context.Context, store *seal.Store, key string, plain []byte, packed bool) error {
	body := plain
	if packed {
		body = compress(plain)
	}
	err := store.Put(ctx, key, body, s3.IfAbsent)
	if !errors.Is(err, s3.ErrExists) {
		return err
	}
	held, err := getAll(ctx, store, key)
	if unopened(err) {
		return fmt.Errorf("%s: %w: %w", key, ErrDiffers, err)
	}
	if err != nil {
		return err
	}
	if packed {
		if held, err = decompress(held); err != nil {
			return fmt.Errorf("%s: %w", key, ErrDiffers)
		}
	}
	if !bytes.Equal(held, plain) {
		return fmt.Errorf("%s: %w", key, ErrDiffers)
	}
	return nil
}

func getAll(ctx context.Context, store *seal.Store, key string) ([]byte, error) {
	plain, _, err := store.Get(ctx, key)
	return plain, err
}
