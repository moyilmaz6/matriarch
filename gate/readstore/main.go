// Command readstore prints the plaintext of one object of a store, opened with a key file and decompressed when its name ends in .zst: readstore -key FILE -store URL KEY. The credentials are AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/klauspost/compress/zstd"

	"github.com/moyilmaz6/matriarch/internal/s3"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

func main() {
	keyFile := flag.String("key", "", "the key file")
	store := flag.String("store", "", "the store, as the config names it")
	flag.Parse()
	if err := run(*keyFile, *store, flag.Args()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		if errors.Is(err, s3.ErrNotFound) {
			os.Exit(3)
		}
		os.Exit(1)
	}
}

func run(keyFile, store string, args []string) error {
	if keyFile == "" || store == "" || len(args) != 1 {
		return errors.New("usage: readstore -key FILE -store URL KEY")
	}
	place, err := s3.ParsePlace(store)
	if err != nil {
		return err
	}
	creds := func() s3.Credentials {
		return s3.Credentials{AccessKey: os.Getenv("AWS_ACCESS_KEY_ID"), SecretKey: os.Getenv("AWS_SECRET_ACCESS_KEY")}
	}
	keys := func() (seal.Keys, error) { return seal.ReadKeys(keyFile) }
	plain, _, err := seal.New(s3.New(place, creds, nil), keys).Get(context.Background(), args[0])
	if err != nil {
		return err
	}
	if strings.HasSuffix(args[0], ".zst") {
		d, err := zstd.NewReader(nil)
		if err != nil {
			return err
		}
		defer d.Close()
		if plain, err = d.DecodeAll(plain, nil); err != nil {
			return err
		}
	}
	_, err = os.Stdout.Write(plain)
	return err
}
