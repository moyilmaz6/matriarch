package cable

import (
	"sync"

	"github.com/klauspost/compress/zstd"
)

// maxDecoded bounds what one frame may decompress to.
const maxDecoded = 1 << 30

var (
	encoder = sync.OnceValue(func() *zstd.Encoder {
		e, err := zstd.NewWriter(nil)
		if err != nil {
			panic(err)
		}
		return e
	})
	decoder = sync.OnceValue(func() *zstd.Decoder {
		d, err := zstd.NewReader(nil, zstd.WithDecoderMaxMemory(maxDecoded))
		if err != nil {
			panic(err)
		}
		return d
	})
)

// compress is the zstd frame every seal, history file, manifest and pack frame is stored as.
func compress(plain []byte) []byte { return encoder().EncodeAll(plain, nil) }

func decompress(frame []byte) ([]byte, error) { return decoder().DecodeAll(frame, nil) }
