// Package seal encrypts what goes into the store and checks what comes out, with an object's name bound to its content.
package seal

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
)

var (
	ErrNotOurKey = errors.New("the key file does not hold that key")
	ErrTampered  = errors.New("does not open: it was altered or is not sealed")
)

const (
	magic      = "MTR1"
	keySize    = 32
	idSize     = 8
	nonceSize  = 12
	tagSize    = 16
	idPrefix   = "matriarch key id\x00"
	objectHead = len(magic) + idSize
	// FrameOverhead is how many bytes sealing adds to a frame, and ObjectOverhead to an object.
	FrameOverhead  = idSize + nonceSize + tagSize
	ObjectOverhead = objectHead + nonceSize + tagSize
)

// KeyID names a key without telling it: the first 8 bytes of the SHA-256 of a fixed prefix and the key.
type KeyID [idSize]byte

func (id KeyID) String() string { return hex.EncodeToString(id[:]) }

type key struct {
	id   KeyID
	aead cipher.AEAD
}

// Keys are the lines of a key file: the first seals, every one opens.
type Keys struct{ keys []key }

// ParseKeys reads a key file: one base64 32-byte key per non-empty line, each once, at least one.
func ParseKeys(b []byte) (Keys, error) {
	var k Keys
	for n, line := range strings.Split(string(b), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		raw, err := base64.StdEncoding.DecodeString(line)
		if err != nil || len(raw) != keySize {
			return Keys{}, fmt.Errorf("line %d of the key file is not %d bytes in base64", n+1, keySize)
		}
		block, err := aes.NewCipher(raw)
		if err != nil {
			return Keys{}, err
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			return Keys{}, err
		}
		id := idOf(raw)
		if _, ok := k.find(id); ok {
			return Keys{}, fmt.Errorf("line %d of the key file repeats key %s", n+1, id)
		}
		k.keys = append(k.keys, key{id: id, aead: aead})
	}
	if len(k.keys) == 0 {
		return Keys{}, errors.New("the key file holds no key")
	}
	return k, nil
}

// ReadKeys reads the key file as it is now.
func ReadKeys(path string) (Keys, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Keys{}, fmt.Errorf("read the key file: %w", err)
	}
	k, err := ParseKeys(b)
	if err != nil {
		return Keys{}, fmt.Errorf("%s: %w", path, err)
	}
	return k, nil
}

func idOf(raw []byte) KeyID {
	sum := sha256.Sum256(append([]byte(idPrefix), raw...))
	return KeyID(sum[:idSize])
}

// IDs are the ids of the keys in the order of their lines; the first is the one that seals.
func (k Keys) IDs() []KeyID {
	ids := make([]KeyID, len(k.keys))
	for i, key := range k.keys {
		ids[i] = key.id
	}
	return ids
}

func (k Keys) find(id KeyID) (cipher.AEAD, bool) {
	for _, key := range k.keys {
		if key.id == id {
			return key.aead, true
		}
	}
	return nil, false
}

// Seal is plain sealed under name with the first key: magic, key id, nonce, ciphertext and tag.
func (k Keys) Seal(name string, plain []byte) []byte {
	first := k.keys[0]
	out := make([]byte, 0, ObjectOverhead+len(plain))
	out = append(out, magic...)
	out = append(out, first.id[:]...)
	return sealed(first, out, []byte(name), plain)
}

// Open is the plaintext an object sealed under name holds and the key that sealed it.
func (k Keys) Open(name string, b []byte) ([]byte, KeyID, error) {
	rest, ok := bytes.CutPrefix(b, []byte(magic))
	if !ok {
		return nil, KeyID{}, fmt.Errorf("%s %w", name, ErrTampered)
	}
	return k.open(name, rest, []byte(name))
}

// SealFrame is plain sealed as the frame at offset of the pack name with the first key: key id, nonce, ciphertext and tag.
func (k Keys) SealFrame(name string, offset uint64, plain []byte) []byte {
	first := k.keys[0]
	out := make([]byte, 0, FrameOverhead+len(plain))
	out = append(out, first.id[:]...)
	return sealed(first, out, frameData(name, offset), plain)
}

// OpenFrame is the plaintext of the frame at offset of the pack name and the key that sealed it.
func (k Keys) OpenFrame(name string, offset uint64, b []byte) ([]byte, KeyID, error) {
	return k.open(fmt.Sprintf("%s at %d", name, offset), b, frameData(name, offset))
}

// keyOf is the key named by the head of an object or of a pack's first frame.
func (k Keys) keyOf(head []byte) KeyID {
	rest, isObject := bytes.CutPrefix(head, []byte(magic))
	isObject = isObject && len(rest) >= idSize
	if isObject {
		if _, known := k.find(KeyID(rest[:idSize])); known {
			return KeyID(rest[:idSize])
		}
	}
	if len(head) >= idSize {
		if _, known := k.find(KeyID(head[:idSize])); known || !isObject {
			return KeyID(head[:idSize])
		}
	}
	if isObject {
		return KeyID(rest[:idSize])
	}
	return KeyID{}
}

func frameData(name string, offset uint64) []byte {
	return binary.BigEndian.AppendUint64(append([]byte(name), 0), offset)
}

func sealed(k key, out, data, plain []byte) []byte {
	nonce := make([]byte, nonceSize)
	rand.Read(nonce)
	out = append(out, nonce...)
	return k.aead.Seal(out, nonce, plain, data)
}

func (k Keys) open(what string, b, data []byte) ([]byte, KeyID, error) {
	if len(b) < idSize+nonceSize+tagSize {
		return nil, KeyID{}, fmt.Errorf("%s %w", what, ErrTampered)
	}
	id := KeyID(b[:idSize])
	aead, ok := k.find(id)
	if !ok {
		return nil, id, fmt.Errorf("%s is sealed with key %s: %w", what, id, ErrNotOurKey)
	}
	plain, err := aead.Open(nil, b[idSize:idSize+nonceSize], b[idSize+nonceSize:], data)
	if err != nil {
		return nil, id, fmt.Errorf("%s %w", what, ErrTampered)
	}
	return plain, id, nil
}
