// Package disk is what a member remembers beside its data directory: its identity, its vote and the other members' addresses.
package disk

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sync"

	"github.com/moyilmaz6/matriarch/internal/atomicfile"
	"github.com/moyilmaz6/matriarch/internal/cluster"
)

const (
	memberFile    = "member"
	addressesFile = "addresses"
	rewindingFile = "rewinding"
)

var (
	ErrDamaged     = errors.New("disk is damaged")
	ErrVoteRefused = errors.New("vote memory refused")
)

type Disk struct {
	dir string
	log *slog.Logger
	mu  sync.Mutex
}

func New(dir string, log *slog.Logger) *Disk {
	return &Disk{dir: dir, log: log.With("component", "disk")}
}

type member struct {
	ID   cluster.MemberID   `json:"id"`
	Vote cluster.VoteMemory `json:"vote"`
}

// Open returns the identity on the disk, giving an empty disk a new unique one.
func (d *Disk) Open(ctx context.Context) (cluster.MemberID, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	m, err := d.readMember()
	if err == nil {
		return m.ID, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	if _, err := os.Stat(d.path(addressesFile)); err == nil {
		return "", fmt.Errorf("%w: addresses without an identity", ErrDamaged)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return "", fmt.Errorf("open disk: %w", err)
	}
	id, err := newID()
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(d.dir, 0o700); err != nil {
		return "", fmt.Errorf("open disk: %w", err)
	}
	if err := d.write(memberFile, member{ID: id}); err != nil {
		return "", err
	}
	return id, nil
}

func (d *Disk) Vote(ctx context.Context) (cluster.VoteMemory, error) {
	if err := ctx.Err(); err != nil {
		return cluster.VoteMemory{}, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	m, err := d.mustReadMember()
	return m.Vote, err
}

// RememberVote returns only once the memory is durable; it is never reset, also across a rebuild.
func (d *Disk) RememberVote(ctx context.Context, memory cluster.VoteMemory) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	m, err := d.mustReadMember()
	if err != nil {
		return err
	}
	if !m.Vote.Permits(memory) {
		return fmt.Errorf("%w: from %+v to %+v", ErrVoteRefused, m.Vote, memory)
	}
	m.Vote = memory
	return d.write(memberFile, m)
}

// Addresses is a cache: a missing or damaged file reads as empty.
func (d *Disk) Addresses(ctx context.Context) (map[cluster.MemberID]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	var addresses map[cluster.MemberID]string
	err := d.read(addressesFile, &addresses)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		d.log.Warn("known addresses unreadable, starting without them", "err", err)
	}
	if err != nil || addresses == nil {
		return map[cluster.MemberID]string{}, nil
	}
	return addresses, nil
}

func (d *Disk) RememberAddresses(ctx context.Context, addresses map[cluster.MemberID]string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, err := d.mustReadMember(); err != nil {
		return err
	}
	return d.write(addressesFile, addresses)
}

func (d *Disk) Marked(ctx context.Context) (cluster.Log, bool, error) {
	if err := ctx.Err(); err != nil {
		return cluster.Log{}, false, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	var kept cluster.Log
	err := d.read(rewindingFile, &kept)
	if errors.Is(err, fs.ErrNotExist) {
		return cluster.Log{}, false, nil
	}
	if err != nil {
		return cluster.Log{}, false, err
	}
	return kept, true, nil
}

func (d *Disk) Mark(ctx context.Context, kept cluster.Log) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, err := d.mustReadMember(); err != nil {
		return err
	}
	return d.write(rewindingFile, kept)
}

func (d *Disk) Unmark(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := os.Remove(d.path(rewindingFile)); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("unmark: %w", err)
	}
	return atomicfile.SyncDir(d.dir)
}

func (d *Disk) path(name string) string { return filepath.Join(d.dir, name) }

func (d *Disk) readMember() (member, error) {
	var m member
	if err := d.read(memberFile, &m); err != nil {
		return member{}, err
	}
	if m.ID == "" {
		return member{}, fmt.Errorf("%w: %s has no identity", ErrDamaged, memberFile)
	}
	return m, nil
}

func (d *Disk) mustReadMember() (member, error) {
	m, err := d.readMember()
	if errors.Is(err, fs.ErrNotExist) {
		return member{}, fmt.Errorf("%w: %s is missing", ErrDamaged, memberFile)
	}
	return m, err
}

// read wraps fs.ErrNotExist only when the file is absent and ErrDamaged for any other damage.
func (d *Disk) read(name string, into any) error {
	data, err := os.ReadFile(d.path(name))
	if err != nil {
		return fmt.Errorf("read %s: %w", name, err)
	}
	sum, body, ok := bytes.Cut(data, []byte("\n"))
	if !ok || checksum(body) != string(sum) {
		return fmt.Errorf("%w: %s fails its checksum", ErrDamaged, name)
	}
	if err := json.Unmarshal(body, into); err != nil {
		return fmt.Errorf("%w: %s: %v", ErrDamaged, name, err)
	}
	return nil
}

func (d *Disk) write(name string, value any) error {
	body, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	data := append([]byte(checksum(body)+"\n"), body...)
	if err := atomicfile.Write(d.path(name), bytes.NewReader(data), 0o600); err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	return nil
}

func checksum(body []byte) string { return fmt.Sprintf("%08x", crc32.ChecksumIEEE(body)) }

func newID() (cluster.MemberID, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("new identity: %w", err)
	}
	return cluster.MemberID(hex.EncodeToString(b)), nil
}
