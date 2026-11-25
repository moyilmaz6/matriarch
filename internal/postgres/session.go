package postgres

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

// session is one long-lived psql on the local socket; each query's output ends at a sentinel line, and an error ends the session.
type session struct {
	mu       sync.Mutex
	cmd      *exec.Cmd
	in       io.WriteCloser
	lines    chan string
	stderr   *lockedBuffer
	sentinel string
	ending   chan struct{}
	end      sync.Once
	done     chan struct{}
	err      error
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.TrimSpace(b.buf.String())
}

func (p *Postgres) openSession() (*session, error) {
	mark := make([]byte, 16)
	if _, err := rand.Read(mark); err != nil {
		return nil, err
	}
	c := psql(maintenance, "")
	cmd := exec.Command(filepath.Join(p.programs(false), c.name), c.args...)
	cmd.Env = append(os.Environ(), "LC_ALL=C", "PGDATA="+p.cfg.Data, "PGHOST="+p.cfg.Socket,
		"PGPORT="+strconv.Itoa(p.cfg.Port), "PGUSER="+superuser, "PGDATABASE="+maintenance)
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	s := &session{
		cmd: cmd, in: in, lines: make(chan string), stderr: &lockedBuffer{},
		sentinel: "matriarch-" + hex.EncodeToString(mark), ending: make(chan struct{}), done: make(chan struct{}),
	}
	cmd.Stderr = s.stderr
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("psql: %w", err)
	}
	go s.read(out)
	return s, nil
}

func (s *session) read(out io.Reader) {
	scanner := bufio.NewScanner(out)
	scanner.Buffer(make([]byte, 64<<10), 64<<20)
	for scanner.Scan() {
		select {
		case s.lines <- scanner.Text():
		case <-s.ending:
		}
	}
	io.Copy(io.Discard, out)
	s.err = s.cmd.Wait()
	close(s.done)
	close(s.lines)
}

// query sends sql and returns its output; a cancelled ctx ends the session.
func (s *session) query(ctx context.Context, sql string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := io.WriteString(s.in, sql+"\n\\echo "+s.sentinel+"\n"); err != nil {
		return "", s.failed(err)
	}
	var out []string
	for {
		select {
		case line, ok := <-s.lines:
			if !ok {
				return "", s.failed(errors.New("psql ended"))
			}
			if line == s.sentinel {
				return strings.TrimSpace(strings.Join(out, "\n")), nil
			}
			out = append(out, line)
		case <-ctx.Done():
			s.close()
			return "", ctx.Err()
		}
	}
}

func (s *session) failed(err error) error {
	s.close()
	<-s.done
	if s.err != nil {
		err = s.err
	}
	return fmt.Errorf("psql: %w: %s", err, s.stderr.String())
}

// close stops psql; Postgres ends whatever the session held, a backup among it.
func (s *session) close() {
	s.end.Do(func() {
		close(s.ending)
		s.in.Close()
		s.cmd.Process.Kill()
	})
}
