package standin

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

const (
	protocol   = 3 << 16
	maxMessage = 1 << 30
)

// postgresEpoch is where Postgres counts its clock from.
var postgresEpoch = time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)

// message is one message of the wire protocol: its kind and its body.
type message struct {
	kind byte
	body []byte
}

// wire is Postgres's frontend and backend protocol, as much of it as a physical standby speaks.
type wire struct {
	conn net.Conn
	in   *bufio.Reader
}

func newWire(conn net.Conn) *wire { return &wire{conn: conn, in: bufio.NewReader(conn)} }

func (w *wire) read() (message, error) {
	var head [5]byte
	if _, err := io.ReadFull(w.in, head[:]); err != nil {
		return message{}, err
	}
	n := binary.BigEndian.Uint32(head[1:])
	if n < 4 || n > maxMessage {
		return message{}, fmt.Errorf("a message of %d bytes", n)
	}
	body := make([]byte, n-4)
	if _, err := io.ReadFull(w.in, body); err != nil {
		return message{}, err
	}
	return message{kind: head[0], body: body}, nil
}

func (w *wire) send(kind byte, body []byte) error {
	b := make([]byte, 0, 5+len(body))
	b = append(b, kind)
	b = binary.BigEndian.AppendUint32(b, uint32(4+len(body)))
	_, err := w.conn.Write(append(b, body...))
	return err
}

// startup opens the session and reads until Postgres is ready for a query; only the socket's peer authentication, which asks nothing, is answered.
func (w *wire) startup(params [][2]string) error {
	body := binary.BigEndian.AppendUint32(nil, protocol)
	for _, p := range params {
		body = append(append(append(append(body, p[0]...), 0), p[1]...), 0)
	}
	body = append(body, 0)
	b := binary.BigEndian.AppendUint32(nil, uint32(4+len(body)))
	if _, err := w.conn.Write(append(b, body...)); err != nil {
		return err
	}
	for {
		m, err := w.read()
		if err != nil {
			return err
		}
		switch m.kind {
		case 'R':
			if len(m.body) < 4 || binary.BigEndian.Uint32(m.body) != 0 {
				return errors.New("postgres asks the stand-in to authenticate; the socket's peer authentication is expected")
			}
		case 'E':
			return serverError(m.body)
		case 'Z':
			return nil
		}
	}
}

// query runs one simple query and returns the first row it gives, each value as text.
func (w *wire) query(sql string) ([]string, error) {
	if err := w.send('Q', append([]byte(sql), 0)); err != nil {
		return nil, err
	}
	var row []string
	var failed error
	for {
		m, err := w.read()
		if err != nil {
			return nil, err
		}
		switch m.kind {
		case 'D':
			if row == nil {
				row, err = dataRow(m.body)
				if err != nil {
					return nil, err
				}
			}
		case 'E':
			failed = serverError(m.body)
		case 'Z':
			return row, failed
		}
	}
}

// identify asks Postgres for its timeline and how far its log is flushed.
func (w *wire) identify() (uint32, cluster.Position, error) {
	row, err := w.query("IDENTIFY_SYSTEM")
	if err != nil {
		return 0, 0, fmt.Errorf("identify the system: %w", err)
	}
	if len(row) < 3 {
		return 0, 0, fmt.Errorf("identify the system: %d values, not 4", len(row))
	}
	timeline, err := strconv.ParseUint(row[1], 10, 32)
	if err != nil {
		return 0, 0, fmt.Errorf("identify the system: timeline %q: %w", row[1], err)
	}
	flushed, err := cluster.ParsePosition(row[2])
	if err != nil {
		return 0, 0, fmt.Errorf("identify the system: %w", err)
	}
	return uint32(timeline), flushed, nil
}

// startReplication starts the physical stream at from on timeline and waits for Postgres to begin it.
func (w *wire) startReplication(from cluster.Position, timeline uint32) error {
	if err := w.send('Q', fmt.Appendf(nil, "START_REPLICATION PHYSICAL %s TIMELINE %d\x00", from, timeline)); err != nil {
		return err
	}
	for {
		m, err := w.read()
		if err != nil {
			return err
		}
		switch m.kind {
		case 'W':
			return nil
		case 'E':
			return fmt.Errorf("start replication: %w", serverError(m.body))
		}
	}
}

// status reports held as written, flushed and applied.
func (w *wire) status(held cluster.Position) error {
	b := []byte{'r'}
	for range 3 {
		b = binary.BigEndian.AppendUint64(b, uint64(held))
	}
	b = binary.BigEndian.AppendUint64(b, uint64(time.Since(postgresEpoch).Microseconds()))
	return w.send('d', append(b, 0))
}

func dataRow(body []byte) ([]string, error) {
	if len(body) < 2 {
		return nil, errors.New("a short data row")
	}
	n, rest := int(binary.BigEndian.Uint16(body)), body[2:]
	row := make([]string, 0, n)
	for range n {
		if len(rest) < 4 {
			return nil, errors.New("a short data row")
		}
		size := int32(binary.BigEndian.Uint32(rest))
		rest = rest[4:]
		if size < 0 {
			row = append(row, "")
			continue
		}
		if int(size) > len(rest) {
			return nil, errors.New("a short data row")
		}
		row = append(row, string(rest[:size]))
		rest = rest[size:]
	}
	return row, nil
}

// serverError is Postgres's own words for an error: its severity and message.
func serverError(body []byte) error {
	fields := map[byte]string{}
	for len(body) > 1 {
		end := bytes.IndexByte(body[1:], 0)
		if end < 0 {
			break
		}
		fields[body[0]] = string(body[1 : 1+end])
		body = body[2+end:]
	}
	return fmt.Errorf("%s: %s", fields['S'], fields['M'])
}

func be64(b []byte) uint64 { return binary.BigEndian.Uint64(b) }
