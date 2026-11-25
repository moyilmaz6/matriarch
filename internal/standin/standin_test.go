package standin

import (
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// fakePostgres is one replication connection of the local Postgres on its socket: it answers IDENTIFY_SYSTEM with timeline 1 and flushed, begins the stream, sends the log just below flushed and a keepalive that asks for a reply, sends on reported the flush position of each status it reads, and closes after the second.
func fakePostgres(t *testing.T, conn net.Conn, flushed cluster.Position, reported chan<- cluster.Position) {
	defer conn.Close()
	send := func(kind byte, body []byte) {
		b := binary.BigEndian.AppendUint32([]byte{kind}, uint32(4+len(body)))
		if _, err := conn.Write(append(b, body...)); err != nil {
			t.Error(err)
		}
	}
	read := func() (byte, []byte) {
		var head [5]byte
		if _, err := io.ReadFull(conn, head[:]); err != nil {
			return 0, nil
		}
		body := make([]byte, binary.BigEndian.Uint32(head[1:])-4)
		if _, err := io.ReadFull(conn, body); err != nil {
			return 0, nil
		}
		return head[0], body
	}
	var size [4]byte
	if _, err := io.ReadFull(conn, size[:]); err != nil {
		return
	}
	if _, err := io.ReadFull(conn, make([]byte, binary.BigEndian.Uint32(size[:])-4)); err != nil {
		return
	}
	send('R', binary.BigEndian.AppendUint32(nil, 0))
	send('Z', []byte{'I'})
	read()
	row := binary.BigEndian.AppendUint16(nil, 4)
	for _, v := range []string{"7000000000000000001", "1", flushed.String(), ""} {
		row = append(binary.BigEndian.AppendUint32(row, uint32(len(v))), v...)
	}
	send('D', row)
	send('C', []byte("IDENTIFY_SYSTEM\x00"))
	send('Z', []byte{'I'})
	read()
	send('W', []byte{0, 0, 0})
	data := binary.BigEndian.AppendUint64([]byte{'w'}, uint64(flushed-0x100))
	data = binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(data, uint64(flushed)), 0)
	send('d', append(data, make([]byte, 0x100)...))
	send('d', append(binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64([]byte{'k'}, uint64(flushed)), 0), 1))
	for seen := 0; seen < 2; {
		kind, body := read()
		switch {
		case kind == 0:
			return
		case kind == 'd' && len(body) == 34 && body[0] == 'r':
			reported <- cluster.Position(binary.BigEndian.Uint64(body[9:17]))
			seen++
		}
	}
}

// TestReportsOnlyWhatTheStoreHolds guards the one-instance commit yes: after a reconnect, with Postgres flushed past what the store holds, the stand-in never reports a position the store has not acknowledged.
func TestReportsOnlyWhatTheStoreHolds(t *testing.T) {
	dir, err := os.MkdirTemp("", "standin")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	listener, err := net.Listen("unix", filepath.Join(dir, ".s.PGSQL."+strconv.Itoa(cluster.PostgresPort)))
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	const held = cluster.Position(0x3000)
	fact := func() cluster.Confirmed {
		return cluster.Confirmed{Cluster: "c", History: cluster.History{Term: 1, End: 0x9000}}
	}
	s := New(Config{Socket: dir, Fact: fact}, slog.New(slog.DiscardHandler))
	s.Hold(cluster.History{Term: 1, End: held})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go s.Run(ctx)

	reported := make(chan cluster.Position, 8)
	for _, flushed := range []cluster.Position{0x5000, 0x9000} {
		conn, err := listener.Accept()
		if err != nil {
			t.Fatal(err)
		}
		fakePostgres(t, conn, flushed, reported)
	}
	close(reported)
	n := 0
	for at := range reported {
		n++
		if at > held {
			t.Errorf("reported %s to Postgres; the store holds the log only up to %s", at, held)
		}
	}
	if n != 4 {
		t.Errorf("%d statuses over two connections, want 4", n)
	}
}
