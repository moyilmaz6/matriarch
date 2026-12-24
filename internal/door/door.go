// Package door forwards a client's connection, bytes untouched, to the instance that serves writes or reads now.
package door

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"time"
)

const (
	dialTimeout = 2 * time.Second
	firstRetry  = 5 * time.Millisecond
	lastRetry   = time.Second
)

// Door forwards connections, bytes untouched, to the address its target names when a connection arrives.
type Door struct {
	target func() (addr string, ok bool)
	mu     sync.Mutex
	open   map[net.Conn]struct{}
}

func New(target func() (addr string, ok bool)) *Door {
	return &Door{target: target, open: map[net.Conn]struct{}{}}
}

// Serve forwards every connection ln accepts until ctx ends or ln is closed; a failed accept is tried again after a growing pause, and a connection already open keeps its address.
func (d *Door) Serve(ctx context.Context, ln net.Listener) error {
	defer context.AfterFunc(ctx, func() { ln.Close() })()
	var open sync.WaitGroup
	defer open.Wait()
	var retry time.Duration
	for {
		client, err := ln.Accept()
		switch {
		case ctx.Err() != nil:
			return nil
		case errors.Is(err, net.ErrClosed):
			return err
		case err != nil:
			retry = min(max(2*retry, firstRetry), lastRetry)
			select {
			case <-time.After(retry):
			case <-ctx.Done():
				return nil
			}
			continue
		}
		retry = 0
		open.Go(func() { d.forward(ctx, client) })
	}
}

// Drop closes the connections open now; those accepted afterwards are forwarded as before.
func (d *Door) Drop() {
	d.mu.Lock()
	defer d.mu.Unlock()
	for c := range d.open {
		c.Close()
	}
}

func (d *Door) hold(c net.Conn) func() {
	d.mu.Lock()
	d.open[c] = struct{}{}
	d.mu.Unlock()
	return func() {
		d.mu.Lock()
		delete(d.open, c)
		d.mu.Unlock()
	}
}

func (d *Door) forward(ctx context.Context, client net.Conn) {
	defer client.Close()
	defer d.hold(client)()
	addr, ok := d.target()
	if !ok {
		return
	}
	dialer := net.Dialer{Timeout: dialTimeout}
	server, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return
	}
	defer server.Close()
	defer d.hold(server)()
	defer context.AfterFunc(ctx, func() {
		client.Close()
		server.Close()
	})()
	var both sync.WaitGroup
	both.Go(func() { pipe(server, client) })
	pipe(client, server)
	both.Wait()
}

// pipe ends with a half-close when src finished sending, and with both sides closed when the copy failed.
func pipe(dst, src net.Conn) {
	if _, err := io.Copy(dst, src); err != nil {
		dst.Close()
		src.Close()
		return
	}
	if half, ok := dst.(interface{ CloseWrite() error }); ok {
		half.CloseWrite()
	}
}
