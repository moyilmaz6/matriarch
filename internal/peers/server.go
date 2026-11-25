package peers

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

const maxBody = 1 << 20

// Serve receives messages from the other members and the controller until ctx ends.
func (n *Network) Serve(ctx context.Context) error {
	ln, err := net.Listen("tcp", net.JoinHostPort("", strconv.Itoa(n.cfg.Port)))
	if err != nil {
		return fmt.Errorf("listen on port %d: %w", n.cfg.Port, err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+path, n.receive)
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ErrorLog:          log.New(serverLog{n}, "", 0),
	}
	failed := make(chan error, 1)
	go func() { failed <- srv.Serve(tls.NewListener(ln, n.cfg.TLS)) }()
	select {
	case err := <-failed:
		return fmt.Errorf("serve: %w", err)
	case <-ctx.Done():
	}
	closing, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := srv.Shutdown(closing); err != nil {
		return srv.Close()
	}
	return nil
}

func (n *Network) Incoming() <-chan cluster.Inbound { return n.incoming }

func (n *Network) receive(w http.ResponseWriter, r *http.Request) {
	var in envelope
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody)).Decode(&in); err != nil {
		http.Error(w, "bad envelope", http.StatusBadRequest)
		return
	}
	if reason, foreign := n.address().foreign(in); foreign {
		n.refuse("refused a message from another cluster", r.RemoteAddr, reason)
		http.Error(w, "another cluster", http.StatusForbidden)
		return
	}
	message, err := in.message()
	if err != nil {
		http.Error(w, "bad message", http.StatusBadRequest)
		return
	}
	replies := make(chan cluster.Answer, 1)
	var once sync.Once
	inbound := cluster.Inbound{Message: message, Reply: func(a cluster.Answer) { once.Do(func() { replies <- a }) }}
	select {
	case n.incoming <- inbound:
	default:
		http.Error(w, "busy", http.StatusServiceUnavailable)
		return
	}
	if _, hearsay := message.(cluster.Status); hearsay {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	select {
	case answer := <-replies:
		out, err := n.address().seal(answer)
		if err != nil {
			http.Error(w, "bad answer", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(out); err != nil {
			n.log.Debug("answer not delivered", "err", err)
		}
	case <-r.Context().Done():
	}
}

// refused is the last refusal said: a stranger that keeps trying is said once, and again when the refusal changes.
type refused struct {
	mu   sync.Mutex
	last string
}

func (n *Network) refuse(why, from, reason string) {
	if host, _, err := net.SplitHostPort(from); err == nil {
		from = host
	}
	said := why + "\x00" + from + "\x00" + reason
	n.refused.mu.Lock()
	changed := said != n.refused.last
	n.refused.last = said
	n.refused.mu.Unlock()
	if changed {
		n.log.Warn(why, "from", from, "reason", reason)
	}
}

var handshakeFailed = regexp.MustCompile(`^http: TLS handshake error from (\S+): (.*)$`)

// serverLog says the HTTP server's errors; a failed handshake is a stranger refused.
type serverLog struct{ n *Network }

func (s serverLog) Write(p []byte) (int, error) {
	line := strings.TrimSpace(string(p))
	if m := handshakeFailed.FindStringSubmatch(line); m != nil {
		s.n.refuse("refused a connection without the cluster's certificate", m[1], m[2])
	} else {
		s.n.log.Warn(line)
	}
	return len(p), nil
}
