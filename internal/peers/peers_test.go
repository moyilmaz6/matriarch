package peers

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// Two clusters of one endpoint share a name, so only the identity keeps one from acting on the other's messages.
func TestAMessageAddressedToAnotherClusterIsRefused(t *testing.T) {
	cases := []struct {
		what    string
		sender  address
		ours    cluster.ClusterID
		refused bool
	}{
		{"both identities known and differ", address{"db", "c-2"}, "c-1", true},
		{"both identities known and equal", address{"db", "c-1"}, "c-1", false},
		{"the sender knows none", address{"db", ""}, "c-1", false},
		{"the receiver knows none", address{"db", "c-2"}, "", false},
		{"another name", address{"other", "c-1"}, "c-1", true},
		{"another name, no identity", address{"other", ""}, "", true},
	}
	for _, c := range cases {
		t.Run("request: "+c.what, func(t *testing.T) {
			n := testNetwork(c.ours)
			env, err := c.sender.seal(cluster.Status{Member: "m-2"})
			if err != nil {
				t.Fatal(err)
			}
			body, _ := json.Marshal(env)
			w := httptest.NewRecorder()
			n.receive(w, httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body)))
			if refused := w.Code == http.StatusForbidden; refused != c.refused {
				t.Fatalf("answered %d, refused %v, want refused %v", w.Code, refused, c.refused)
			}
		})
		t.Run("answer: "+c.what, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				out, _ := c.sender.seal(cluster.VoteAnswer{From: "m-2", Term: 1, Yes: true})
				json.NewEncoder(w).Encode(out)
			}))
			defer srv.Close()
			host, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
			n := testNetwork(c.ours)
			n.client = &client{http: srv.Client(), port: port}
			env, err := n.address().seal(cluster.VoteRequest{})
			if err != nil {
				t.Fatal(err)
			}
			answer, err := n.ask(context.Background(), host, env)
			if err != nil {
				t.Fatal(err)
			}
			if refused := answer == nil; refused != c.refused {
				t.Fatalf("dropped %v, want dropped %v", refused, c.refused)
			}
		})
	}
}

func testNetwork(identity cluster.ClusterID) *Network {
	n, err := New(Config{Name: "db", TLS: &tls.Config{}}, slog.New(slog.DiscardHandler))
	if err != nil {
		panic(err)
	}
	if identity != "" {
		n.Identify(identity)
	}
	return n
}
