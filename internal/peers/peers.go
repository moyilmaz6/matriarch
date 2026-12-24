// Package peers carries messages between members, and from the controller to them, over mutual TLS.
package peers

import (
	"context"
	"crypto/tls"
	"log/slog"
	"net"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// Config names the cluster every exchange must be addressed to, the port every member listens on, and the name that lists every member, used only to refresh addresses. TLS is mutual and required: both sides present a certificate from the cluster's authority, else the exchange is refused.
type Config struct {
	Name    string
	Port    int
	Members string
	TLS     *tls.Config
}

type Network struct {
	cfg      Config
	identity atomic.Value
	log      *slog.Logger
	client   *client
	incoming chan cluster.Inbound
	refused  refused
	sending  sync.WaitGroup
}

// New refuses a Config without TLS.
func New(cfg Config, log *slog.Logger) (*Network, error) {
	if cfg.TLS == nil {
		return nil, errNoTLS
	}
	if cfg.Port == 0 {
		cfg.Port = cluster.PeersPort
	}
	return &Network{
		cfg:      cfg,
		log:      log.With("component", "peers"),
		client:   newClient(cfg.Port, cfg.TLS),
		incoming: make(chan cluster.Inbound, 16),
	}, nil
}

// Identify sets the cluster identity every exchange is sealed with and, once set, checked against; with none the name alone decides.
func (n *Network) Identify(id cluster.ClusterID) { n.identity.Store(id) }

func (n *Network) address() address {
	id, _ := n.identity.Load().(cluster.ClusterID)
	return address{name: n.cfg.Name, identity: id}
}

// Resolve looks the name up; it returns nothing when the name cannot be resolved, which is never fatal.
func (n *Network) Resolve(ctx context.Context) []string {
	if n.cfg.Members == "" {
		return nil
	}
	hosts, err := net.DefaultResolver.LookupHost(ctx, n.cfg.Members)
	if err != nil {
		n.log.Debug("lookup failed", "name", n.cfg.Members, "err", err)
		return nil
	}
	slices.Sort(hosts)
	return hosts
}

// Announce sends this member's status to each address without waiting for any answer; Wait waits for what it sent.
func (n *Network) Announce(ctx context.Context, to []string, status cluster.Status) error {
	env, err := n.address().seal(status)
	if err != nil {
		return err
	}
	for _, address := range to {
		n.sending.Go(func() {
			if _, err := n.client.send(context.WithoutCancel(ctx), address, env); err != nil {
				n.log.Debug("announce not delivered", "to", address, "err", err)
			}
		})
	}
	return nil
}

// Wait returns once every announcement under way has arrived or failed, so a member's last word is not lost when its process ends.
func (n *Network) Wait() { n.sending.Wait() }

// Ask sends message to each address and returns the answers that arrived before ctx ended.
func (n *Network) Ask(ctx context.Context, to []string, message cluster.Message) []cluster.Answer {
	return n.AskUntil(ctx, to, message, func([]cluster.Answer) bool { return false })
}

// AskUntil is Ask that returns as soon as the answers are enough.
func (n *Network) AskUntil(ctx context.Context, to []string, message cluster.Message, enough func([]cluster.Answer) bool) []cluster.Answer {
	env, err := n.address().seal(message)
	if err != nil {
		n.log.Error("ask not sent", "err", err)
		return nil
	}
	arrived := make(chan cluster.Answer, len(to))
	for _, address := range to {
		go func() {
			answer, err := n.ask(ctx, address, env)
			if err != nil {
				n.log.Debug("no answer", "from", address, "err", err)
			}
			arrived <- answer
		}()
	}
	var answers []cluster.Answer
	for range to {
		select {
		case a := <-arrived:
			if a == nil {
				continue
			}
			if answers = append(answers, a); enough(answers) {
				return answers
			}
		case <-ctx.Done():
			return answers
		}
	}
	return answers
}

// ask drops an answer addressed to another cluster.
func (n *Network) ask(ctx context.Context, to string, env envelope) (cluster.Answer, error) {
	out, err := n.client.send(ctx, to, env)
	if err != nil || out == nil {
		return nil, err
	}
	if reason, foreign := n.address().foreign(*out); foreign {
		n.refuse("dropped an answer from another cluster", to, reason)
		return nil, nil
	}
	return out.answer()
}
