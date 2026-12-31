// Package peers carries messages between members over mutual TLS.
package peers

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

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
	silent   silent
	sending  sync.WaitGroup
}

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

func (n *Network) Identify(id cluster.ClusterID) { n.identity.Store(id) }

func (n *Network) address() address {
	id, _ := n.identity.Load().(cluster.ClusterID)
	return address{name: n.cfg.Name, identity: id}
}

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

func (n *Network) Wait() { n.sending.Wait() }

func (n *Network) Ask(ctx context.Context, to []string, message cluster.Message) []cluster.Answer {
	return n.AskUntil(ctx, to, message, func([]cluster.Answer) bool { return false })
}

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
			n.heard(address, err)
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

type silent struct {
	mu   sync.Mutex
	said map[string][]string
}

func (n *Network) heard(from string, err error) {
	if errors.Is(err, context.Canceled) {
		return
	}
	n.silent.mu.Lock()
	defer n.silent.mu.Unlock()
	said, silent := n.silent.said[from]
	if err == nil {
		if silent {
			delete(n.silent.said, from)
			n.log.Info("answers again", "from", from)
		}
		return
	}
	why := cause(err)
	if slices.Contains(said, why) {
		return
	}
	if n.silent.said == nil {
		n.silent.said = map[string][]string{}
	}
	n.silent.said[from] = append(said, why)
	n.log.Info("no answer", "from", from, "err", err)
}

func cause(err error) string {
	for inner := errors.Unwrap(err); inner != nil; inner = errors.Unwrap(err) {
		err = inner
	}
	return err.Error()
}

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
