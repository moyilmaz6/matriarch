package controller

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/moyilmaz6/matriarch/internal/kube"
)

// The user's Secrets of a database are read again at most once every secretsEvery, each read within secretsWait.
const (
	secretsEvery = 10 * time.Second
	secretsWait  = 10 * time.Second
)

// Secrets reads the Secrets the user hands one database, its store's credentials, its key and its store's authority, through the API, so a changed Secret is used within secretsEvery.
type Secrets struct {
	kube interface {
		GetSecret(ctx context.Context, name string) (kube.Secret, error)
	}
	mu   sync.Mutex
	read map[string]secretRead
}

type secretRead struct {
	at         time.Time
	data       map[string][]byte
	err        error
	refreshing bool
}

func NewSecrets(k Kubernetes) *Secrets {
	return &Secrets{kube: k, read: map[string]secretRead{}}
}

// Read is the data of the Secret of the name as last read; a Secret that is gone is kube.ErrNotFound, and a read that fails otherwise keeps the last good one. While one caller reads it again, the others get what was read last, never waiting on Kubernetes.
func (s *Secrets) Read(name string) (map[string][]byte, error) {
	if name == "" {
		return nil, fmt.Errorf("no secret named: %w", kube.ErrNotFound)
	}
	s.mu.Lock()
	last, ok := s.read[name]
	now := time.Now()
	if ok && (last.refreshing || now.Sub(last.at) < secretsEvery) {
		s.mu.Unlock()
		return last.data, last.err
	}
	if ok {
		last.refreshing = true
		s.read[name] = last
	}
	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), secretsWait)
	defer cancel()
	secret, err := s.kube.GetSecret(ctx, name)
	switch {
	case err == nil:
		last = secretRead{data: secret.Data}
	case ok && last.err == nil && !errors.Is(err, kube.ErrNotFound):
	default:
		last = secretRead{err: fmt.Errorf("read secret %s: %w", name, err)}
	}
	last.at, last.refreshing = now, false
	s.mu.Lock()
	s.read[name] = last
	s.mu.Unlock()
	return last.data, last.err
}
