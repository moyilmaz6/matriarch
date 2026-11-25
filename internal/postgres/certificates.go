package postgres

import (
	"context"
	"time"

	"github.com/moyilmaz6/matriarch/internal/authority"
)

const certificatesEvery = 5 * time.Second

// KeepCertificates reloads a running Postgres when the member's certificate files change, until ctx ends.
func (p *Postgres) KeepCertificates(ctx context.Context) error {
	seen, _ := authority.ReadDir(p.cfg.TLS)
	var failed authority.Issued
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(certificatesEvery):
		}
		current, err := authority.ReadDir(p.cfg.TLS)
		if err != nil || current.Equal(seen) {
			continue
		}
		up, err := p.running(ctx)
		if err == nil && up {
			_, err = p.run(ctx, command{name: "pg_ctl", args: []string{"reload", "-D", p.cfg.Data}})
		}
		if err != nil {
			if !current.Equal(failed) && ctx.Err() == nil {
				p.log.Warn("the certificate files changed and Postgres could not reload them; tried again", "err", err)
				failed = current
			}
			continue
		}
		seen = current
		if up {
			p.log.Info("the certificate files changed; Postgres reloaded them")
		}
	}
}
