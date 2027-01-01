package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/moyilmaz6/matriarch/internal/cable"
	"github.com/moyilmaz6/matriarch/internal/cluster"
)

func (p *Postgres) Promote(ctx context.Context, term cluster.Term) error {
	if err := p.held(ctx, func() error { return p.promote(ctx, term) }); err != nil {
		return fmt.Errorf("promote to term %d: %w", term, err)
	}
	return nil
}

func (p *Postgres) promote(ctx context.Context, term cluster.Term) error {
	out, err := p.query(ctx, "SELECT pg_is_in_recovery(), current_setting('synchronous_standby_names');")
	if err != nil {
		return err
	}
	recovery, rule, _ := strings.Cut(out, "|")
	if recovery != "t" {
		return errors.New("already primary")
	}
	if rule == "" {
		return errors.New("no commit rule in force")
	}
	files, own, err := p.ownNumber(ctx)
	if err != nil {
		return err
	}
	control, err := p.control(ctx)
	if err != nil {
		return err
	}
	above, err := p.runsAbove(ctx, control)
	if err != nil {
		return err
	}
	if above {
		if err := p.lowerSettings(control); err != nil {
			return err
		}
	}
	if above || files.historyAbove(own) {
		if files, own, err = p.restartAsStandby(ctx); err != nil {
			return err
		}
	}
	if own >= term {
		return fmt.Errorf("already on history number %d", own)
	}
	for n := own + 1; n < term; n++ {
		if err := p.reserve(files, uint32(n)); err != nil {
			return err
		}
	}
	return p.signalPromotion(ctx)
}

func (p *Postgres) signalPromotion(ctx context.Context) error {
	signalled, err := p.query(ctx, "SELECT pg_promote(false);")
	if err != nil {
		return err
	}
	if signalled != "t" {
		return errors.New("the postmaster could not be signalled to promote")
	}
	return nil
}

func (p *Postgres) reserve(files walFiles, number uint32) error {
	if _, ok := files.histories[number]; ok {
		return nil
	}
	return p.put(cable.StubHistory, "pg_wal", fmt.Sprintf("%08X.history", number))
}

func (p *Postgres) restartAsStandby(ctx context.Context) (walFiles, cluster.Term, error) {
	if err := p.stop(ctx); err != nil {
		return walFiles{}, 0, err
	}
	since := p.logSize()
	if err := p.launch(ctx, false, standbySignal, "*", "", source{}); err != nil {
		return walFiles{}, 0, err
	}
	if err := p.await(ctx, false, since); err != nil {
		return walFiles{}, 0, err
	}
	files, own, err := p.ownNumber(ctx)
	if err != nil {
		return walFiles{}, 0, err
	}
	if files.historyAbove(own) {
		return walFiles{}, 0, fmt.Errorf("a history file above the disk's own number %d stays", own)
	}
	return files, own, nil
}
