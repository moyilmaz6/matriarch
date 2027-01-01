package controller

import (
	"context"
	"errors"
	"fmt"
	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/internal/chain"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/founding"
	"github.com/moyilmaz6/matriarch/internal/rendered"
	"slices"
	"strings"
	"time"
)

// nameBirths gives a birth of v0.2.6 the name of its cluster, which it does not say; the mark it was claimed under tells it.
func nameBirths(u config.Config, births map[string]cluster.Identity, clusters map[int]objects) {
	highest := 1
	for n := range clusters {
		highest = max(highest, n)
	}
	for _, b := range births {
		if n, ok := number(u.Name, b.Name); ok {
			highest = max(highest, n)
		}
	}
	for n := 2; n <= highest+len(births); n++ {
		mark := foundingMark(u, n)
		if b, has := births[mark]; has && b.Name == "" {
			b.Name = config.ClusterName(u.Name, n)
			births[mark] = b
		}
	}
	for mark, b := range births {
		if b.Name == "" && !b.Empty() {
			b.Name = u.Name
			births[mark] = b
		}
	}
}

// keepRecovery leaves the lines of an old recovery where they are, because the pods of v0.2.6 find their database by them.
func keepRecovery(r *rendered.Config, last rendered.Config) {
	if !last.Recover.Empty() {
		r.New, r.Recover = last.New, last.Recover
		r.Archive.RestoreFrom, r.Archive.RestoreUntil = last.Archive.RestoreFrom, last.Archive.RestoreUntil
	}
}

// restores drops restore lines that say nothing any more: what an older version was told to recover from.
func restores(u config.Config, name string, last rendered.Config, at line) (config.Config, error) {
	if u.Replicas() || u.Name != name || at.serving != 1 {
		return u, nil
	}
	plain := u
	plain.Archive.RestoreFrom, plain.Archive.RestoreUntil = nil, config.Time{}
	inert := func(from []string, until config.Time) bool {
		return until.IsZero() && slices.ContainsFunc(from, func(folder string) bool {
			_, id, _ := cluster.FolderOf(folder)
			return chain.Includes(at.chain, id)
		})
	}
	_, claimed := at.records.Births[foundingMark(u, 1)]
	switch {
	case !claimed && inert(u.Archive.RestoreFrom, u.Archive.RestoreUntil):
		return plain, nil
	case last.Name != "" && !inert(last.Archive.RestoreFrom, last.Archive.RestoreUntil) && rendered.FoundingMark(last) != foundingMark(u, 1):
		return u, fmt.Errorf("%w: archive.restoreFrom and archive.restoreUntil are the lines the database was founded under: they stay as they are", config.ErrInvalid)
	case !claimed && len(at.chain) > 0 && len(u.Archive.RestoreFrom) > 0:
		return u, fmt.Errorf("%w: the storage already holds a database named %s, and a restore makes a new one: give it a new name", config.ErrInvalid, u.EndpointName())
	}
	return u, nil
}

// ambiguous asks a person which database is the current one, where the storage of v0.2.6 cannot tell.
func (c *Controller) ambiguous(ctx context.Context, u config.Config, fingerprint string, err error) error {
	var a *cluster.Ambiguous
	if !errors.As(err, &a) {
		return err
	}
	lines := make([]string, len(a.Could))
	for i, id := range a.Could {
		code := founding.Code([]any{a.Name, a.After, slices.Sorted(slices.Values(a.Could)), id})
		if u.Recover.Question == code {
			takes, passed := c.passed(u, code, time.Now())
			if !passed {
				c.choose(counts(code, takes, fmt.Sprintf("database %s is the current one for good", id)), fingerprint)
				return nil
			}
			return c.store.Choose(ctx, a, id, cluster.LossAnswer{Question: code, By: u.Recover.By})
		}
		holds, err := c.store.Holds(ctx, id)
		if err != nil {
			return fmt.Errorf("read what folder %s holds: %w", id, err)
		}
		lines[i] = fmt.Sprintf(`for %s, which holds the log up to %s: recover: {question: %q, by: "your name"}`, id, time.UnixMicro(int64(holds.ShippedAt)).UTC().Format(time.RFC3339), code)
	}
	c.pause = pause{}
	hear := ""
	if u.Recover.Question != "" {
		hear = fmt.Sprintf(" The lines under recover do nothing: none of these questions is %s.", u.Recover.Question)
	}
	c.choose(fmt.Sprintf("The storage cannot tell which database is the current one: an older version of Matriarch left %d that could be. Nothing changes until you say which. The others stay in the storage and are never used again. Put the line of the right one in the file, with your name: %s.%s", len(a.Could), strings.Join(lines, "; "), hear), fingerprint)
	return nil
}

func (c *Controller) choose(ask, fingerprint string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.choice = ask; ask != "" {
		c.refusal, c.refused = "", fingerprint
	}
}
