package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/internal/chain"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/founding"
	"github.com/moyilmaz6/matriarch/internal/housekeeping"
	"github.com/moyilmaz6/matriarch/internal/rendered"
)

// looked is what a cluster saw in its last round.
type looked struct {
	view  housekeeping.View
	disks []founding.Disk
	whole bool
}

// half is how far an upgrade that is being built follows a database.
func (l looked) half(follows cluster.ClusterID) cluster.Half {
	p := l.view.Primary
	if p == nil || p.Applied == 0 || p.Follows.Cluster != follows {
		return cluster.Half{}
	}
	return cluster.Half{Cluster: p.Status.Cluster, History: cluster.History{Term: p.Follows.Term, End: p.Applied}}
}

// pause is since when the answer to one question stands in the file, and what was last said about it. An operator that restarts waits again.
type pause struct {
	question string
	since    time.Time
	said     string
}

// recovery is what the answer in the file does in this round.
type recovery struct {
	asks, note string
	lost       []cluster.MemberID
	ended      bool
}

// passed is when an answer that fits takes effect, and whether it does now.
func (c *Controller) passed(u config.Config, question string, now time.Time) (time.Time, bool) {
	if c.pause.question != question || c.pause.since.IsZero() {
		c.pause = pause{question: question, since: now}
	}
	at := c.pause.since.Add(u.Timing.RecoverAfter.Duration)
	return at, !now.Before(at)
}

func counts(question string, at time.Time, does string) string {
	return fmt.Sprintf("Question %s is answered. At %s %s. To cancel before then, remove the lines under recover.", question, at.UTC().Format(time.RFC3339), does)
}

func (c *Controller) recovery(ctx context.Context, u config.Config, given founding.Given, at line, now time.Time) (recovery, error) {
	idle := func(why string) recovery {
		c.pause = pause{}
		return recovery{note: strings.TrimSpace(why + " " + founding.Question{}.Hear(false, given))}
	}
	if given.Question != c.pause.question {
		c.pause = pause{}
	}
	if u.Replicas() || len(at.chain) == 0 {
		return idle(""), nil
	}
	name, current := c.handed(u).Name, at.chain[len(at.chain)-1]
	n := at.current(name)
	run := c.run(config.ClusterName(name, n))
	switch {
	case run == nil || run.looked == nil:
		return recovery{}, nil
	case run.looked.whole && run.looked.view.Cluster == current.Cluster && len(run.looked.view.Primary.Status.CannotRewind) == 0:
		return idle(""), nil
	}
	place, left := at.records.State(at.chain), at.records.Left(at.chain)
	stored, err := c.store.Stored(ctx, left)
	if err != nil {
		return recovery{}, err
	}
	day := founding.Day{Place: place, Left: left, Stored: stored, Disks: run.looked.disks, Serving: run.looked.view.Serving()}
	if v := run.looked.view; v.Cluster == current.Cluster {
		day.Members = v.Membership
		if v.Primary != nil {
			day.Unrepaired, day.Retired = v.Primary.Status.CannotRewind, v.Primary.Retired
		}
	}
	for _, r := range c.runs {
		if r.looked != nil && left.Half.Cluster == "" {
			left.Half = r.looked.half(left.Last.Cluster)
		}
	}
	day.Left = left
	from := slices.IndexFunc(at.chain, func(b cluster.Identity) bool { return b.Cluster == left.Last.Cluster })
	if from < 0 {
		return idle(""), nil
	}
	home := at.number(name, at.chain[from])
	if place.Rebuild.Empty() && home != n {
		day.Away = true
		if r := c.run(config.ClusterName(name, home)); r != nil && r.looked != nil {
			day.Beside = r.looked.disks
		}
	}
	q, asks, why := founding.Ask(day)
	switch {
	case q.Early && c.pause.said != "":
		return recovery{asks: c.pause.said}, nil
	case q.Early && !at.rebuilds():
		return recovery{note: why}, nil
	}
	if !asks && at.rebuilds() {
		a := place.Rebuild.Answer
		if given.Question == a.Question {
			given = founding.Given{}
		}
		return idle(strings.TrimSpace(fmt.Sprintf("The database is rebuilt as %s answered to question %s, and that cannot be cancelled any more. %s", a.By, a.Question, why))), nil
	}
	if !asks {
		return idle(why), nil
	}
	hear := q.Hear(true, given)
	if given.Empty() || hear != "" {
		c.pause = pause{question: given.Question, said: strings.TrimSpace(q.String() + " " + hear)}
		return recovery{asks: c.pause.said}, nil
	}
	takes, passed := c.passed(u, q.Code(), now)
	switch {
	case !passed:
		c.pause.said = counts(q.Code(), takes, q.Does())
		return recovery{asks: c.pause.said}, nil
	case !q.Rebuilds:
		return recovery{asks: fmt.Sprintf("Question %s is answered: %s.", q.Code(), q.Does()), lost: q.Missing}, nil
	}
	err = c.store.Stop(ctx, cluster.Stopped{
		Cluster: current.Cluster, History: q.Source.Reached(), HandedTo: after(current.Cluster),
		Answer: cluster.LossAnswer{Question: q.Code(), Lost: q.Missing, By: given.By, Name: config.ClusterName(name, home), Waits: q.Waits},
	})
	if err != nil && !errors.Is(err, cluster.ErrTaken) {
		return recovery{asks: fmt.Sprintf("%s The answer cannot be kept yet: %v.", q, err)}, nil
	}
	c.pause = pause{}
	return recovery{ended: true}, nil
}

// after names the database that comes after one that was lost, the same however often its end is tried.
func after(id cluster.ClusterID) cluster.ClusterID {
	sum := sha256.Sum256([]byte(id))
	return cluster.ClusterID(hex.EncodeToString(sum[:])[:32])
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
