package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/founding"
	"github.com/moyilmaz6/matriarch/internal/housekeeping"
	"github.com/moyilmaz6/matriarch/internal/kube"
	"github.com/moyilmaz6/matriarch/internal/rendered"
)

type effect string

const (
	effectUnknown effect = ""
	effectNone    effect = "none"
	effectCutOff  effect = "cut-off"
	effectRebuild effect = "rebuild"
)

type declaration struct {
	runs    config.Config
	waiting config.Config
	goes    bool
	back    bool
	cutsOff bool
	asks    string
}

type judged struct {
	lines string
	does  effect
}

func (c *Controller) takeJudged() map[string]judged {
	last := map[string]judged{}
	for name, run := range c.runs {
		last[name], run.judged = run.judged, judged{}
	}
	return last
}

func declaredLines(u config.Config) string {
	return strings.Join(slices.Concat([]string{u.Recover.By}, u.Recover.Lost, []string{"from"}, u.Archive.RestoreFrom), " ")
}

func withLines(u config.Config, of rendered.Config) config.Config {
	u.New, u.Recover = of.New, of.Recover
	u.Archive.RestoreFrom, u.Archive.RestoreUntil = of.Archive.RestoreFrom, of.Archive.RestoreUntil
	return u
}

func (o objects) annotated(key, value string) objects {
	cm := *o.cm
	cm.Meta = annotated(cm.Meta, key, value)
	o.cm = &cm
	return o
}

func handsOver(o objects) objects {
	if o.cm == nil {
		return o
	}
	return o.annotated(AnnotationBeforeRecover, o.cm.Data[KeyConfig])
}

func takesBack(o objects, now time.Time) objects {
	spent := fmt.Sprintf("%s %s %s", now.UTC().Format(time.RFC3339Nano), effectNone, declaredLines(o.last.Config))
	o = o.annotated(AnnotationCountsFrom, spent).annotated(AnnotationBeforeRecover, "")
	o.last = o.before
	return o
}

func unclaimed(serving objects, ms marks) bool {
	if serving.n > 1 {
		return serving.last.Change.Built.Recovered == string(ms.folder)
	}
	return !ms.claimed
}

func (c *Controller) declaration(ctx context.Context, u config.Config, serving objects, ms marks, last judged, now time.Time) (declaration, error) {
	first := serving.n <= 1
	handed := !u.Replicas() && len(u.Recover.Lost) > 0 && sameSet(u.Recover.Lost, serving.last.Recover.Lost)
	if handed && serving.before.Name != "" && unclaimed(serving, ms) && last.does == effectNone && last.lines == declaredLines(serving.last.Config) {
		return declaration{runs: withLines(u, serving.before), waiting: u, back: true}, nil
	}
	if u.Replicas() || first && serving.last.Name == "" || sameSet(u.Recover.Lost, serving.last.Recover.Lost) {
		return declaration{runs: u}, c.countFrom(ctx, serving, "")
	}
	d := declaration{runs: withLines(u, serving.last)}
	if len(u.Recover.Lost) == 0 {
		if first || serving.last.Change.Built.Recovered == string(ms.folder) {
			d.asks = "The rebuild declared in recover.lost has started and cannot be cancelled. Put recover and restore back as they were declared."
		}
		return d, nil
	}
	d.waiting = u
	lines := declaredLines(u)
	does := last.does
	if last.lines != lines || serving.cm == nil || ms.stopped {
		does = effectUnknown
	}
	counted, from := countedFrom(serving, lines, now)
	if counted == effectNone && first && ms.claimed && sameIDs(ms.first.Declared, u.Recover.Lost) {
		if live, err := c.live(ctx, ms); err != nil || live {
			return declaration{runs: u}, err
		}
	}
	switch {
	case counted == effectNone && (does == effectRebuild || does == effectCutOff):
		d.asks = "The declaration in recover.lost is not followed, because the cluster has served without it since. If those members are lost now, put recover and restore back as they were, apply, and then declare them again."
		return d, nil
	case counted == effectNone:
		return d, nil
	case does == effectUnknown && counted == effectUnknown:
		return d, c.countFrom(ctx, serving, "")
	case does != effectUnknown && does != counted:
		return d, c.countFrom(ctx, serving, fmt.Sprintf("%s %s %s", now.UTC().Format(time.RFC3339Nano), does, lines))
	}
	ends := from.Add(u.Timing.RecoverAfter.Duration)
	says := ends.Add(time.Second - 1).Truncate(time.Second).Format(time.RFC3339)
	switch {
	case now.Before(ends) && counted == effectRebuild:
		d.asks = fmt.Sprintf("The rebuild declared in recover.lost starts at %s. To cancel it, put recover and restore back as they were.", says)
	case now.Before(ends):
		d.asks = fmt.Sprintf("The members in recover.lost that do not serve are given up at %s. To cancel it, put recover and restore back as they were.", says)
	case does == effectRebuild:
		return declaration{runs: u, goes: true}, nil
	case does == effectCutOff:
		d.cutsOff = true
	}
	return d, nil
}

func (c *Controller) live(ctx context.Context, ms marks) (bool, error) {
	if ms.ended || !ms.tookOver {
		return !ms.ended, nil
	}
	founded, err := c.store.Founded(ctx, ms.first.Cluster)
	if err != nil {
		return false, fmt.Errorf("read the founded marker of folder %s: %w", ms.first.Cluster, err)
	}
	return !founded.Empty(), nil
}

func sameIDs(declared []cluster.MemberID, lost []string) bool {
	ids := make([]string, len(declared))
	for i, id := range declared {
		ids[i] = string(id)
	}
	return sameSet(ids, lost)
}

func countedFrom(serving objects, lines string, now time.Time) (effect, time.Time) {
	if serving.cm == nil {
		return effectUnknown, time.Time{}
	}
	at := strings.SplitN(serving.cm.Meta.Annotations[AnnotationCountsFrom], " ", 3)
	if len(at) < 3 || at[2] != lines {
		return effectUnknown, time.Time{}
	}
	from, err := time.Parse(time.RFC3339Nano, at[0])
	if err != nil || from.After(now) {
		return effectUnknown, time.Time{}
	}
	return effect(at[1]), from
}

func (c *Controller) countFrom(ctx context.Context, first objects, value string) error {
	if first.cm == nil || first.cm.Meta.Annotations[AnnotationCountsFrom] == value {
		return nil
	}
	want := *first.cm
	want.Meta = annotated(want.Meta, AnnotationCountsFrom, value)
	if err := c.kube.UpdateConfigMap(ctx, want); err != nil && !errors.Is(err, kube.ErrConflict) {
		return fmt.Errorf("write when the countdown of recover.lost began: %w", err)
	}
	return nil
}

func whatDeclaredDoes(v housekeeping.View, day badDay, missing bool) effect {
	switch {
	case day.outcome.Verdict == founding.Proceed:
		return effectRebuild
	case slices.ContainsFunc(day.declared, func(d founding.Declaration) bool { return v.Serves(d.Member) }):
		return effectNone
	case missing || v.Primary == nil:
		return effectUnknown
	case slices.ContainsFunc(day.declared, func(d founding.Declaration) bool { return v.Membership.Contains(d.Member) }):
		return effectCutOff
	}
	return effectNone
}
