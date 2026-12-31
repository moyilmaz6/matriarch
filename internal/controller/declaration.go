package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/internal/founding"
	"github.com/moyilmaz6/matriarch/internal/housekeeping"
	"github.com/moyilmaz6/matriarch/internal/kube"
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
	cutsOff bool
	asks    string
}

func (c *Controller) declaration(ctx context.Context, u config.Config, first objects, now time.Time) (declaration, error) {
	last := first.last
	if u.Replicas() || last.Name == "" || last.Change.Built || sameSet(u.Recover.Lost, last.Recover.Lost) {
		return declaration{runs: u}, c.countFrom(ctx, first, "")
	}
	d := declaration{runs: u}
	d.runs.New, d.runs.Recover = last.New, last.Recover
	d.runs.Archive.RestoreFrom, d.runs.Archive.RestoreUntil = last.Archive.RestoreFrom, last.Archive.RestoreUntil
	if len(u.Recover.Lost) == 0 {
		d.asks = "The rebuild declared in recover.lost has started and cannot be cancelled. Put recover and restore back as they were declared."
		return d, nil
	}
	d.waiting = u
	does := effectUnknown
	if run := c.run(last.Name); run != nil {
		does = run.declaredDoes
	}
	if does == effectNone {
		return d, c.countFrom(ctx, first, "")
	}
	lines, err := json.Marshal([]any{u.Recover, u.Archive.RestoreFrom})
	if err != nil {
		return d, err
	}
	var from time.Time
	counted := effectUnknown
	if at := strings.SplitN(first.cm.Meta.Annotations[AnnotationCountsFrom], " ", 3); len(at) == 3 && at[2] == string(lines) {
		if from, err = time.Parse(time.RFC3339, at[0]); err == nil && !from.After(now) {
			counted = effect(at[1])
		}
	}
	switch {
	case does == effectUnknown && counted == effectUnknown:
		return d, nil
	case does != effectUnknown && does != counted:
		return d, c.countFrom(ctx, first, fmt.Sprintf("%s %s %s", now.UTC().Format(time.RFC3339), does, lines))
	}
	ends := from.Add(u.Timing.RecoverAfter.Duration)
	switch {
	case now.Before(ends) && counted == effectRebuild:
		d.asks = fmt.Sprintf("The rebuild declared in recover.lost starts at %s. To cancel it, put recover and restore back as they were.", ends.Format(time.RFC3339))
	case now.Before(ends):
		d.asks = fmt.Sprintf("The members in recover.lost that do not serve are given up at %s. To cancel it, put recover and restore back as they were.", ends.Format(time.RFC3339))
	case does == effectRebuild:
		return declaration{runs: u}, nil
	case does == effectCutOff:
		d.cutsOff = true
	}
	return d, nil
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
