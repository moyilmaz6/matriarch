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
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/founding"
	"github.com/moyilmaz6/matriarch/internal/housekeeping"
	"github.com/moyilmaz6/matriarch/internal/report"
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

func (c *Controller) recovery(ctx context.Context, u config.Config, at line, now time.Time) (recovery, error) {
	given := u.Recover
	idle := func(why string) recovery {
		c.pause = pause{}
		return recovery{note: strings.TrimSpace(why + " " + report.Hear(founding.Question{}, false, given))}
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
	home := numberOf(name, at.chain[from])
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
			given = config.Recover{}
		}
		return idle(strings.TrimSpace(fmt.Sprintf("The database is rebuilt as %s answered to question %s, and that cannot be cancelled any more. %s", a.By, a.Question, why))), nil
	}
	if !asks {
		return idle(why), nil
	}
	hear := report.Hear(q, true, given)
	if given.Empty() || hear != "" {
		c.pause = pause{question: given.Question, said: strings.TrimSpace(report.Question(q) + " " + hear)}
		return recovery{asks: c.pause.said}, nil
	}
	takes, passed := c.passed(u, q.Code(), now)
	switch {
	case !passed:
		c.pause.said = counts(q.Code(), takes, report.Does(q))
		return recovery{asks: c.pause.said}, nil
	case !q.Rebuilds:
		return recovery{asks: fmt.Sprintf("Question %s is answered: %s.", q.Code(), report.Does(q)), lost: q.Missing}, nil
	}
	err = c.store.Stop(ctx, cluster.Stopped{
		Cluster: current.Cluster, History: q.Source.Reached(), HandedTo: after(current.Cluster),
		Answer: cluster.LossAnswer{Question: q.Code(), Lost: q.Missing, By: given.By, Name: config.ClusterName(name, home), Waits: q.Waits},
	})
	if err != nil && !errors.Is(err, cluster.ErrTaken) {
		return recovery{asks: fmt.Sprintf("%s The answer cannot be kept yet: %v.", report.Question(q), err)}, nil
	}
	c.pause = pause{}
	return recovery{ended: true}, nil
}

// after names the database that comes after one that was lost, the same however often its end is tried.
func after(id cluster.ClusterID) cluster.ClusterID {
	sum := sha256.Sum256([]byte(id))
	return cluster.ClusterID(hex.EncodeToString(sum[:])[:32])
}
