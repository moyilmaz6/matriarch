package member

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/founding"
	"github.com/moyilmaz6/matriarch/internal/safety"
)

var (
	errUnsettled   = errors.New("vote still unsettled after looking again")
	errBusy        = errors.New("a founding or a step that takes longer than a round runs; asked again once it is done")
	errWrongNumber = errors.New("the promotion did not take the history number of its term")
)

const promoteWithin = time.Minute

// Round is one round; while a founding decides, the body leaves Postgres as it is at the end.
func (a *Member) Round(ctx context.Context) error {
	err := a.round(ctx)
	a.body.Hold(a.founding.on)
	return err
}

// round observes, announces and decides: one instance's disk is refused, the founding first, the member lifecycle when the founding says it decides. While a step runs aside it only announces. Each round publishes the confirmed fact: zero while busy or blind, the founding's while it decides, else the commit rule's.
func (a *Member) round(ctx context.Context) error {
	a.refreshTargets(ctx)
	if a.body.Busy() {
		a.body.Confirm(cluster.Confirmed{})
		a.unserve()
		a.announce(ctx)
		return nil
	}
	k, err := a.observe(ctx)
	if err != nil {
		a.body.Confirm(cluster.Confirmed{})
		a.unserve()
		a.announce(ctx)
		return err
	}
	a.known = k
	a.reads.left = false
	defer func() { a.body.SetReady(k.Postgres.Running && !a.founding.on && !a.unread && !a.body.Busy()) }()
	if claimed := a.place.state.Claimed; a.building() && claimed != "" {
		a.peers.Identify(claimed)
	} else if k.Log.Cluster != "" {
		a.peers.Identify(k.Log.Cluster)
	}
	a.forgetAddresses(ctx, k)
	a.identifyServing(k)
	h := a.hearsay(k)
	a.judge(ctx, k, h.PrimaryHeard)
	a.announced = a.status(k, h)
	a.announce(ctx)
	if k.Log.Membership().Size() == 1 && !a.building() {
		a.body.Confirm(cluster.Confirmed{})
		a.founding.on, a.founding.waits = false, ""
		a.refuse("the disk's log names one member: a member never runs one instance's disk, and a cluster never changes its mode; put instances back to 1")
		return nil
	}
	if k.Marked || k.Unreadable {
		a.body.Confirm(cluster.Confirmed{})
		a.founding.on = false
		a.founding.waits = ""
		a.refuse("")
		a.decideOpen(ctx, k)
		if k.Cluster == "" && !a.place.state.Reachable {
			a.readPlace(ctx)
		}
		return a.decide(ctx, safety.Decide(k, h))
	}
	if !a.placeKnown(ctx, k.Log) {
		a.body.Confirm(safety.Confirmed(k))
		a.founding.waits = "reading the place"
		a.body.Wait(a.founding.waits)
		return nil
	}
	if d, ok := a.decideFounding(k, h); ok {
		a.body.Confirm(d.Confirmed)
		a.founding.on = true
		a.newPrimaryRun()
		a.founding.waits = waitsFor(d.Steps)
		a.refuse(whyRefused(d.Steps))
		a.found(ctx, d)
		return nil
	}
	a.founding.on = false
	a.founding.waits = ""
	a.refuse("")
	a.decideOpen(ctx, k)
	a.follow(ctx, k)
	if a.switching.acted {
		a.switching.acted = false
		if k, err = a.observe(ctx); err != nil {
			a.body.Confirm(cluster.Confirmed{})
			return err
		}
		a.known, h = k, a.hearsay(k)
		a.decideOpen(ctx, k)
	}
	a.body.Confirm(safety.Confirmed(k))
	return a.decide(ctx, safety.Decide(k, h))
}

// unserve is a round that does not observe: this member is not ready, does not serve reads and its read door goes to the other members.
func (a *Member) unserve() {
	a.body.SetReady(false)
	a.reads.lag, a.reads.serves = -1, false
	a.announced.ServesReads = false
	a.leaveReads()
}

func (a *Member) refuse(why string) {
	if a.body.Changed("founding refused", why) && why != "" {
		a.log.Error("the founding is refused and needs a human", "why", why)
	}
	a.founding.refused = why
}

func (a *Member) decideFounding(k safety.Knowledge, h safety.Hearsay) (founding.Decision, bool) {
	return founding.Decide(a.foundingKnowledge(k, h))
}

func (a *Member) announce(ctx context.Context) {
	if a.announced.Member == "" {
		return
	}
	if err := a.peers.Announce(ctx, a.names.targets, a.announced); err != nil {
		a.log.Debug("announce failed", "err", err)
	}
}

// observe reads the log before Postgres, so the replicas' flushes it reports are no older than the log's end. A Postgres slower than a silent primary is waited for does not answer.
func (a *Member) observe(ctx context.Context) (safety.Knowledge, error) {
	ctx, cancel := context.WithTimeout(ctx, a.base.Timers.PrimaryLost)
	defer cancel()
	marked := a.mark.on.Load()
	var log cluster.Log
	unreadable := false
	if !marked {
		var err error
		log, err = a.pg.ReadLog(ctx)
		unreadable = errors.Is(err, cluster.ErrUnreadable)
		if err != nil && !unreadable {
			return safety.Knowledge{}, fmt.Errorf("read log: %w", err)
		}
	}
	pg, err := a.pg.Observe(ctx)
	if err != nil {
		return safety.Knowledge{}, fmt.Errorf("observe postgres: %w", err)
	}
	a.exited = a.body.Exited()
	belongs := a.place.state.Identity.Cluster
	if belongs == "" {
		belongs = log.Cluster
	}
	if belongs == "" && marked {
		belongs = a.mark.kept.Cluster
	}
	if belongs == "" && (marked || unreadable) {
		belongs = a.known.Cluster
	}
	if wanted, err := a.cfg.Desired.Wanted(ctx); err == nil {
		a.want(wanted)
	} else if a.wanted.Members == 0 {
		return safety.Knowledge{}, fmt.Errorf("read the member count: %w", err)
	} else {
		a.log.Warn("member count unreadable, keeping the last one", "members", a.wanted.Members, "err", err)
	}
	return safety.Knowledge{
		Self:     a.base.Self,
		Cluster:  belongs,
		Memory:   a.memory,
		Log:      log,
		Postgres: pg,
		Members:  a.wanted.Members,

		Marked:     marked,
		Unreadable: unreadable,
		Kept:       a.mark.kept,

		CannotRewind: a.mark.cannotRewind,

		Closed: a.closedKnowledge(),
	}, nil
}

// want takes what the config asks now; a changed founding forgets the place, so a declaration is decided on the place as it is read after it.
func (a *Member) want(w Wanted) {
	was := a.wanted
	if !w.Stop {
		a.stopping.CallOff()
	}
	if w.Store != was.Store || w.Founding.Kind != was.Founding.Kind || w.Founding.Until != was.Founding.Until || !slices.Equal(w.Founding.Declared, was.Founding.Declared) {
		a.place = place{reading: a.place.reading, asked: a.place.asked + 1}
		a.founding.made = false
	}
	a.wanted = w
}

func (a *Member) refreshTargets(ctx context.Context) {
	targets := slices.Clone(a.names.resolved)
	for _, known := range a.addresses {
		targets = append(targets, known.host)
	}
	slices.Sort(targets)
	a.names.targets = slices.DeleteFunc(slices.Compact(targets), func(t string) bool { return t == a.base.Address })
	if a.names.resolving {
		return
	}
	a.names.resolving = true
	go func() {
		resolve, cancel := a.body.WithinRound(ctx)
		defer cancel()
		resolved := a.peers.Resolve(resolve)
		a.body.Deliver(ctx, func() { a.names.resolving, a.names.resolved = false, resolved })
	}()
}

func (a *Member) learnAddress(ctx context.Context, s cluster.Status) {
	if s.Member == a.base.Self || s.Address == "" {
		return
	}
	known := a.addresses[s.Member]
	a.addresses[s.Member] = address{host: s.Address, heard: a.clock.Now()}
	if known.host != s.Address {
		a.rememberAddresses(ctx)
	}
}

// forgetAddresses drops the address of an instance the membership does not hold once it is not heard for ReplaceAfter.
func (a *Member) forgetAddresses(ctx context.Context, k safety.Knowledge) {
	if k.Marked || k.Unreadable || k.Log.Empty() {
		return
	}
	members, now, known := k.Log.Membership(), a.clock.Now(), len(a.addresses)
	maps.DeleteFunc(a.addresses, func(id cluster.MemberID, ad address) bool {
		return !members.Contains(id) && now.Sub(ad.heard) >= a.cfg.Timers.ReplaceAfter
	})
	if len(a.addresses) < known {
		a.rememberAddresses(ctx)
	}
}

func (a *Member) rememberAddresses(ctx context.Context) {
	hosts := make(map[cluster.MemberID]string, len(a.addresses))
	for id, known := range a.addresses {
		hosts[id] = known.host
	}
	if err := a.disk.RememberAddresses(ctx, hosts); err != nil {
		a.log.Warn("remember addresses failed", "err", err)
	}
}

func (a *Member) hearsay(k safety.Knowledge) safety.Hearsay {
	now := a.clock.Now()
	var peers []cluster.Status
	for id, h := range a.heard {
		if now.Sub(h.at) >= a.base.Timers.PrimaryLost {
			delete(a.heard, id)
			continue
		}
		peers = append(peers, h.status)
		if h.status.Role == cluster.Primary && h.status.Term >= k.Memory.Term && a.primary.newer(h.at, h.status.Term) {
			a.primary.count(h.at, id, h.status.Term)
		}
	}
	slices.SortFunc(peers, func(x, y cluster.Status) int { return strings.Compare(string(x.Member), string(y.Member)) })
	if h, ok := a.heard[a.primary.from]; ok && h.status.Role != cluster.Primary && h.status.Term >= a.primary.term && h.at.After(a.primary.seen) {
		a.primary.ended = h.at
	}
	switch upstream := a.memberAt(k.Postgres.Following); {
	case k.Postgres.Primary:
		a.primary.count(now, a.base.Self, a.memory.Term)
	case k.Postgres.Streaming && !a.leadsNoMore(upstream):
		a.primary.count(now, upstream, a.heard[upstream].status.Term)
	}
	a.noteWrite(k)
	a.noteReads()
	return safety.Hearsay{Peers: peers, PrimaryHeard: a.primaryHeard(k, now)}
}

// primaryHeard waits for the member a handover in force names: the others count the primary as heard for HandoverWait after it last led, whatever it says since.
func (a *Member) primaryHeard(k safety.Knowledge, now time.Time) bool {
	if to := k.Log.HandedTo(); to != "" && to != a.base.Self {
		return now.Sub(a.primary.seen) < a.cfg.Timers.HandoverWait
	}
	return a.primary.seen.After(a.primary.ended) && now.Sub(a.primary.seen) < a.base.Timers.PrimaryLost
}

func (a *Member) leadsNoMore(m cluster.MemberID) bool {
	h, ok := a.heard[m]
	return ok && h.status.Role != cluster.Primary
}

func (a *Member) memberAt(address string) cluster.MemberID {
	if address == "" {
		return ""
	}
	for id, h := range a.heard {
		if h.status.Address == address {
			return id
		}
	}
	return ""
}

// status never says Primary while a step runs aside.
func (a *Member) status(k safety.Knowledge, h safety.Hearsay) cluster.Status {
	role := cluster.Standby
	cl := k.Log.Cluster
	lost := k.Marked || k.Unreadable
	if lost {
		cl = k.Cluster
	}
	if !lost && k.Postgres.Primary && !a.founding.on && !a.body.Busy() {
		role = cluster.Primary
	}
	var mayRewind, cannotRewind []cluster.MemberID
	if role == cluster.Primary {
		mayRewind, cannotRewind = safety.MayRewind(k, h), safety.CannotRewind(k, h)
	}
	return cluster.Status{
		Member:         a.base.Self,
		Address:        a.base.Address,
		Cluster:        cl,
		Term:           a.memory.Term,
		Role:           role,
		History:        k.Log.History(),
		Lineage:        k.Log.Lineage,
		Start:          k.Log.Start,
		NeedsReplacing: a.replace != "" || k.Unreadable,
		Marked:         k.Marked,
		Unreadable:     k.Unreadable,
		Exited:         a.exited,
		MayRewind:      mayRewind,
		CannotRewind:   cannotRewind,
		ServesReads:    a.reads.serves && role != cluster.Primary && !a.body.Busy(),
		Ahead:          a.founding.ahead && a.founding.uncarried == "" && a.founding.on,
	}
}

// decide carries out the round's lifecycle decision; the disk needs replacing only while the decision says so.
func (a *Member) decide(ctx context.Context, d safety.Decision) error {
	if !slices.ContainsFunc(d.Steps, func(s safety.Step) bool { _, ok := s.(safety.NeedsReplacing); return ok }) {
		a.needsReplacing("")
	}
	return a.carryOut(ctx, d)
}

// carryOut stops at a step that runs aside; the rounds after it decide again on what it did.
func (a *Member) carryOut(ctx context.Context, d safety.Decision) error {
	if err := a.remember(ctx, d.Remember); err != nil {
		return err
	}
	for _, s := range d.Steps {
		if err := a.do(ctx, s); err != nil {
			return fmt.Errorf("%T: %w", s, err)
		}
		if a.body.Busy() {
			return nil
		}
	}
	return nil
}

// carryOutFirst carries out what an answer depends on; it fails when a step runs aside, so no answer is given before what it says is done.
func (a *Member) carryOutFirst(ctx context.Context, d safety.Decision) error {
	if err := a.carryOut(ctx, d); err != nil {
		return err
	}
	if a.body.Busy() {
		return errBusy
	}
	return nil
}

func (a *Member) needsReplacing(why string) {
	a.replace = why
	if a.body.Changed("replace", why) && why != "" {
		a.log.Warn("disk needs replacing by a new member", "why", why)
	}
}

func (a *Member) remember(ctx context.Context, next cluster.VoteMemory) error {
	if next == (cluster.VoteMemory{}) || next == a.memory {
		return nil
	}
	if !a.memory.Permits(next) {
		return fmt.Errorf("vote memory may not go from %+v to %+v", a.memory, next)
	}
	if err := a.disk.RememberVote(ctx, next); err != nil {
		return fmt.Errorf("remember vote: %w", err)
	}
	a.memory = next
	return nil
}

// do runs a step that can take longer than a round aside, and every other within the round's time.
func (a *Member) do(ctx context.Context, s safety.Step) error {
	switch s := s.(type) {
	case safety.Rebuild:
		a.body.RebuildAside(ctx, &s.From)
	case safety.Rewind:
		a.rewindAside(ctx, s)
	case safety.Start:
		a.body.Aside(ctx, "start", a.pg.Start)
	case safety.StepDown:
		a.stepDownAside(ctx)
	case safety.Promote:
		a.promoteAside(ctx, s.Term)
	case safety.Campaign:
		return a.campaign(ctx, s.Ask)
	case safety.NeedsReplacing:
		a.needsReplacing(s.Why)
	case safety.Wait:
		a.body.Wait(s.Why)
	case safety.BeFollowed:
		a.askedToBeFollowed(s.Slot)
	case safety.Reopen:
		a.reopen(s.Why)
	default:
		ctx, cancel := a.body.WithinRound(ctx)
		defer cancel()
		return a.doInRound(ctx, s)
	}
	return nil
}

func (a *Member) doInRound(ctx context.Context, s safety.Step) error {
	switch s := s.(type) {
	case safety.StopFollowing:
		return a.pg.StopFollowing(ctx)
	case safety.Follow:
		return a.pg.Follow(ctx, s.Upstream)
	case safety.SetCommitRule:
		return a.pg.SetCommitRule(ctx, s.Rule)
	case safety.Write:
		return a.write(ctx, s.Record)
	case safety.Unfollow:
		return a.pg.Unfollow(ctx, s.Slot)
	case safety.Close:
		return a.close(ctx, s.Act)
	case safety.Level:
		return a.pg.Level(ctx, s.Carried)
	case safety.EndSubscription:
		return a.pg.EndSubscription(ctx)
	case safety.Apply:
		return a.pg.Apply(ctx)
	}
	return fmt.Errorf("unknown step %T", s)
}

// write takes a record that reached the disk but not the round's end as written; the majority confirms it later.
func (a *Member) write(ctx context.Context, record cluster.Record) error {
	err := a.pg.Write(ctx, record)
	switch {
	case err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded):
		a.body.Wait(fmt.Sprintf("the %T record is on the disk and waits for confirmation by the majority", record))
		return nil
	case err != nil:
		return err
	}
	if switched, ok := record.(cluster.Switched); ok {
		a.log.Info("the endpoint is handed over", "to", switched.To.Name, "number", switched.Number)
	}
	return nil
}

// stepDownAside stops Postgres off the round; the member says it does not lead only in its last word, once Postgres is stopped and its streaming standbys hold its last record. The next round starts it as a standby.
func (a *Member) stepDownAside(ctx context.Context) {
	a.body.Background(ctx, func(ctx context.Context) func() {
		err := a.pg.Stop(ctx)
		return func() {
			if err != nil {
				a.log.Warn("step down failed", "err", err)
				return
			}
			a.newPrimaryRun()
			a.LastWord(ctx)
		}
	})
}

// promoteAside promotes off the round and waits for the promotion to take; one that did not take the history number of its term is an error, and the member steps down rather than serve on it.
func (a *Member) promoteAside(ctx context.Context, term cluster.Term) {
	a.leaveReads()
	a.dropReads()
	a.newPrimaryRun()
	a.body.Background(ctx, func(ctx context.Context) func() {
		err := a.promote(ctx, term)
		return func() {
			switch {
			case errors.Is(err, errWrongNumber):
				a.log.Error("the promotion is refused; this member steps down", "term", term, "err", err)
				a.stepDownAside(ctx)
			case err != nil:
				a.log.Warn("promotion failed", "term", term, "err", err)
			}
		}
	})
}

func (a *Member) promote(ctx context.Context, term cluster.Term) error {
	if err := a.pg.Promote(ctx, term); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, promoteWithin)
	defer cancel()
	for {
		if pg, err := a.pg.Observe(ctx); err == nil && pg.Primary {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("the promotion to term %d did not take: %w", term, ctx.Err())
		case <-a.clock.After(a.base.Timers.Round):
		}
	}
	log, err := a.pg.ReadLog(ctx)
	if err != nil {
		return err
	}
	if n := log.History().Term; n != term {
		return fmt.Errorf("%w: term %d runs on history number %d", errWrongNumber, term, n)
	}
	return nil
}

func (a *Member) campaign(ctx context.Context, ask cluster.AskFirst) error {
	if a.unread || a.clock.Now().Before(a.quietUntil) || a.yields(a.known, a.hearsay(a.known)) {
		return nil
	}
	a.holdBack(a.base.Timers.Round)
	k, err := a.observe(ctx)
	if err != nil {
		return err
	}
	h := a.hearsay(k)
	start := func(answers []cluster.Answer) (safety.Decision, bool) {
		return safety.StartTerm(k, h, ask, answersOf[cluster.AskFirstAnswer](answers))
	}
	d, ok := start(a.ask(ctx, ask, func(answers []cluster.Answer) bool { _, ok := start(answers); return ok }))
	if err := a.carryOut(ctx, d); err != nil || !ok || a.body.Busy() {
		return err
	}
	if k, err = a.observe(ctx); err != nil {
		return err
	}
	h = a.hearsay(k)
	request, ok := safety.Candidacy(k, h)
	if !ok {
		return nil
	}
	won := func(answers []cluster.Answer) safety.Decision {
		return safety.Won(k, h, request, answersOf[cluster.VoteAnswer](answers))
	}
	return a.carryOut(ctx, won(a.ask(ctx, request, func(answers []cluster.Answer) bool { return len(won(answers).Steps) > 0 })))
}

// yields is whether another member asks first in the round after the primary is lost: of the members heard that could win, the one with the lowest id, so two do not wait for each other's answer.
func (a *Member) yields(k safety.Knowledge, h safety.Hearsay) bool {
	lost := a.primary.seen.Add(a.base.Timers.PrimaryLost)
	if a.primary.ended.After(a.primary.seen) {
		lost = a.primary.ended
	}
	members := k.Log.Membership()
	return k.Log.HandedTo() != a.base.Self && a.clock.Now().Sub(lost) < a.base.Timers.Round && slices.ContainsFunc(h.Peers, func(s cluster.Status) bool {
		return s.Member < a.base.Self && s.Member != a.primary.from && members.Contains(s.Member) && !s.Marked && !s.Unreadable && !s.History.Behind(k.Log.History())
	})
}

func (a *Member) holdBack(base time.Duration) {
	if until := a.clock.Now().Add(base + rand.N(2*base)); until.After(a.quietUntil) {
		a.quietUntil = until
	}
}

// ask waits for the answers no longer than they are enough, so a member that is gone does not hold up the vote.
func (a *Member) ask(ctx context.Context, m cluster.Message, enough func([]cluster.Answer) bool) []cluster.Answer {
	ctx, cancel := a.body.WithinRound(ctx)
	defer cancel()
	return a.peers.AskUntil(ctx, a.names.targets, m, enough)
}

func answersOf[A cluster.Answer](all []cluster.Answer) []A {
	var answers []A
	for _, x := range all {
		if answer, ok := x.(A); ok {
			answers = append(answers, answer)
		}
	}
	return answers
}

// Receive answers every request, a refusal at once when it will not give the answer, so no asker waits out its window.
func (a *Member) Receive(ctx context.Context, in cluster.Inbound) {
	switch m := in.Message.(type) {
	case cluster.Status:
		a.heard[m.Member] = heard{status: m, at: a.clock.Now()}
		a.learnAddress(ctx, m)
		return
	case cluster.StatusRequest:
		in.Reply(a.statusAnswer())
		return
	}
	answer, err := a.answer(ctx, in.Message)
	if err != nil {
		if !errors.Is(err, errBusy) {
			a.log.Warn("refused", "message", fmt.Sprintf("%T", in.Message), "err", err)
		}
		answer = a.refusal(in.Message, err.Error())
	}
	in.Reply(answer)
}

func (a *Member) refusal(m cluster.Message, why string) cluster.Answer {
	self, term := a.base.Self, a.memory.Term
	switch m := m.(type) {
	case cluster.AskFirst:
		return cluster.AskFirstAnswer{From: self, Term: term}
	case cluster.VoteRequest:
		return cluster.VoteAnswer{From: self, Term: term}
	case cluster.YesRequest:
		return cluster.YesAnswer{From: self, Term: term, Act: m.Act, Why: why}
	case cluster.FollowRequest:
		return cluster.FollowAnswer{From: self, Why: why}
	}
	return nil
}

func (a *Member) answer(ctx context.Context, m cluster.Message) (cluster.Answer, error) {
	if a.body.Busy() || a.founding.on {
		return nil, errBusy
	}
	k, err := a.observe(ctx)
	if err != nil {
		return nil, err
	}
	switch m := m.(type) {
	case cluster.AskFirst:
		answer := safety.AnswerAskFirst(k, a.hearsay(k), m)
		if answer.Yes {
			a.holdBack(a.base.Timers.Round)
		}
		return answer, nil
	case cluster.VoteRequest:
		return a.vote(ctx, k, m)
	case cluster.YesRequest:
		if m.Act.Kind == cluster.Switch {
			return a.answerSwitch(ctx, k, m.Act)
		}
		return a.yes(ctx, k, m.Act)
	case cluster.FollowRequest:
		if k.Postgres.Primary {
			if k.Uncarried, err = a.uncarried(ctx); err != nil {
				return nil, err
			}
		}
		d, answer := safety.AnswerFollow(k, m, a.wanted.Endpoint)
		answer.Address = a.base.Address
		return answer, a.carryOutFirst(ctx, d)
	}
	return nil, fmt.Errorf("unexpected message %T", m)
}

// yes says yes to an act whose record it writes in the same answer, before a round can act on it.
func (a *Member) yes(ctx context.Context, k safety.Knowledge, act cluster.Act) (cluster.Answer, error) {
	answer, _, err := a.settle(ctx, k, func(k safety.Knowledge) (safety.Decision, cluster.Answer, bool) {
		d, answer := safety.AnswerYes(k, act)
		return d, answer, answer.Yes || len(d.Steps) == 0
	})
	return answer, err
}

func (a *Member) vote(ctx context.Context, k safety.Knowledge, q cluster.VoteRequest) (cluster.Answer, error) {
	answer, final, err := a.settle(ctx, k, func(k safety.Knowledge) (safety.Decision, cluster.Answer, bool) {
		return safety.AnswerVote(k, q)
	})
	switch {
	case err != nil:
		return nil, err
	case !final:
		return nil, errUnsettled
	}
	if answer.(cluster.VoteAnswer).Yes {
		a.holdBack(2 * a.base.Timers.Round)
	}
	return answer, nil
}

// settle carries out what an answer needs first and, while the answer is not final, looks again once.
func (a *Member) settle(ctx context.Context, k safety.Knowledge, answer func(safety.Knowledge) (safety.Decision, cluster.Answer, bool)) (cluster.Answer, bool, error) {
	for look := 0; ; look++ {
		d, said, final := answer(k)
		if err := a.carryOutFirst(ctx, d); err != nil || final || look == 1 {
			return said, final, err
		}
		var err error
		if k, err = a.observe(ctx); err != nil {
			return nil, false, err
		}
	}
}

// statusAnswer is what this member knows first-hand as of its last round; it grants nothing and changes nothing, and is answered also while a founding or a step aside runs. A disk built ahead answers as no cluster's, with no membership: its log is its source's.
func (a *Member) statusAnswer() cluster.StatusAnswer {
	status := a.announced
	if status.Member == "" {
		status = a.status(a.known, safety.Hearsay{})
	}
	ahead := a.building() && founding.OfSource(a.wanted.Founding, a.known.Log)
	if ahead {
		status.Cluster = ""
	}
	answer := cluster.StatusAnswer{
		Status:          status,
		Founding:        a.founding.waits,
		Refused:         cmp.Or(a.founding.refused, a.switchRefused()),
		Unread:          a.unread && !a.founding.on,
		Lag:             a.reads.lag,
		Handover:        a.known.Log.LastHandover(),
		Restart:         a.known.Postgres.Restart,
		Lowered:         a.known.Postgres.Lowered,
		Settings:        a.known.Postgres.Settings,
		SettingsRefused: a.known.Postgres.SettingsRefused,
		Matched:         a.known.Postgres.Matched,
	}
	if !a.known.Marked && !a.known.Unreadable && !ahead {
		answer.Membership = a.known.Log.Membership()
	}
	if status.Role == cluster.Primary {
		answer.Retired = a.known.Log.Retired
		answer.Followers = a.followings()
		answer.Broken = a.broken
		answer.Unopened = a.cable.Unopened()
		answer.Serves, answer.Follows, answer.Number = a.open, a.known.Log.Follows(), a.known.Log.Number()
		answer.Switch = a.switchSaid()
	}
	if status.Role == cluster.Primary && !a.body.Busy() {
		for _, r := range a.known.Postgres.Replicas {
			if r.Streaming {
				answer.Streaming = append(answer.Streaming, r.Member)
			}
		}
	}
	if used, size, err := a.pg.Disk(); err == nil {
		answer.DiskUsed, answer.DiskSize = used, size
	}
	if first, with, err := a.cable.Sealing(); err == nil {
		answer.FirstKey, answer.SealingWith = first, with
	}
	return answer
}

func (a *Member) uncarried(ctx context.Context) (cluster.Uncarried, error) {
	ctx, cancel := a.body.WithinRound(ctx)
	defer cancel()
	return a.pg.Uncarried(ctx)
}

func waitsFor(steps []founding.Step) string {
	for _, s := range steps {
		if w, ok := s.(founding.Wait); ok {
			return w.Why
		}
	}
	return ""
}

func whyRefused(steps []founding.Step) string {
	for _, s := range steps {
		if r, ok := s.(founding.Refuse); ok {
			return r.Why
		}
	}
	return ""
}
