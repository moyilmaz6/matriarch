package safety_test

import (
	"flag"
	"fmt"
	"slices"
	"testing"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/safety"
)

type random struct{ state uint64 }

func (r *random) intn(n int) int {
	r.state += 0x9e3779b97f4a7c15
	z := (r.state ^ r.state>>30) * 0xbf58476d1ce4e5b9
	z = (z ^ z>>27) * 0x94d049bb133111eb
	return int((z ^ z>>31) % uint64(n))
}

func (r *random) chance(p float64) bool { return float64(r.intn(1<<30)) < p*(1<<30) }

type entry struct {
	id     int
	number cluster.Term
	record cluster.Record
}

type heard struct {
	status cluster.Status
	at     int
}

type node struct {
	id                            cluster.MemberID
	alive, running, primary, gone bool
	marked, lost, leftover        bool
	retired                       bool
	retireAt, leftUntil           int
	kept                          cluster.Log
	following, rewinding          cluster.MemberID
	left                          int
	memory                        cluster.VoteMemory
	log                           []entry
	durable, from                 int
	number, won                   cluster.Term
	rule, ruleBefore              cluster.CommitRule
	ruleChanged                   int
	heard                         map[cluster.MemberID]heard
	seen, since                   int
	pending                       []safety.Step
	votes                         []cluster.VoteAnswer
	asks                          []cluster.AskFirstAnswer
	cut, flight, restoring        int
	loss                          bool
	listed                        listing
	on, superseded                bool
	fork, slot, downAt            int
}

type late struct {
	to, from *node
	req      cluster.VoteRequest
	sent     int
}

type proof struct {
	member cluster.MemberID
	from   cluster.Membership
	to     cluster.Membership
	index  int
	proven bool
}

type confirmation struct {
	index int
	term  cluster.Term
}

// piece is a named object of the store's log: under a history number, from a position on; no ids is a fence.
type piece struct {
	number cluster.Term
	from   int
}

type stored struct {
	ids     []int
	by      cluster.MemberID
	deleted bool
}

// listing is what a list of the store shows: the highest history number of its pieces and the end of that chain.
type listing struct {
	highest cluster.Term
	end     int
}

var unfenced = flag.Bool("unfenced", false, "run the one-instance shape without the fence a restore puts, to show the store-chain check fails without it")
var trusting = flag.Bool("trusting", false, "run the one-instance shape with a run that trusts the store's end and goes on after other bytes, to show two restores of one end fail without the first-piece rule")
var unkept = flag.Bool("unkept", false, "run the one-instance shape with log deletion taking each history's first piece too, to show a late loser fails without it")

type world struct {
	t                      *testing.T
	r, retiring, leaving   random
	handing, joining       random
	step, members, entries int
	joinerAfter, tight     int
	admissions             int
	askFirst               bool
	name                   string
	nodes                  []*node
	joiner                 *node
	removing               *cluster.Act
	broken                 map[[2]cluster.MemberID]bool
	late                   []late
	confirmed              map[int]confirmation
	published              map[int]confirmation
	primaries              map[cluster.Term]cluster.MemberID
	under                  map[int]int
	act                    *cluster.Act
	handover               *cluster.Act
	removals               map[int]*proof
	events                 map[string]int
	one, fenced            bool
	trusting, unkept       bool
	store                  map[piece]stored
	shadows                map[piece]stored
	forks                  map[cluster.Term]int
	deletes, asides        int
}

func newWorld(t *testing.T, seed uint64, size, configured int) *world {
	w := &world{t: t, r: random{seed}, retiring: random{seed ^ 0x6a09e667f3bcc909}, leaving: random{seed ^ 0x3c6ef372fe94f82b},
		handing: random{seed ^ 0xbb67ae8584caa73b}, joining: random{seed ^ 0xa54ff53a5f1d36f1},
		members: configured, entries: 1, broken: map[[2]cluster.MemberID]bool{},
		confirmed: map[int]confirmation{1: {0, 1}}, published: map[int]confirmation{}, primaries: map[cluster.Term]cluster.MemberID{1: "n1"},
		under: map[int]int{}, events: map[string]int{}, removals: map[int]*proof{}}
	var ids []cluster.MemberID
	for i := range size {
		ids = append(ids, cluster.MemberID(fmt.Sprintf("n%d", i+1)))
	}
	founding := entry{id: 1, number: 1, record: cluster.TermStart{Cluster: "c", Term: 1, Primary: "n1", Membership: members(ids...)}}
	for _, id := range ids {
		w.nodes = append(w.nodes, &node{id: id, alive: true, running: true, following: "n1", number: 1, durable: 1,
			memory: cluster.VoteMemory{Term: 1, VotedFor: "n1"}, log: []entry{founding}, heard: map[cluster.MemberID]heard{}})
	}
	first := w.nodes[0]
	first.primary, first.following, first.won = true, "", 1
	first.rule = cluster.CommitRule{Primary: "n1", Members: members(ids...)}
	w.store, w.shadows, w.forks = map[piece]stored{{1, 0}: {ids: []int{1}, by: "n1"}}, map[piece]stored{}, map[cluster.Term]int{1: 0}
	if w.one = size == 1; w.one {
		first.cut, first.slot, first.on, first.listed = 1, 1, true, listing{1, 1}
	}
	return w
}

func (w *world) run(steps int) {
	for ; w.step < steps; w.step++ {
		if w.one {
			w.single()
			continue
		}
		w.chaos()
		w.leave()
		w.announce()
		w.replicate()
		w.flush()
		w.confirm()
		w.deliverLate()
		w.rewind()
		for offset, start := 0, w.r.intn(len(w.nodes)); offset < len(w.nodes); offset++ {
			n := w.nodes[(start+offset)%len(w.nodes)]
			switch {
			case !n.alive || n.rewinding != "":
			case len(n.pending) > 0:
				steps := n.pending
				n.pending = nil
				w.carryOut(n, safety.Decision{Steps: steps}, true)
			default:
				w.observe(n)
				k := w.knowledge(n)
				w.publish(n, safety.Confirmed(k))
				w.carryOut(n, safety.Decide(k, w.hearsay(n)), true)
			}
		}
		for _, n := range w.nodes {
			if n.alive && n.running && n.primary && w.r.chance(0.5) {
				w.append(n, nil)
			}
		}
		w.changeMembership()
		w.control()
		w.handOver()
		w.retire()
		w.confirm()
		w.prove()
		for _, n := range w.nodes {
			if n.alive && n.running && n.primary {
				w.holdsConfirmed(n)
			}
		}
		w.kept()
		w.loosens()
	}
}

// loosens checks that a primary whose commit rule names a lost disk outside its membership leaves it out again within a few rounds.
func (w *world) loosens() {
	p := w.leader()
	if p == nil || !slices.ContainsFunc(p.rule.Members.Members(), func(id cluster.MemberID) bool {
		return w.node(id).gone && !readLog(p.log, p.from).Membership().Contains(id)
	}) {
		w.tight = 0
		return
	}
	if w.tight++; w.tight > 20 {
		w.t.Fatalf("%s step %d: %s keeps its commit rule %v tightened to a lost disk", w.name, w.step, p.id, p.rule.Members.Members())
	}
}

// kept checks every confirmed and every published write over the disks: one that is neither lost nor marked, nor a removed member's left alive after the cluster's yes, holds it durably.
func (w *world) kept() {
	for _, writes := range []struct {
		how string
		at  map[int]confirmation
	}{{"confirmed", w.confirmed}, {"published", w.published}} {
		for id, c := range writes.at {
			if !slices.ContainsFunc(w.nodes, func(n *node) bool {
				return !n.gone && !n.marked && !n.leftover && n.durable > c.index && n.log[c.index].id == id
			}) {
				w.t.Fatalf("%s step %d: write %d %s in term %d is on no disk that is neither lost nor marked", w.name, w.step, id, writes.how, c.term)
			}
		}
	}
}

// publish records the fact a primary publishes for the cable: every write up to its end, under its term.
func (w *world) publish(n *node, c cluster.Confirmed) {
	if c.Empty() {
		return
	}
	if c.Cluster != "c" || int(c.History.End) > len(n.log) {
		w.t.Fatalf("%s step %d: %s published %+v over a log of %d", w.name, w.step, n.id, c, len(n.log))
	}
	if c.History.End < readLog(n.log, n.from).TermAt {
		w.events["published under an unconfirmed term start"]++
	}
	if c.Began(c.History.Term) {
		w.events["a history began within the published log"]++
	}
	for i := range int(c.History.End) {
		id := n.log[i].id
		if _, ok := w.published[id]; ok {
			continue
		}
		if _, ok := w.confirmed[id]; !ok {
			w.events["published ahead of the commit rule"]++
		}
		w.published[id] = confirmation{i, c.History.Term}
	}
}

func (w *world) node(id cluster.MemberID) *node {
	if i := slices.IndexFunc(w.nodes, func(n *node) bool { return n.id == id }); i >= 0 {
		return w.nodes[i]
	}
	return nil
}

func link(a, b cluster.MemberID) [2]cluster.MemberID {
	return [2]cluster.MemberID{min(a, b), max(a, b)}
}

func (w *world) linked(a, b cluster.MemberID) bool { return !w.broken[link(a, b)] }

// readLog reads the records from position from on, where a copied disk's log begins; until one is a term start the log is empty but for its end and lineage.
func readLog(log []entry, from int) cluster.Log {
	l := cluster.Log{End: cluster.Position(len(log))}
	for i, e := range log {
		if n := len(l.Lineage); n == 0 || l.Lineage[n-1].Number != e.number {
			l.Lineage = append(l.Lineage, cluster.Fork{Number: e.number, At: cluster.Position(i)})
		}
	}
	for i, e := range log[min(from, len(log)):] {
		if _, ok := e.record.(cluster.TermStart); ok {
			l.Cluster = "c"
		}
		l.Add(e.record, cluster.Position(from+i+1))
	}
	if l.Cluster == "" {
		return cluster.Log{End: l.End, Lineage: l.Lineage}
	}
	return l
}

func common(a, b []entry) int {
	i := 0
	for i < len(a) && i < len(b) && a[i].id == b[i].id {
		i++
	}
	return i
}

func (w *world) streams(m, p *node) bool {
	return m != p && m.alive && m.running && !m.primary && m.following == p.id &&
		p.alive && p.running && p.primary && w.linked(m.id, p.id) && common(m.log, p.log) == len(m.log)
}

func (w *world) postgres(n *node) cluster.PostgresState {
	if !n.alive || !n.running {
		return cluster.PostgresState{}
	}
	s := cluster.PostgresState{Running: true, Primary: n.primary, Rule: n.rule, Following: string(n.following)}
	for _, m := range w.nodes {
		if w.streams(m, n) {
			s.Replicas = append(s.Replicas, cluster.Replica{Member: m.id, Flushed: cluster.Position(m.durable), Streaming: true})
		}
		s.Streaming = s.Streaming || w.streams(n, m)
	}
	return s
}

// observe is a member reading its own log at the start of its round: the reader syncs the files that hold the end it reports.
func (w *world) observe(n *node) {
	if !n.marked {
		n.durable = len(n.log)
	}
}

func (w *world) knowledge(n *node) safety.Knowledge {
	if n.marked {
		return safety.Knowledge{Self: n.id, Cluster: "c", Memory: n.memory, Members: w.members, Marked: true, Kept: n.kept}
	}
	return safety.Knowledge{Self: n.id, Cluster: "c", Memory: n.memory, Log: readLog(n.log, n.from), Postgres: w.postgres(n), Members: w.members}
}

func (w *world) peersHeard(n *node) []cluster.Status {
	var peers []cluster.Status
	for _, m := range w.nodes {
		if x, ok := n.heard[m.id]; ok && w.step-x.at < 4 {
			peers = append(peers, x.status)
		}
	}
	return peers
}

func (w *world) hearsay(n *node) safety.Hearsay {
	h := safety.Hearsay{Peers: w.peersHeard(n)}
	pg := w.postgres(n)
	seen := pg.Primary || pg.Streaming
	for _, s := range h.Peers {
		seen = seen || s.Role == cluster.Primary && s.Term >= n.memory.Term
	}
	if seen {
		n.seen = w.step
	}
	lost := 4
	l := readLog(n.log, n.from)
	if !n.marked && l.HandedTo() != "" && l.HandedTo() != n.id {
		lost = 8
	}
	h.PrimaryHeard = w.askFirst && w.step-n.seen < lost && !w.lastWordHeard(n, l)
	return h
}

// lastWordHeard is the member the handover in force names hearing the primary that wrote it say it no longer leads.
func (w *world) lastWordHeard(n *node, l cluster.Log) bool {
	if n.marked || l.HandedTo() != n.id {
		return false
	}
	x, ok := n.heard[l.Term.Primary]
	return ok && x.status.Role != cluster.Primary && x.at >= n.seen && w.step-x.at < 4
}

func (w *world) chaos() {
	alive, present := 0, 0
	for _, n := range w.nodes {
		if n.alive {
			alive++
		}
		if !n.gone {
			present++
		}
	}
	victim := w.nodes[w.r.intn(len(w.nodes))]
	if p := w.leader(); p != nil && w.r.chance(0.5) {
		victim = p
	}
	if w.r.chance(0.05) && victim.alive && alive > present/2+1 {
		w.crash(victim)
	}
	if n := w.nodes[w.r.intn(len(w.nodes))]; w.r.chance(0.15) && !n.alive && !n.gone {
		n.alive, n.seen = true, w.step
	}
	if slices.ContainsFunc(w.nodes, func(n *node) bool { return n.marked && !n.gone }) && w.r.chance(0.02) {
		victim := w.nodes[w.r.intn(len(w.nodes))]
		if p := w.leader(); p != nil && w.r.chance(0.5) {
			victim = p
		}
		if !victim.gone && !victim.marked && w.mayLose() {
			w.destroy(victim)
			w.events["lost a disk while another is marked"]++
		}
	}
	a, b := w.nodes[w.r.intn(len(w.nodes))].id, w.nodes[w.r.intn(len(w.nodes))].id
	switch {
	case w.r.chance(0.08):
		w.broken[link(a, b)] = true
	case w.r.chance(0.1):
		delete(w.broken, link(a, b))
	case w.r.chance(0.02):
		clear(w.broken)
	}
}

func (w *world) crash(n *node) {
	if len(n.log) > n.durable {
		w.events["lost on a crash"]++
	}
	n.alive, n.running, n.primary, n.heard, n.pending, n.rewinding = false, false, false, map[cluster.MemberID]heard{}, nil, ""
	n.log, n.downAt = n.log[:n.durable], w.deletes
}

// mayLose keeps the lost disks that are not yet replaced to what the newest membership on a disk can lose and keep a majority: its size less its majority.
func (w *world) mayLose() bool {
	lost, newest := 0, cluster.Log{}
	for _, n := range w.nodes {
		if n.lost {
			lost++
		}
		if l := readLog(n.log, n.from); !n.gone && !n.marked && !n.leftover && !l.Empty() && newest.History().Behind(l.History()) {
			newest = l
		}
	}
	m := newest.Membership()
	return lost < m.Size()-m.Majority()
}

// destroy loses a disk for good; a removed member's disk left alive after the cluster's yes is no loss of the cluster's.
func (w *world) destroy(n *node) {
	lost := !n.leftover
	n.alive, n.gone, n.lost, n.running, n.primary, n.marked, n.rewinding, n.log, n.durable = false, true, lost, false, false, false, "", nil, 0
	n.kept, n.leftover, n.pending = cluster.Log{}, false, nil
	if lost {
		n.retireAt = w.step + 1 + w.retiring.intn(60)
	}
}

// retire is the platform's word on a lost disk, after a delay of its own: an act to the primary, asked again while the primary's log does not list the member.
func (w *world) retire() {
	p := w.leader()
	if p == nil || len(p.pending) > 0 {
		return
	}
	for _, n := range w.nodes {
		k := w.knowledge(p)
		if !n.lost || w.step < n.retireAt || !k.Log.Membership().Contains(n.id) || n.retired && slices.Contains(k.Log.Retired, n.id) {
			continue
		}
		act := cluster.Act{ID: fmt.Sprintf("retire-%s", n.id), Kind: cluster.RetireMember, Member: n.id}
		d, a := safety.AnswerYes(k, act)
		w.carryOut(p, d, false)
		if n.retired = a.Yes; !a.Yes {
			continue
		}
		if !slices.Contains(readLog(p.log, p.from).Retired, n.id) {
			w.t.Fatalf("%s step %d: %s said yes to %+v without the retirement in its log", w.name, w.step, p.id, act)
		}
		w.events["yes to retire"]++
	}
}

// removed is a member at the cluster's yes to remove it: its disk is gone, or, for a live member half the time, it stays alive and answers for a while.
func (w *world) removed(m *node) {
	switch {
	case m.leftover:
	case !m.gone && w.leaving.chance(0.5):
		m.leftover, m.leftUntil = true, w.step+1+w.leaving.intn(300)
		w.events["left alive after the yes"]++
	default:
		m.alive, m.gone, m.lost = false, true, false
	}
}

// leave ends a removed member left alive once its time is up.
func (w *world) leave() {
	for _, n := range w.nodes {
		if n.leftover && w.step >= n.leftUntil {
			n.alive, n.gone, n.leftover, n.running, n.primary, n.pending, n.rewinding = false, true, false, false, false, nil, ""
		}
	}
}

// rewind carries each running rewind one step on, from a primary it reaches; a cut rewind leaves the mark, and the member rewinds again.
func (w *world) rewind() {
	for _, n := range w.nodes {
		if n.rewinding == "" {
			continue
		}
		up := w.node(n.rewinding)
		switch {
		case !n.alive || !w.postgres(up).Primary || !w.linked(n.id, up.id) || w.r.chance(0.1):
			n.rewinding = ""
			w.events["a rewind cut"]++
		case n.left > 0:
			n.left--
		default:
			n.log = slices.Clone(n.log[:common(n.log, up.log)])
			n.durable, n.from = len(n.log), min(n.from, len(n.log))
			n.marked, n.rewinding, n.following, n.kept = false, "", "", cluster.Log{}
			w.events["a rewind finished"]++
		}
	}
}

func (w *world) announce() {
	for _, from := range w.nodes {
		l := readLog(from.log, from.from)
		role := cluster.Standby
		switch {
		case from.marked:
			l = cluster.Log{Cluster: "c"}
		case w.postgres(from).Primary:
			role = cluster.Primary
		}
		k, h := w.knowledge(from), safety.Hearsay{Peers: w.peersHeard(from)}
		s := cluster.Status{Member: from.id, Address: string(from.id), Cluster: l.Cluster, Term: from.memory.Term,
			Role: role, History: l.History(), Lineage: l.Lineage, MayRewind: safety.MayRewind(k, h)}
		if k.Log.Retired = nil; len(safety.MayRewind(k, h)) < len(s.MayRewind) {
			w.events["named counting a retired member"]++
		}
		for _, to := range w.peers(from) {
			if from.alive && w.r.chance(0.8) {
				to.heard[from.id] = heard{s, w.step}
			}
		}
	}
}

func (w *world) replicate() {
	for _, m := range w.nodes {
		if up := w.node(m.following); up != nil && w.streams(m, up) {
			if k := min(up.durable-len(m.log), w.r.intn(4)); k > 0 {
				m.log = append(m.log, up.log[len(m.log):len(m.log)+k]...)
			}
		}
	}
}

func (w *world) flush() {
	for _, n := range w.nodes {
		if n.alive && w.r.chance(0.6) {
			n.durable += w.r.intn(len(n.log) - n.durable + 1)
		}
	}
}

func (w *world) deliverLate() {
	var keep []late
	for _, m := range w.late {
		switch {
		case w.step-m.sent > 20:
		case m.to.alive && w.r.chance(0.3):
			if a, ok := w.vote(m.to, m.req); ok {
				m.from.votes = append(m.from.votes, a)
				if w.r.chance(0.3) {
					m.from.votes = append(m.from.votes, a)
				}
			}
		default:
			keep = append(keep, m)
		}
	}
	w.late = keep
}

func (w *world) carryOut(n *node, d safety.Decision, mayDefer bool) bool {
	if d.Remember != (cluster.VoteMemory{}) && d.Remember != n.memory {
		if !n.memory.Permits(d.Remember) {
			w.t.Fatalf("%s: vote memory may not go from %+v to %+v", n.id, n.memory, d.Remember)
		}
		n.memory = d.Remember
		if len(d.Steps) > 0 && w.r.chance(0.05) {
			w.crash(n)
			return false
		}
	}
	for i, s := range d.Steps {
		switch {
		case !n.alive:
			return false
		case i > 0 && mayDefer && w.r.chance(0.2):
			if _, ok := s.(safety.Write); ok && n.primary && n.won > readLog(n.log, n.from).Term.Term {
				w.events["promotion window"]++
			}
			n.pending = slices.Clone(d.Steps[i:])
			return false
		case i > 0 && w.r.chance(0.02):
			w.crash(n)
			return false
		case !w.do(n, s):
			return false
		}
	}
	return true
}

func (w *world) do(n *node, s safety.Step) bool {
	switch s := s.(type) {
	case safety.Start:
		n.primary = n.primary && n.running
		n.running = true
	case safety.StepDown:
		if n.primary && w.outside(n) && w.settled(n) {
			w.events["an outside primary stepped down once settled"]++
		}
		if l := readLog(n.log, n.from); n.primary && l.HandedTo() != "" && l.Term.Primary == n.id {
			for _, m := range w.nodes {
				if w.streams(m, n) {
					m.log, m.durable = slices.Clone(n.log), len(n.log)
				}
			}
			w.events["handed over"]++
		}
		n.running, n.primary, n.following, n.durable = true, false, "", len(n.log)
	case safety.StopFollowing:
		n.following = ""
	case safety.Follow:
		if readLog(n.log, n.from).Empty() {
			w.events["a copy follows"]++
		}
		n.following = s.Upstream.Member
	case safety.Rewind:
		if !n.marked {
			w.events["marked"]++
			n.kept = readLog(n.log[:s.Keep], n.from)
		}
		n.marked, n.running, n.primary, n.following = true, false, false, ""
		n.rewinding, n.left = s.From.Member, w.r.intn(4)
		return false
	case safety.Rebuild:
		up := w.node(s.From.Member)
		if !up.alive || !w.linked(n.id, up.id) {
			return false
		}
		n.log = slices.Clone(up.log[:up.durable])
		n.durable, n.from = len(n.log), w.r.intn(len(n.log)+1)
		n.running, n.following = true, up.id
	case safety.Campaign:
		if w.r.chance(0.4) {
			w.campaign(n, s.Ask)
		}
	case safety.Promote:
		if n.primary || !n.running || n.rule.Members.Size() == 0 {
			return false
		}
		n.primary, n.following, n.number, n.won, n.since = true, "", s.Term, s.Term, len(n.log)
		w.claim(s.Term, n)
		if w.outside(n) {
			w.events["a disk outside its membership won"]++
		}
		for range w.r.intn(3) {
			w.append(n, nil)
		}
	case safety.SetCommitRule:
		if !s.Rule.Equal(n.rule) {
			n.ruleBefore, n.ruleChanged = n.rule, w.step
		}
		n.rule = s.Rule
	case safety.Write:
		if !n.primary {
			return false
		}
		if _, _, err := cluster.Encode(s.Record); err != nil {
			w.t.Fatalf("%s wrote an invalid record: %v", n.id, err)
		}
		w.append(n, s.Record)
		if r, ok := s.Record.(cluster.MembershipChange); ok {
			removed, _ := r.Change.Removed()
			w.removals[w.entries] = &proof{member: removed, from: r.Change.From, to: r.Change.To, index: len(n.log) - 1}
		}
		if start, ok := s.Record.(cluster.TermStart); ok && start.Term >= n.won {
			n.won = start.Term
			w.claim(start.Term, n)
		}
	}
	return true
}

func (w *world) outside(n *node) bool {
	return !readLog(n.log, n.from).Membership().Contains(n.id)
}

// settled is the world's own view of a primary's term start and last change: held by a majority of its latest membership, counted in the primary's replication view.
func (w *world) settled(n *node) bool {
	l := readLog(n.log, n.from)
	if l.Term.Primary != n.id || l.Term.Term != n.memory.Term {
		return false
	}
	at, held := max(l.TermAt, l.ChangeAt), 0
	for _, m := range l.Membership().Members() {
		if r := w.node(m); m == n.id && l.Holds(at) || r != nil && w.streams(r, n) && cluster.Position(r.durable) >= at {
			held++
		}
	}
	return held >= l.Membership().Majority()
}

func (w *world) append(n *node, r cluster.Record) {
	w.entries++
	w.under[w.entries] = n.rule.Members.Size()
	n.log = append(n.log, entry{id: w.entries, number: n.number, record: r})
}

func (w *world) peers(n *node) []*node {
	return slices.DeleteFunc(slices.Clone(w.nodes), func(p *node) bool { return p == n || !p.alive || !w.linked(n.id, p.id) })
}

func (w *world) campaign(n *node, ask cluster.AskFirst) {
	var answers []cluster.AskFirstAnswer
	for _, p := range w.peers(n) {
		switch {
		case !w.askFirst:
			answers = append(answers, cluster.AskFirstAnswer{From: p.id, Yes: true})
		case len(p.pending) == 0 && w.r.chance(0.85):
			answers = append(answers, safety.AnswerAskFirst(w.knowledge(p), w.hearsay(p), ask))
		}
	}
	n.asks = append(n.asks[max(0, len(n.asks)-6):], answers...)
	d, ok := safety.StartTerm(w.knowledge(n), safety.Hearsay{Peers: w.peersHeard(n)}, ask, n.asks)
	if !w.carryOut(n, d, false) || !ok {
		return
	}
	req, ok := safety.Candidacy(w.knowledge(n), safety.Hearsay{Peers: w.peersHeard(n)})
	if !ok {
		return
	}
	votes := n.votes
	n.votes = nil
	for _, a := range votes {
		if a.Term != req.Term {
			w.events["stale vote answer"]++
		}
	}
	for _, p := range w.peers(n) {
		switch x := w.r.intn(20); {
		case x < 12:
			if a, ok := w.vote(p, req); ok && w.r.chance(0.9) {
				votes = append(votes, a)
				if w.r.chance(0.2) {
					votes = append(votes, a)
				}
			}
		case x < 17:
			w.late = append(w.late, late{to: p, from: n, req: req, sent: w.step})
		}
	}
	w.carryOut(n, safety.Won(w.knowledge(n), safety.Hearsay{Peers: w.peersHeard(n)}, req, votes), true)
}

func (w *world) vote(p *node, req cluster.VoteRequest) (cluster.VoteAnswer, bool) {
	for range 2 {
		if len(p.pending) > 0 {
			return cluster.VoteAnswer{}, false
		}
		d, a, final := safety.AnswerVote(w.knowledge(p), req)
		if !w.carryOut(p, d, false) || final {
			return a, final && p.alive
		}
	}
	return cluster.VoteAnswer{}, false
}

func (w *world) leader() *node {
	var p *node
	for _, n := range w.nodes {
		if n.alive && n.running && n.primary && (p == nil || n.won > p.won) {
			p = n
		}
	}
	return p
}

func (w *world) changeMembership() {
	p := w.leader()
	if p == nil || len(p.pending) > 0 || !w.r.chance(0.3) {
		return
	}
	k := w.knowledge(p)
	current := k.Log.Membership()
	switch {
	case w.removing != nil:
		w.remove(p, k)
	case w.joiner == nil && current.Size() <= w.members && w.step >= w.joinerAfter:
		if w.r.chance(0.5) {
			w.lose(p, current)
		}
		w.joiner = &node{id: cluster.MemberID(fmt.Sprintf("n%d", len(w.nodes)+1)), alive: true, seen: w.step, heard: map[cluster.MemberID]heard{}}
		w.nodes = append(w.nodes, w.joiner)
	case w.joiner != nil && !current.Contains(w.joiner.id):
		if p.rule.Members.Contains(w.joiner.id) && w.joining.chance(0.2) {
			w.loseJoiner()
		}
	case current.Size() > w.members:
		victim := slices.DeleteFunc(current.Members(), func(id cluster.MemberID) bool {
			return id == p.id || w.joiner != nil && id == w.joiner.id
		})[0]
		if lost := slices.IndexFunc(current.Members(), func(id cluster.MemberID) bool { return w.node(id).gone }); lost >= 0 {
			victim = current.Members()[lost]
		}
		w.removing = &cluster.Act{ID: fmt.Sprintf("replace-%s", victim), Kind: cluster.RemoveMember, Member: victim}
		w.remove(p, k)
	case w.joiner != nil:
		w.joiner = nil
		w.admissions++
	}
}

// loseJoiner loses the joiner's disk after the commit rule was tightened to it and before its admission is written; no new disk comes for a while.
func (w *world) loseJoiner() {
	j := w.joiner
	j.alive, j.gone, j.running, j.primary, j.log, j.durable, j.pending = false, true, false, false, nil, 0, nil
	w.joiner, w.joinerAfter = nil, w.step+60
	w.events["lost a joiner before its admission"]++
}

// lose destroys one member's disk for good while a majority of the members stays alive; a new member replaces it.
func (w *world) lose(p *node, current cluster.Membership) {
	var alive []*node
	for _, id := range current.Members() {
		if n := w.node(id); n.alive && n != p {
			alive = append(alive, n)
		}
	}
	if len(alive) < current.Majority() {
		return
	}
	if !w.mayLose() {
		return
	}
	w.destroy(alive[w.r.intn(len(alive))])
	w.events["lost a disk"]++
}

// remove is the controller asking the cluster's yes to remove the member the new one replaces.
func (w *world) remove(p *node, k safety.Knowledge) {
	act := *w.removing
	d, a := safety.AnswerYes(k, act)
	w.carryOut(p, d, true)
	if !a.Yes {
		return
	}
	w.confirmedRecord(p, act)
	w.removing = nil
	m := w.node(act.Member)
	if m.gone {
		w.events["replaced a lost member"]++
	}
	w.removed(m)
}

func (w *world) control() {
	if w.act == nil || w.r.chance(0.05) {
		ids := []cluster.MemberID{"n99"}
		for _, n := range w.nodes {
			ids = append(ids, n.id)
		}
		w.act = &cluster.Act{ID: fmt.Sprintf("act-%d", w.step), Kind: cluster.ActKind(w.r.intn(3)), Member: ids[w.r.intn(len(ids))]}
	}
	target := w.leader()
	if n := w.nodes[w.r.intn(len(w.nodes))]; target == nil || w.r.chance(0.3) {
		target = n
	}
	if !w.r.chance(0.3) || target == nil || !target.alive || len(target.pending) > 0 {
		return
	}
	act := *w.act
	d, a := safety.AnswerYes(w.knowledge(target), act)
	w.carryOut(target, d, false)
	if !a.Yes {
		return
	}
	w.confirmedRecord(target, act)
	w.act = nil
	m := w.node(act.Member)
	if m == nil {
		w.t.Fatalf("%s step %d: %s said yes to %+v, a member the log never knew", w.name, w.step, target.id, act)
	}
	switch act.Kind {
	case cluster.StopMember:
		w.events["yes to stop"]++
		if m.alive {
			w.crash(m)
		}
	case cluster.RemoveMember:
		w.events["yes to remove"]++
		w.removed(m)
	case cluster.EraseDisk:
		w.events["yes to erase"]++
		m.alive, m.gone, m.lost, m.leftover, m.log, m.durable = false, true, false, false, nil, 0
	}
}

// handOver is the controller asking the cluster's yes for a handover, asked again until the yes or until it asks another.
func (w *world) handOver() {
	p := w.leader()
	if p == nil || len(p.pending) > 0 {
		return
	}
	if w.handover == nil || w.handing.chance(0.05) {
		if !w.handing.chance(0.03) {
			return
		}
		ids := append(w.knowledge(p).Log.Membership().Members(), "n99")
		w.handover = &cluster.Act{ID: fmt.Sprintf("handover-%d", w.step), Kind: cluster.HandOver, Member: ids[w.handing.intn(len(ids))]}
	}
	if !w.handing.chance(0.5) {
		return
	}
	act := *w.handover
	k := w.knowledge(p)
	d, a := safety.AnswerYes(k, act)
	w.carryOut(p, d, false)
	if !a.Yes {
		return
	}
	if act.Member == p.id || !k.Log.Membership().Contains(act.Member) {
		w.t.Fatalf("%s step %d: %s said yes to %+v", w.name, w.step, p.id, act)
	}
	w.confirmedRecord(p, act)
	w.events["yes to hand over"]++
	w.handover = nil
}

func (w *world) confirmedRecord(target *node, act cluster.Act) {
	w.prove()
	var record cluster.Record
	switch act.Kind {
	case cluster.StopMember:
		record = cluster.StopApproval{Act: act.ID, Member: act.Member}
	case cluster.HandOver:
		record = cluster.Handover{Act: act.ID, To: act.Member}
	}
	for i, e := range target.log {
		if r, ok := w.removals[e.id]; ok && record == nil && r.member == act.Member && r.proven {
			return
		}
		if record == nil || e.record != record {
			continue
		}
		if w.heldBy(confirming(readLog(target.log[:i+1], target.from)), i, e.id) || w.heldBy(confirming(readLog(target.log, target.from)), i, e.id) {
			return
		}
	}
	w.t.Fatalf("%s step %d: %s said yes to %+v without a record confirmed by the majority", w.name, w.step, target.id, act)
}

// confirming is the membership a record's confirmation counts in: the latest record on the disk.
func confirming(l cluster.Log) cluster.Membership { return l.Membership() }

func (w *world) prove() {
	for id, r := range w.removals {
		r.proven = r.proven || w.heldBy(r.from, r.index, id) || w.heldBy(r.to, r.index, id)
	}
}

func (w *world) heldBy(in cluster.Membership, i, id int) bool {
	held := 0
	for _, n := range w.nodes {
		if in.Contains(n.id) && !n.marked && n.durable > i && n.log[i].id == id {
			held++
		}
	}
	return held >= in.Majority()
}

func (w *world) confirm() {
	for _, p := range w.nodes {
		for i := p.since; p.alive && p.running && p.primary && i < p.durable; i++ {
			if !w.holds(p, i, p.rule) && (p.ruleChanged != w.step || !w.holds(p, i, p.ruleBefore)) {
				break
			}
			id := p.log[i].id
			if _, ok := w.confirmed[id]; ok {
				continue
			}
			w.confirmed[id] = confirmation{i, p.won}
			switch size := w.under[id]; {
			case size > 0 && size < p.rule.Members.Size():
				w.events["released under a tighter rule"]++
			case size > p.rule.Members.Size():
				w.events["released under a looser rule"]++
			}
		}
	}
}

func (w *world) holds(p *node, i int, rule cluster.CommitRule) bool {
	if rule.Members.Size() == 0 {
		return false
	}
	holders := 0
	for _, id := range rule.Standbys() {
		if m := w.node(id); m != nil && w.streams(m, p) && m.durable > i && m.log[i].id == p.log[i].id {
			holders++
		}
	}
	return holders >= rule.Confirmations()
}

func (w *world) claim(term cluster.Term, n *node) {
	if other, ok := w.primaries[term]; ok && other != n.id {
		w.t.Fatalf("%s step %d: %s and %s are both primary of term %d", w.name, w.step, other, n.id, term)
	}
	w.primaries[term] = n.id
	w.holdsConfirmed(n)
}

func (w *world) holdsConfirmed(n *node) {
	for id, c := range w.confirmed {
		if c.term <= n.won && (len(n.log) <= c.index || n.log[c.index].id != id) {
			w.t.Fatalf("%s step %d: %s is primary of term %d without write %d confirmed in term %d", w.name, w.step, n.id, n.won, id, c.term)
		}
	}
	for id, c := range w.published {
		if c.term <= n.won && (len(n.log) <= c.index || n.log[c.index].id != id) {
			w.t.Fatalf("%s step %d: %s is primary of term %d without write %d published in term %d", w.name, w.step, n.id, n.won, id, c.term)
		}
	}
}

// single is one step of the one-instance shape: the store holds the log, a restore fences the old writer out with an empty piece where its next one goes, a writer passes only log that agrees with its own disk, and a write's yes follows what it compared or put, under a listing that may be old.
func (w *world) single() {
	w.chaosOne()
	for _, n := range w.nodes {
		switch {
		case n.restoring > 0:
			w.restore(n)
		case n.alive && n.primary:
			if w.r.chance(0.5) {
				w.append(n, nil)
			}
			w.ship(n)
			w.held(n)
		}
	}
	w.flush()
	w.onChain()
}

func (w *world) serving() *node {
	var p *node
	for _, n := range w.nodes {
		if n.alive && n.primary && (p == nil || n.number >= p.number) {
			p = n
		}
	}
	return p
}

// unshipped is a restored instance whose history has no piece in the store yet.
func (w *world) unshipped(n *node) bool {
	return !n.gone && n.restoring == 0 && n.number > w.list().highest
}

// chaosOne crashes and restarts the instance on its disk, loses its disk, or has Kubernetes report it gone while it serves; a restorer follows the last two, also before a restored instance has shipped; a disk that has not passed its history's first piece stays down until the store's log was deleted once.
func (w *world) chaosOne() {
	restoring := slices.ContainsFunc(w.nodes, func(n *node) bool { return n.restoring > 0 })
	w.deleteLog()
	if n := w.nodes[w.r.intn(len(w.nodes))]; n.alive && n.restoring == 0 && (w.r.chance(0.03) || w.unshipped(n) && w.r.chance(0.3) || n.running && n.slot <= n.fork && w.r.chance(0.3)) {
		w.crash(n)
	}
	if n := w.nodes[w.r.intn(len(w.nodes))]; !n.alive && !n.gone && n.restoring == 0 && (n.slot > n.fork || w.deletes > n.downAt) && w.r.chance(0.3) {
		w.restart(n)
	}
	switch p := w.serving(); {
	case restoring:
	case p != nil && w.r.chance(0.01):
		p.alive, p.gone, p.running, p.primary, p.log, p.durable = false, true, false, false, nil, 0
		w.restorer(true)
	case w.r.chance(0.02) || slices.ContainsFunc(w.nodes, w.unshipped) && w.r.chance(0.2):
		w.restorer(false)
	}
}

func (w *world) restorer(loss bool) {
	w.nodes = append(w.nodes, &node{id: cluster.MemberID(fmt.Sprintf("n%d", len(w.nodes)+1)), alive: true, restoring: 1, loss: loss})
}

// deleteLog is the live folder's log deletion: pieces wholly below a point under the chain's end, but each history's first piece, which a late loser meets.
func (w *world) deleteLog() {
	if !w.leaving.chance(0.2) {
		return
	}
	point, deleted := w.leaving.intn(len(w.chainOf(w.list().highest))+1), false
	for key, p := range w.store {
		if p.deleted || len(p.ids) == 0 || key.from+len(p.ids) > point || key.from == w.forks[key.number] && !w.unkept {
			continue
		}
		p.deleted, deleted = true, true
		w.store[key] = p
	}
	if deleted {
		w.deletes++
		w.events["deleted log"]++
	}
}

// restart is the instance coming back on its disk; its run starts afresh against the store, its slot kept.
func (w *world) restart(n *node) {
	n.alive, n.running, n.primary, n.flight = true, true, true, 0
	n.on, n.superseded = false, false
}

func (w *world) stop(n *node, event string) {
	n.running, n.primary, n.flight = false, false, 0
	w.events[event]++
}

// restore advances a restorer one stage with chance a half: list the end, fence it, list again, fill to it, promote with the cable's slot made at the fork.
func (w *world) restore(n *node) {
	if !w.r.chance(0.5) {
		return
	}
	h, e := n.listed.highest, n.listed.end
	switch n.restoring {
	case 1:
		n.listed = w.list()
	case 2:
		key := piece{h, e}
		switch p, ok := w.store[key]; {
		case !w.fenced:
		case ok && len(p.ids) > 0:
			n.restoring = 1
			w.events["the restore met a moved end"]++
			return
		case !ok:
			w.put(key, nil, n.id)
		}
	case 3:
		if w.list() != n.listed {
			n.restoring = 1
			w.events["the restore met a moved end"]++
			return
		}
	case 4:
		n.log = nil
		for _, id := range w.chainOf(h)[:e] {
			n.log = append(n.log, entry{id: id, number: h})
		}
	case 5:
		if slices.ContainsFunc(w.nodes, func(o *node) bool { return o != n && o.number == h+1 && w.unshipped(o) }) {
			w.events["a second restore began before the first one shipped"]++
		}
		if slices.ContainsFunc(w.nodes, func(o *node) bool { return o != n && o.number == h+1 }) {
			w.events["a second restore promoted onto the same number"]++
		}
		if w.asides > 0 {
			w.asides--
			w.events["a disk that lost was set aside and restored"]++
		}
		n.number, n.alive, n.running, n.primary = h+1, true, true, true
		w.append(n, nil)
		n.fork, n.slot, n.durable, n.on, n.superseded, n.cut, n.flight, n.restoring = e, e, len(n.log), false, false, 0, 0, 0
		if n.loss {
			w.events["restored after the disk was lost"]++
		}
		if slices.ContainsFunc(w.nodes, func(o *node) bool { return o != n && o.alive && o.primary }) {
			w.events["restored while the old instance serves"]++
		}
		return
	}
	n.restoring++
}

// runStart is a run's start: it lists the store, cuts at the store's end of its own number, and while its disk still holds its history's first piece goes back to it, so the first piece under a number decides whose log it is.
func (w *world) runStart(n *node) {
	l := w.list()
	n.listed, n.flight, n.cut, n.on = l, 0, 0, true
	if l.highest == n.number || l.highest == n.number-1 && l.end <= n.fork {
		n.cut = l.end
	}
	if first, ok := w.store[piece{n.number, n.fork}]; !w.trusting && l.highest == n.number && n.cut > n.fork && n.slot <= n.fork && ok && !first.deleted {
		n.cut = n.fork
		if w.deletes > n.downAt {
			w.events["a late restart met its history's first piece after a delete"]++
		}
	}
	if l.highest > n.number {
		n.superseded = true
		w.stop(n, "superseded by a newer history")
	}
}

// ship is the writer's next step with the piece at its cut: other bytes there end the run, its own it passes, none it puts with IfAbsent; the writer passes only log that agrees with its disk.
func (w *world) ship(n *node) {
	if n.superseded {
		return
	}
	if !n.on {
		if w.runStart(n); n.superseded {
			return
		}
	}
	p, ok := w.store[piece{n.number, n.cut}]
	switch {
	case ok && !p.deleted && len(p.ids) == 0:
		w.collide(n, true)
		return
	case ok && !p.deleted:
		n.flight = 0
		k := min(len(p.ids), n.durable-n.cut)
		for i := range max(k, 0) {
			if n.log[n.cut+i].id != p.ids[i] {
				w.collide(n, false)
				return
			}
		}
		if k == len(p.ids) {
			n.cut += k
			n.slot = n.cut
		}
	default:
		if n.flight == 0 && n.durable > n.cut && w.r.chance(0.7) {
			n.flight = n.cut + 1 + w.r.intn(n.durable-n.cut)
		}
		if n.flight > 0 {
			if ok {
				n.flight = min(n.flight, n.cut+len(p.ids))
			}
			ids := make([]int, n.flight-n.cut)
			for i, e := range n.log[n.cut:n.flight] {
				ids[i] = e.id
			}
			w.put(piece{n.number, n.cut}, ids, n.id)
			n.cut, n.slot, n.flight, n.listed.highest = n.flight, n.flight, 0, max(n.listed.highest, n.number)
		}
	}
	if w.r.chance(0.3) {
		if n.listed = w.list(); n.listed.highest > n.number {
			n.superseded = true
			w.stop(n, "superseded by a newer history")
		}
	}
}

// collide is a writer meeting other bytes where its log goes: its run is over for good and a disk that lost to another disk's log is set aside and restored; a run that trusts the store's end starts again.
func (w *world) collide(n *node, fence bool) {
	if w.trusting {
		n.on = false
		return
	}
	n.superseded = true
	if fence {
		w.stop(n, "the fence refused the old writer")
		return
	}
	w.stop(n, "met other bytes where its log goes")
	n.alive, n.gone = false, true
	w.asides++
	if !slices.ContainsFunc(w.nodes, func(o *node) bool { return o.restoring > 0 }) {
		w.restorer(false)
	}
}

// held is the yes the cut gives every step: the log the run compared or put, under a listing that may be old.
func (w *world) held(n *node) {
	if !n.on || n.superseded || n.listed.highest > n.number {
		return
	}
	for i := range min(n.cut, n.durable) {
		if _, done := w.confirmed[n.log[i].id]; !done {
			w.confirmed[n.log[i].id] = confirmation{i, n.number}
		}
	}
}

// put is an IfAbsent put into the store; the pieces of one number, shadows of deleted ones too, come from one disk.
func (w *world) put(key piece, ids []int, by cluster.MemberID) {
	for _, pieces := range []map[piece]stored{w.store, w.shadows} {
		for k, p := range pieces {
			if k.number == key.number && len(p.ids) > 0 && len(ids) > 0 && p.by != by {
				w.t.Fatalf("%s step %d: history %d holds pieces of %s and of %s", w.name, w.step, key.number, p.by, by)
			}
		}
	}
	if p, ok := w.store[key]; ok && p.deleted {
		w.shadows[key] = stored{ids: ids, by: by}
		return
	}
	w.store[key] = stored{ids: ids, by: by}
	if _, ok := w.forks[key.number]; !ok && len(ids) > 0 {
		w.forks[key.number] = key.from
	}
}

func (w *world) list() listing {
	var l listing
	for k, p := range w.store {
		if len(p.ids) > 0 {
			l.highest = max(l.highest, k.number)
		}
	}
	l.end = len(w.chainOf(l.highest))
	return l
}

// chainOf is the log of a history number as the store holds it: its parent's up to where it forked, then its own contiguous pieces; a fence ends it.
func (w *world) chainOf(number cluster.Term) []int {
	if number == 0 {
		return nil
	}
	fork, ok := w.forks[number]
	if !ok {
		return w.chainOf(number - 1)
	}
	chain := w.chainOf(number - 1)
	chain = slices.Clone(chain[:min(fork, len(chain))])
	for {
		p, ok := w.store[piece{number, len(chain)}]
		if !ok || len(p.ids) == 0 {
			return chain
		}
		chain = append(chain, p.ids...)
	}
}

// onChain checks every confirmed write lies on the chain of the store's highest history number.
func (w *world) onChain() {
	chain := w.chainOf(w.list().highest)
	for id, c := range w.confirmed {
		if c.index >= len(chain) || chain[c.index] != id {
			w.t.Fatalf("%s step %d: write %d confirmed in history %d at %d lies off the store's chain of %d writes", w.name, w.step, id, c.term, c.index, len(chain))
		}
	}
}

// TestRandomizedCore drives the whole core through crashes that lose what is not durable, lost, late, repeated and reordered messages, promotions carried out step by step, commit rule changes, membership changes, a lost disk replaced by a new member that rebuilds, follows as a copy and is admitted while the controller removes the old one, a new member lost after the commit rule was tightened to it, a lost disk retired by the platform, a removed member left alive after the yes, a controller asking for yes and for handovers, with and without asking first; it checks one primary per term, no confirmed or published write lost, no yes without a record confirmed by the majority and no commit rule left tightened to a lost disk; the one-instance shape, where a restore fences the old writer out of the store's log and the first piece under a number decides whose log it is, checks every confirmed write lies on the chain of the store's highest history (run with -unfenced, -trusting or -unkept to see it fail without the fence, without the first-piece rule, or with the first piece deleted).
func TestRandomizedCore(t *testing.T) {
	for _, askFirst := range []bool{true, false} {
		terms, writes, published, admissions, events := 0, 0, 0, 0, map[string]int{}
		for _, shape := range []struct{ size, members int }{{1, 1}, {3, 3}, {4, 5}, {5, 5}} {
			for seed := range uint64(15) {
				w := play(t, seed, shape.size, shape.members, askFirst)
				terms, writes, published, admissions = terms+len(w.primaries), writes+len(w.confirmed), published+len(w.published), admissions+w.admissions
				for e, n := range w.events {
					events[e] += n
				}
			}
		}
		t.Logf("asking first %v: %d terms, %d writes, %d published, %d admissions, %v", askFirst, terms, writes, published, admissions, events)
		if terms < 100 || writes < 1000 || admissions < 30 {
			t.Fatalf("asking first %v exercised too little: %d terms, %d writes, %d admissions", askFirst, terms, writes, admissions)
		}
		for _, e := range []string{"lost on a crash", "promotion window", "stale vote answer", "released under a tighter rule",
			"released under a looser rule", "yes to stop", "yes to remove", "yes to erase", "a copy follows", "replaced a lost member",
			"marked", "a rewind cut", "a rewind finished", "lost a disk while another is marked", "yes to retire",
			"named counting a retired member", "left alive after the yes", "a disk outside its membership won",
			"yes to hand over", "handed over", "lost a joiner before its admission", "a history began within the published log",
			"published ahead of the commit rule", "restored while the old instance serves", "the fence refused the old writer",
			"the restore met a moved end", "restored after the disk was lost", "superseded by a newer history",
			"a second restore began before the first one shipped", "met other bytes where its log goes",
			"a second restore promoted onto the same number", "a late restart met its history's first piece after a delete",
			"a disk that lost was set aside and restored"} {
			if events[e] == 0 {
				t.Fatalf("asking first %v never exercised %q: %v", askFirst, e, events)
			}
		}
	}
	for _, c := range regressions {
		play(t, c.seed, c.size, c.members, c.askFirst)
	}
}

// regressions are runs that once broke a promise: 423 and 962 once lost a confirmed write, and 55 (4 members of a configured 5) still does, when histories rank by their latest term start instead of the history number of their end; 5 got a yes to stop a member the log never knew; 28 (3 members, asking first off) loses a confirmed write when a diverged disk is rewound at once: the old primary is marked, then the new primary's disk is lost while the third member is behind; with one instance, 0 loses a confirmed write without the fence, and 1 without the first piece deciding (a writer that skips its history's first segment, or a delete that takes it).
var regressions = []struct {
	seed     uint64
	size     int
	members  int
	askFirst bool
}{{423, 3, 3, true}, {962, 3, 3, false}, {5, 3, 3, true}, {55, 4, 5, true}, {28, 3, 3, false}, {0, 1, 1, true}, {1, 1, 1, true}}

func play(t *testing.T, seed uint64, size, members int, askFirst bool) *world {
	w := newWorld(t, seed, size, members)
	w.askFirst, w.fenced, w.trusting, w.unkept = askFirst, !*unfenced, *trusting, *unkept
	w.name = fmt.Sprintf("seed %d of %d members, asking first %v:", seed, size, askFirst)
	w.run(800)
	return w
}
