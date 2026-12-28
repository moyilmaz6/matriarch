// Package member is an instance in a cluster of 3 or 5.
package member

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/moyilmaz6/matriarch/internal/agent"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/founding"
	"github.com/moyilmaz6/matriarch/internal/safety"
)

type Postgres interface {
	agent.Postgres
	Promote(ctx context.Context, term cluster.Term) error
	SetCommitRule(ctx context.Context, rule cluster.CommitRule) error
	Write(ctx context.Context, record cluster.Record) error
	DryRewind(ctx context.Context, from cluster.Upstream) error
	Rewind(ctx context.Context, from cluster.Upstream, primary cluster.Lineage) error
	Create(ctx context.Context) error
	PromotePrivately(ctx context.Context) error
	StartPrivately(ctx context.Context) error
	Reached(ctx context.Context, source cluster.History, last cluster.Position) (cluster.Position, error)
	Close(ctx context.Context) (cluster.Position, error)
	Uncarried(ctx context.Context) (cluster.Uncarried, error)
	Unfollow(ctx context.Context, slot string) error
	Subscribe(ctx context.Context, from cluster.Upstream, slot string, at cluster.Position) error
	Carried(ctx context.Context) (cluster.Carried, error)
	Level(ctx context.Context, carried cluster.Carried) error
	EndSubscription(ctx context.Context) error
	Apply(ctx context.Context) error
	Older() bool
	Upgrade(ctx context.Context) (unfit string, err error)
	Ahead(ctx context.Context, place string, highest cluster.Term) (unfit string, err error)
	Carries(ctx context.Context, place string, highest cluster.Term, past cluster.Position) (why string, err error)
	CatchUp(ctx context.Context, place string, highest cluster.Term, point cluster.Point) error
	StartForMembers(ctx context.Context) error
	agent.StopLog
}

type Disk interface {
	Vote(ctx context.Context) (cluster.VoteMemory, error)
	RememberVote(ctx context.Context, memory cluster.VoteMemory) error
	Addresses(ctx context.Context) (map[cluster.MemberID]string, error)
	RememberAddresses(ctx context.Context, addresses map[cluster.MemberID]string) error
	Marked(ctx context.Context) (kept cluster.Log, marked bool, err error)
	Mark(ctx context.Context, kept cluster.Log) error
	Unmark(ctx context.Context) error
}

type Place interface {
	State(ctx context.Context) (cluster.PlaceState, error)
	Sources(ctx context.Context, until cluster.Moment) ([]cluster.Source, error)
	Claim(ctx context.Context, id cluster.Identity) error
	Found(ctx context.Context, f cluster.Founded, stops cluster.ClusterID) error
	agent.StopPlace
}

type Desired interface {
	Wanted(ctx context.Context) (Wanted, error)
}

type Wanted struct {
	Members  int
	Founding founding.Intent
	Store    string
	Name     string
	Endpoint string
	Named    string
	MaxLag   time.Duration
	Stop     bool
}

type Config struct {
	Timers  Timers
	Desired Desired
}

type Timers struct {
	PlaceWait    time.Duration
	HandoverWait time.Duration
	SwitchWait   time.Duration
	ReplaceAfter time.Duration
}

type Member struct {
	body      *agent.Agent
	base      agent.Config
	cfg       Config
	log       *slog.Logger
	clock     agent.Clock
	pg        Postgres
	peers     agent.Peers
	disk      Disk
	places    Place
	cable     agent.Cable
	serving   agent.Peers
	dropReads func()

	memory     cluster.VoteMemory
	wanted     Wanted
	known      safety.Knowledge
	announced  cluster.Status
	heard      map[cluster.MemberID]heard
	addresses  map[cluster.MemberID]address
	names      names
	primary    primaryHeard
	quietUntil time.Time
	exited     string
	replace    string
	mark       mark

	founding     foundingState
	place        place
	reads        reads
	heardServing heardServing
	broken       string
	switching    switching
	stopping     *agent.Stopping
	open         bool
	unread       bool

	followed followed
}

type mark struct {
	on           atomic.Bool
	kept         cluster.Log
	cannotRewind bool
}

type address struct {
	host  string
	heard time.Time
}

type names struct {
	targets   []string
	resolved  []string
	resolving bool
}

type foundingState struct {
	on        bool
	waits     string
	refused   string
	short     string
	made      bool
	unfit     string
	ahead     bool
	uncarried string
}

type place struct {
	state     cluster.PlaceState
	sources   []cluster.Source
	takesOver cluster.Stopped
	read      bool
	reading   bool
	asked     int
}

type reads struct {
	lag    int64
	serves bool
	hosts  []string
	left   bool
}

type followed struct {
	mu sync.Mutex
	at map[string]time.Time
}

type primaryHeard struct {
	seen  time.Time
	from  cluster.MemberID
	term  cluster.Term
	ended time.Time
}

func (p *primaryHeard) count(at time.Time, from cluster.MemberID, term cluster.Term) {
	p.seen, p.from, p.term = at, from, term
}

func (p *primaryHeard) newer(at time.Time, term cluster.Term) bool {
	return term > p.term || term == p.term && at.After(p.seen)
}

type heard struct {
	status cluster.Status
	at     time.Time
}

func New(body *agent.Agent, cfg Config, pg Postgres, disk Disk, places Place, serving agent.Peers, dropReads func()) *Member {
	return &Member{
		body: body, base: body.Config(), cfg: cfg, log: body.Log(), clock: body.Clock(),
		pg: pg, peers: body.Peers(), disk: disk, places: places, cable: body.Cable(), serving: serving, dropReads: dropReads,
		heard:        map[cluster.MemberID]heard{},
		addresses:    map[cluster.MemberID]address{},
		heardServing: heardServing{statuses: map[cluster.MemberID]servingStatus{}},
		followed:     followed{at: map[string]time.Time{}},
		stopping:     agent.NewStopping(body, places, pg, cfg.Timers.PlaceWait),
	}
}

func (a *Member) LastWord(ctx context.Context) {
	k, err := a.observe(ctx)
	if err != nil {
		a.log.Warn("no last status", "err", err)
		return
	}
	a.known = k
	a.reads.lag, a.reads.serves = -1, false
	a.announced = a.status(k, a.hearsay(k))
	a.announce(ctx)
}

func (a *Member) Open(ctx context.Context) error {
	memory, err := a.disk.Vote(ctx)
	if err != nil {
		return fmt.Errorf("read vote memory: %w", err)
	}
	addresses, err := a.disk.Addresses(ctx)
	if err != nil {
		return fmt.Errorf("read known addresses: %w", err)
	}
	kept, marked, err := a.disk.Marked(ctx)
	if err != nil {
		return fmt.Errorf("read the mark: %w", err)
	}
	a.memory = memory
	if marked {
		a.keepMark(kept)
	}
	now := a.clock.Now()
	for id, host := range addresses {
		a.addresses[id] = address{host: host, heard: now}
	}
	a.primary.seen = now
	a.log.Info("agent started", "term", memory.Term)
	return nil
}
