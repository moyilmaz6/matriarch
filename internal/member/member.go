// Package member is an instance in a cluster of 3 or 5: it votes, leads, follows, and fences itself, by what safety decides.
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

// Postgres is the agent's Postgres with every command only a member gives it.
type Postgres interface {
	agent.Postgres
	Promote(ctx context.Context, term cluster.Term) error
	SetCommitRule(ctx context.Context, rule cluster.CommitRule) error
	Write(ctx context.Context, record cluster.Record) error
	// DryRewind runs the rewind without changing the disk and fails as Rewind does.
	DryRewind(ctx context.Context, from cluster.Upstream) error
	Rewind(ctx context.Context, from cluster.Upstream, primary cluster.Lineage) error
	Create(ctx context.Context) error
	PromotePrivately(ctx context.Context) error
	StartPrivately(ctx context.Context) error
	// Reached is the end of the last whole record the disk holds of history number, while it holds the segment where at lies; zero otherwise.
	Reached(ctx context.Context, number cluster.Term, at cluster.Position) (cluster.Position, error)
	// Close closes the application's database in Access's turn and returns the end of the log after it.
	Close(ctx context.Context) (cluster.Position, error)
	// Uncarried is what a following cannot carry row by row.
	Uncarried(ctx context.Context) (cluster.Uncarried, error)
	// Unfollow ends one following; each part is safe to repeat.
	Unfollow(ctx context.Context, slot string) error
	// Subscribe makes a follower's subscription to the slot at at on the primary from, in one transaction.
	Subscribe(ctx context.Context, from cluster.Upstream, slot string, at cluster.Position) error
	// Carried reads the sequences' values and the users the application made.
	Carried(ctx context.Context) (cluster.Carried, error)
	// Level gives this cluster what a switch carries; a user it cannot drop is kept unable to log in, never an error.
	Level(ctx context.Context, carried cluster.Carried) error
	// EndSubscription ends this cluster's subscription, leaving the slot to the cluster that holds it.
	EndSubscription(ctx context.Context) error
	Apply(ctx context.Context) error
	// Older says the data directory is of an older major than the image's programs.
	Older() bool
	// Upgrade converts the stopped data directory of the older major to the image's; unfit names what the image lacks when it cannot.
	Upgrade(ctx context.Context) (unfit string, err error)
	// Ahead starts a placed copy privately as a standby that replays the log of place as it is shipped, up to history number highest, restarting one that replays up to a lower number, checked as an upgrade checks it while it is of the older major: unfit names what the image lacks.
	Ahead(ctx context.Context, place string, highest cluster.Term) (unfit string, err error)
	// Carries names, on the disk built ahead replaying the log of place up to highest as Ahead keeps it, once its replay has passed past, what following cannot carry; empty when it carries everything.
	Carries(ctx context.Context, place string, highest cluster.Term, past cluster.Position) (why string, err error)
	// CatchUp replays the disk built ahead to point, taking no history above highest, and promotes it.
	CatchUp(ctx context.Context, place string, highest cluster.Term, point cluster.Point) error
	StartForMembers(ctx context.Context) error
	agent.StopLog
}

// Disk holds the member's vote memory, the other members' last known addresses and the mark of an unfinished rewind.
type Disk interface {
	Vote(ctx context.Context) (cluster.VoteMemory, error)
	RememberVote(ctx context.Context, memory cluster.VoteMemory) error
	Addresses(ctx context.Context) (map[cluster.MemberID]string, error)
	RememberAddresses(ctx context.Context, addresses map[cluster.MemberID]string) error
	// Marked says a rewind of this disk has not finished, and holds the log the disk keeps; Mark and Unmark return only once durable.
	Marked(ctx context.Context) (kept cluster.Log, marked bool, err error)
	Mark(ctx context.Context, kept cluster.Log) error
	Unmark(ctx context.Context) error
}

// Place is the cluster's markers in S3 beside what the store holds; a founding needs it, and a running cluster only its own "stopped here" marker.
type Place interface {
	State(ctx context.Context) (cluster.PlaceState, error)
	Sources(ctx context.Context, until cluster.Moment) ([]cluster.Source, error)
	Claim(ctx context.Context, id cluster.Identity) error
	Found(ctx context.Context, f cluster.Founded, stops cluster.ClusterID) error
	agent.StopPlace
}

// Desired reads the cluster's desired state again; the agent asks it every round, so a changed member count or founding is learned without a restart.
type Desired interface {
	Wanted(ctx context.Context) (Wanted, error)
}

// Wanted is what the config asks of the agent: the member count, what a founding should do, the cluster's name and the endpoint it serves; Named is the cluster it follows and takes the endpoint from; MaxLag is how far behind a standby may be and still serve reads; Stop is that the cluster stops here.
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

// Config: Desired gives the member count and the founding. The cluster's identity is not configured: the agent learns it from the place's identity marker, else from its disk's log, else from the log it copies from a live member.
type Config struct {
	Timers  Timers
	Desired Desired
}

// Timers are derived from the one timing setting by rendered.TimersOf.
type Timers struct {
	PlaceWait time.Duration
	// HandoverWait is how long a member whose log names another in a handover counts the primary as heard after it last heard it lead.
	HandoverWait time.Duration
	// SwitchWait is how long a primary that closed the cluster for a switch waits for the follower's majority.
	SwitchWait time.Duration
	// ReplaceAfter is how long the address of an instance outside the membership is kept after it was last heard.
	ReplaceAfter time.Duration
}

// Member is the role that votes and fences, run on the agent's body.
type Member struct {
	body   *agent.Agent
	base   agent.Config
	cfg    Config
	log    *slog.Logger
	clock  agent.Clock
	pg     Postgres
	peers  agent.Peers
	disk   Disk
	places Place
	cable  agent.Cable
	// serving reaches the cluster this one follows; it is never served, and nil for a cluster that follows no one.
	serving agent.Peers
	// dropReads closes the connections the read door forwarded.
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
	// stopAt is where the log ended when this primary run closed the cluster for its stop, zero while it has not.
	stopAt cluster.Position
	open   bool
	// unread is that this member has not read yet whether its cluster stopped here; it does not campaign, open or say it is ready.
	unread bool

	followed followed
}

// mark is the disk's mark of an unfinished rewind, with the log the disk keeps. cannotRewind stays once a rewind found it cannot work.
type mark struct {
	on           atomic.Bool
	kept         cluster.Log
	cannotRewind bool
}

// address is an instance's last known host and when it was last heard.
type address struct {
	host  string
	heard time.Time
}

// names are where the round announces and asks: every known address and the hosts the members' name last resolved to, resolved again off the round.
type names struct {
	targets   []string
	resolved  []string
	resolving bool
}

// foundingState is the founding as the last round decided it: on while it decides, what it waits for, why it is refused, the copy a fill found short, whether the founder's disk was made in this run, why it cannot be upgraded to the image's major, whether it is built ahead, and what following cannot carry on it.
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

// place is the place as last read first-hand since the founding last changed; asked counts those changes, so a read started before one is dropped.
type place struct {
	state     cluster.PlaceState
	sources   []cluster.Source
	takesOver cluster.Stopped
	read      bool
	reading   bool
	asked     int
}

// reads are this member's own judgement of its freshness: lag and whether it serves reads; hosts are the other members the read door last went to, and left takes this agent's own Postgres out of its read door until the next round.
type reads struct {
	lag    int64
	serves bool
	hosts  []string
	left   bool
}

// followed is when each following's slot was last asked for, shared with Keep.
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

// newer says a primary heard at at in term outranks the one counted: a newer term, or a later word in the same term.
func (p *primaryHeard) newer(at time.Time, term cluster.Term) bool {
	return term > p.term || term == p.term && at.After(p.seen)
}

type heard struct {
	status cluster.Status
	at     time.Time
}

// New takes serving, the cluster this one follows, as nil when it follows no one, and dropReads, which closes the connections the read door forwarded; pg is the body's Postgres.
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
