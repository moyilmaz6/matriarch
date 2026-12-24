// Package replica is a read replica in another region: it replays the log from the store, and never votes or confirms a write.
package replica

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/moyilmaz6/matriarch/internal/agent"
	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// Postgres is the body's Postgres with what only a replica asks of it.
type Postgres interface {
	agent.Postgres
	// Diverged is whether a history above the disk's own leaves it before end.
	Diverged(ctx context.Context, end cluster.Position) (bool, error)
	// DiskMajor is the Postgres major the data directory names, zero while it holds none; a disk that names none is cluster.ErrUnreadable.
	DiskMajor() (int, error)
}

// Place is the store's folders: a replica serves only from the live folder of its endpoint.
type Place interface {
	// Live is the last folder of the endpoint's one live chain, ErrChains while it has none or more than one; handedTo is the cluster the hand-over the replica replayed names, empty while it replayed none.
	Live(ctx context.Context, endpoint string, handedTo cluster.ClusterID) (cluster.Identity, error)
}

// Desired reads the replica's config again every round.
type Desired interface {
	Wanted(ctx context.Context) (Wanted, error)
}

// Wanted is what the config asks of a replica: the home endpoint it serves, the store its folders are in, and how far behind it may judge itself and still serve reads.
type Wanted struct {
	Endpoint string
	Store    string
	MaxLag   time.Duration
}

// Replica is the role of a read replica, run on the agent's body: a plain standby outside the cluster that replays its endpoint's log from the store only, never votes, never confirms and never reaches the primary.
type Replica struct {
	body    *agent.Agent
	base    agent.Config
	log     *slog.Logger
	clock   agent.Clock
	pg      Postgres
	cable   agent.Cable
	places  Place
	desired Desired
	major   int

	wanted   Wanted
	folder   folder
	known    cluster.Log
	postgres cluster.PostgresState
	exited   string
	// unreadable is whether the last round found the disk's log unreadable, which the controller erases as it does a member's.
	unreadable bool
	lag        int64
	serves     bool
}

// folder is the folder the replica replays from: its identity once the walk found it, whether the last walk found it live, why the disk is to be discarded after the walk moved on to another folder, why the endpoint has not one live chain, and whether a walk runs. The cable and Postgres read id off the loop, under mu.
type folder struct {
	mu       sync.Mutex
	id       cluster.ClusterID
	identity cluster.Identity
	live     bool
	moved    string
	chains   string
	reading  bool
}

func New(body *agent.Agent, pg Postgres, places Place, desired Desired, major int) *Replica {
	return &Replica{
		body: body, base: body.Config(), log: body.Log(), clock: body.Clock(),
		pg: pg, cable: body.Cable(), places: places, desired: desired, major: major, lag: -1,
	}
}

// Folder is the cluster whose folder the replica replays from, empty while it is not found.
func (r *Replica) Folder(context.Context) (cluster.ClusterID, error) {
	r.folder.mu.Lock()
	defer r.folder.mu.Unlock()
	return r.folder.id, nil
}

func (r *Replica) setFolder(identity cluster.Identity) {
	r.folder.mu.Lock()
	defer r.folder.mu.Unlock()
	r.folder.id, r.folder.identity = identity.Cluster, identity
}

func (r *Replica) Open(context.Context) error {
	r.log.Info("read replica started")
	return nil
}

func (r *Replica) LastWord(context.Context) { r.unserve() }

// Round keeps the disk a standby replaying the live folder from the store, while the majors of its programs, of the live folder and of its disk are one. Before any read of the disk's log it finds the disk's major: a disk of another major than the programs' is discarded once the programs are of the live folder's major, else it is kept untouched; with the programs not of the live folder's major, or the live folder not found, Postgres is stopped, so no session outlives it, and the disk is kept. Then it observes and judges its freshness against the store. An empty disk whose Postgres does not run is filled from the live folder, since a copy just started shows no log while it replays its first piece; a disk of another folder or on a history it can never follow is discarded and filled again, and one whose log cannot be read says so for the controller to erase. It serves reads only from the live folder, never once the log it replayed is handed over. It is ready while Postgres is up.
func (r *Replica) Round(ctx context.Context) error {
	switch w, err := r.desired.Wanted(ctx); {
	case err == nil:
		r.wanted = w
	case r.wanted.Store == "":
		r.unserve()
		return fmt.Errorf("read the config: %w", err)
	default:
		r.log.Warn("config unreadable, keeping the last one", "err", err)
	}
	if r.body.Busy() {
		r.unserve()
		return nil
	}
	r.readFolder(ctx)
	disk, err := r.pg.DiskMajor()
	if err != nil {
		r.unreadable = errors.Is(err, cluster.ErrUnreadable)
		r.unserve()
		return err
	}
	discards, holds := majors(r.major, r.folder.identity.Major, disk)
	if disk != 0 && disk != r.major {
		r.unreadable = false
		r.unserve()
		r.postgres = cluster.PostgresState{}
		if discards != "" {
			r.discard(ctx, discards)
		} else {
			r.body.Wait(holds)
		}
		return nil
	}
	log, state, err := r.observe(ctx)
	r.unreadable = errors.Is(err, cluster.ErrUnreadable)
	if err != nil {
		r.unserve()
		return err
	}
	r.known, r.postgres, r.exited = log, state, r.body.Exited()
	if r.folder.id == "" && log.Cluster != "" {
		r.setFolder(cluster.Identity{Cluster: log.Cluster})
	}
	if holds != "" {
		r.unserve()
		if state.Running {
			r.body.Aside(ctx, "stop", r.pg.Stop)
		}
		r.body.Wait(holds)
		return nil
	}
	r.lag, r.serves = r.body.Judge(ctx, state, log.Lineage, r.wanted.MaxLag)
	r.serves = r.serves && r.folder.live && r.folder.moved == "" && log.Cluster == r.folder.id && !log.Handed()
	r.body.SetRead(r.serves, nil)
	r.body.SetReady(state.Running)
	return r.keep(ctx, log, state)
}

// majors is what the replica does by the majors of its programs, of the live folder it follows (zero while it found none) and of its disk (zero while empty): it goes on only while all three are one; once its programs are of the live folder's major it discards a disk of another; else it holds, its Postgres stopped and its disk kept.
func majors(programs, live, disk int) (discards, holds string) {
	switch {
	case live == 0:
		return "", "the replica waits to find the live folder of its endpoint"
	case live != programs:
		return "", fmt.Sprintf("the live folder is Postgres %d, and this read replica's image is Postgres %d", live, programs)
	case disk != 0 && disk != programs:
		return fmt.Sprintf("the disk is Postgres %d, and the live folder and this read replica's image are Postgres %d", disk, programs), ""
	}
	return "", ""
}

// observe reads the log and then Postgres; a Postgres slower than primaryLost does not answer.
func (r *Replica) observe(ctx context.Context) (cluster.Log, cluster.PostgresState, error) {
	ctx, cancel := context.WithTimeout(ctx, r.base.Timers.PrimaryLost)
	defer cancel()
	log, err := r.pg.ReadLog(ctx)
	if err != nil {
		return cluster.Log{}, cluster.PostgresState{}, fmt.Errorf("read log: %w", err)
	}
	state, err := r.pg.Observe(ctx)
	if err != nil {
		return cluster.Log{}, cluster.PostgresState{}, fmt.Errorf("observe postgres: %w", err)
	}
	return log, state, nil
}

func (r *Replica) keep(ctx context.Context, log cluster.Log, state cluster.PostgresState) error {
	empty := log.Empty() && len(log.Lineage) == 0
	switch {
	case r.folder.moved != "" && empty && !state.Running:
		r.folder.moved = ""
	case r.folder.moved != "":
		r.discard(ctx, r.folder.moved)
		return nil
	}
	switch {
	case r.folder.id == "":
		if empty || !state.Running {
			r.body.Wait("the replica waits to find the live folder of its endpoint")
		}
		return nil
	case !empty && log.Cluster != "" && !cluster.Ours(r.folder.identity.Clusters(nil), log.Cluster):
		r.discard(ctx, fmt.Sprintf("the disk holds the log of cluster %s, which the live folder of cluster %s does not carry", log.Cluster, r.folder.id))
		return nil
	case empty && !state.Running:
		r.fill(ctx)
		return nil
	case empty:
		return nil
	}
	within, cancel := r.body.WithinRound(ctx)
	defer cancel()
	diverged, err := r.pg.Diverged(within, log.End)
	if err != nil {
		return fmt.Errorf("compare histories: %w", err)
	}
	if diverged {
		r.discard(ctx, "the disk followed a history the cluster left")
		return nil
	}
	if !state.Running {
		r.body.Aside(ctx, "start", r.pg.Start)
	}
	return nil
}

// fill fills the empty disk from the folder, naming it, so it files no proof or note into any folder, and starts it as a standby that replays the folder's log from the store; while the folder holds no copy or the store cannot be reached it waits.
func (r *Replica) fill(ctx context.Context) {
	r.unserve()
	place := cluster.Folder(r.wanted.Store, r.folder.id)
	r.body.Background(ctx, func(ctx context.Context) func() {
		_, err := r.cable.Fill(ctx, cluster.Fill{Place: place})
		if err == nil {
			err = r.pg.Start(ctx)
		}
		return func() {
			switch {
			case errors.Is(err, cluster.ErrUnreachable), errors.Is(err, cluster.ErrNoCopy):
				r.body.Wait("an empty disk waits for a copy in the folder to fill from")
			case r.body.Changed("fill", agent.ErrText(err)) && err != nil:
				r.log.Warn("fill failed; it is tried again next round", "err", err)
			}
		}
	})
}

func (r *Replica) discard(ctx context.Context, why string) {
	r.unserve()
	if r.body.Changed("discard", why) {
		r.log.Warn("the disk is discarded and filled again from the store", "why", why)
	}
	r.body.Aside(ctx, "discard", r.pg.Discard)
}

// readFolder walks the endpoint's folders off the round, one walk at a time, naming the cluster the hand-over the replica replayed names. Once the walk finds another folder live than the one the replica replays, the replica stops serving, its disk is discarded and it fills from that folder; while the walk cannot tell, it serves no reads, and while the endpoint has not one live chain its status says which.
func (r *Replica) readFolder(ctx context.Context) {
	if r.folder.reading {
		return
	}
	r.folder.reading = true
	var handedTo cluster.ClusterID
	if r.known.Cluster != "" && r.known.Cluster == r.folder.id && r.known.Handed() {
		handedTo = r.known.Follows().Cluster
	}
	endpoint := r.wanted.Endpoint
	go func() {
		read, cancel := context.WithTimeout(ctx, r.base.Timers.PrimaryLost)
		defer cancel()
		found, err := r.places.Live(read, endpoint, handedTo)
		r.body.Deliver(ctx, func() {
			r.folder.reading = false
			r.folder.chains = ""
			if errors.Is(err, cluster.ErrChains) {
				r.folder.chains = err.Error()
			}
			said := r.body.Changed("folder", agent.ErrText(err))
			switch {
			case err != nil:
				r.folder.live = false
				if said {
					r.log.Warn("the replica serves no reads: the live folder of its endpoint is not known", "err", err)
				}
			case found.Cluster != r.folder.id:
				if r.folder.id != "" {
					r.folder.moved = fmt.Sprintf("the folder of cluster %s is stopped or handed over, and cluster %s took over", r.folder.id, found.Cluster)
					r.log.Info("the replica's folder is stopped or handed over; it fills again from the cluster that took over", "from", r.folder.id, "to", found.Cluster)
				}
				r.unserve()
				r.setFolder(found)
				r.folder.live = true
			default:
				r.setFolder(found)
				r.folder.live = true
			}
		})
	}()
}

func (r *Replica) unserve() {
	r.lag, r.serves = -1, false
	r.body.SetRead(false, nil)
	r.body.SetReady(false)
}

// Receive answers only the controller's StatusRequest; a replica gives no other answer.
func (r *Replica) Receive(_ context.Context, in cluster.Inbound) {
	switch in.Message.(type) {
	case cluster.Status:
	case cluster.StatusRequest:
		in.Reply(r.statusAnswer())
	default:
		in.Reply(nil)
	}
}

func (r *Replica) statusAnswer() cluster.StatusAnswer {
	answer := cluster.StatusAnswer{
		Status: cluster.Status{
			Member: r.base.Self, Address: r.base.Address, Cluster: r.known.Cluster, Role: cluster.Standby,
			History: r.known.History(), Lineage: r.known.Lineage, Exited: r.exited, ServesReads: r.serves,
			NeedsReplacing: r.unreadable, Unreadable: r.unreadable,
		},
		Refused:         r.folder.chains,
		LiveMajor:       r.folder.identity.Major,
		Lag:             r.lag,
		Restart:         r.postgres.Restart,
		Lowered:         r.postgres.Lowered,
		Settings:        r.postgres.Settings,
		SettingsRefused: r.postgres.SettingsRefused,
		Matched:         r.postgres.Matched,
	}
	if used, size, err := r.pg.Disk(); err == nil {
		answer.DiskUsed, answer.DiskSize = used, size
	}
	if first, with, err := r.cable.Sealing(); err == nil {
		answer.FirstKey, answer.SealingWith = first, with
	}
	return answer
}
