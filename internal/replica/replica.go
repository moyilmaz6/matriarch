// Package replica is a read replica in another region.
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

type Postgres interface {
	agent.Postgres
	Diverged(ctx context.Context, end cluster.Position) (bool, error)
	DiskMajor() (int, error)
}

type Place interface {
	Chain(ctx context.Context, name string, handed cluster.Stopped) ([]cluster.Identity, error)
}

type Desired interface {
	Wanted(ctx context.Context) (Wanted, error)
}

type Wanted struct {
	Endpoint string
	Store    string
	MaxLag   time.Duration
}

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

	wanted     Wanted
	folder     folder
	known      cluster.Log
	postgres   cluster.PostgresState
	exited     string
	unreadable bool
	lag        int64
	serves     bool
}

type folder struct {
	mu       sync.Mutex
	id       cluster.ClusterID
	identity cluster.Identity
	live     bool
	moved    string
	unknown  string
	reading  bool
}

func New(body *agent.Agent, pg Postgres, places Place, desired Desired, major int) *Replica {
	return &Replica{
		body: body, base: body.Config(), log: body.Log(), clock: body.Clock(),
		pg: pg, cable: body.Cable(), places: places, desired: desired, major: major, lag: -1,
	}
}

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

func (r *Replica) readFolder(ctx context.Context) {
	if r.folder.reading {
		return
	}
	r.folder.reading = true
	var handed cluster.Stopped
	if r.known.Cluster != "" && r.known.Cluster == r.folder.id && r.known.Handed() {
		handed = cluster.Stopped{Cluster: r.known.Cluster, HandedTo: r.known.Follows().Cluster}
	}
	endpoint := r.wanted.Endpoint
	go func() {
		read, cancel := context.WithTimeout(ctx, r.base.Timers.PrimaryLost)
		defer cancel()
		var found cluster.Identity
		chain, err := r.places.Chain(read, endpoint, handed)
		switch {
		case err != nil:
		case len(chain) == 0:
			err = fmt.Errorf("%w: the storage holds no database named %s yet", cluster.ErrNoCurrent, endpoint)
		default:
			found = chain[len(chain)-1]
		}
		r.body.Deliver(ctx, func() {
			r.folder.reading = false
			r.folder.unknown = ""
			if errors.Is(err, cluster.ErrNoCurrent) {
				r.folder.unknown = err.Error()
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
		Refused:         r.folder.unknown,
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
