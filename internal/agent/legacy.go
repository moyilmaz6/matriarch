package agent

import (
	"context"
	"fmt"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// olderEnd is the end of a database whose log handed over in the words of v0.2.6, which do not hold it.
func (s *Stopping) olderEnd(ctx context.Context, old, id cluster.ClusterID) (cluster.Stopped, error) {
	holds, err := s.place.Holds(ctx, old)
	return cluster.Stopped{Cluster: old, History: holds.Shipped, HandedTo: id}, err
}

// endInLog reads the end of a database from its log, where the switch is written in the words of v0.2.6.
func (s *Stopping) endInLog(ctx context.Context, log cluster.Log) (cluster.Stopped, error) {
	through := cluster.History{Term: log.History().Term, End: max(log.SwitchAt(), log.TermAt)}
	holds, err := s.place.Holds(ctx, log.Cluster)
	switch {
	case err != nil:
		return cluster.Stopped{}, err
	case holds.Shipped.Behind(through):
		return cluster.Stopped{}, fmt.Errorf("the store holds the log up to %s on history number %d, short of the switch at %s", holds.Shipped.End, holds.Shipped.Term, through.End)
	}
	last, at, err := s.log.LastRecord(ctx, through.Term, holds.Shipped.End)
	if err != nil {
		return cluster.Stopped{}, err
	}
	return cluster.Stopped{Cluster: log.Cluster, History: cluster.History{Term: through.Term, End: at}, Last: last, HandedTo: log.Follows().Cluster}, nil
}
