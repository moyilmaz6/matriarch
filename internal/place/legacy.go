package place

import (
	"context"
	"errors"
	"slices"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/s3"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

// endOf is the end of a database and the one it leads to. An end written by v0.2.6 may not name it, and two may have come after it; then a person says which.
func (p *Place) endOf(ctx context.Context, c *seal.Store, births []cluster.Identity) func(cluster.ClusterID) (cluster.Stopped, error) {
	return func(id cluster.ClusterID) (cluster.Stopped, error) {
		end, err := readJSON[cluster.Stopped](ctx, c.In(string(id)), stoppedKey)
		if err != nil || end.Empty() || !end.Answer.Empty() {
			return end, failed(err)
		}
		var took, founded []cluster.ClusterID
		for _, b := range births {
			if b.TakesOver != id {
				continue
			}
			took = append(took, b.Cluster)
			switch is, err := p.founded(ctx, c, b.Cluster); {
			case err != nil:
				return cluster.Stopped{}, err
			case is || b.Cluster == end.HandedTo:
				founded = append(founded, b.Cluster)
			}
		}
		if end.HandedTo != "" && !slices.Contains(founded, end.HandedTo) {
			founded = append(founded, end.HandedTo)
		}
		if len(founded) == 0 {
			founded = took
		}
		switch len(founded) {
		case 0:
			return end, nil
		case 1:
			end.HandedTo = founded[0]
			return end, nil
		}
		end.HandedTo, err = p.chosen(ctx, c, &cluster.Ambiguous{After: id, Could: founded})
		return end, err
	}
}

func choiceKey(a *cluster.Ambiguous) string {
	if a.After != "" {
		return string(a.After) + "/" + nextKey
	}
	return namesDir + a.Name + ".json"
}

func (p *Place) chosen(ctx context.Context, c *seal.Store, a *cluster.Ambiguous) (cluster.ClusterID, error) {
	choice, err := readJSON[cluster.Stopped](ctx, c, choiceKey(a))
	switch {
	case err != nil:
		return "", failed(err)
	case choice.HandedTo == "":
		return "", a
	}
	return choice.HandedTo, nil
}

// Choose keeps what a person said where the store of v0.2.6 cannot tell. The first answer stays.
func (p *Place) Choose(ctx context.Context, a *cluster.Ambiguous, which cluster.ClusterID, answer cluster.LossAnswer) error {
	if err := p.proveWrittenOnce(ctx); err != nil {
		return err
	}
	c, err := p.client(p.cfg.Places().Store)
	if err != nil {
		return err
	}
	err = writeOnce(ctx, c, choiceKey(a), cluster.Stopped{Cluster: a.After, HandedTo: which, Answer: answer})
	if errors.Is(err, s3.ErrExists) {
		return nil
	}
	return failed(err)
}

func (p *Place) openedBefore(ctx context.Context, c *seal.Store, id cluster.ClusterID) (bool, error) {
	birth, err := readJSON[cluster.Identity](ctx, c.In(string(id)), identityKey)
	if err != nil || birth.Empty() || birth.Name != "" {
		return false, failed(err)
	}
	if birth.Follows {
		end, err := readJSON[cluster.Stopped](ctx, c.In(string(birth.FromCluster)), stoppedKey)
		return end.HandedTo == id, failed(err)
	}
	founded, err := readJSON[cluster.Founded](ctx, c.In(string(id)), foundedKey)
	return !founded.Empty(), failed(err)
}
