package place

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/s3"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

func nameKey(name string) string { return namesDir + name + ".json" }

// names is which first birth a person said is a name's.
func (p *Place) names(ctx context.Context, c *seal.Store) (map[string]cluster.ClusterID, error) {
	objects, err := c.List(ctx, namesDir)
	if err != nil {
		return nil, failed(fmt.Errorf("list %s: %w", namesDir, err))
	}
	names := map[string]cluster.ClusterID{}
	for _, o := range objects {
		choice, err := readJSON[cluster.Stopped](ctx, c, o.Key)
		if err != nil {
			return nil, failed(err)
		}
		names[strings.TrimSuffix(strings.TrimPrefix(o.Key, namesDir), ".json")] = choice.HandedTo
	}
	return names, nil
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
	key := nameKey(a.Name)
	if a.After != "" {
		key = string(a.After) + "/" + nextKey
	}
	err = writeOnce(ctx, c, key, cluster.Stopped{Cluster: a.After, HandedTo: which, Answer: answer})
	if errors.Is(err, s3.ErrExists) {
		return nil
	}
	return failed(err)
}
