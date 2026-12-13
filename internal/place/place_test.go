package place

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/s3/s3test"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

// TestOneOfTwoClaimsWins guards decisions 1 and 5, which pick the founder by the first claim: of two claims under one mark at once, exactly one wins and the claim names it, the other gets ErrTaken and its folder no identity marker.
func TestOneOfTwoClaimsWins(t *testing.T) {
	server := s3test.NewServer()
	defer server.Close()
	keys, err := seal.ParseKeys([]byte(base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32)))))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for round := range 10 {
		mark := fmt.Sprintf("m%d", round)
		cfg := Config{
			Places: func() Places { return Places{Store: server.URL + "/bucket", Mark: mark} },
			Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
				return aws.Credentials{AccessKeyID: "key", SecretAccessKey: "secret"}, nil
			}),
			Keys: func() (seal.Keys, error) { return keys, nil },
		}
		ids := [2]cluster.Identity{}
		errs := [2]error{}
		var start, done sync.WaitGroup
		start.Add(1)
		for i := range ids {
			member := cluster.MemberID(fmt.Sprintf("m%d", i))
			membership, err := cluster.NewMembership(member)
			if err != nil {
				t.Fatal(err)
			}
			ids[i] = cluster.Identity{Cluster: cluster.ClusterID(fmt.Sprintf("c%d-%d", round, i)), Founder: member, Membership: membership, From: "s3://source", FromCluster: "source", Endpoint: "e"}
			p := New(cfg, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
			done.Go(func() {
				start.Wait()
				errs[i] = p.Claim(ctx, ids[i])
			})
		}
		start.Done()
		done.Wait()
		won := 0
		if errs[1] == nil {
			won = 1
		}
		lost := 1 - won
		if errs[won] != nil || !errors.Is(errs[lost], cluster.ErrTaken) {
			t.Fatalf("round %d: claims answered %v and %v, want one nil and one ErrTaken", round, errs[0], errs[1])
		}
		p := New(cfg, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
		claim, err := p.Claimed(ctx, mark)
		if err != nil || claim.Cluster != ids[won].Cluster {
			t.Errorf("round %d: the claim names %q (%v), want the winner %s", round, claim.Cluster, err, ids[won].Cluster)
		}
		if marker, err := p.Identity(ctx, ids[lost].Cluster); err != nil || !marker.Empty() {
			t.Errorf("round %d: the loser's folder holds identity %+v (%v)", round, marker, err)
		}
	}
}
