package place

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/s3/s3test"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

func placeOf(t *testing.T, places Places) *Place {
	t.Helper()
	keys, err := seal.ParseKeys([]byte(base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32)))))
	if err != nil {
		t.Fatal(err)
	}
	return New(Config{
		Places: func() Places { return places },
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "key", SecretAccessKey: "secret"}, nil
		}),
		Keys: func() (seal.Keys, error) { return keys, nil },
	}, nil, slog.New(slog.DiscardHandler))
}

// A store that lets a record be written again lets two databases both believe they came first.
func TestAStoreThatTakesASecondWriteIsRefused(t *testing.T) {
	server := s3test.NewServer()
	defer server.Close()
	sound := Places{Store: server.URL + "/bucket", Mark: "m"}
	for range 3 {
		if state, err := placeOf(t, sound).State(t.Context()); err != nil || !state.Reachable || state.Refused != "" {
			t.Fatalf("a sound store answers %+v, %v", state, err)
		}
	}
	probe := placeOf(t, sound)
	c, err := probe.client(sound.Store)
	if err != nil {
		t.Fatal(err)
	}
	if held, err := c.List(t.Context(), ""); err != nil || len(held) != 1 {
		t.Fatalf("three starts left %+v (%v), want one object", held, err)
	}
	l := ledger{t: t, store: sound.Store}
	l.dayOne("a")
	own := placeOf(t, Places{Store: sound.Store, Mark: "lines of a"})
	own.listing = noLog{}
	keeps := server.Config.Handler
	server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Del("If-None-Match")
		keeps.ServeHTTP(w, r)
	})
	if state, err := placeOf(t, sound).State(t.Context()); err != nil || state.Reachable || state.Refused == "" {
		t.Fatalf("a store that takes a second write answers %+v, %v; want it refused", state, err)
	}
	if err := placeOf(t, sound).Claim(t.Context(), cluster.Identity{Cluster: "b"}); err == nil {
		t.Fatal("a database is made on a store that takes a second write")
	}
	if err := placeOf(t, sound).Stop(t.Context(), cluster.Stopped{Cluster: "a", HandedTo: "b"}); err == nil {
		t.Fatal("a database is ended on a store that takes a second write")
	}
	if state, err := own.State(t.Context()); err != nil || !state.Reachable || state.Refused != "" || state.Unsafe == "" {
		t.Fatalf("a database that exists reads %+v, %v once its store takes a second write; want it to run, and told", state, err)
	}
	if end, err := own.Stopped(t.Context(), "a"); err != nil || !end.Empty() {
		t.Fatalf("its end reads %+v, %v; want it known that it has none, so that it opens again", end, err)
	}
	server.Close()
	if state, err := placeOf(t, sound).State(t.Context()); !errors.Is(err, cluster.ErrUnreachable) || state.Refused != "" {
		t.Fatalf("a store out of reach answers %+v, %v; want it unknown, not refused", state, err)
	}
}

func TestOneOfTwoClaimsWins(t *testing.T) {
	server := s3test.NewServer()
	defer server.Close()
	ctx := context.Background()
	for round := range 10 {
		mark := fmt.Sprintf("m%d", round)
		places := Places{Store: server.URL + "/bucket", Mark: mark}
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
			p := placeOf(t, places)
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
		p := placeOf(t, places)
		claim, err := p.Claimed(ctx, mark)
		if err != nil || claim.Cluster != ids[won].Cluster {
			t.Errorf("round %d: the claim names %q (%v), want the winner %s", round, claim.Cluster, err, ids[won].Cluster)
		}
		if marker, err := p.Identity(ctx, ids[lost].Cluster); err != nil || !marker.Empty() {
			t.Errorf("round %d: the loser's folder holds identity %+v (%v)", round, marker, err)
		}
	}
}
