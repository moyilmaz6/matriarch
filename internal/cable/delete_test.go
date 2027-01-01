package cable

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/s3"
	"github.com/moyilmaz6/matriarch/internal/s3/s3test"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

func TestDeleteFoldersDeletesOnlyWhatIsOverAndExpired(t *testing.T) {
	server := s3test.NewServer()
	defer server.Close()
	store := server.URL + "/bucket"
	place, err := s3.ParsePlace(store)
	if err != nil {
		t.Fatal(err)
	}
	creds := aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: "key", SecretAccessKey: "secret"}, nil
	})
	client := s3.New(place, creds, nil)
	ctx := context.Background()
	segment := segmentFile(1, 0, cluster.SegmentSize)
	piece, fence := "abc/"+pieceKey(Piece{Number: 1, Segment: segment, From: 0}), "abc/"+pieceKey(Piece{Number: 1, Segment: segment, From: 16})
	kept := []string{
		"abc/" + stoppedMarker, "abc/identity.json", "abc/log/1", fence, "abcd/" + stoppedMarker, "abcd/identity.json", "live/identity.json", "live/log/1",
		"foundings/m.json", "certificates/e/i/request.json", "open/identity.json", "open/opened.json", "open/log/1", "givenup/identity.json",
	}
	for _, key := range kept {
		body := []byte("x")
		if key == fence {
			body = nil
		}
		if err := client.Put(ctx, key, body, s3.Always); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range []string{piece, strings.Replace(piece, "abc/", "givenup/", 1)} {
		if err := client.Put(ctx, key, make([]byte, seal.ObjectOverhead+16), s3.Always); err != nil {
			t.Fatal(err)
		}
	}
	c := New(Config{Store: func() string { return store }, Credentials: creds, Keep: time.Hour}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	expired := moment(time.Now().Add(-2 * time.Hour))
	if err := c.DeleteFolders(ctx, map[cluster.ClusterID]cluster.Moment{"abc": expired, "open": expired, "givenup": expired}); err != nil {
		t.Fatal(err)
	}
	objects, err := client.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	var left []string
	for _, o := range objects {
		left = append(left, o.Key)
	}
	slices.Sort(kept)
	if !slices.Equal(left, kept) {
		t.Errorf("left %v, want %v", left, kept)
	}
}
