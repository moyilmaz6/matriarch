package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/controller"
	"github.com/moyilmaz6/matriarch/internal/founding"
	"github.com/moyilmaz6/matriarch/internal/kube"
	"github.com/moyilmaz6/matriarch/internal/place"
	"github.com/moyilmaz6/matriarch/internal/rendered"
	"github.com/moyilmaz6/matriarch/internal/s3/s3test"
	"github.com/moyilmaz6/matriarch/internal/seal"
)

type noLog struct{ place.Listing }

func (noLog) Holds(context.Context, string, cluster.Moment) (cluster.Holds, error) {
	return cluster.Holds{}, nil
}

func placeUnder(t *testing.T, cfg rendered.Config) *place.Place {
	t.Helper()
	keys, err := seal.ParseKeys([]byte(base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32)))))
	if err != nil {
		t.Fatal(err)
	}
	creds := aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: "key", SecretAccessKey: "secret"}, nil
	})
	sealed := sealing{keys: func() (seal.Keys, error) { return keys, nil }}
	return newPlace(func() rendered.Config { return cfg }, creds, sealed, noLog{}, nil, 0, slog.New(slog.DiscardHandler))
}

type file []byte

func (f file) Config(context.Context) ([]byte, error) { return f, nil }

var errRendered = errors.New("rendered")

type emptyKubernetes struct {
	controller.Kubernetes
	stop     context.CancelFunc
	rendered map[string]string
	said     string
}

func (emptyKubernetes) ListPods(context.Context, kube.Labels) ([]kube.Pod, error) { return nil, nil }

func (emptyKubernetes) ListClaims(context.Context, kube.Labels) ([]kube.Claim, error) {
	return nil, nil
}

func (emptyKubernetes) ListConfigMaps(context.Context, kube.Labels) ([]kube.ConfigMap, error) {
	return nil, nil
}

func (emptyKubernetes) GetService(context.Context, string) (kube.Service, error) {
	return kube.Service{}, kube.ErrNotFound
}

func (k *emptyKubernetes) CreateConfigMap(_ context.Context, cm kube.ConfigMap) error {
	k.rendered = cm.Data
	k.stop()
	return errRendered
}

func (k *emptyKubernetes) CreateEvent(_ context.Context, e kube.Event) error {
	k.said = e.Message
	k.stop()
	return nil
}

func podsRun(t *testing.T, cfg config.Config) (pods rendered.Config, refused string) {
	t.Helper()
	body, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	k := &emptyKubernetes{stop: stop}
	connect := func(read func() rendered.Config, _ func() cluster.ClusterID) (controller.Members, controller.Place, controller.Cable, error) {
		return nil, placeUnder(t, read()), nil, nil
	}
	if err := controller.New(cfg, file(body), k, connect, nil, kube.ObjectRef{}, slog.New(slog.DiscardHandler)).Run(ctx); err != nil {
		t.Fatal(err)
	}
	if k.said != "" {
		return pods, k.said
	}
	pods, err = rendered.Parse([]byte(k.rendered[controller.KeyConfig]))
	if err != nil {
		t.Fatal(err)
	}
	return pods, ""
}

// Everything in Kubernetes can be lost, and the file at hand can be older than the database.
func TestAnOlderFileRunsTheNewestDatabase(t *testing.T) {
	id := func(c string) cluster.ClusterID { return cluster.ClusterID(strings.Repeat(c, 32)) }
	three, err := cluster.NewMembership("x", "y", "z")
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		births  string
		restore string
		recover bool
		want    string
		refused bool
	}{
		"nothing happened since":   {births: "a", want: "a"},
		"upgraded":                 {births: "a upgraded:b", want: "b"},
		"recovered":                {births: "a recovered:b", want: "b"},
		"recovered twice":          {births: "a recovered:b recovered:c", want: "c"},
		"recovered, then upgraded": {births: "a recovered:b upgraded:c", want: "c"},
		"the file no longer says it was restored":           {births: "restored:a", want: "a"},
		"the file still holds the lines of an old recovery": {births: "a recovered:b", restore: "a", recover: true, want: "b"},
		"the file restores another one over the name":       {births: "a", restore: "f", refused: true},
	} {
		t.Run(name, func(t *testing.T) {
			server := s3test.NewServer()
			defer server.Close()
			older := config.Default()
			older.Name, older.New, older.App.PasswordSecret, older.Certificates.Issuer.Name = "orders", true, "p", "i"
			older.Archive.Store, older.Archive.Key = server.URL+"/bucket", "k"
			older.Kubernetes.Namespace, older.Kubernetes.Image = "shop", "matriarch"
			folder := func(c string) []string { return []string{cluster.Folder(older.Archive.Store, id(c))} }
			var last cluster.ClusterID
			n := 1
			for _, birth := range strings.Fields(tc.births) {
				how, who, ok := strings.Cut(birth, ":")
				if !ok {
					how, who = "", birth
				}
				lines, born := rendered.Config{Config: older}, cluster.Identity{Cluster: id(who), Founder: "x", Membership: three, Endpoint: "orders", FromCluster: last}
				switch how {
				case "restored":
					lines.Archive.RestoreFrom = folder("f")
					born.From, born.FromCluster = folder("f")[0], id("f")
				case "recovered":
					born.From, born.TakesOver, born.Declared = cluster.Folder(older.Archive.Store, last), last, []cluster.MemberID{"y", "z"}
				case "upgraded":
					n++
					lines.Name, lines.Change.Built = config.ClusterName("orders", n), true
					born.From, born.Follows = cluster.Folder(older.Archive.Store, last), true
				}
				p := placeUnder(t, lines)
				err := p.Claim(t.Context(), born)
				if last != "" {
					err = errors.Join(err, p.Stop(t.Context(), cluster.Stopped{Cluster: last, HandedTo: born.Cluster}))
				}
				err = errors.Join(err, p.Found(t.Context(), cluster.Founded{Cluster: born.Cluster}))
				if err != nil {
					t.Fatal(err)
				}
				last = born.Cluster
			}
			if tc.restore != "" {
				older.Archive.RestoreFrom = folder(tc.restore)
			}
			if tc.recover {
				older.Recover = config.Recover{Lost: []string{"y", "z"}, By: "ops"}
			}
			pods, why := podsRun(t, older)
			if refused := strings.Contains(why, "give it a new name"); refused || tc.refused || why != "" {
				if refused != tc.refused {
					t.Fatalf("it says %q, want it refused: %v", why, tc.refused)
				}
				return
			}
			state, err := placeUnder(t, pods).State(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			d, _ := founding.Decide(founding.Knowledge{Self: "new", Members: pods.Instances, Intent: intent(pods), Place: state})
			rebuilds := slices.ContainsFunc(d.Steps, func(s founding.Step) bool { _, ok := s.(founding.Rebuild); return ok })
			if !rebuilds || state.Identity.Cluster != id(tc.want) {
				t.Fatalf("an empty disk of %s does %+v with database %q, want it filled from %q", pods.Name, d.Steps, state.Identity.Cluster, id(tc.want))
			}
		})
	}
}

// Taken for a restore, or for no founding at all, they keep the database from being rebuilt when its machines are lost.
func TestTheLinesOfAnOldRecoveryAreNothingToThisVersion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	old := `{"name":"orders","new":false,"recover":{"lost":["y","z"],"by":"ops"},"archive":{"store":"http://s3.test/bucket","restoreFrom":["http://s3.test/bucket/` + strings.Repeat("a", 32) + `"],"key":"k"},"app":{"passwordSecret":"p"},"certificates":{"issuer":{"name":"i"}},"members":"orders-members","change":{"stop":false}}`
	if err := os.WriteFile(path, []byte(old), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := load(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := intent(cfg); got.Kind != founding.DayOne || got.Name != "orders" {
		t.Fatalf("the agent sets out to %+v", got)
	}
}
