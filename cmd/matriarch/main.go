// Command matriarch is the operator, and the agent beside every Postgres, in one binary.
//
// The binary verifies an https store by the CA roots it carries, wherever it runs: the Postgres image holds one self-signed certificate, which Go would take for the system's roots.
//
//go:debug x509usefallbackroots=1
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"

	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/endpoint"
	"github.com/moyilmaz6/matriarch/internal/agent"
	"github.com/moyilmaz6/matriarch/internal/authority"
	"github.com/moyilmaz6/matriarch/internal/cable"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/controller"
	"github.com/moyilmaz6/matriarch/internal/disk"
	"github.com/moyilmaz6/matriarch/internal/door"
	"github.com/moyilmaz6/matriarch/internal/founding"
	"github.com/moyilmaz6/matriarch/internal/kube"
	"github.com/moyilmaz6/matriarch/internal/member"
	"github.com/moyilmaz6/matriarch/internal/peers"
	"github.com/moyilmaz6/matriarch/internal/place"
	"github.com/moyilmaz6/matriarch/internal/postgres"
	"github.com/moyilmaz6/matriarch/internal/rendered"
	"github.com/moyilmaz6/matriarch/internal/replica"
	"github.com/moyilmaz6/matriarch/internal/seal"
	"github.com/moyilmaz6/matriarch/internal/single"
	"github.com/moyilmaz6/matriarch/internal/standin"

	_ "golang.org/x/crypto/x509roots/fallback"
)

// version is set when the binary is built: -ldflags "-X main.version=...".
var version = "dev"

var (
	errUsage = errors.New("usage: matriarch operator|version|agent|take|fetch-log|copy|probe|prove|count [flags]")
	// errNotInArchive exits 1: Postgres takes it as the end of what the archive holds.
	errNotInArchive = errors.New("not in the archive")
	// errAbortRecovery exits 126, which Postgres treats as fatal: a promoting restore stops rather than end on a short history.
	errAbortRecovery = errors.New("the archive cannot be read; recovery stops")
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, log, os.Args[1:])
	stop()
	switch {
	case errors.Is(err, errUsage):
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	case errors.Is(err, errNotInArchive):
		os.Exit(1)
	case errors.Is(err, errAbortRecovery):
		log.Error("stopped", "err", err)
		os.Exit(126)
	case err != nil:
		log.Error("stopped", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, log *slog.Logger, args []string) error {
	if len(args) == 0 {
		return errUsage
	}
	switch args[0] {
	case controller.CommandOperator:
		return runOperator(ctx, log, args[1:])
	case controller.CommandVersion:
		_, err := fmt.Println(version)
		return err
	case controller.CommandAgent:
		return runAgent(ctx, log, args[1:])
	case controller.CommandTake:
		return runTake(ctx, log, args[1:])
	case controller.CommandFetchLog:
		return runFetchLog(ctx, log, args[1:])
	case controller.CommandCopy:
		return runCopy(args[1:])
	case controller.CommandProbe:
		return runProbe(ctx, args[1:])
	case controller.CommandProve:
		return runProve(ctx, log, args[1:])
	case controller.CommandCount:
		return runCount(ctx, log, args[1:])
	}
	return errUsage
}

func runAgent(ctx context.Context, log *slog.Logger, args []string) error {
	flags := flag.NewFlagSet(controller.CommandAgent, flag.ContinueOnError)
	configPath := flags.String(controller.FlagConfig, controller.ConfigFile, "the cluster's desired state")
	data := flags.String(controller.FlagData, controller.DataDir, "the data disk")
	tlsDir := flags.String(controller.FlagTLS, controller.TLSDir, "this member's certificate directory")
	replicaCertificate := flags.String(controller.FlagReplicaCertificate, controller.ReplicaCertificateDir, "a read replica's Postgres certificate directory: its install's read replicas' certificate")
	passwordFile := flags.String(controller.FlagPassword, controller.PasswordFile, "the file that holds the application's password")
	credentialsDir := flags.String(controller.FlagCredentials, controller.CredentialsDir, "the directory of the archive's credentials")
	archiveKey := flags.String(controller.FlagArchiveKey, controller.ArchiveKeyFile, "the key file that seals all the store holds")
	storeAuthority := flags.String(controller.FlagStoreAuthority, "", "the store's own certificate authority; empty is the roots the binary carries")
	address := flags.String(controller.FlagAddress, "", "this member's host, as the others reach it")
	if err := flags.Parse(args); err != nil {
		return fmt.Errorf("%w: %w", errUsage, err)
	}
	if *address == "" {
		return fmt.Errorf("%w: -address is required", errUsage)
	}
	cfg, err := load(*configPath)
	if err != nil {
		return err
	}
	log = log.With("cluster", cfg.Name)
	sealed, err := readKeys(*archiveKey, *storeAuthority)
	if err != nil {
		return err
	}
	store := disk.New(*data, log)
	self, err := store.Open(ctx)
	if err != nil {
		return fmt.Errorf("open disk: %w", err)
	}
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	tlsConfig, err := keeperTLS(*tlsDir)
	if err != nil {
		return err
	}
	network, err := members(cfg, tlsConfig, log)
	if err != nil {
		return err
	}
	followed, err := serving(cfg.Change, tlsConfig, log)
	if err != nil {
		return err
	}
	timers := rendered.TimersOf(cfg.Timing)
	pgdata := filepath.Join(*data, "pgdata")
	pgTLS := *tlsDir
	if cfg.Replicas() {
		pgTLS = *replicaCertificate
	}
	bin, share, err := postgres.Programs(ctx)
	if err != nil {
		return err
	}
	major, err := postgres.Major(ctx)
	if err != nil {
		return err
	}
	var places *place.Place
	var folder func(context.Context) (cluster.ClusterID, error)
	one := cfg.Instances == 1 && !cfg.Replicas()
	hold := cfg.Archive.Hold.Bytes
	if one {
		hold = 0
	}
	pg := postgres.New(postgres.Config{
		Bin: bin, Share: share, Data: pgdata, Socket: *data, Member: self,
		FetchLog: restoreCommand(append([]string{executable, controller.CommandFetchLog, "-" + controller.FlagConfig, *configPath, "-" + controller.FlagCredentials, *credentialsDir, "-silent", filepath.Join(*data, "store-silent")}, sealed.args()...)), Hold: hold,
		TLS: pgTLS, Password: *passwordFile, Replication: timers.Replication,
		Settings: func() (map[string]string, string, int64, error) {
			now := fromFile(cfg, *configPath)()
			return now.Postgres.Settings, now.Postgres.CPU, now.Postgres.Memory.Bytes, nil
		},
		Run:        controller.RunDir,
		Extensions: func() []string { return fromFile(cfg, *configPath)().Postgres.Extensions },
		Major:      major,
		Old:        controller.OldDir,
		Folder: func(ctx context.Context) (string, error) {
			id, err := folder(ctx)
			// With the store unreachable and no cluster in the disk's log yet, fetch-log finds the folder itself when it fetches.
			if errors.Is(err, cluster.ErrUnreachable) {
				return "", nil
			}
			if err != nil || id == "" {
				return "", err
			}
			return cluster.Folder(fromFile(cfg, *configPath)().Archive.Store, id), nil
		},
	}, log)
	creds := storeCredentials(fromFile(cfg, *configPath), fileSecret(*credentialsDir), ownCredentials())
	cab := newCable(fromFile(cfg, *configPath), creds, sealed, pgdata, self, pg,
		func(ctx context.Context) (cluster.ClusterID, error) { return folder(ctx) },
		func(ctx context.Context, id cluster.ClusterID) (cluster.Identity, error) {
			return places.Identity(ctx, id)
		},
		func(ctx context.Context, id cluster.ClusterID) (cluster.Founded, error) {
			return places.Founded(ctx, id)
		}, log)
	var s *single.Single
	var running func() cluster.ClusterID
	if one {
		running = func() cluster.ClusterID { return s.Running() }
	}
	places = newPlace(fromFile(cfg, *configPath), creds, sealed, cab, running, major, log)
	// A member's own folder is its disk's log's cluster, or the claimed one while its disk is built from that cluster; a disk whose log names none reads the founding claim.
	folder = func(ctx context.Context) (cluster.ClusterID, error) {
		own, err := pg.ReadLog(ctx)
		switch {
		case err != nil:
			return "", err
		case own.Cluster == "":
			return places.Folder(ctx)
		}
		now := fromFile(cfg, *configPath)()
		if kind := intent(now).Kind; kind != founding.Moving && kind != founding.Following {
			return own.Cluster, nil
		}
		claim, err := places.Claimed(ctx, rendered.FoundingMark(now))
		if err != nil || claim.FromCluster != own.Cluster {
			return own.Cluster, err
		}
		return claim.Cluster, nil
	}
	body := agent.New(
		agent.Config{
			Self:    self,
			Timers:  agent.Timers{Round: timers.Round, PrimaryLost: timers.PrimaryLost},
			Address: *address,
		},
		log,
		agent.SystemClock{},
		pg,
		network,
		cab,
	)
	if cfg.Replicas() {
		r := replica.New(body, pg, places, replicaFile(*configPath), major)
		folder = r.Folder
		err = together(ctx, network.Serve, func(ctx context.Context) error { return body.Run(ctx, r) }, pg.KeepCertificates, pg.KeepSettings,
			serveDoor(cluster.ReadPort, door.New(body.ReadTarget)), serveReady(body.Ready))
		network.Wait()
		return err
	}
	if one {
		stand := standin.New(standin.Config{Socket: *data, Fact: body.Confirmed}, log)
		s = single.New(body, single.Config{PlaceWait: timers.PlaceWait, Desired: singleFile(*configPath)}, pg, places, stand)
		// The stand-in and the cable outlive the round loop, so the log Postgres writes as the agent stops it reaches the store and the stand-in lets it stop.
		shipping, stopShipping := context.WithCancel(context.WithoutCancel(ctx))
		err = together(ctx, network.Serve, func(ctx context.Context) error { defer stopShipping(); return body.Run(ctx, s) },
			func(context.Context) error { return stand.Run(shipping) },
			func(context.Context) error { return cab.WriteAtOnce(shipping, s.Flushed, stand.Arrived(), stand.Hold) },
			func(ctx context.Context) error { return body.Keep(ctx, func() []string { return nil }) }, pg.KeepCertificates, pg.KeepSettings,
			serveDoor(cluster.WritePort, door.New(body.WriteTarget)), serveDoor(cluster.ReadPort, door.New(body.ReadTarget)), serveReady(body.Ready))
		network.Wait()
		return err
	}
	reads := door.New(body.ReadTarget)
	m := member.New(
		body,
		member.Config{
			Timers: member.Timers{
				PlaceWait:    timers.PlaceWait,
				HandoverWait: timers.HandoverWait, SwitchWait: timers.SwitchWait, ReplaceAfter: timers.ReplaceAfter,
			},
			Desired: desiredFile{path: *configPath},
		},
		pg,
		store,
		places,
		followed,
		reads.Drop,
	)
	err = together(ctx, network.Serve, func(ctx context.Context) error { return body.Run(ctx, m) },
		func(ctx context.Context) error { return cab.Write(ctx, body.Confirmed) },
		func(ctx context.Context) error { return body.Keep(ctx, m.FollowingsAsked) }, pg.KeepCertificates, pg.KeepSettings,
		serveDoor(cluster.WritePort, door.New(body.WriteTarget)), serveDoor(cluster.ReadPort, reads), serveReady(body.Ready))
	network.Wait()
	return err
}

// serveDoor listens on port of every interface and forwards to what d's target names.
func serveDoor(port int, d *door.Door) func(context.Context) error {
	return func(ctx context.Context) error {
		ln, err := net.Listen("tcp", ":"+strconv.Itoa(port))
		if err != nil {
			return fmt.Errorf("listen on the door at port %d: %w", port, err)
		}
		return d.Serve(ctx, ln)
	}
}

// serveReady answers Kubernetes on the ready port: 200 while the member serves, 503 otherwise.
func serveReady(ready func() bool) func(context.Context) error {
	return func(ctx context.Context) error {
		mux := http.NewServeMux()
		mux.HandleFunc(controller.PathReady, func(w http.ResponseWriter, _ *http.Request) {
			if !ready() {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		})
		server := &http.Server{Addr: net.JoinHostPort("", strconv.Itoa(cluster.ReadyPort)), Handler: mux, ReadHeaderTimeout: 10 * time.Second}
		go func() {
			<-ctx.Done()
			shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			server.Shutdown(shutdown)
		}()
		if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("listen on the ready port: %w", err)
		}
		return nil
	}
}

// keeperTLS is the mutual TLS of the holder whose certificate files sit in dir.
func keeperTLS(dir string) (*tls.Config, error) {
	keeper, err := authority.FromDir(dir)
	if err != nil {
		return nil, err
	}
	return keeper.TLS(), nil
}

const silentFor = 10 * time.Second

// runFetchLog is Postgres's restore_command: fetch-log -config C -segment BYTES [-archive-key K] [-store-authority A] [-place P] [-silent F] [-strict] [-own N] %f %p; P is a folder, <store>/<cluster id>, and without -place it reads the folder the config's founding claimed. F is the file whose time is when the store last gave no answer: unless strict, nothing is asked for silentFor after it, so a Postgres that starts and asks for file after file waits for a silent store once.
func runFetchLog(ctx context.Context, log *slog.Logger, args []string) error {
	flags := flag.NewFlagSet(controller.CommandFetchLog, flag.ContinueOnError)
	configPath := flags.String(controller.FlagConfig, controller.ConfigFile, "the cluster's desired state")
	credentialsDir := flags.String(controller.FlagCredentials, controller.CredentialsDir, "the directory of the archive's credentials")
	archiveKey := flags.String(controller.FlagArchiveKey, controller.ArchiveKeyFile, "the key file that seals all the store holds")
	storeAuthority := flags.String(controller.FlagStoreAuthority, "", "the store's own certificate authority; empty is the roots the binary carries")
	place := flags.String(controller.FlagPlace, "", "the folder to fetch from; empty is the one the config's founding claimed")
	strict := flags.Bool("strict", false, "stop the recovery when the archive cannot be read")
	silent := flags.String("silent", "", "the file whose time is when the store last gave no answer")
	own := flags.Uint64("own", 0, "the disk's own history number; no history file above it is served")
	segment := flags.Uint64("segment", 0, "the size of a segment of the log, in bytes")
	usage := fmt.Errorf("%w: fetch-log -config C -segment BYTES [-place P] [-silent F] [-strict] [-own N] FILE PATH", errUsage)
	if err := flags.Parse(args); err != nil {
		return usage
	}
	if last, err := os.Stat(*silent); err == nil && !*strict && time.Since(last.ModTime()).Abs() < silentFor {
		return errNotInArchive
	}
	err := usage
	if flags.NArg() == 2 {
		var cfg rendered.Config
		var sealed sealing
		if cfg, err = load(*configPath); err == nil {
			sealed, err = readKeys(*archiveKey, *storeAuthority)
		}
		if err == nil {
			var folder func(context.Context) (cluster.ClusterID, error)
			creds := storeCredentials(fromFile(cfg, *configPath), fileSecret(*credentialsDir), ownCredentials())
			cab := newCable(fromFile(cfg, *configPath), creds, sealed, "", "", nil, func(ctx context.Context) (cluster.ClusterID, error) { return folder(ctx) }, nil, nil, log)
			folder = newPlace(fromFile(cfg, *configPath), creds, sealed, cab, nil, 0, log).Folder
			err = cab.FetchLog(ctx, *place, flags.Arg(0), flags.Arg(1), *segment, cluster.Term(*own), *strict, cfg.Replicas())
		}
	}
	switch {
	case err == nil:
		return nil
	case errors.Is(err, cable.ErrNotInPlace):
		return errNotInArchive
	case *strict:
		return fmt.Errorf("%w: %v", errAbortRecovery, err)
	case errors.Is(err, errUsage):
		return err
	}
	log.Warn("fetching from the archive failed", "file", flags.Arg(0), "err", err)
	if *silent != "" && errors.Is(err, cable.ErrSilent) {
		if err := os.WriteFile(*silent, nil, 0o600); err != nil {
			log.Warn("the store's silence is not kept", "err", err)
		}
	}
	return errNotInArchive
}

// fromFile reads the config file at each call, cfg while it cannot be read.
func fromFile(cfg rendered.Config, configPath string) func() rendered.Config {
	return func() rendered.Config {
		now, err := load(configPath)
		if err != nil {
			return cfg
		}
		return now
	}
}

// newPlace reads the places and the founding mark from the config at each use; running is the cluster that runs, nil where the place is read only at a founding or with an empty disk; major is the Postgres major a founding claims with, zero where none claims.
func newPlace(read func() rendered.Config, creds aws.CredentialsProvider, sealed sealing, listing place.Listing, running func() cluster.ClusterID, major int, log *slog.Logger) *place.Place {
	return place.New(place.Config{
		Places: func() place.Places {
			now := read()
			return place.Places{Store: now.Archive.Store, RestoreFrom: now.Archive.RestoreFrom, Mark: rendered.FoundingMark(now)}
		},
		Running:     running,
		Credentials: creds,
		Keys:        sealed.keys,
		Roots:       sealed.roots,
		Major:       major,
	}, listing, log)
}

// newCable reads the store from the config at each use, and its own folder from folder; data is empty and pg, identity and founded are nil where no writer runs.
func newCable(read func() rendered.Config, creds aws.CredentialsProvider, sealed sealing, data string, self cluster.MemberID, pg *postgres.Postgres, folder func(context.Context) (cluster.ClusterID, error), identity func(context.Context, cluster.ClusterID) (cluster.Identity, error), founded func(context.Context, cluster.ClusterID) (cluster.Founded, error), log *slog.Logger) *cable.Cable {
	var tools cable.Postgres
	if pg != nil {
		tools = pg
	}
	cfg := read()
	return cable.New(cable.Config{
		Store:       func() string { return read().Archive.Store },
		Folder:      folder,
		Data:        data,
		Credentials: creds,
		Keys:        sealed.keys,
		Roots:       sealed.roots,
		Self:        self, Identity: identity, Founded: founded,
		CopyEvery: cfg.Archive.CopyEvery.Duration, Keep: cfg.Archive.Keep.Duration,
	}, tools, log)
}

// sealing is the keys and the store's own authority, both read at each use, nil roots for the ones the binary carries; path and authority are the files they came from, empty where they come from Secrets.
type sealing struct {
	keys      func() (seal.Keys, error)
	roots     func() *x509.CertPool
	path      string
	authority string
}

// readKeys refuses to start without a readable key file, and reads the store's authority when one is handed in.
func readKeys(path, authority string) (sealing, error) {
	if _, err := seal.ReadKeys(path); err != nil {
		return sealing{}, fmt.Errorf("without a key Matriarch does not start: %w", err)
	}
	s := sealing{keys: func() (seal.Keys, error) { return seal.ReadKeys(path) }, path: path, authority: authority}
	if authority == "" {
		return s, nil
	}
	pem, err := os.ReadFile(authority)
	if err != nil {
		return sealing{}, fmt.Errorf("read the store's authority: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return sealing{}, fmt.Errorf("the store's authority %s holds no certificate", authority)
	}
	s.roots = func() *x509.CertPool { return roots }
	return s, nil
}

// args hand the same files to fetch-log.
func (s sealing) args() []string {
	a := []string{"-" + controller.FlagArchiveKey, s.path}
	if s.authority != "" {
		a = append(a, "-"+controller.FlagStoreAuthority, s.authority)
	}
	return a
}

// restoreCommand is args as Postgres's restore_command runs them: each quoted for the shell, a literal % doubled.
func restoreCommand(args []string) string {
	quoted := make([]string, len(args))
	for i, a := range args {
		quoted[i] = "'" + strings.ReplaceAll(strings.ReplaceAll(a, "%", "%%"), "'", `'\''`) + "'"
	}
	return strings.Join(quoted, " ")
}

// storeCredentials decides at each use: the credentials Secret, read through secret, when the config names one, else the process's own identity.
func storeCredentials(read func() rendered.Config, secret func() (map[string][]byte, error), own aws.CredentialsProvider) aws.CredentialsProvider {
	return aws.CredentialsProviderFunc(func(ctx context.Context) (aws.Credentials, error) {
		if read().Archive.Credentials == "" {
			return own.Retrieve(ctx)
		}
		data, err := secret()
		if err != nil {
			return aws.Credentials{}, err
		}
		return credentialsOf(data)
	})
}

// fileSecret reads the mounted credentials Secret's files as they are at each use; a missing file is an absent key.
func fileSecret(dir string) func() (map[string][]byte, error) {
	return func() (map[string][]byte, error) {
		data := map[string][]byte{}
		for _, name := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"} {
			if value, err := os.ReadFile(filepath.Join(dir, name)); err == nil {
				data[name] = value
			}
		}
		return data, nil
	}
}

func credentialsOf(data map[string][]byte) (aws.Credentials, error) {
	value := func(name string) string { return strings.TrimRight(string(data[name]), "\r\n") }
	creds := aws.Credentials{AccessKeyID: value("AWS_ACCESS_KEY_ID"), SecretAccessKey: value("AWS_SECRET_ACCESS_KEY"), SessionToken: value("AWS_SESSION_TOKEN"), Source: "credentials secret"}
	if creds.AccessKeyID == "" || creds.SecretAccessKey == "" {
		return aws.Credentials{}, errors.New("the credentials secret holds no AWS_ACCESS_KEY_ID or no AWS_SECRET_ACCESS_KEY")
	}
	return creds, nil
}

// ownCredentials is the process's own identity, from the AWS SDK's default chain loaded at its first use and cached by the SDK; a chain that cannot load is an error at each use.
func ownCredentials() aws.CredentialsProvider {
	var once sync.Once
	var creds aws.CredentialsProvider
	var err error
	return aws.CredentialsProviderFunc(func(ctx context.Context) (aws.Credentials, error) {
		once.Do(func() {
			var cfg aws.Config
			cfg, err = awsconfig.LoadDefaultConfig(context.WithoutCancel(ctx))
			creds = cfg.Credentials
		})
		switch {
		case err != nil:
			return aws.Credentials{}, fmt.Errorf("load the AWS SDK's config: %w", err)
		case creds == nil:
			return aws.Credentials{}, errors.New("the AWS SDK's default chain holds no credentials")
		}
		return creds.Retrieve(ctx)
	})
}

// intent reads what the config asks a founding to do: day one, a restore, going back in time when restoreUntil is set, a recovery after a bad day with the members declared gone, a follower of the cluster that serves, or a move from the folder it restores from.
func intent(cfg rendered.Config) founding.Intent {
	endpoint := cfg.EndpointName()
	switch {
	case len(cfg.Recover.Lost) > 0:
		declared := make([]founding.Declaration, len(cfg.Recover.Lost))
		for i, lost := range cfg.Recover.Lost {
			declared[i] = founding.Declaration{Member: cluster.MemberID(lost), By: cfg.Recover.By}
		}
		return founding.Intent{Kind: founding.Recovering, Declared: declared, Store: cfg.Archive.Store, RestoreFrom: cfg.Archive.RestoreFrom, Endpoint: endpoint}
	case cfg.New && cfg.Change.Follows != "":
		return founding.Intent{Kind: founding.Following, Named: cfg.Change.Follows, RestoreFrom: cfg.Archive.RestoreFrom, Endpoint: endpoint}
	case cfg.New && cfg.Change.TakesOver != "" && len(cfg.Archive.RestoreFrom) > 0:
		_, takesOver, _ := cluster.FolderOf(cfg.Change.TakesOver)
		return founding.Intent{Kind: founding.Moving, TakesOver: takesOver, RestoreFrom: cfg.Archive.RestoreFrom, Endpoint: endpoint}
	case cfg.New && len(cfg.Archive.RestoreFrom) > 0:
		return founding.Intent{Kind: founding.Restoring, Until: moment(cfg.Archive.RestoreUntil), Endpoint: endpoint}
	case cfg.New:
		return founding.Intent{Kind: founding.DayOne, Endpoint: endpoint}
	}
	return founding.Intent{}
}

func moment(t config.Time) cluster.Moment {
	if t.IsZero() {
		return 0
	}
	return cluster.Moment(t.UnixMicro())
}

// members keys every exchange by the cluster's name; the config's members address lists every member, used only to refresh addresses.
func members(cfg rendered.Config, tlsConfig *tls.Config, log *slog.Logger) (*peers.Network, error) {
	return peers.New(peers.Config{Name: cfg.Name, Members: cfg.Members, TLS: tlsConfig}, log)
}

// serving reaches the cluster this one is built to follow, keyed by its name and listing its members by the address the change names. It is never served, and nil when this cluster follows none.
func serving(change rendered.Change, tlsConfig *tls.Config, log *slog.Logger) (agent.Peers, error) {
	if change.Follows == "" {
		return nil, nil
	}
	return peers.New(peers.Config{Name: change.Follows, Members: change.FollowsMembers, TLS: tlsConfig}, log.With("follows", change.Follows))
}

// desiredFile is the config file.
type desiredFile struct{ path string }

func (d desiredFile) Wanted(ctx context.Context) (member.Wanted, error) {
	cfg, err := load(d.path)
	return member.Wanted{
		Members: cfg.Instances, Founding: intent(cfg), Store: cfg.Archive.Store, Name: cfg.Name, Endpoint: cfg.EndpointName(),
		Named: cfg.Change.Follows, MaxLag: cfg.Reads.MaxLag.Duration, Stop: cfg.Change.Stop,
	}, err
}

type singleFile string

func (f singleFile) Wanted(ctx context.Context) (single.Wanted, error) {
	cfg, err := load(string(f))
	return single.Wanted{Founding: intent(cfg), Store: cfg.Archive.Store, Stop: cfg.Change.Stop}, err
}

type replicaFile string

func (r replicaFile) Wanted(ctx context.Context) (replica.Wanted, error) {
	cfg, err := load(string(r))
	return replica.Wanted{Endpoint: cfg.Replica.Endpoint, Store: cfg.Archive.Store, MaxLag: cfg.Reads.MaxLag.Duration}, err
}

// runOperator keeps every Postgres object of the namespaces, every namespace when none is named: operator -image IMAGE [-namespaces a,b] [-listen :9090].
func runOperator(ctx context.Context, log *slog.Logger, args []string) error {
	flags := flag.NewFlagSet(controller.CommandOperator, flag.ContinueOnError)
	image := flags.String(controller.FlagImage, "", "the Matriarch image every database's pods copy the binary from")
	namespaces := flags.String(controller.FlagNamespaces, "", "the namespaces whose Postgres objects are kept, separated by commas; empty is every namespace")
	listen := flags.String(controller.FlagListen, ":"+strconv.Itoa(endpoint.MetricsPort), "where the metrics and the status are served")
	if err := flags.Parse(args); err != nil || flags.NArg() > 0 || *image == "" {
		return fmt.Errorf("%w: operator -image IMAGE [-namespaces a,b] [-listen :9090]", errUsage)
	}
	client, err := kube.InCluster()
	if err != nil {
		return err
	}
	scopes := strings.FieldsFunc(*namespaces, func(r rune) bool { return r == ',' })
	log.Info("the operator starts", "version", version, "image", *image, "namespaces", scopes)
	return controller.NewManager(client, *image, scopes, *listen, reach(ownCredentials()), log).Run(ctx)
}

// reach is how the controller of one database reaches each of its clusters: its members with the database's own certificate, and its store with the keys and authority of the database's Secrets, read through the API, and with its credentials Secret when it names one, else the operator's own identity.
func reach(own aws.CredentialsProvider) controller.Reach {
	return func(secrets *controller.Secrets, keeper *authority.Keeper, log *slog.Logger) controller.Connect {
		return func(read func() rendered.Config, running func() cluster.ClusterID) (controller.Members, controller.Place, controller.Cable, error) {
			sealed, err := secretSealing(secrets, read)
			if err != nil {
				return nil, nil, nil, err
			}
			cfg := read()
			cfg.Members = controller.ServiceName(cfg.Members, cfg.Kubernetes.Namespace)
			network, err := members(cfg, keeper.TLS(), log)
			if err != nil {
				return nil, nil, nil, err
			}
			creds := storeCredentials(read, func() (map[string][]byte, error) { return secrets.Read(read().Archive.Credentials) }, own)
			var places *place.Place
			cab := newCable(read, creds, sealed, "", "", nil, func(ctx context.Context) (cluster.ClusterID, error) { return places.Folder(ctx) }, nil, nil, log)
			places = newPlace(read, creds, sealed, cab, running, 0, log)
			return network, places, cab, nil
		}
	}
}

// secretSealing reads the keys from the key Secret the config names at each use, and refuses without them; so is the store's authority, from the Secret the config names when it names one, the last good one kept while the Secret holds none.
func secretSealing(secrets *controller.Secrets, read func() rendered.Config) (sealing, error) {
	keys := func() (seal.Keys, error) {
		data, err := secrets.Read(read().Archive.Key)
		if err != nil {
			return seal.Keys{}, err
		}
		return seal.ParseKeys(data[controller.KeyArchiveKey])
	}
	if _, err := keys(); err != nil {
		return sealing{}, fmt.Errorf("without a key Matriarch does not start: %w", err)
	}
	var mu sync.Mutex
	var seen []byte
	var pool *x509.CertPool
	authorityNow := func() (*x509.CertPool, error) {
		name := read().Archive.Authority
		if name == "" {
			return nil, nil
		}
		data, err := secrets.Read(name)
		if err != nil {
			return nil, fmt.Errorf("read the store's authority: %w", err)
		}
		pem := data[controller.KeyStoreAuthority]
		mu.Lock()
		defer mu.Unlock()
		if pool != nil && bytes.Equal(pem, seen) {
			return pool, nil
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("the store's authority secret %s holds no certificate in %s", name, controller.KeyStoreAuthority)
		}
		seen, pool = bytes.Clone(pem), roots
		return pool, nil
	}
	if _, err := authorityNow(); err != nil {
		return sealing{}, err
	}
	roots := func() *x509.CertPool {
		if roots, err := authorityNow(); err == nil || read().Archive.Authority == "" {
			return roots
		}
		mu.Lock()
		defer mu.Unlock()
		return pool
	}
	return sealing{keys: keys, roots: roots}, nil
}

// runCopy copies this binary into a pod that runs another image: copy -to PATH.
func runCopy(args []string) error {
	flags := flag.NewFlagSet(controller.CommandCopy, flag.ContinueOnError)
	to := flags.String(controller.FlagTo, "", "where the binary goes")
	if err := flags.Parse(args); err != nil || *to == "" {
		return fmt.Errorf("%w: copy -to PATH", errUsage)
	}
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	in, err := os.Open(executable)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(*to, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o755)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return fmt.Errorf("copy binary: %w", err)
	}
	if err := out.Close(); err != nil {
		return err
	}
	return os.Chmod(*to, 0o755)
}

// runProve is the scratch proof of one instance: the cable fills the empty scratch disk from the newest copy that counts in the running cluster's folder, every block checked against its hash, and files the proof there.
func runProve(ctx context.Context, log *slog.Logger, args []string) error {
	flags := flag.NewFlagSet(controller.CommandProve, flag.ContinueOnError)
	configPath := flags.String(controller.FlagConfig, controller.ConfigFile, "the cluster's desired state")
	data := flags.String(controller.FlagData, controller.DataDir, "the scratch disk")
	credentialsDir := flags.String(controller.FlagCredentials, controller.CredentialsDir, "the directory of the archive's credentials")
	archiveKey := flags.String(controller.FlagArchiveKey, controller.ArchiveKeyFile, "the key file that seals all the store holds")
	storeAuthority := flags.String(controller.FlagStoreAuthority, "", "the store's own certificate authority; empty is the roots the binary carries")
	place := flags.String(controller.FlagPlace, "", "the running cluster's folder, <store>/<cluster id>")
	usage := fmt.Errorf("%w: prove -config C -place P [-data DIR] [-credentials DIR] [-archive-key K] [-store-authority A]", errUsage)
	if err := flags.Parse(args); err != nil || flags.NArg() > 0 {
		return usage
	}
	_, id, ok := cluster.FolderOf(*place)
	if !ok {
		return usage
	}
	cfg, err := load(*configPath)
	if err != nil {
		return err
	}
	log = log.With("cluster", cfg.Name)
	sealed, err := readKeys(*archiveKey, *storeAuthority)
	if err != nil {
		return err
	}
	bin, share, err := postgres.Programs(ctx)
	if err != nil {
		return err
	}
	pgdata := filepath.Join(*data, "pgdata")
	pg := postgres.New(postgres.Config{Bin: bin, Share: share, Data: pgdata, Socket: *data}, log)
	folder := func(context.Context) (cluster.ClusterID, error) { return id, nil }
	proven, err := newCable(fromFile(cfg, *configPath), storeCredentials(fromFile(cfg, *configPath), fileSecret(*credentialsDir), ownCredentials()), sealed, pgdata, "", pg, folder, nil, nil, log).Fill(ctx, cluster.Fill{})
	if err != nil {
		return fmt.Errorf("prove the store's newest copy: %w", err)
	}
	log.Info("the store's newest copy is proven on a scratch disk", "copy", proven.Name)
	return nil
}

// runProbe says what the image it runs in knows of the config's names, as JSON in the container's termination message, else why it cannot read the image: probe [-settings A,B] [-extensions X,Y].
func runProbe(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet(controller.CommandProbe, flag.ContinueOnError)
	names := flags.String(controller.FlagSettings, "", "the config's setting names, separated by commas")
	extensions := flags.String(controller.FlagExtensions, "", "the config's extensions, separated by commas")
	if err := flags.Parse(args); err != nil || flags.NArg() > 0 {
		return fmt.Errorf("%w: probe [-settings A,B] [-extensions X,Y]", errUsage)
	}
	list := func(s string) []string { return strings.FieldsFunc(s, func(r rune) bool { return r == ',' }) }
	probe, err := postgres.Describe(ctx, list(*names), list(*extensions))
	var answer []byte
	if err == nil {
		answer, err = json.Marshal(probe)
	}
	if err != nil {
		answer = []byte(err.Error())
	}
	if written := os.WriteFile(controller.TerminationLog, answer, 0o644); err == nil {
		err = written
	}
	return err
}

// runCount counts the application's commits a stopped folder holds from its term start to its "stopped here" marker, which the way back from it gave up, and says them as JSON in the container's termination message, else why it cannot: count -config C -folder F -from P.
func runCount(ctx context.Context, log *slog.Logger, args []string) error {
	flags := flag.NewFlagSet(controller.CommandCount, flag.ContinueOnError)
	configPath := flags.String(controller.FlagConfig, controller.ConfigFile, "the cluster's desired state")
	data := flags.String(controller.FlagData, controller.DataDir, "the directory the log files are fetched into")
	credentialsDir := flags.String(controller.FlagCredentials, controller.CredentialsDir, "the directory of the archive's credentials")
	archiveKey := flags.String(controller.FlagArchiveKey, controller.ArchiveKeyFile, "the key file that seals all the store holds")
	storeAuthority := flags.String(controller.FlagStoreAuthority, "", "the store's own certificate authority; empty is the roots the binary carries")
	folder := flags.String(controller.FlagFolder, "", "the stopped folder, <store>/<cluster id>")
	from := flags.String(controller.FlagFrom, "", "where its term start begins")
	usage := fmt.Errorf("%w: count -config C -folder F -from P [-data DIR] [-credentials DIR] [-archive-key K] [-store-authority A]", errUsage)
	if err := flags.Parse(args); err != nil || flags.NArg() > 0 {
		return usage
	}
	_, id, ok := cluster.FolderOf(*folder)
	start, err := cluster.ParsePosition(*from)
	if !ok || err != nil {
		return usage
	}
	given, err := count(ctx, log, *configPath, *data, *credentialsDir, *archiveKey, *storeAuthority, *folder, id, start)
	var answer []byte
	if err == nil {
		answer, err = json.Marshal(given)
	}
	if err != nil {
		answer = []byte(err.Error())
	}
	if written := os.WriteFile(controller.TerminationLog, answer, 0o644); err == nil {
		err = written
	}
	return err
}

func count(ctx context.Context, log *slog.Logger, configPath, data, credentialsDir, archiveKey, storeAuthority, folder string, id cluster.ClusterID, from cluster.Position) (cluster.GivenUp, error) {
	cfg, err := load(configPath)
	if err != nil {
		return cluster.GivenUp{}, err
	}
	sealed, err := readKeys(archiveKey, storeAuthority)
	if err != nil {
		return cluster.GivenUp{}, err
	}
	own := func(context.Context) (cluster.ClusterID, error) { return id, nil }
	creds := storeCredentials(fromFile(cfg, configPath), fileSecret(credentialsDir), ownCredentials())
	cab := newCable(fromFile(cfg, configPath), creds, sealed, "", "", nil, own, nil, nil, log)
	stopped, err := newPlace(fromFile(cfg, configPath), creds, sealed, cab, nil, 0, log).Stopped(ctx, id)
	switch {
	case err != nil:
		return cluster.GivenUp{}, err
	case stopped.Empty():
		return cluster.GivenUp{}, fmt.Errorf("folder %s holds no \"stopped here\" marker", folder)
	}
	bin, share, err := postgres.Programs(ctx)
	if err != nil {
		return cluster.GivenUp{}, err
	}
	dir, err := os.MkdirTemp(data, "count")
	if err != nil {
		return cluster.GivenUp{}, err
	}
	defer os.RemoveAll(dir)
	os.Setenv("TZ", "UTC")
	pg := postgres.New(postgres.Config{Bin: bin, Share: share, Data: dir, Socket: dir}, log)
	return pg.Count(ctx, dir, stopped.History.Term, from, stopped.History.End, func(name string) error {
		return cab.FetchLog(ctx, folder, name, filepath.Join(dir, name), cluster.SegmentSize, 0, true, false)
	})
}

// runTake asks the cluster's yes for one taking-away, the way the controller does, and fails without it: take -config C -act ID -kind stop|remove|erase|retire|handover -member M, or -kind unfollow -follower SLOT.
func runTake(ctx context.Context, log *slog.Logger, args []string) error {
	flags := flag.NewFlagSet(controller.CommandTake, flag.ContinueOnError)
	configPath := flags.String(controller.FlagConfig, controller.ConfigFile, "the cluster's desired state")
	tlsDir := flags.String(controller.FlagTLS, "", "the directory of the certificate that proves the taker")
	id := flags.String("act", "", "the act's name")
	kind := flags.String("kind", "", "stop, remove, erase, retire, handover or unfollow")
	member := flags.String("member", "", "the member it concerns")
	follower := flags.String("follower", "", "the slot of the following an unfollow ends")
	kinds := map[string]cluster.ActKind{"stop": cluster.StopMember, "remove": cluster.RemoveMember, "erase": cluster.EraseDisk, "retire": cluster.RetireMember, "handover": cluster.HandOver, "unfollow": cluster.Unfollow}
	if err := flags.Parse(args); err != nil {
		return fmt.Errorf("%w: %w", errUsage, err)
	}
	k, ok := kinds[*kind]
	if !ok || *id == "" || (k == cluster.Unfollow) == (*member != "") || (k == cluster.Unfollow) != (*follower != "") {
		return fmt.Errorf("%w: take -config C -act ID -kind stop|remove|erase|retire|handover -member M, or -kind unfollow -follower SLOT", errUsage)
	}
	cfg, err := load(*configPath)
	if err != nil {
		return err
	}
	if *tlsDir == "" {
		return fmt.Errorf("%w: take needs -tls DIR", errUsage)
	}
	tlsConfig, err := keeperTLS(*tlsDir)
	if err != nil {
		return err
	}
	network, err := members(cfg, tlsConfig, log)
	if err != nil {
		return err
	}
	act := cluster.Act{ID: *id, Kind: k, Member: cluster.MemberID(*member), Follower: *follower}
	_, err = controller.Take(ctx, network, rendered.TimersOf(cfg.Timing).Round, act)
	return err
}

func readConfig(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	return data, nil
}

func load(path string) (rendered.Config, error) {
	data, err := readConfig(path)
	if err != nil {
		return rendered.Config{}, err
	}
	return rendered.Parse(data)
}

func together(ctx context.Context, runs ...func(context.Context) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make(chan error, len(runs))
	for _, run := range runs {
		go func() {
			errs <- run(ctx)
			cancel()
		}()
	}
	var first error
	for range runs {
		if err := <-errs; err != nil && first == nil {
			first = err
		}
	}
	return first
}
