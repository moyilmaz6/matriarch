// Command readlog prints, as JSON, what the agent reads from a member's disk: the end of the log, the cluster, the term, the membership, the cluster it follows, where its last term start and its unfinished membership change end, and its switch records and number.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"

	"github.com/moyilmaz6/matriarch/internal/postgres"
)

func main() {
	data := flag.String("data", "", "the Postgres data directory")
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	bin, share, err := postgres.Programs(context.Background())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	pg := postgres.New(postgres.Config{Bin: bin, Share: share, Data: *data, Socket: os.TempDir()}, log)
	l, err := pg.ReadLog(context.Background())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	json.NewEncoder(os.Stdout).Encode(map[string]any{
		"end": l.End.String(), "cluster": l.Cluster, "term": l.Term.Term, "history": l.History().Term,
		"members": l.Membership().Members(), "lineage": l.Lineage, "start": l.Start.String(),
		"termAt": l.TermAt.String(), "changeAt": l.ChangeAt.String(), "follows": l.Follows(),
		"switched": l.Switched, "switchedAt": l.SwitchedAt.String(), "serving": l.Serving, "servingAt": l.ServingAt.String(), "number": l.Number(),
	})
}
