// Package rendered is the config as the controller hands it to a cluster's pods.
package rendered

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/moyilmaz6/matriarch/config"
)

type Config struct {
	config.Config
	Members string `json:"members"`
	Change  Change `json:"change"`
}

type Change struct {
	Built          bool   `json:"built"`
	Follows        string `json:"follows"`
	FollowsMembers string `json:"followsMembers"`
	TakesOver      string `json:"takesOver"`
	CountImage     string `json:"countImage"`
	Stop           bool   `json:"stop"`
}

func Parse(data []byte) (Config, error) {
	c := Config{Config: config.Default()}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return Config{}, fmt.Errorf("%w: %w", config.ErrInvalid, err)
	}
	return c, c.Validate()
}

func FoundingMark(cfg Config) string {
	lines := struct {
		Name         string      `json:"name"`
		Store        string      `json:"store"`
		RestoreFrom  []string    `json:"restoreFrom"`
		RestoreUntil config.Time `json:"restoreUntil"`
		Lost         []string    `json:"lost"`
		By           string      `json:"by"`
	}{cfg.Name, cfg.Archive.Store, cfg.Archive.RestoreFrom, cfg.Archive.RestoreUntil, cfg.Recover.Lost, cfg.Recover.By}
	if cfg.Change.Built {
		lines.RestoreFrom, lines.RestoreUntil, lines.Lost, lines.By = nil, config.Time{}, nil, ""
	}
	body, err := json.Marshal(lines)
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])[:16]
}

type Timers struct {
	PrimaryLost  time.Duration
	Round        time.Duration
	PlaceWait    time.Duration
	Replication  time.Duration
	ReplaceAfter time.Duration
	RebuildEvery time.Duration
	HandoverWait time.Duration
	SwitchWait   time.Duration
}

func TimersOf(t config.Timing) Timers {
	lost := t.PrimaryLost.Duration
	round := lost / 4
	return Timers{PrimaryLost: lost, Round: round, PlaceWait: 10 * round, Replication: lost * 3 / 4, ReplaceAfter: t.ReplaceAfter.Duration, RebuildEvery: t.RebuildEvery.Duration, HandoverWait: 2 * lost, SwitchWait: 2 * lost}
}
