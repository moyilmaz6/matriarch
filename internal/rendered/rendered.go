// Package rendered is the config as the controller hands it to a cluster's pods, and the timers that follow from it.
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

// Config is a cluster's config as the controller renders it for its pods: the config handed over, under the cluster's name, with the controller's word on where its members are listed and on its part in the config's changes.
type Config struct {
	config.Config
	Members string `json:"members"`
	Change  Change `json:"change"`
}

// Change: Built is a cluster the controller founded from the one that served, whose founding mark is its name and store alone, since the controller never founds a name twice; Follows names the cluster it is built to follow, and FollowsMembers the address that lists its members; TakesOver is the folder of the cluster it takes over: it founds by moving from archive.restoreFrom, built ahead, and its claim stops that cluster; CountImage is, on the way back, the image of the newer cluster it takes over, which counts the commits given up; Stop is that the cluster stops here.
type Change struct {
	Built          bool   `json:"built"`
	Follows        string `json:"follows"`
	FollowsMembers string `json:"followsMembers"`
	TakesOver      string `json:"takesOver"`
	CountImage     string `json:"countImage"`
	Stop           bool   `json:"stop"`
}

// Parse reads a rendered config over the defaults and refuses unknown fields.
func Parse(data []byte) (Config, error) {
	c := Config{Config: config.Default()}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return Config{}, fmt.Errorf("%w: %w", config.ErrInvalid, err)
	}
	return c, c.Validate()
}

// FoundingMark names a founding by what the config says of it: its name, store, folders to restore from, moment to go back to and the members declared lost and by whom; a cluster the controller built, by its name and store alone. A founding claims its folder under it, so a config whose founding lines stay finds its folder again.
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

// Timers is every timer of a member and the controller.
type Timers struct {
	PrimaryLost  time.Duration
	Round        time.Duration
	PlaceWait    time.Duration
	Replication  time.Duration
	ReplaceAfter time.Duration
	RebuildEvery time.Duration
	// HandoverWait is how long the members a handover does not name wait for the one it names.
	HandoverWait time.Duration
	// SwitchWait is how long a cluster closed for a switch waits for the follower's majority before it serves again.
	SwitchWait time.Duration
}

func TimersOf(t config.Timing) Timers {
	lost := t.PrimaryLost.Duration
	round := lost / 4
	return Timers{PrimaryLost: lost, Round: round, PlaceWait: 10 * round, Replication: lost * 3 / 4, ReplaceAfter: t.ReplaceAfter.Duration, RebuildEvery: t.RebuildEvery.Duration, HandoverWait: 2 * lost, SwitchWait: 2 * lost}
}
