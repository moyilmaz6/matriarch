// Package status is the report of one database, as the operator serves it.
package status

import "time"

const (
	Healthy    = "healthy"
	Recovering = "recovering"
	NeedsYou   = "needs you"
)

// Status is served on endpoint.PathStatus; a number not known recently is null.
type Status struct {
	At       time.Time `json:"at"`
	Answer   string    `json:"answer"`
	Doing    string    `json:"doing"`
	Why      string    `json:"why"`
	Question string    `json:"question,omitempty"`
	Refusal  string    `json:"refusal,omitempty"`
	// Config is the fingerprint of the config the report was decided from; Settled is whether it has fully landed.
	Config    string     `json:"config"`
	Settled   bool       `json:"settled"`
	Kept      []string   `json:"kept"`
	Seated    []string   `json:"seated"`
	Serves    bool       `json:"serves"`
	Follows   string     `json:"follows,omitempty"`
	Followers []Follower `json:"followers"`
	OldKeys   []string   `json:"oldKeys"`
	Settings  []Setting  `json:"settings"`
	Lowered   []string   `json:"lowered"`
	Numbers   Numbers    `json:"numbers"`
}

// Follower is a cluster following this one and the bytes of log it has not confirmed.
type Follower struct {
	Name        string `json:"name"`
	BehindBytes uint64 `json:"behindBytes"`
}

// Setting's Origin is sized, yours or Matriarch's; Note says when another value runs than the config's.
type Setting struct {
	Name   string `json:"name"`
	Value  string `json:"value"`
	Origin string `json:"origin"`
	Note   string `json:"note,omitempty"`
}

type Numbers struct {
	NotWholeSeconds         *float64            `json:"notWholeSeconds"`
	ArchiveBehindSeconds    *float64            `json:"archiveBehindSeconds"`
	ProvenRestoreAgeSeconds *float64            `json:"provenRestoreAgeSeconds"`
	LagSeconds              map[string]*float64 `json:"lagSeconds"`
	DiskLeftSeconds         *float64            `json:"diskLeftSeconds"`
}
