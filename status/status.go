// Package status is the report of one database that the operator serves over HTTP and writes on the Postgres object.
package status

import "time"

// The answers a Status gives.
const (
	Healthy    = "healthy"
	Recovering = "recovering"
	NeedsYou   = "needs you"
)

// Status is what the controller serves on endpoint.PathStatus: the serving cluster's report; a number not known recently is null.
type Status struct {
	At       time.Time `json:"at"`
	Answer   string    `json:"answer"`
	Doing    string    `json:"doing"`
	Why      string    `json:"why"`
	Question string    `json:"question,omitempty"`
	Refusal  string    `json:"refusal,omitempty"`
	// Config is the fingerprint of the config handed over that the report's round was decided from; Settled is whether that round left nothing to do for it.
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

// Follower is a cluster following this one and how many bytes of its log it has not yet confirmed.
type Follower struct {
	Name        string `json:"name"`
	BehindBytes uint64 `json:"behindBytes"`
}

// Setting is one Postgres setting and its origin: sized, yours, or Matriarch's; Note says when it runs another value than the config's.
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
