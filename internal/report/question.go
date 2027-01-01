package report

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/internal/founding"
)

// Hear says in one sentence why an answer in the file does nothing. It says nothing about one that fits.
func Hear(q founding.Question, asks bool, r config.Recover) string {
	lost, missing := slices.Sorted(slices.Values(r.Lost)), make([]string, len(q.Missing))
	for i, id := range q.Missing {
		missing[i] = string(id)
	}
	why := ""
	switch {
	case r.Empty():
		return ""
	case r.Question == "":
		why = "they carry no question's code"
	case !asks:
		why = fmt.Sprintf("no question %s is open, and they can be removed", r.Question)
	case r.Question != q.Code():
		why = fmt.Sprintf("they answer question %s, and the open one is %s", r.Question, q.Code())
	case !slices.Equal(lost, slices.Sorted(slices.Values(missing))):
		why = fmt.Sprintf("recover.lost names %s, and the question names %s", cmp.Or(strings.Join(r.Lost, ", "), "nobody"), strings.Join(missing, ", "))
	default:
		return ""
	}
	return "The lines under recover do nothing: " + why + "."
}

// Question is a question as a person reads it, with the line that answers it.
func Question(q founding.Question) string {
	quoted, said := make([]string, len(q.Missing)), make([]string, len(q.Missing))
	for i, id := range q.Missing {
		quoted[i], said[i] = strconv.Quote(string(id)), fmt.Sprintf("%s (%s)", id, q.Where[i])
	}
	var b strings.Builder
	if len(q.Repairs) > 0 {
		fmt.Fprintf(&b, "The database serves, but it cannot repair the disk of %s while another machine is missing.", founding.Names(q.Repairs))
	} else {
		b.WriteString("The database cannot go on by itself.")
	}
	if q.LastKnown {
		b.WriteString(" None of its machines answers, so the ones named are the last known.")
	}
	fmt.Fprintf(&b, " Missing: %s. If one of them can come back, bring it back instead: its disk may hold newer writes. If they are gone for good, first switch those machines off", strings.Join(said, ", "))
	if !q.Restores {
		b.WriteString(": one that still runs can go on confirming writes, and those are lost")
	}
	fmt.Fprintf(&b, `. Then put this line in the file, with your name: recover: {question: %q, lost: [%s], by: "your name"} Then %s.`, q.Code(), strings.Join(quoted, ", "), Does(q))
	if q.Rebuilds || q.Restores {
		b.WriteString(" Writes after the cut are lost.")
	}
	if q.Half.Cluster != "" {
		fmt.Fprintf(&b, " The half-built database %s holds writes up to position %s that nothing else in reach has, and a rebuild cannot use them, because it runs another Postgres version.", q.Half.Cluster, q.Half.History.End)
	}
	return b.String()
}

// Does is what the answer does, without its full stop.
func Does(q founding.Question) string {
	from := "the storage at " + q.Source.Place
	if q.Source.Member != "" {
		from = "the disk of " + string(q.Source.Member)
	}
	cut := fmt.Sprintf("%s, cut at term %d, position %s", from, q.Source.Reached().Term, q.Source.Reached().End)
	switch {
	case q.Restores:
		return "the same database is restored from " + cut
	case !q.Rebuilds:
		return "the database goes on without " + founding.Names(q.Missing)
	}
	return "the database is rebuilt from " + cut
}
