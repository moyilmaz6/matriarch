package founding

import (
	"cmp"
	"crypto/sha256"
	"encoding/base32"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// Day is what is known of a database when it is judged whether it can go on without a person. Disks are its own, and Beside those of another cluster of the same config. A rebuild runs on Beside where Away is true.
type Day struct {
	Place      cluster.PlaceState
	Left       cluster.Left
	Stored     []cluster.Source
	Disks      []Disk
	Beside     []Disk
	Away       bool
	Members    cluster.Membership
	Serving    []cluster.MemberID
	Unrepaired []cluster.MemberID
	Retired    []cluster.MemberID
}

// Disk is a machine as Kubernetes shows it, named by its claim until it is known which member it is. One that is late has not answered for so long that it is asked about.
type Disk struct {
	Member cluster.MemberID
	Node   string
	Status *cluster.Status
	Late   bool
}

// Loss is a database that cannot go on without a person. Its code stays the same while nothing changes, and changes once it served again in between.
type Loss struct {
	Database cluster.ClusterID
	Reached  cluster.History
	Members  []cluster.MemberID
	Missing  []cluster.MemberID
}

func (l Loss) Code() string {
	l.Members, l.Missing = slices.Sorted(slices.Values(l.Members)), slices.Sorted(slices.Values(l.Missing))
	return Code(l)
}

// Code is the short code of what a question is about.
func Code(about any) string {
	body, err := json.Marshal(about)
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(body)
	return strings.ToLower(base32.StdEncoding.EncodeToString(sum[:]))[:4]
}

// Question asks which of the missing machines are gone for good. Rebuilds is false where the same database goes on without them. It is early while one of them has not been silent for long enough.
type Question struct {
	Loss
	Source    cluster.Source
	Rebuilds  bool
	Early     bool
	Waits     []cluster.MemberID
	where     []string
	repairs   []cluster.MemberID
	lastKnown bool
	restores  bool
	half      cluster.Half
}

// Ask is the question a database has to put to a person. Without one, why says what it waits for before it can ask.
func Ask(d Day) (q Question, asks bool, why string) {
	birth, r := d.Place.Identity, d.Place.Rebuild
	disks, home := slices.Concat(d.Disks, d.Beside), d.Disks
	if d.Away {
		home = d.Beside
	}
	one := d.Left.Last.Membership.Size() == 1
	var members []cluster.MemberID
	blocked := false
	there := func(id cluster.MemberID) bool { return answers(disks, id) }
	switch {
	case !r.Empty() && !birth.Born():
		members = r.Answer.Waits
		there = func(id cluster.MemberID) bool {
			return slices.ContainsFunc(disks, func(d Disk) bool { return d.Status != nil && d.Status.Member == id && holds(r.Left, *d.Status) })
		}
		blocked = slices.ContainsFunc(members, func(id cluster.MemberID) bool { return !there(id) })
	case !Done(d.Place) && len(d.Left.Before) < 2:
		return q, false, ""
	case !Done(d.Place):
		members = birth.Membership.Members()
		answering := filter(members, func(id cluster.MemberID) bool { return answers(d.Disks, id) })
		blocked = !answers(d.Disks, birth.Founder) || r.Empty() && len(answering) < birth.Membership.Majority()
	case one:
		for _, disk := range d.Disks {
			members = append(members, disk.Member)
		}
		blocked = len(d.Serving) == 0
	default:
		members = d.Members.Members()
		if !slices.ContainsFunc(members, func(id cluster.MemberID) bool { return answers(d.Disks, id) || slices.Contains(d.Serving, id) }) {
			members, q.lastKnown = known(birth, d.Disks), true
		}
		serving := filter(members, func(id cluster.MemberID) bool { return slices.Contains(d.Serving, id) })
		blocked = len(serving) <= len(members)/2
		q.Rebuilds = blocked
		if !blocked && len(d.Unrepaired) > 0 {
			blocked, q.repairs = true, d.Unrepaired
		}
	}
	q.Rebuilds = q.Rebuilds || !Done(d.Place)
	if !blocked {
		return q, false, ""
	}
	given := slices.Concat(d.Left.Lost, r.Left.Lost)
	late, repairs := true, len(q.repairs) > 0
	missing := func(id cluster.MemberID, where string, isLate bool) {
		if !slices.Contains(given, id) && !slices.Contains(q.Missing, id) {
			q.Missing, q.where, late = append(q.Missing, id), append(q.where, where), late && isLate
		}
	}
	for _, disk := range disks {
		switch {
		case repairs && !slices.Contains(members, disk.Member):
		case disk.Status == nil && !slices.Contains(d.Serving, disk.Member):
			missing(disk.Member, fmt.Sprintf("does not answer%s", on(disk.Node)), disk.Late)
		case disk.Status != nil && disk.Status.Unreadable:
			missing(disk.Member, fmt.Sprintf("its disk cannot be read%s", on(disk.Node)), true)
		case disk.Status != nil && repairs && disk.Status.Exited != "":
			missing(disk.Member, "its Postgres exits at every start: "+disk.Status.Exited, true)
		}
	}
	for _, id := range members {
		if !there(id) && !slices.Contains(d.Serving, id) {
			missing(id, "its disk is gone", true)
		}
	}
	if !slices.ContainsFunc(q.Missing, func(id cluster.MemberID) bool { return !repairs || !slices.Contains(d.Retired, id) }) {
		return q, false, ""
	}
	q.Loss = Loss{Database: birth.Cluster, Members: members, Missing: q.Missing}
	if !birth.Born() {
		q.Database = r.Cluster
	}
	q.restores = one && !q.Rebuilds
	q.Source, q.Reached = furthest(d, home, one)
	if repairs {
		q.Reached.End = 0
	}
	switch q.Early = !late; {
	case q.Early:
		return q, false, fmt.Sprintf("Waiting for an answer of %s; whether it is gone is asked once it has been silent past the replacement time.", names(q.Missing))
	case q.Source.Cluster == "":
		return q, false, "No disk that answers and no copy in the storage holds the database."
	}
	if q.Rebuilds && !one {
		q.Waits = waits(d.Left, home, q.Source.Member)
	}
	if h := d.Left.Half; q.Source.Reached().Behind(h.History) {
		q.half = h
	}
	return q, true, ""
}

// waits are the machines whose disks may still hold more than the source. One that stopped is read to its end.
func waits(left cluster.Left, disks []Disk, source cluster.MemberID) []cluster.MemberID {
	var ids []cluster.MemberID
	for _, disk := range disks {
		if disk.Status == nil || disk.Status.Stopped && disk.Status.Member != source {
			continue
		}
		if s, ok := DiskSource(left, *disk.Status); ok {
			ids = append(ids, s.Member)
		}
	}
	return ids
}

func answers(disks []Disk, id cluster.MemberID) bool {
	return slices.ContainsFunc(disks, func(d Disk) bool { return d.Status != nil && d.Status.Member == id && !d.Status.Unreadable })
}

func known(birth cluster.Identity, disks []Disk) []cluster.MemberID {
	ids := birth.Membership.Members()
	for _, d := range disks {
		if d.Member != "" && (d.Status == nil || d.Status.Member != d.Member) && !slices.Contains(ids, d.Member) {
			ids = append(ids, d.Member)
		}
	}
	return ids
}

// furthest is the source a rebuild would take now, and how far the history reaches as its code counts it: a disk's own end moves while nothing is confirmed, and its last term start moves each time a majority serves again.
func furthest(d Day, home []Disk, one bool) (cluster.Source, cluster.History) {
	best, _ := Choose(d.Stored, 0)
	reached := best.Reached()
	if one {
		return best, reached
	}
	for _, disk := range home {
		if disk.Status == nil {
			continue
		}
		s, ok := DiskSource(d.Left, *disk.Status)
		if !ok || slices.Contains(d.Left.Lost, s.Member) {
			continue
		}
		switch c := s.Reached().Compare(best.Reached()); {
		case c > 0:
			best, reached = s, s.Reached()
			if at := disk.Status.TermAt; s.Reach == s.History && at > 0 {
				reached.End = at
			}
		case c == 0 && best.Member == "":
			best = s
		}
	}
	return best, reached
}

// Given is the answer in the file.
type Given struct {
	Question string
	Lost     []string
	By       string
}

func (g Given) Empty() bool { return g.Question == "" && len(g.Lost) == 0 }

// Hear says in one sentence why an answer in the file does nothing. It says nothing about one that fits.
func (q Question) Hear(asks bool, g Given) string {
	var missing []string
	for _, id := range q.Missing {
		missing = append(missing, string(id))
	}
	switch {
	case g.Empty():
		return ""
	case g.Question == "":
		return "The lines under recover do nothing: they carry no question's code."
	case !asks:
		return fmt.Sprintf("The lines under recover do nothing: no question %s is open, and they can be removed.", g.Question)
	case g.Question != q.Code():
		return fmt.Sprintf("The lines under recover do nothing: they answer question %s, and the open one is %s.", g.Question, q.Code())
	case !slices.Equal(slices.Sorted(slices.Values(g.Lost)), slices.Sorted(slices.Values(missing))):
		return fmt.Sprintf("The lines under recover do nothing: recover.lost names %s, and the question names %s.", cmp.Or(strings.Join(g.Lost, ", "), "nobody"), strings.Join(missing, ", "))
	}
	return ""
}

func on(node string) string {
	if node == "" {
		return ""
	}
	return " on " + node
}

// Lines is what a person puts in the file to answer.
func (q Question) Lines() string {
	quoted := make([]string, len(q.Missing))
	for i, id := range q.Missing {
		quoted[i] = strconv.Quote(string(id))
	}
	return fmt.Sprintf(`recover: {question: %q, lost: [%s], by: "your name"}`, q.Code(), strings.Join(quoted, ", "))
}

func (q Question) String() string {
	var b strings.Builder
	if len(q.repairs) > 0 {
		fmt.Fprintf(&b, "The database serves, but it cannot repair the disk of %s while another machine is missing.", names(q.repairs))
	} else {
		b.WriteString("The database cannot go on by itself.")
	}
	if q.lastKnown {
		b.WriteString(" None of its machines answers, so the ones named are the last known.")
	}
	said := make([]string, len(q.Missing))
	for i, id := range q.Missing {
		said[i] = fmt.Sprintf("%s (%s)", id, q.where[i])
	}
	fmt.Fprintf(&b, " Missing: %s.", strings.Join(said, ", "))
	b.WriteString(" If one of them can come back, bring it back instead: its disk may hold newer writes.")
	b.WriteString(" If they are gone for good, first switch those machines off")
	if !q.restores {
		b.WriteString(": one that still runs can go on confirming writes, and those are lost")
	}
	b.WriteString(".")
	fmt.Fprintf(&b, " Then put this line in the file, with your name: %s", q.Lines())
	fmt.Fprintf(&b, " Then %s.", q.Does())
	if q.Rebuilds || q.restores {
		b.WriteString(" Writes after the cut are lost.")
	}
	if q.half.Cluster != "" {
		fmt.Fprintf(&b, " The half-built database %s holds writes up to position %s that nothing else in reach has, and a rebuild cannot use them, because it runs another Postgres version.", q.half.Cluster, q.half.History.End)
	}
	return b.String()
}

// Does is what the answer does, without its full stop.
func (q Question) Does() string {
	cut := fmt.Sprintf("%s, cut at term %d, position %s", describe(q.Source), q.Source.Reached().Term, q.Source.Reached().End)
	switch {
	case q.restores:
		return "the same database is restored from " + cut
	case !q.Rebuilds:
		return "the database goes on without " + names(q.Missing)
	}
	return "the database is rebuilt from " + cut
}

func describe(s cluster.Source) string {
	if s.Member != "" {
		return fmt.Sprintf("the disk of %s", s.Member)
	}
	return fmt.Sprintf("the storage at %s", s.Place)
}
