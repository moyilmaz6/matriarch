// Package chain reads from the store's records which database is current and what a rebuild of it starts from.
package chain

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

var ErrOver = fmt.Errorf("%w: the last one ended and nothing came after it", cluster.ErrNoCurrent)

// Record is what the store holds of one database. Err says that a part of it does not open.
type Record struct {
	Birth   cluster.Identity
	Founded cluster.Founded
	Opened  bool
	End     cluster.Stopped
	Next    cluster.ClusterID
	Err     error
}

// Records is what the store says of every database. Births are by the mark each was claimed under; one that the key does not open is empty, and Shut says why. Names is which first birth a person said is a name's.
type Records struct {
	Births map[string]cluster.Identity
	Of     map[cluster.ClusterID]Record
	Names  map[string]cluster.ClusterID
	Shut   error
}

// line is a first birth and every database that came after it. With an error it goes as far as the store tells.
type line struct {
	walked []cluster.Identity
	err    error
}

func (r Records) births() []cluster.Identity {
	var births []cluster.Identity
	for _, mark := range slices.Sorted(maps.Keys(r.Births)) {
		if b := r.Births[mark]; !b.Empty() && !Includes(births, b.Cluster) {
			births = append(births, b)
		}
	}
	return births
}

// lines begins one at each birth of the name that came after no other database and got its first copy.
func (r Records) lines(name string) []line {
	var lines []line
	for _, b := range r.births() {
		if of := r.Of[b.Cluster]; b.Endpoint == name && b.After() == "" && (!of.Founded.Empty() || of.Err != nil) {
			lines = append(lines, r.walk(b))
		}
	}
	return lines
}

// walk goes from each end to the next database; the last one has no end and is current.
func (r Records) walk(first cluster.Identity) line {
	walked, births := []cluster.Identity{first}, r.births()
	for {
		at := walked[len(walked)-1]
		end, err := r.end(at.Cluster)
		i := slices.IndexFunc(births, func(b cluster.Identity) bool { return b.Cluster == end.HandedTo })
		switch {
		case err != nil || end.Empty():
			return line{walked, err}
		case end.HandedTo == "":
			return line{walked, fmt.Errorf("%w: %s", ErrOver, at.Cluster)}
		case Includes(walked, end.HandedTo):
			return line{walked, fmt.Errorf("%w: %s and %s end in each other", cluster.ErrNoCurrent, end.HandedTo, at.Cluster)}
		case i >= 0:
			walked = append(walked, births[i])
		case !end.Answer.Empty():
			walked = append(walked, cluster.Identity{Cluster: end.HandedTo, Name: end.Answer.Name, Endpoint: at.Endpoint, TakesOver: at.Cluster, Declared: end.Answer.Lost})
		default:
			return line{walked, fmt.Errorf("%w: %s ended for %s, and the storage holds no record of its birth", cluster.ErrNoCurrent, at.Cluster, end.HandedTo)}
		}
	}
}

// Current is every database of a name, and the last one is the current one.
func (r Records) Current(name string) ([]cluster.Identity, error) {
	var current [][]cluster.Identity
	var over error
	for _, l := range r.lines(name) {
		switch {
		case errors.Is(l.err, ErrOver):
			over = l.err
		case l.err != nil:
			return nil, errors.Join(l.err, r.Shut)
		default:
			current = append(current, l.walked)
		}
	}
	if len(current) == 0 {
		return nil, errors.Join(over, r.Shut)
	}
	return r.pick(name, current)
}

// Named is how a cluster finds its own database: by its name, by what it claimed, and by what its disk holds.
type Named struct {
	Endpoint, Name string
	Built          bool
	Claimed, Has   cluster.ClusterID
}

// Own is a name's databases up to the last one that runs under the cluster's own name. One that is still being built stands alone.
func (r Records) Own(n Named) ([]cluster.Identity, error) {
	has := cmp.Or(n.Has, n.Claimed)
	var found [][]cluster.Identity
	failed := r.Of[has].Err
	for _, l := range r.lines(n.Endpoint) {
		own := l.walked[:n.last(l.walked)]
		switch {
		case l.err != nil && !errors.Is(l.err, cluster.ErrNoCurrent):
			failed = errors.Join(failed, l.err)
		case Includes(own, has):
			return own, nil
		case len(own) > 0 && !errors.Is(l.err, ErrOver):
			found = append(found, own)
		}
	}
	switch {
	case has != "" && r.Of[has].Err == nil && r.Of[has].End.Empty():
		return []cluster.Identity{{Cluster: has}}, nil
	case failed != nil:
		return nil, failed
	case has != "":
		return []cluster.Identity{{Cluster: has}}, nil
	case len(found) == 0:
		return nil, r.Shut
	}
	return r.pick(n.Endpoint, found)
}

func Includes(line []cluster.Identity, id cluster.ClusterID) bool {
	return slices.ContainsFunc(line, func(b cluster.Identity) bool { return b.Cluster == id })
}

// State is the last database of a line as its records say it.
func (r Records) State(line []cluster.Identity) cluster.PlaceState {
	of := r.Of[line[len(line)-1].Cluster]
	return cluster.PlaceState{Reachable: true, Identity: of.Birth, Founded: of.Founded, Stopped: of.End, Rebuild: r.rebuild(line)}
}

// rebuild is the rebuild that the last database of a line still is, if an answer named it.
func (r Records) rebuild(line []cluster.Identity) cluster.Rebuild {
	last := len(line) - 1
	if last < 1 {
		return cluster.Rebuild{}
	}
	own, after := r.Of[line[last].Cluster], line[last-1].Cluster
	answer := r.Of[after].End.Answer
	if !own.Founded.Empty() || own.Birth.Born() && !own.Birth.Rebuilds() || answer.Empty() {
		return cluster.Rebuild{}
	}
	left := r.Left(line[:last])
	left.Lost = append(left.Lost, answer.Lost...)
	return cluster.Rebuild{Cluster: line[last].Cluster, After: after, Answer: answer, Left: left}
}

// Left says what a rebuild that comes after the last of these starts from: the last one that may have taken writes, and every copy of it that was begun after.
func (r Records) Left(before []cluster.Identity) cluster.Left {
	var left cluster.Left
	var copies []cluster.Identity
	for i, b := range before {
		opened := r.Opened(b.Cluster)
		switch {
		case opened:
			left.Last, left.Lost, left.Half, copies = b, nil, cluster.Half{}, nil
			if i+1 < len(before) && before[i+1].Follows {
				end := r.Of[b.Cluster].End
				left.Half = cluster.Half{Cluster: end.HandedTo, History: end.History}
			}
		case b.Born() && !b.Follows:
			copies = append(copies, b)
		}
		if !opened && b.Rebuilds() {
			left.Lost = append(left.Lost, b.Declared...)
		}
		left.Before = append(left.Before, b.Cluster)
	}
	left.From = []cluster.Begun{{Cluster: left.Last.Cluster}}
	for _, b := range copies {
		i := slices.IndexFunc(left.From, func(f cluster.Begun) bool { return f.Cluster == b.FromCluster })
		if i >= 0 {
			left.From = append(left.From, cluster.Begun{Cluster: b.Cluster, Term: cmp.Or(left.From[i].Term, b.FromTerm)})
		}
	}
	return left
}

// Over is whether a database ended and another one was born from it.
func (r Records) Over(id cluster.ClusterID) bool {
	return !r.Of[id].End.Empty() && slices.ContainsFunc(r.births(), func(b cluster.Identity) bool { return b.FromCluster == id || b.TakesOver == id })
}
