package chain

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

var (
	ErrOver  = fmt.Errorf("%w: the last one ended and nothing came after it", cluster.ErrNoCurrent)
	ErrOlder = fmt.Errorf("%w: an older version of Matriarch made this one, and this version does not run it. Nothing of it is touched. Give the new database a new name", cluster.ErrNoCurrent)
)

type Record struct {
	Birth   cluster.Identity
	Founded cluster.Founded
	Opened  bool
	End     cluster.Stopped
	Err     error
}

type Records struct {
	Births map[string]cluster.Identity
	Of     map[cluster.ClusterID]Record
	Shut   error
}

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

func (r Records) lines(name string) []line {
	var lines []line
	for _, b := range r.births() {
		if of := r.Of[b.Cluster]; b.Endpoint == name && b.After() == "" && (!of.Founded.Empty() || of.Err != nil) {
			lines = append(lines, r.walk(b))
		}
	}
	return lines
}

func (r Records) walk(first cluster.Identity) line {
	walked, births := []cluster.Identity{first}, r.births()
	for {
		at := walked[len(walked)-1]
		end, err := r.Of[at.Cluster].End, r.Of[at.Cluster].Err
		i := slices.IndexFunc(births, func(b cluster.Identity) bool { return b.Cluster == end.HandedTo })
		switch {
		case at.Name == "":
			return line{walked, fmt.Errorf("%w: %s", ErrOlder, at.Cluster)}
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
	return one(name, current)
}

type Named struct {
	Endpoint, Name string
	Claimed, Has   cluster.ClusterID
}

func (r Records) Own(n Named) ([]cluster.Identity, error) {
	has := cmp.Or(n.Has, n.Claimed)
	var found [][]cluster.Identity
	failed := r.Of[has].Err
	for _, l := range r.lines(n.Endpoint) {
		own := l.walked[:n.last(l.walked)]
		switch {
		case errors.Is(l.err, ErrOlder):
			return nil, l.err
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
	return one(n.Endpoint, found)
}

func one(name string, lines [][]cluster.Identity) ([]cluster.Identity, error) {
	if len(lines) > 1 {
		return nil, fmt.Errorf("%w: %s and %s are both named %s", cluster.ErrNoCurrent, lines[0][0].Cluster, lines[1][0].Cluster, name)
	}
	return lines[0], nil
}

func (n Named) last(walked []cluster.Identity) int {
	for i := len(walked); i > 0; i-- {
		if walked[i-1].Name == n.Name {
			return i
		}
	}
	return 0
}

func Includes(line []cluster.Identity, id cluster.ClusterID) bool {
	return slices.ContainsFunc(line, func(b cluster.Identity) bool { return b.Cluster == id })
}

func (r Records) State(line []cluster.Identity) cluster.PlaceState {
	of := r.Of[line[len(line)-1].Cluster]
	return cluster.PlaceState{Reachable: true, Identity: of.Birth, Founded: of.Founded, Stopped: of.End, Rebuild: r.rebuild(line)}
}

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

func (r Records) Left(before []cluster.Identity) cluster.Left {
	var left cluster.Left
	var copies []cluster.Identity
	for i, b := range before {
		opened := r.Of[b.Cluster].Opened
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

func (r Records) Over(id cluster.ClusterID) bool {
	return !r.Of[id].End.Empty() && slices.ContainsFunc(r.births(), func(b cluster.Identity) bool { return b.FromCluster == id || b.TakesOver == id })
}
