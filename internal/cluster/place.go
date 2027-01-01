package cluster

import (
	"errors"
	"slices"
	"strings"
)

var (
	ErrUnreachable = errors.New("the store cannot be reached")
	ErrNoCopy      = errors.New("no copy counts in the place")
	ErrShort       = errors.New("the fill ends short of the source's end")
	ErrTaken       = errors.New("the place is taken")
	ErrNoCurrent   = errors.New("it is not known which database is current")
)

// Moment is a point in time, in microseconds since the Unix epoch.
type Moment int64

type Identity struct {
	Cluster     ClusterID
	Name        string `json:",omitzero"`
	Founder     MemberID
	Membership  Membership
	From        string
	Until       Moment
	FromCluster ClusterID
	FromTerm    Term
	TakesOver   ClusterID
	Follows     bool
	Endpoint    string
	Declared    []MemberID
	Major       int
	Image       string `json:",omitzero"`
}

func (i Identity) Empty() bool { return i.Cluster == "" }

func (i Identity) After() ClusterID {
	if i.Follows {
		return i.FromCluster
	}
	return i.TakesOver
}

func (i Identity) Rebuilds() bool { return len(i.Declared) > 0 }

func (i Identity) Born() bool { return i.Founder != "" }

func Ours(clusters []ClusterID, c ClusterID) bool {
	return len(clusters) == 0 || slices.Contains(clusters, c)
}

type Founded struct {
	Cluster ClusterID
	Term    Term
	At      Position
	Copy    string
}

func (f Founded) Empty() bool { return f.Cluster == "" }

type Opened struct{ Cluster ClusterID }

type Copy struct {
	Name   string
	Term   Term
	Start  Position
	End    Position
	Began  Moment
	Taken  Moment
	System uint64
}

func (c Copy) Empty() bool { return c.Name == "" }

type Gap struct {
	Term Term
	From Position
	To   Position
}

func (g Gap) Empty() bool { return g.To == 0 }

type Holds struct {
	Shipped   History
	Lineage   Lineage
	Last      Position
	ShippedAt Moment
	Newest    Copy
	Pending   Copy
	Gap       Gap
	Proven    Moment
}

type Freshness struct {
	Shipped History
	Lag     int64
}

func (h Holds) GapCrossed() bool {
	return !h.Gap.Empty() && History{Term: h.Newest.Term, End: h.Newest.Start}.Behind(History{Term: h.Gap.Term, End: h.Gap.To})
}

type Source struct {
	Place     string
	Member    MemberID
	Cluster   ClusterID
	History   History
	Reach     History
	Last      Position
	ShippedAt Moment
	Copy      Copy
	Gap       Gap
	Stopped   Stopped
	Major     int
}

func (s Source) Reached() History {
	if s.Reach != (History{}) {
		return s.Reach
	}
	return s.History
}

type PlaceState struct {
	Reachable bool
	Identity  Identity
	Founded   Founded
	Stopped   Stopped
	Holds     Holds
	Refused   string
	Unsafe    string
	Claimed   ClusterID
	Rebuild   Rebuild
}

type Rebuild struct {
	Cluster, After ClusterID
	Answer         LossAnswer
	Left           Left
}

func (r Rebuild) Empty() bool { return r.Cluster == "" }

type Left struct {
	Last   Identity
	From   []Begun
	Before []ClusterID
	Lost   []MemberID
	Half   Half
}

type Half struct {
	Cluster ClusterID
	History History
}

type Begun struct {
	Cluster ClusterID
	Term    Term
}

func (l Left) Holds(c ClusterID, h History, lineage Lineage) (reach History, ok bool) {
	i := slices.IndexFunc(l.From, func(b Begun) bool { return b.Cluster == c })
	if i < 0 {
		return History{}, false
	}
	if term := l.From[i].Term; term > 0 {
		if at := slices.IndexFunc(lineage, func(f Fork) bool { return f.Number > term }); at >= 0 {
			return History{Term: term, End: lineage[at].At}, true
		}
	}
	return h, true
}

type Stopped struct {
	Cluster  ClusterID
	History  History
	Last     Position
	HandedTo ClusterID
	Answer   LossAnswer `json:",omitzero"`
}

func (s Stopped) Empty() bool { return s.Cluster == "" }

type LossAnswer struct {
	Question string
	Lost     []MemberID
	By       string
	Name     string
	Waits    []MemberID
}

func (a LossAnswer) Empty() bool { return a.Question == "" }

func Folder(store string, id ClusterID) string {
	base, query, queried := strings.Cut(store, "?")
	folder := strings.TrimRight(base, "/") + "/" + string(id)
	if queried {
		folder += "?" + query
	}
	return folder
}

func FolderOf(place string) (store string, id ClusterID, ok bool) {
	base, query, queried := strings.Cut(place, "?")
	base = strings.TrimRight(base, "/")
	i := strings.LastIndexByte(base, '/')
	if i < 0 || !identityShape(base[i+1:]) {
		return "", "", false
	}
	store = base[:i]
	if queried {
		store += "?" + query
	}
	return store, ClusterID(base[i+1:]), true
}

func identityShape(s string) bool {
	return len(s) == 32 && strings.Trim(s, "0123456789abcdef") == ""
}
