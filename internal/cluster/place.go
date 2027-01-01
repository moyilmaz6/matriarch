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
}

func (i Identity) Empty() bool { return i.Cluster == "" }

func (i Identity) Rebuilds() bool { return len(i.Declared) > 0 }

func (i Identity) Clusters(restoresFrom []Source) []ClusterID {
	ids := []ClusterID{i.Cluster, i.FromCluster}
	if i.Empty() {
		for _, s := range restoresFrom {
			ids = append(ids, s.Cluster)
		}
	}
	slices.Sort(ids)
	return slices.DeleteFunc(slices.Compact(ids), func(c ClusterID) bool { return c == "" })
}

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

// Opened says that this database may take writes and that the store holds everything it starts with.
type Opened struct{ Cluster ClusterID }

type Copy struct {
	Name   string
	Term   Term
	Start  Position
	End    Position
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
	Last      Position
	ShippedAt Moment
	Copy      Copy
	Gap       Gap
	Stopped   Stopped
	Major     int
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
}

type Stopped struct {
	Cluster  ClusterID
	History  History
	Last     Position
	HandedTo ClusterID
}

func (s Stopped) Empty() bool { return s.Cluster == "" }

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
