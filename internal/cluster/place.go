package cluster

import (
	"errors"
	"slices"
	"strings"
)

var (
	// ErrUnreachable says the store cannot be reached: a member being rebuilt then copies directly from a live member.
	ErrUnreachable = errors.New("the store cannot be reached")
	ErrNoCopy      = errors.New("no copy counts in the place")
	// ErrShort says a fill to the end recovered short of the source's end: it is tried again only on a newer copy.
	ErrShort = errors.New("the fill ends short of the source's end")
	// ErrTaken says the place already carries an identity marker, so this claim did not take it.
	ErrTaken = errors.New("the place is taken")
	// ErrChains says the endpoint has no live chain of folders, or more than one: a replica serves nothing until one is live.
	ErrChains = errors.New("the endpoint has not one live chain")
)

// Moment is a point in time, in microseconds since the Unix epoch.
type Moment int64

// Identity is a place's identity marker, written once by the founding that claimed it; From, Until, FromCluster and FromTerm say what that founding restores from. TakesOver is the cluster whose endpoint the claim takes over and whose stop it asks for; Follows says the claim is a follower's, which takes the endpoint only by a switch; Endpoint is the endpoint the claim serves; Declared are the members a recovery declared lost.
type Identity struct {
	Cluster     ClusterID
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
	// Major is the Postgres major of the founder that claimed the folder: a folder only ever holds the log of one major.
	Major int
}

func (i Identity) Empty() bool { return i.Cluster == "" }

// Clusters is the cluster as the places say it first-hand: the place's own cluster and the one it was recovered from, and while the place is not claimed, the clusters of the places a recovery restores from.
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

// Ours is whether a disk of cluster c belongs to the cluster the places name; any does while they name none.
func Ours(clusters []ClusterID, c ClusterID) bool {
	return len(clusters) == 0 || slices.Contains(clusters, c)
}

// Founded is the marker a founder writes last: its term start ends at At on history number Term, and Copy is the copy taken before it.
type Founded struct {
	Cluster ClusterID
	Term    Term
	At      Position
	Copy    string
}

func (f Founded) Empty() bool { return f.Cluster == "" }

// Copy is one copy in a place, named by when it was taken, on history number Term from Start to End; System is the Postgres system it is a copy of, known once its manifest is read.
type Copy struct {
	Name   string
	Term   Term
	Start  Position
	End    Position
	Taken  Moment
	System uint64
}

func (c Copy) Empty() bool { return c.Name == "" }

// Gap is log let go before it reached the store; going back in time across it is given up.
type Gap struct {
	Term Term
	From Position
	To   Position
}

func (g Gap) Empty() bool { return g.To == 0 }

// Holds is what one listing of a place says it holds.
type Holds struct {
	// Shipped is how far the shipped log runs, along the highest history; Last is where its last piece begins, and ShippedAt is the store's own time of that piece.
	Shipped   History
	Last      Position
	ShippedAt Moment
	// Newest is the newest copy that counts, and Pending the newest copy after it that does not count yet.
	Newest  Copy
	Pending Copy
	// Gap is the last gap in the shipped log.
	Gap Gap
	// Proven is when a fill last used a copy fully.
	Proven Moment
}

// Freshness is how far a replay is behind the cluster's own folder, read in one listing: Shipped is how far the shipped log runs, along the highest history, and Lag the microseconds from the store's own time of the first piece that holds log past the replay to the store's own time of the reading, 0 once the replay holds Shipped's end, -1 when no piece of the run the shipped log ends with holds it.
type Freshness struct {
	Shipped History
	Lag     int64
}

// GapCrossed is whether a fill from the newest copy that counts to the end would cross the gap; a gap before that copy is history.
func (h Holds) GapCrossed() bool {
	return !h.Gap.Empty() && History{Term: h.Newest.Term, End: h.Newest.Start}.Behind(History{Term: h.Gap.Term, End: h.Gap.To})
}

// Source is a place with the copy a fill would use, or a surviving member's disk.
type Source struct {
	Place     string
	Member    MemberID
	Cluster   ClusterID
	History   History
	Last      Position
	ShippedAt Moment
	Copy      Copy
	// Gap is the last gap in the place's shipped log.
	Gap Gap
	// Stopped is the place's "stopped here" marker, zero while its cluster has not stopped; Major is the Postgres major of the founder that claimed the place.
	Stopped Stopped
	Major   int
}

// PlaceState is the cluster's folder read first-hand: its markers beside what the store holds; not Reachable leaves the rest unknown, and Refused says why the store is refused: it was not founded with this key. Claimed is the cluster the founding claim under the config's founding mark names, empty while none does.
type PlaceState struct {
	Reachable bool
	Identity  Identity
	Founded   Founded
	Stopped   Stopped
	Holds     Holds
	Refused   string
	Claimed   ClusterID
}

// Stopped is a folder's "stopped here" marker, written once when its cluster stops for good: Last is where the last record of the stopped cluster the folder holds starts, and History.End where it ends. Last is zero on a marker the stopping cluster did not write; nothing catches up from that one. HandedTo is the cluster a switch handed the endpoint to, empty for every other stop.
type Stopped struct {
	Cluster  ClusterID
	History  History
	Last     Position
	HandedTo ClusterID
}

func (s Stopped) Empty() bool { return s.Cluster == "" }

// CertificateRequest is a replica install's ask for its read replicas' certificate, kept in the store: Key is the public half of the key its controller made, PEM.
type CertificateRequest struct {
	Key []byte
}

// CertificateAnswer is the home controller's answer to it, kept beside it: the certificate for that key and the authority that signed it, PEM.
type CertificateAnswer struct {
	Cert      []byte
	Authority []byte
}

// Folder is the place of cluster id's folder inside store: <store>/<id>, with the store's query kept.
func Folder(store string, id ClusterID) string {
	base, query, queried := strings.Cut(store, "?")
	folder := strings.TrimRight(base, "/") + "/" + string(id)
	if queried {
		folder += "?" + query
	}
	return folder
}

// FolderOf splits a folder's place into its store and the cluster it is named by; ok is false when its last path element is no cluster's identity.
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

// identityShape is a cluster's identity as a founding mints it: 16 random bytes in lowercase hex.
func identityShape(s string) bool {
	return len(s) == 32 && strings.Trim(s, "0123456789abcdef") == ""
}
