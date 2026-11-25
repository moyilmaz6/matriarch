package cluster

// CloseBehind is how far behind the server's log the taker's following may be when the server closes for a switch.
const CloseBehind Position = 16 << 20

// SwitchYes is the server's yes to switch number Number from cluster From to cluster To, with what the rows do not carry.
type SwitchYes struct {
	From, To ClusterID
	Number   uint64
	Carried  Carried
}

// Carried is what a switch carries besides the rows: the sequences' values of every database and the roles admin made.
type Carried struct {
	Sequences []Sequence
	Users     []User
}

type Sequence struct {
	// Database is the OID of the sequence's database, which a follower's copy shares.
	Database uint32
	Name     string
	Value    int64
	Called   bool
}

// User is a role admin made; Verifier is its password as Postgres keeps it, empty when it has none.
type User struct {
	Name, Verifier string
	Login          bool
	MemberOf       []string
}

// OpenRequest asks the taker to open on the server's yes.
type OpenRequest struct {
	Yes SwitchYes
}

// OpenAnswer gives Why the taker does not open on the yes.
type OpenAnswer struct {
	Why string
}
