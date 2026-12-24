package cluster

// Every member listens on these ports, so a member's address is a host.
const (
	PostgresPort = 5432
	PeersPort    = 7400
	// WritePort and ReadPort are a member's two doors: each forwards a connection to the Postgres that serves it.
	WritePort = 6432
	ReadPort  = 6433
	// ReadyPort answers Kubernetes, in plain HTTP, whether the member serves; it says nothing else.
	ReadyPort = 7401
)

// A disk is full when it is DiskFull used.
const DiskFull = 0.9

// AdminUser is the one login made for you; AdminDatabase is the database its connection string names.
const AdminUser, AdminDatabase = "admin", "postgres"

// RecordDatabase is the OID of the postgres database, the only database a record counts from.
const RecordDatabase = 5

type Role uint8

const (
	Standby Role = iota
	Primary
)

// ReplicaCertificate is the common name of the certificate the home cluster signs for a region's read replicas; it may only serve.
const ReplicaCertificate = "replica"

// StoreStandby is the application_name of the stand-in, Matriarch's synchronous standby for one instance, and the only name in that instance's synchronous_standby_names.
const StoreStandby = "store"

// MaxReplicas is the most read replicas one replica install keeps.
const MaxReplicas = 5

// Upstream is a primary to follow, rewind from or copy from; Address is a host, since all members use the same ports.
type Upstream struct {
	Member  MemberID
	Term    Term
	Address string
}

// Message is what members and the controller send to a member.
type Message interface{ message() }

type Answer interface{ answer() }

// Inbound is a message as it arrives; Reply is called at most once, and never for a Status.
type Inbound struct {
	Message Message
	Reply   func(Answer)
}

// Status is how a member stands, announced to every known address on each round; it is hearsay and never grants anything.
type Status struct {
	Member  MemberID
	Address string
	Cluster ClusterID
	Term    Term
	Role    Role
	History History
	Lineage Lineage
	// Start is where the oldest log the disk keeps begins: a member that ends before it cannot be streamed what it lacks from this one.
	Start          Position
	NeedsReplacing bool
	Marked         bool
	Unreadable     bool
	// Exited is Postgres's own reason when it exits at every start, empty once it is seen running.
	Exited       string
	MayRewind    []MemberID
	CannotRewind []MemberID
	// ServesReads is the instance's own judgement that it is fresh enough to serve reads.
	ServesReads bool
	// Superseded says the store holds other bytes where the disk's log goes, a fence or another disk's log, or a newer history; the disk never serves again.
	Superseded bool
	// Ahead says the disk is built ahead from the source of the cluster being built and checked; it stays so while its replay is held.
	Ahead bool
}

// Serves is whether the member's disk can be read and its Postgres does not exit at every start; a marked disk serves.
func (s Status) Serves() bool { return s.Member != "" && !s.Unreadable && s.Exited == "" }

type AskFirst struct {
	Candidate MemberID
	Term      Term
	History   History
}

type AskFirstAnswer struct {
	From MemberID
	Term Term
	Yes  bool
}

type VoteRequest struct {
	Cluster   ClusterID
	Candidate MemberID
	Term      Term
	History   History
}

type VoteAnswer struct {
	From MemberID
	Term Term
	Yes  bool
}

type ActKind uint8

const (
	StopMember ActKind = iota
	RemoveMember
	EraseDisk
	RetireMember
	HandOver
	Unfollow
	Switch
)

// Act is one taking-away the controller wants to do, named by ID; its yes is a record confirmed by the majority.
type Act struct {
	ID     string
	Kind   ActKind
	Member MemberID
	// Follower is the slot of the following an Unfollow ends, or the taker's following a Switch hands the endpoint to.
	Follower string
	// To is the taker of a Switch, with Term 0.
	To Follows `json:",omitzero"`
}

type YesRequest struct{ Act Act }

type YesAnswer struct {
	From MemberID
	Term Term
	Act  Act
	Yes  bool
	Why  string
	// Switch is the yes of a switch, zero for any other act.
	Switch SwitchYes `json:",omitzero"`
}

// StatusRequest is the controller asking a member how it stands; it grants nothing.
type StatusRequest struct{}

// StatusAnswer is an instance's status with what its own log says; Lag is how many microseconds it judges itself behind, -1 when it cannot tell, and Streaming are, on the primary, the members its replication view shows streaming.
type StatusAnswer struct {
	Status     Status
	Membership Membership
	Founding   string
	Refused    string
	// Unread is that the member has not read yet whether its folder holds its "stopped here" marker, and does not lead until it has.
	Unread    bool
	Lag       int64
	Streaming []MemberID
	Retired   []MemberID
	// Followers are the followings a serving primary holds; Broken is why a follower's following is broken, empty while it holds.
	Followers []Follower
	Broken    string
	// Unopened is, on the primary, the object in the store where the log ships from that does not open, at which its cable stops shipping.
	Unopened string
	// Serves says the application is let in; Follows is the cluster the log follows; Number is the highest switch number; Switch is what a switch does or waits for, or why it was refused or cancelled.
	Serves  bool
	Follows Follows
	Number  uint64
	Switch  string
	// Handover is the log's LastHandover.
	Handover PastHandover
	// DiskUsed and DiskSize are its data disk's bytes.
	DiskUsed uint64
	DiskSize uint64
	// FirstKey is the id of the key the agent's key file puts first; SealingWith are the ids of the keys its cable's writes in flight sealed or will seal with.
	FirstKey    string
	SealingWith []string
	// Restart, Lowered, Settings, SettingsRefused and Matched are its Postgres's, as PostgresState has them.
	Restart         []string
	Lowered         []string
	Settings        string
	SettingsRefused string
	Matched         map[string]string
	// LiveMajor is, on a read replica, the Postgres major of the live folder it follows; zero while it found none.
	LiveMajor int
}

// GivenUp is what the way back gives up: the application's commits in the newer cluster's folder from where it took the endpoint, a transaction that carries Matriarch's mark left out, and when the first of them committed.
type GivenUp struct {
	Commits int64  `json:"commits"`
	From    Moment `json:"from"`
}

// Probe is what an image says about itself and the config: its Postgres major, the settings without a dot it does not know, and the listed extensions it has no control file for.
type Probe struct {
	Major   int      `json:"major"`
	Unknown []string `json:"unknown"`
	Missing []string `json:"missing"`
}

func (Status) message()        {}
func (AskFirst) message()      {}
func (VoteRequest) message()   {}
func (YesRequest) message()    {}
func (StatusRequest) message() {}

func (AskFirstAnswer) answer() {}
func (VoteAnswer) answer()     {}
func (YesAnswer) answer()      {}
func (StatusAnswer) answer()   {}
