package cluster

const (
	PostgresPort = 5432
	PeersPort    = 7400
	WritePort    = 6432
	ReadPort     = 6433
	ReadyPort    = 7401
)

const DiskFull = 0.9

const AdminUser, AdminDatabase = "admin", "postgres"

const RecordDatabase = 5

type Role uint8

const (
	Standby Role = iota
	Primary
)

const ReplicaCertificate = "replica"

const StoreStandby = "store"

const (
	MaxReplicas = 5
	// MaxSlots is how many disks of one cluster run at a time.
	MaxSlots = 6
)

type Upstream struct {
	Member  MemberID
	Term    Term
	Address string
}

type Message interface{ message() }

type Answer interface{ answer() }

type Inbound struct {
	Message Message
	Reply   func(Answer)
}

type Status struct {
	Member         MemberID
	Address        string
	Cluster        ClusterID
	Term           Term
	Role           Role
	History        History
	Lineage        Lineage
	Start          Position
	NeedsReplacing bool
	Marked         bool
	Unreadable     bool
	Exited         string
	MayRewind      []MemberID
	CannotRewind   []MemberID
	ServesReads    bool
	Superseded     bool
	Ahead          bool
	TermAt         Position
	Stopped        bool
}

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

type Act struct {
	ID       string
	Kind     ActKind
	Member   MemberID
	Follower string
	To       Follows `json:",omitzero"`
}

type YesRequest struct{ Act Act }

type YesAnswer struct {
	From   MemberID
	Term   Term
	Act    Act
	Yes    bool
	Why    string
	Switch SwitchYes `json:",omitzero"`
}

type StatusRequest struct{}

type StatusAnswer struct {
	Status          Status
	Membership      Membership
	Founding        string
	Refused         string
	Unread          bool
	Ended           bool
	Lag             int64
	Streaming       []MemberID
	Retired         []MemberID
	Followers       []Follower
	Broken          string
	Unopened        string
	Serves          bool
	Follows         Follows
	Number          uint64
	Applied         Position
	Switch          string
	Handover        PastHandover
	DiskUsed        uint64
	DiskSize        uint64
	FirstKey        string
	SealingWith     []string
	Restart         []string
	Lowered         []string
	Settings        string
	SettingsRefused string
	Matched         map[string]string
	LiveMajor       int
}

type GivenUp struct {
	Commits int64  `json:"commits"`
	From    Moment `json:"from"`
}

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
