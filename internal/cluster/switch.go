package cluster

const CloseBehind Position = 16 << 20

type SwitchYes struct {
	From, To ClusterID
	Number   uint64
	Ended    Stopped
	Carried  Carried
}

type Carried struct {
	Sequences []Sequence
	Users     []User
}

type Sequence struct {
	Database uint32
	Name     string
	Value    int64
	Called   bool
}

type User struct {
	Name, Verifier string
	Login          bool
	MemberOf       []string
}

type OpenRequest struct {
	Yes SwitchYes
}

type OpenAnswer struct {
	Why string
}
