package agent

import (
	"net"
	"strconv"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// doorTarget is the host of the primary last heard and when it was last heard.
type doorTarget struct {
	host string
	at   time.Time
}

// SetWrite keeps the primary the role counts for the write door, last heard at at; an empty host closes the door.
func (a *Agent) SetWrite(host string, at time.Time) {
	a.shared.mu.Lock()
	a.shared.write = doorTarget{host: host, at: at}
	a.shared.mu.Unlock()
}

// WriteTarget is the Postgres of the primary heard within PrimaryLost, this agent's own when it leads.
func (a *Agent) WriteTarget() (string, bool) {
	a.shared.mu.Lock()
	target := a.shared.write
	a.shared.mu.Unlock()
	if target.host == "" || a.clock.Now().Sub(target.at) >= a.cfg.Timers.PrimaryLost {
		return "", false
	}
	return net.JoinHostPort(target.host, strconv.Itoa(cluster.PostgresPort)), true
}

// readDoor is where the read door goes: this agent's own Postgres when it serves reads, else the hosts of other instances that do, spread over by next.
type readDoor struct {
	own   bool
	hosts []string
	next  int
}

// SetRead keeps where the read door goes: this agent's own Postgres when own, else the hosts, spread over.
func (a *Agent) SetRead(own bool, hosts []string) {
	a.shared.mu.Lock()
	a.shared.read.own, a.shared.read.hosts = own, hosts
	a.shared.mu.Unlock()
}

// readiness is whether the last round found this member serving, and when that round ran.
type readiness struct {
	serves bool
	at     time.Time
}

func (a *Agent) SetReady(serves bool) {
	a.shared.mu.Lock()
	a.shared.ready = readiness{serves: serves, at: a.clock.Now()}
	a.shared.mu.Unlock()
}

// Ready says the last round ran within PrimaryLost and found the member serving.
func (a *Agent) Ready() bool {
	a.shared.mu.Lock()
	r := a.shared.ready
	a.shared.mu.Unlock()
	return r.serves && a.clock.Now().Sub(r.at) < a.cfg.Timers.PrimaryLost
}

// ReadTarget is this agent's own Postgres when it serves reads, else another instance that does, else none.
func (a *Agent) ReadTarget() (string, bool) {
	a.shared.mu.Lock()
	defer a.shared.mu.Unlock()
	read := &a.shared.read
	host := a.cfg.Address
	switch {
	case read.own:
	case len(read.hosts) > 0:
		host = read.hosts[read.next%len(read.hosts)]
		read.next++
	default:
		return "", false
	}
	return net.JoinHostPort(host, strconv.Itoa(cluster.PostgresPort)), true
}
