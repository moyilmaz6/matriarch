package agent

import (
	"net"
	"strconv"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

type doorTarget struct {
	host string
	at   time.Time
}

func (a *Agent) SetWrite(host string, at time.Time) {
	a.shared.mu.Lock()
	a.shared.write = doorTarget{host: host, at: at}
	a.shared.mu.Unlock()
}

func (a *Agent) WriteTarget() (string, bool) {
	a.shared.mu.Lock()
	target := a.shared.write
	a.shared.mu.Unlock()
	if target.host == "" || a.clock.Now().Sub(target.at) >= a.cfg.Timers.PrimaryLost {
		return "", false
	}
	return net.JoinHostPort(target.host, strconv.Itoa(cluster.PostgresPort)), true
}

type readDoor struct {
	own   bool
	hosts []string
	next  int
}

func (a *Agent) SetRead(own bool, hosts []string) {
	a.shared.mu.Lock()
	a.shared.read.own, a.shared.read.hosts = own, hosts
	a.shared.mu.Unlock()
}

type readiness struct {
	serves bool
	at     time.Time
}

func (a *Agent) SetReady(serves bool) {
	a.shared.mu.Lock()
	a.shared.ready = readiness{serves: serves, at: a.clock.Now()}
	a.shared.mu.Unlock()
}

func (a *Agent) Ready() bool {
	a.shared.mu.Lock()
	r := a.shared.ready
	a.shared.mu.Unlock()
	return r.serves && a.clock.Now().Sub(r.at) < a.cfg.Timers.PrimaryLost
}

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
