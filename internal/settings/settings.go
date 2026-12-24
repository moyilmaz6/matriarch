// Package settings decides the Postgres settings: sized from the machine, given by the user, or held by Matriarch.
package settings

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/moyilmaz6/matriarch/internal/authority"
	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// Origin is where a setting's value comes from.
type Origin uint8

const (
	Sized Origin = iota
	Yours
	Matriarchs
)

func (o Origin) String() string { return [...]string{"sized", "yours", "Matriarch's"}[o] }

// Setting is one Postgres setting in Postgres's own name and value.
type Setting struct {
	Name, Value string
	Origin      Origin
}

// Machine is what Matriarch's own values depend on; Major is the Postgres major that runs, 0 while unknown.
type Machine struct {
	Port                    int
	Socket, TLS, Extensions string
	Replication             time.Duration
	Hold                    int64
	Major                   int
}

// decodesByItself is the first major that decodes its log for a following at wal_level replica, raising it while a logical slot exists.
const decodesByItself = 19

const (
	commit   = "commit and replication"
	shipping = "the log and its shipping"
	tls      = "TLS"
	logins   = "ports and logins"
	files    = "where Postgres keeps its files"
	messages = "Postgres's messages, which it reads"
	modules  = "the extensions admin may install"
)

// Owned are Matriarch's names, each with what Matriarch runs on through it; a name ending in * stands for every name it begins.
var Owned = map[string]string{
	"synchronous_commit":              commit,
	"synchronous_standby_names":       commit,
	"hot_standby":                     commit,
	"hot_standby_feedback":            commit,
	"max_wal_senders":                 commit,
	"max_replication_slots":           commit,
	"max_logical_replication_workers": commit,
	"wal_sender_timeout":              commit,
	"wal_receiver_timeout":            commit,
	"wal_receiver_status_interval":    commit,
	"primary_conninfo":                commit,
	"primary_slot_name":               commit,
	"restart_after_crash":             commit,
	"recovery_target*":                commit,
	"wal_level":                       shipping,
	"wal_log_hints":                   shipping,
	"full_page_writes":                shipping,
	"fsync":                           shipping,
	"data_sync_retry":                 shipping,
	"wal_keep_size":                   shipping,
	"max_slot_wal_keep_size":          shipping,
	"archive_mode":                    shipping,
	"archive_command":                 shipping,
	"archive_library":                 shipping,
	"archive_timeout":                 shipping,
	"restore_command":                 shipping,
	"recovery_end_command":            shipping,
	"ssl*":                            tls,
	"port":                            logins,
	"listen_addresses":                logins,
	"unix_socket_directories":         logins,
	"unix_socket_permissions":         logins,
	"password_encryption":             logins,
	"hba_file":                        logins,
	"ident_file":                      logins,
	"data_directory":                  files,
	"config_file":                     files,
	"external_pid_file":               files,
	"lc_messages":                     messages,
	"extension_control_path":          modules,
}

// directives are the lines of a settings file that read other files; Matriarch writes the settings file.
var directives = []string{"include", "include_if_exists", "include_dir"}

var nameShape = regexp.MustCompile(`^[a-z_][a-z0-9_]*(\.[a-z_][a-z0-9_]*)?$`)

// owner is what Matriarch runs on through the name, and whether the name is Matriarch's.
func owner(name string) (string, bool) {
	for owned, why := range Owned {
		if prefix, ok := strings.CutSuffix(owned, "*"); ok && strings.HasPrefix(name, prefix) || owned == name {
			return why, true
		}
	}
	return "", false
}

// Refuse refuses a name Matriarch runs on, a directive that reads another file, a name that is not a setting's, and an empty value.
func Refuse(yours map[string]string) []error {
	var errs []error
	for _, name := range slices.Sorted(maps.Keys(yours)) {
		why, owned := owner(name)
		switch {
		case !nameShape.MatchString(name):
			errs = append(errs, fmt.Errorf("postgres.settings: %q is not a setting's name in Postgres's own lower-case form", name))
		case owned:
			errs = append(errs, fmt.Errorf("postgres.settings: %s is refused, Matriarch runs on it: %s", name, why))
		case slices.Contains(directives, name):
			errs = append(errs, fmt.Errorf("postgres.settings: %s is refused: Matriarch writes the settings file", name))
		case yours[name] == "":
			errs = append(errs, fmt.Errorf("postgres.settings: %s has no value", name))
		}
	}
	return errs
}

// Own are Matriarch's own values, set on the command line of every Postgres it starts.
func Own(m Machine) []Setting {
	values := [][2]string{
		{"restart_after_crash", "off"},
		{"synchronous_commit", "on"},
		{"hot_standby", "on"},
		{"wal_log_hints", "on"},
		{"lc_messages", "C"},
		{"max_wal_senders", "80"},
		{"max_replication_slots", "80"},
		{"max_logical_replication_workers", "40"},
		{"wal_sender_timeout", fmt.Sprintf("%dms", m.Replication.Milliseconds())},
		{"wal_receiver_timeout", fmt.Sprintf("%dms", m.Replication.Milliseconds())},
		{"wal_keep_size", fmt.Sprintf("%dMB", int64(cluster.LogKept>>20))},
		{"archive_mode", "off"},
		{"port", strconv.Itoa(m.Port)},
		{"unix_socket_directories", m.Socket},
		{"ssl", "on"},
		{"ssl_cert_file", filepath.Join(m.TLS, authority.CertFile)},
		{"ssl_key_file", filepath.Join(m.TLS, authority.KeyFile)},
		{"ssl_ca_file", filepath.Join(m.TLS, authority.AuthorityFile)},
		{"ssl_min_protocol_version", "TLSv1.3"},
		{"password_encryption", "scram-sha-256"},
	}
	if m.Hold > 0 {
		values = append(values, [2]string{"max_slot_wal_keep_size", fmt.Sprintf("%dMB", max(m.Hold>>20, 1))})
	}
	if m.Extensions != "" {
		values = append(values, [2]string{"extension_control_path", m.Extensions})
	}
	if m.Major > 0 && m.Major < decodesByItself {
		values = append(values, [2]string{"wal_level", "logical"})
	}
	all := make([]Setting, len(values))
	for i, v := range values {
		all[i] = Setting{Name: v[0], Value: v[1], Origin: Matriarchs}
	}
	return all
}

// sized are the memory and worker settings Matriarch derives from the CPU and memory every member gets; connections follow memory as RDS does.
func sized(cpu string, memory int64) []Setting {
	n := cores(cpu)
	kB := func(bytes int64) string { return strconv.FormatInt(bytes>>10, 10) + "kB" }
	values := [][2]string{
		{"shared_buffers", kB(memory / 4)},
		{"effective_cache_size", kB(memory / 4 * 3)},
		{"maintenance_work_mem", kB(min(memory/16, 2<<30))},
		{"max_connections", strconv.FormatInt(min(memory/9531392, 5000), 10)},
		{"max_worker_processes", strconv.Itoa(max(8, 2*n) + 40)},
		{"max_parallel_workers", strconv.Itoa(max(2, n))},
		{"max_parallel_workers_per_gather", strconv.Itoa(max(1, n/2))},
		{"max_parallel_maintenance_workers", strconv.Itoa(max(1, n/2))},
	}
	all := make([]Setting, len(values))
	for i, v := range values {
		all[i] = Setting{Name: v[0], Value: v[1], Origin: Sized}
	}
	return all
}

// cores is a CPU amount like 2, 1.5 or 500m in whole cores, rounded up, at least one.
func cores(cpu string) int {
	if milli, ok := strings.CutSuffix(cpu, "m"); ok {
		n, err := strconv.ParseInt(milli, 10, 64)
		if err != nil {
			return 1
		}
		return max(1, int((n+999)/1000))
	}
	f, err := strconv.ParseFloat(cpu, 64)
	if err != nil {
		return 1
	}
	return max(1, int(math.Ceil(f)))
}

// Resolve is every setting with its origin, sorted by name: Matriarch's, then the sized ones yours do not set, then yours.
func Resolve(yours map[string]string, cpu string, memory int64, m Machine) []Setting {
	all := Own(m)
	for _, s := range sized(cpu, memory) {
		if _, set := yours[s.Name]; !set {
			all = append(all, s)
		}
	}
	for name, value := range yours {
		all = append(all, Setting{Name: name, Value: value, Origin: Yours})
	}
	slices.SortFunc(all, func(a, b Setting) int { return strings.Compare(a.Name, b.Name) })
	return all
}

// Matched are the settings a standby must run at least as high as its primary, or it stops replaying.
var Matched = []string{"max_connections", "max_worker_processes", "max_wal_senders", "max_prepared_transactions", "max_locks_per_transaction"}

// Match raises each setting in Matched to the disk's own value from its control file when that is higher, and adds the ones the settings leave to Postgres as sized from the disk; control is nil for a primary on a fresh founding, which runs the config's.
func Match(all []Setting, control map[string]int64) []Setting {
	if control == nil {
		return all
	}
	all = slices.Clone(all)
	for _, name := range Matched {
		own, ok := control[name]
		if !ok {
			continue
		}
		value := strconv.FormatInt(own, 10)
		at := slices.IndexFunc(all, func(s Setting) bool { return s.Name == name })
		switch {
		case at < 0:
			all = append(all, Setting{Name: name, Value: value, Origin: Sized})
		case Above(value, all[at].Value):
			all[at].Value = value
		}
	}
	slices.SortFunc(all, func(a, b Setting) int { return strings.Compare(a.Name, b.Name) })
	return all
}

// Above is whether one count is higher than another, as Postgres reads a count; a value that is no count is below every count.
func Above(value, than string) bool {
	a, ok := count(value)
	if !ok {
		return false
	}
	b, ok := count(than)
	return !ok || a > b
}

func count(value string) (int64, bool) {
	value = strings.TrimSpace(value)
	if n, err := strconv.ParseInt(value, 0, 64); err == nil {
		return n, true
	}
	f, err := strconv.ParseFloat(value, 64)
	if err != nil || math.IsInf(f, 0) || math.IsNaN(f) {
		return 0, false
	}
	return int64(math.Round(f)), true
}

// Hash is the hex SHA-256 of the settings sorted by name; no settings and an empty map hash the same.
func Hash(yours map[string]string) string {
	pairs := make([][2]string, 0, len(yours))
	for _, name := range slices.Sorted(maps.Keys(yours)) {
		pairs = append(pairs, [2]string{name, yours[name]})
	}
	body, err := json.Marshal(pairs)
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}
