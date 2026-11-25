package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"syscall"

	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/settings"
)

const memberSenders = `pg_stat_replication r
    WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots s WHERE s.active_pid = r.pid AND s.slot_type = 'logical')
      AND r.application_name NOT LIKE '` + followerApplication + `%' AND r.state <> 'backup'`

const observeSQL = `SELECT json_build_object(
  'primary', NOT pg_is_in_recovery(),
  'conninfo', current_setting('primary_conninfo'),
  'rule', current_setting('synchronous_standby_names'),
  'streaming', EXISTS (SELECT 1 FROM pg_stat_wal_receiver WHERE status = 'streaming'),
  'replayed', coalesce(pg_last_wal_replay_lsn(), '0/0')::text,
  'lag', CASE WHEN EXISTS (SELECT 1 FROM pg_stat_wal_receiver WHERE status = 'streaming' AND latest_end_lsn <= pg_last_wal_replay_lsn()) THEN 0
    ELSE coalesce((SELECT greatest(extract(epoch FROM latest_end_time - pg_last_xact_replay_timestamp()), 0) * 1000000
      FROM pg_stat_wal_receiver WHERE status = 'streaming'), -1)::bigint END,
  'subscription', (` + subscriptionSQL + `),
  'replicas', coalesce((SELECT json_agg(json_build_object(
      'name', application_name, 'flushed', coalesce(flush_lsn, '0/0')::text, 'streaming', state = 'streaming'))
    FROM ` + memberSenders + `), '[]'::json),
  'restart', coalesce((SELECT json_agg(name ORDER BY name) FROM pg_settings WHERE pending_restart AND source <> 'command line'), '[]'::json),
  'matched', (SELECT json_object_agg(name, setting) FROM pg_settings WHERE name = ANY(:'matched'::text[])),
  'lowered', CASE WHEN pg_is_in_recovery() THEN '[]'::json ELSE coalesce((SELECT json_agg(w ORDER BY w) FROM (` + loweredSQL + `) lowered), '[]'::json) END);`

// subscriptionSQL reads the subscriptions of every database a following carries: their slot only when each database has one on its own slot of the same following, applying when all are enabled, and their conflicts summed over every kind the running Postgres counts; null without any.
const subscriptionSQL = `WITH dbs AS (` + followedDatabases + `),
    subs AS (SELECT dbs.hex, s.oid, s.subslotname::text AS slot, s.subenabled,
        (SELECT sum(c.n::bigint) FROM jsonb_each_text(to_jsonb(t)) AS c(name, n) WHERE c.name LIKE 'confl\_%') AS conflicts
      FROM dbs LEFT JOIN pg_subscription s ON s.subdbid = dbs.oid AND s.subname = '` + subscription + `'
      LEFT JOIN pg_stat_subscription_stats t ON t.subid = s.oid)
  SELECT json_build_object(
    'slot', CASE WHEN bool_and(slot IS NOT NULL AND right(slot, 9) = '_' || hex) AND count(DISTINCT left(slot, -9)) = 1 THEN min(left(slot, -9)) ELSE '' END,
    'applying', bool_and(coalesce(subenabled, false)),
    'conflicts', coalesce(sum(conflicts), 0))
  FROM subs HAVING bool_or(oid IS NOT NULL)`

// loweredSQL names each database and role whose own synchronous_commit is one a commit returns from before the cluster holds it.
const loweredSQL = `SELECT CASE WHEN s.setrole = 0 THEN 'database ' || d.datname
                WHEN s.setdatabase = 0 THEN 'role ' || r.rolname
                ELSE 'role ' || r.rolname || ' in database ' || d.datname END AS w
    FROM pg_db_role_setting s
      LEFT JOIN pg_database d ON d.oid = s.setdatabase
      LEFT JOIN pg_roles r ON r.oid = s.setrole
      CROSS JOIN LATERAL unnest(s.setconfig) AS c(setting)
    WHERE lower(split_part(c.setting, '=', 1)) = 'synchronous_commit'
      AND lower(substr(c.setting, strpos(c.setting, '=') + 1)) IN ('off', 'false', 'no', '0', 'local', 'remote_write')`

type observed struct {
	Primary      bool   `json:"primary"`
	Conninfo     string `json:"conninfo"`
	Rule         string `json:"rule"`
	Streaming    bool   `json:"streaming"`
	Replayed     string `json:"replayed"`
	Lag          int64  `json:"lag"`
	Subscription *struct {
		Slot      string `json:"slot"`
		Applying  bool   `json:"applying"`
		Conflicts uint64 `json:"conflicts"`
	} `json:"subscription"`
	Replicas []struct {
		Name      string `json:"name"`
		Flushed   string `json:"flushed"`
		Streaming bool   `json:"streaming"`
	} `json:"replicas"`
	Restart []string          `json:"restart"`
	Lowered []string          `json:"lowered"`
	Matched map[string]string `json:"matched"`
}

// Observe reports a postmaster that does not yet accept connections as running, following what its settings file says.
func (p *Postgres) Observe(ctx context.Context) (cluster.PostgresState, error) {
	up, err := p.running(ctx)
	if err != nil || !up {
		return cluster.PostgresState{}, wrap("observe", err)
	}
	p.seen()
	out, err := p.query(ctx, observeSQL, "matched={"+strings.Join(settings.Matched, ",")+"}")
	if err != nil {
		if startingUp(err) {
			return cluster.PostgresState{Running: true, Following: p.followedByFile()}, nil
		}
		return cluster.PostgresState{}, fmt.Errorf("observe: %w", err)
	}
	var o observed
	if err := json.Unmarshal([]byte(out), &o); err != nil {
		return cluster.PostgresState{}, fmt.Errorf("observe: %w", err)
	}
	replayed, err := cluster.ParsePosition(o.Replayed)
	if err != nil {
		return cluster.PostgresState{}, fmt.Errorf("observe: %w", err)
	}
	state := cluster.PostgresState{
		Running: true, Primary: o.Primary, Following: followedHost(o.Conninfo),
		Streaming: o.Streaming, Rule: p.parseRule(o.Rule), Replayed: replayed, Lag: o.Lag,
		Restart: o.Restart, Lowered: o.Lowered, Matched: o.Matched,
	}
	state.Settings, state.SettingsRefused = p.kept.state()
	for _, r := range o.Replicas {
		flushed, err := cluster.ParsePosition(r.Flushed)
		if err != nil {
			return cluster.PostgresState{}, fmt.Errorf("observe: %w", err)
		}
		state.Replicas = append(state.Replicas, cluster.Replica{Member: cluster.ParseReplicaName(r.Name), Flushed: flushed, Streaming: r.Streaming})
	}
	if o.Subscription != nil {
		state.Subscription, state.Applying, state.Conflicts = o.Subscription.Slot, o.Subscription.Applying, o.Subscription.Conflicts
	}
	if o.Primary {
		if state.Followers, err = p.followers(ctx); err != nil {
			return cluster.PostgresState{}, fmt.Errorf("observe: %w", err)
		}
	}
	return state, nil
}

func (p *Postgres) followedByFile() string {
	return followedHost(p.followedConninfo())
}

func (p *Postgres) followedConninfo() string {
	b, err := os.ReadFile(p.path(followFile))
	if err != nil {
		return ""
	}
	_, value, _ := strings.Cut(string(b), "=")
	value = strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(value), "'"), "'")
	return strings.NewReplacer(`\\`, `\`, `''`, `'`).Replace(value)
}

// Disk is the bytes used and the bytes in all of the filesystem holding the data directory.
func (p *Postgres) Disk() (used, size uint64, err error) {
	var fs syscall.Statfs_t
	if err := syscall.Statfs(p.cfg.Data, &fs); err != nil {
		return 0, 0, fmt.Errorf("disk: %w", err)
	}
	block := uint64(fs.Bsize)
	return (fs.Blocks - fs.Bfree) * block, fs.Blocks * block, nil
}
