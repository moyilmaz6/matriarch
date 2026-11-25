package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

const subscription = "mtr"

const followerApplication = "follower:"

var slotShape = regexp.MustCompile(`^mtr_[a-z0-9_]+$`)

func parseSlot(slot string) (string, bool) {
	if !slotShape.MatchString(slot) {
		return "", false
	}
	return cluster.ParseFollowerSlot(slot)
}

// databaseSlot names the slot of one following in the database of that OID.
func databaseSlot(slot string, oid uint32) string { return fmt.Sprintf("%s_%08x", slot, oid) }

// followedDatabases are the databases a following carries, each with its OID as databaseSlot writes it.
const followedDatabases = `SELECT oid, datname, lpad(to_hex(oid::bigint), 8, '0') AS hex FROM pg_database WHERE datallowconn AND datname <> '` + templateDatabase + `'`

// carriedMark marks a following with the databases it carries, each by its OID and its name, which the follower's subscription connects by.
const carriedMark = `string_agg(oid::text || ':' || encode(convert_to(datname::text, 'UTF8'), 'hex'), ' ' ORDER BY oid)`

const freezeSQL = `CREATE SCHEMA IF NOT EXISTS mtr AUTHORIZATION postgres;
CREATE OR REPLACE FUNCTION mtr.freeze() RETURNS event_trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $f$
DECLARE r record;
BEGIN
  IF current_setting('is_superuser') = 'on' THEN RETURN; END IF;
  IF TG_EVENT = 'sql_drop' THEN
    FOR r IN SELECT object_type, object_identity FROM pg_event_trigger_dropped_objects()
             WHERE NOT is_temporary AND object_type <> 'index'
               AND object_identity !~ '^("_RETURN"|[a-z_0-9]+) on pg_temp(_[0-9]+)?\.' LIMIT 1 LOOP
      RAISE EXCEPTION 'schema changes are frozen: % % (%)', TG_TAG, r.object_identity, r.object_type USING ERRCODE = 'MX001';
    END LOOP;
    IF EXISTS (SELECT 1 FROM pg_event_trigger_dropped_objects() WHERE object_type = 'index' AND NOT is_temporary)
       AND EXISTS (SELECT 1 FROM pg_class c WHERE c.relreplident = 'i'
               AND NOT EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisreplident)) THEN
      RAISE EXCEPTION 'schema changes are frozen: % would remove a replica identity index', TG_TAG USING ERRCODE = 'MX001';
    END IF;
  ELSE
    FOR r IN SELECT command_tag, object_type, object_identity FROM pg_event_trigger_ddl_commands()
             WHERE coalesce(schema_name, '') !~ '^pg_temp(_[0-9]+)?$'
               AND coalesce(object_identity, '') !~ '^("_RETURN"|[a-z_0-9]+) on pg_temp(_[0-9]+)?\.'
               AND command_tag <> ALL ('{CREATE INDEX,REINDEX,REFRESH MATERIALIZED VIEW}') LIMIT 1 LOOP
      RAISE EXCEPTION 'schema changes are frozen: % % (%)', r.command_tag, r.object_identity, r.object_type USING ERRCODE = 'MX001';
    END LOOP;
  END IF;
END $f$;
DO $d$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_event_trigger WHERE evtname = 'mtr_freeze') THEN
    CREATE EVENT TRIGGER mtr_freeze ON ddl_command_end EXECUTE FUNCTION mtr.freeze();
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_event_trigger WHERE evtname = 'mtr_freeze_drop') THEN
    CREATE EVENT TRIGGER mtr_freeze_drop ON sql_drop EXECUTE FUNCTION mtr.freeze();
  END IF;
END $d$;
`

const dropFreezeSQL = `DROP EVENT TRIGGER IF EXISTS mtr_freeze;
DROP EVENT TRIGGER IF EXISTS mtr_freeze_drop;
DO $d$ BEGIN
  IF EXISTS (SELECT 1 FROM pg_namespace n JOIN pg_roles o ON o.oid = n.nspowner WHERE n.nspname = 'mtr' AND o.rolsuper) THEN
    DROP FUNCTION IF EXISTS mtr.freeze();
    DROP SCHEMA mtr;
  END IF;
END $d$;
`

// createdbTaken are the roles whose CREATEDB a following took, as mtr.createdb, joined on s.setrole.
const createdbTaken = `pg_db_role_setting s CROSS JOIN LATERAL unnest(s.setconfig) AS c(setting)
    WHERE s.setdatabase = 0 AND c.setting = 'mtr.createdb=on'`

// takeCreatedbSQL freezes creating a database, which no event trigger sees: every role but a superuser loses CREATEDB, and keeps that it had it.
const takeCreatedbSQL = `DO $s$ DECLARE r record; BEGIN
  FOR r IN SELECT rolname FROM pg_roles WHERE rolcreatedb AND NOT rolsuper LOOP
    EXECUTE format('ALTER ROLE %I SET mtr.createdb = %L', r.rolname, 'on');
    EXECUTE format('ALTER ROLE %I NOCREATEDB', r.rolname);
  END LOOP;
END $s$;`

const giveCreatedbSQL = `DO $g$ DECLARE r record; BEGIN
  FOR r IN SELECT rolname FROM pg_roles WHERE NOT rolsuper AND EXISTS (SELECT 1 FROM ` + createdbTaken + ` AND s.setrole = pg_roles.oid) LOOP
    EXECUTE format('ALTER ROLE %I CREATEDB', r.rolname);
    EXECUTE format('ALTER ROLE %I RESET mtr.createdb', r.rolname);
  END LOOP;
END $g$;`

const ourPublications = `pg_publication p JOIN pg_roles o ON o.oid = p.pubowner WHERE p.pubname LIKE 'mtr\_%' AND o.rolsuper`

// followingsSQL names every following on the primary: by its publication in the postgres database, and by its slots in every database.
const followingsSQL = `SELECT p.pubname FROM ` + ourPublications + `
UNION SELECT left(s.slot_name::text, -9) FROM pg_replication_slots s
  WHERE s.slot_name LIKE 'mtr\_%' AND s.datoid IS NOT NULL AND right(s.slot_name::text, 9) = '_' || lpad(to_hex(s.datoid::bigint), 8, '0');`

// reserved names what a database holds under Matriarch's names that a superuser does not own, or is empty.
const reserved = `coalesce(
  (SELECT 'the schema mtr' FROM pg_namespace n JOIN pg_roles o ON o.oid = n.nspowner WHERE n.nspname = 'mtr' AND NOT o.rolsuper),
  (SELECT 'the function mtr.freeze' FROM pg_proc f JOIN pg_roles o ON o.oid = f.proowner
    WHERE f.pronamespace = to_regnamespace('mtr') AND f.proname = 'freeze' AND NOT o.rolsuper LIMIT 1),
  (SELECT 'the publication ' || p.pubname FROM pg_publication p JOIN pg_roles o ON o.oid = p.pubowner
    WHERE p.pubname LIKE 'mtr\_%' AND NOT o.rolsuper ORDER BY p.pubname LIMIT 1),
  '')`

// refuseReservedSQL fails the transaction it is in when the database holds what reserved names, so nothing Matriarch makes under its names stays another's.
const refuseReservedSQL = `DO $v$ BEGIN
  IF ` + reserved + ` <> '' THEN
    RAISE EXCEPTION 'refused: the database % holds %, and the names mtr and mtr_ are Matriarch''s', current_database(), ` + reserved + `;
  END IF;
END $v$;
`

func (p *Postgres) refuseReserved(ctx context.Context, dbs []database) error {
	for _, d := range dbs {
		held, err := p.queryIn(ctx, d.Name, "SELECT "+reserved+";")
		if err != nil {
			return err
		}
		if held != "" {
			return fmt.Errorf("refused: the database %s holds %s, and the names mtr and mtr_ are Matriarch's", d.Name, held)
		}
	}
	return nil
}

// forSlot makes the slot of the following psql's :'slot' known inside a DO block as mtr.slot.
const forSlot = `SELECT set_config('mtr.slot', :'slot', false) AS slot_set \gset
`

// slotsOf are the slots of the following named by mtr.slot, one per database.
const slotsOf = `pg_replication_slots s WHERE s.slot_type = 'logical' AND s.datoid IS NOT NULL
      AND s.slot_name::text = current_setting('mtr.slot') || '_' || lpad(to_hex(s.datoid::bigint), 8, '0')`

// dropSlotsSQL ends the senders of the following's slots and drops them, in every database.
const dropSlotsSQL = forSlot + `DO $e$ BEGIN
  FOR i IN 1..100 LOOP
    EXIT WHEN NOT EXISTS (SELECT 1 FROM ` + slotsOf + ` AND s.active);
    PERFORM pg_terminate_backend(s.active_pid) FROM ` + slotsOf + ` AND s.active_pid IS NOT NULL;
    PERFORM pg_sleep(0.05);
  END LOOP;
END $e$;
SELECT pg_drop_replication_slot(s.slot_name) FROM ` + slotsOf + `;
`

const dropPublicationSQL = `SELECT EXISTS (SELECT 1 FROM pg_publication p JOIN pg_roles o ON o.oid = p.pubowner WHERE p.pubname = :'slot' AND o.rolsuper) AS ours \gset
\if :ours
DROP PUBLICATION :"slot";
\endif
`

// BeFollowed makes one following on the primary, each part only when missing: in every database but template1 its publication for all tables with the freeze, creating a database frozen, then, with any other following of the same follower dropped, its slot in every database, all at one position.
func (p *Postgres) BeFollowed(ctx context.Context, slot string) error {
	return wrap("be followed by "+slot, p.beFollowed(ctx, slot))
}

func (p *Postgres) beFollowed(ctx context.Context, slot string) error {
	name, ok := parseSlot(slot)
	if !ok {
		return fmt.Errorf("%q is not a following's slot", slot)
	}
	dbs, err := p.followed(ctx)
	if err != nil {
		return err
	}
	if err := p.refuseReserved(ctx, dbs); err != nil {
		return err
	}
	if _, err := p.write(ctx, maintenance, []string{takeCreatedbSQL}); err != nil {
		return err
	}
	if dbs, err = p.followed(ctx); err != nil {
		return err
	}
	publication := `SELECT NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = :'slot') AS missing \gset
\if :missing
CREATE PUBLICATION :"slot" FOR ALL TABLES;
\endif
`
	for _, d := range dbs {
		if _, err := p.write(ctx, d.Name, []string{freezeSQL + publication + refuseReservedSQL}, "slot="+slot); err != nil {
			return err
		}
	}
	out, err := p.query(ctx, followingsSQL)
	if err != nil {
		return err
	}
	for other := range strings.FieldsSeq(out) {
		if earlier, ok := parseSlot(other); ok && earlier == name && other != slot {
			if err := p.endFollowing(ctx, other); err != nil {
				return err
			}
		}
	}
	followers, err := p.followers(ctx)
	if err != nil {
		return err
	}
	if slices.ContainsFunc(followers, func(f cluster.Follower) bool { return f.Slot == slot && !f.Lost }) {
		return nil
	}
	return p.makeSlots(ctx, slot, dbs)
}

// makeSlots makes the following's slot in every database anew and moves each to one position, which ends a piece of log; the following stays lost until its publication in the postgres database is marked with the databases it carries, as they were before that position.
func (p *Postgres) makeSlots(ctx context.Context, slot string, dbs []database) error {
	oids := make([]string, len(dbs))
	for i, d := range dbs {
		oids[i] = strconv.FormatUint(uint64(d.OID), 10)
	}
	mark, err := p.query(ctx, `SELECT `+carriedMark+` FROM pg_database WHERE oid = ANY(:'oids'::oid[]);`, "oids={"+strings.Join(oids, ",")+"}")
	if err != nil {
		return err
	}
	if _, err := p.write(ctx, maintenance, []string{`COMMENT ON PUBLICATION :"slot" IS NULL;`}, "slot="+slot); err != nil {
		return err
	}
	if _, err := p.query(ctx, dropSlotsSQL, "slot="+slot); err != nil {
		return err
	}
	for _, d := range dbs {
		if _, err := p.queryIn(ctx, d.Name, `SELECT lsn FROM pg_create_logical_replication_slot(:'slot', 'pgoutput');`, "slot="+databaseSlot(slot, d.OID)); err != nil {
			return err
		}
	}
	if _, err := p.query(ctx, "SELECT pg_switch_wal();"); err != nil {
		return err
	}
	out, err := p.query(ctx, "SELECT pg_current_wal_flush_lsn();")
	if err != nil {
		return err
	}
	at, err := cluster.ParsePosition(out)
	if err != nil {
		return err
	}
	for _, d := range dbs {
		out, err := p.queryIn(ctx, d.Name, `SELECT end_lsn FROM pg_replication_slot_advance(:'slot', :'at');`, "slot="+databaseSlot(slot, d.OID), "at="+at.String())
		if err != nil {
			return err
		}
		if reached, err := cluster.ParsePosition(out); err != nil || reached != at {
			return fmt.Errorf("the slot in the database %s reached %q, not %s", d.Name, out, at)
		}
	}
	if _, err := p.write(ctx, maintenance, []string{`COMMENT ON PUBLICATION :"slot" IS :'mark';`}, "slot="+slot, "mark="+mark); err != nil {
		return err
	}
	p.log.Info("a following's slots are made", "slot", slot, "at", at, "databases", len(dbs))
	return nil
}

// Unfollow ends one following on the primary: its senders, its slots, its publications, and with the last publication of a database its freeze there, with the last of the postgres database the freeze of creating a database; each part is safe to repeat.
func (p *Postgres) Unfollow(ctx context.Context, slot string) error {
	return wrap("unfollow "+slot, p.unfollow(ctx, slot))
}

func (p *Postgres) unfollow(ctx context.Context, slot string) error {
	if err := p.endFollowing(ctx, slot); err != nil {
		return err
	}
	dbs, err := p.followed(ctx)
	if err != nil {
		return err
	}
	last := `SELECT NOT EXISTS (SELECT 1 FROM ` + ourPublications + `) AS last \gset
\if :last
`
	for _, d := range slices.Backward(dbs) {
		if _, err := p.write(ctx, d.Name, []string{last + dropFreezeSQL + `\endif`}); err != nil {
			return err
		}
	}
	_, err = p.write(ctx, maintenance, []string{last + giveCreatedbSQL + `
\endif`})
	return err
}

// endFollowing drops the following's slots, then its publications, the postgres database's last, so a publication left by an interruption is still named there.
func (p *Postgres) endFollowing(ctx context.Context, slot string) error {
	if _, ok := parseSlot(slot); !ok {
		return fmt.Errorf("%q is not a following's slot", slot)
	}
	if _, err := p.query(ctx, dropSlotsSQL, "slot="+slot); err != nil {
		return err
	}
	dbs, err := p.followed(ctx)
	if err != nil {
		return err
	}
	for _, d := range slices.Backward(dbs) {
		if _, err := p.write(ctx, d.Name, []string{dropPublicationSQL}, "slot="+slot); err != nil {
			return err
		}
	}
	return nil
}

// subscribeSQL, in one database, drops the publications and the freeze the copy carried and makes the subscription on the database's own slot, its origin advanced to :'at'; a database that has it is left as it is.
const subscribeSQL = `SELECT NOT EXISTS (SELECT 1 FROM pg_subscription WHERE subname = '` + subscription + `' AND subdbid = (SELECT oid FROM pg_database WHERE datname = current_database())) AS missing \gset
\if :missing
DO $p$ DECLARE r record; BEGIN
  FOR r IN SELECT p.pubname FROM ` + ourPublications + ` LOOP
    EXECUTE format('DROP PUBLICATION %I', r.pubname);
  END LOOP;
END $p$;
` + dropFreezeSQL + `CREATE SUBSCRIPTION ` + subscription + ` CONNECTION :'conninfo' PUBLICATION :"slot"
  WITH (create_slot = false, slot_name = :'database_slot', copy_data = false, enabled = false, synchronous_commit = 'on', origin = none);
SELECT pg_replication_origin_advance('pg_' || oid, :'at') FROM pg_subscription WHERE subname = '` + subscription + `' AND subdbid = (SELECT oid FROM pg_database WHERE datname = current_database());
\endif
`

// Subscribe makes the follower's subscription to the following's slots at at on the primary from, in every database but template1, each database in one transaction: the publications and the freeze its copy carried are dropped, and its subscription is made on the slot of the database's own OID, which the copy shares with the primary, its origin advanced to at; once every database has one, the roles get back the CREATEDB the copy's freeze took. It applies nothing until Apply.
func (p *Postgres) Subscribe(ctx context.Context, from cluster.Upstream, slot string, at cluster.Position) error {
	name, ok := parseSlot(slot)
	if !ok {
		return fmt.Errorf("subscribe: %q is not a following's slot", slot)
	}
	dbs, err := p.followed(ctx)
	if err != nil {
		return fmt.Errorf("subscribe to %s: %w", slot, err)
	}
	if err := p.refuseReserved(ctx, dbs); err != nil {
		return fmt.Errorf("subscribe to %s: %w", slot, err)
	}
	for _, d := range dbs {
		conninfo := p.conninfo(from, "dbname", d.Name, "application_name", followerApplication+name)
		if _, err := p.write(ctx, d.Name, []string{subscribeSQL}, "conninfo="+conninfo, "at="+at.String(), "slot="+slot, "database_slot="+databaseSlot(slot, d.OID)); err != nil {
			return fmt.Errorf("subscribe to %s at %s in the database %s: %w", slot, at, d.Name, err)
		}
	}
	if _, err := p.write(ctx, maintenance, []string{giveCreatedbSQL}); err != nil {
		return fmt.Errorf("subscribe to %s: %w", slot, err)
	}
	p.log.Info("the subscriptions follow the slots", "slot", slot, "at", at, "from", from.Member, "databases", len(dbs))
	return nil
}

// Apply turns every database's subscription on; its commits wait for this cluster's majority, so the slot it follows moves only as far as that majority holds.
func (p *Postgres) Apply(ctx context.Context) error {
	dbs, err := p.followed(ctx)
	if err != nil {
		return fmt.Errorf("apply: %w", err)
	}
	for _, d := range dbs {
		if _, err := p.write(ctx, d.Name, []string{`ALTER SUBSCRIPTION ` + subscription + ` ENABLE;`}); err != nil {
			return fmt.Errorf("apply in the database %s: %w", d.Name, err)
		}
	}
	p.log.Info("the subscriptions apply rows")
	return nil
}

const uncarriedSQL = `SELECT json_build_object(
  'nokey', coalesce((SELECT json_agg(format('%I.%I.%I', current_database(), n.nspname, c.relname) ORDER BY n.nspname, c.relname)
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.relkind = 'r' AND c.relpersistence = 'p' AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'mtr')
      AND NOT EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary)), '[]'::json),
  'unlogged', coalesce((SELECT json_agg(format('%I.%I.%I', current_database(), n.nspname, c.relname) ORDER BY n.nspname, c.relname)
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.relkind IN ('r', 'p') AND c.relpersistence = 'u'), '[]'::json),
  'large', (SELECT count(*) FROM pg_largeobject_metadata));`

// Uncarried reads what a following cannot carry row by row, in every database it carries.
func (p *Postgres) Uncarried(ctx context.Context) (cluster.Uncarried, error) {
	dbs, err := p.followed(ctx)
	if err != nil {
		return cluster.Uncarried{}, fmt.Errorf("uncarried: %w", err)
	}
	var all cluster.Uncarried
	for _, d := range dbs {
		out, err := p.queryIn(ctx, d.Name, uncarriedSQL)
		if err != nil {
			return cluster.Uncarried{}, fmt.Errorf("uncarried in the database %s: %w", d.Name, err)
		}
		var u struct {
			NoKey    []string `json:"nokey"`
			Unlogged []string `json:"unlogged"`
			Large    int      `json:"large"`
		}
		if err := json.Unmarshal([]byte(out), &u); err != nil {
			return cluster.Uncarried{}, fmt.Errorf("uncarried in the database %s: %w", d.Name, err)
		}
		all.NoKey, all.Unlogged, all.LargeObjects = append(all.NoKey, u.NoKey...), append(all.Unlogged, u.Unlogged...), all.LargeObjects+u.Large
	}
	return all, nil
}

// followersSQL reads each following from its publication in the postgres database: lost until marked made, once the databases it carries are no longer those it is marked with, or while a database it carries has no usable slot of it.
const followersSQL = `WITH dbs AS (` + followedDatabases + `),
  pubs AS (SELECT p.pubname::text AS name, obj_description(p.oid, 'pg_publication') AS made FROM ` + ourPublications + `),
  slots AS (SELECT pubs.name, s.confirmed_flush_lsn AS at, coalesce(s.active, false) AS active,
      s.slot_name IS NULL OR s.wal_status = 'lost' OR s.invalidation_reason IS NOT NULL AS lost
    FROM pubs CROSS JOIN dbs
    LEFT JOIN pg_replication_slots s ON s.slot_name::text = pubs.name || '_' || dbs.hex AND s.datoid = dbs.oid AND s.slot_type = 'logical')
SELECT coalesce(json_agg(json_build_object(
    'slot', pubs.name,
    'at', coalesce((SELECT min(slots.at) FROM slots WHERE slots.name = pubs.name), '0/0')::text,
    'streaming', coalesce((SELECT bool_and(slots.active) FROM slots WHERE slots.name = pubs.name), false),
    'lost', pubs.made IS DISTINCT FROM (SELECT ` + carriedMark + ` FROM dbs)
      OR coalesce((SELECT bool_or(slots.lost) FROM slots WHERE slots.name = pubs.name), true)) ORDER BY pubs.name), '[]'::json)
  FROM pubs;`

func (p *Postgres) followers(ctx context.Context) ([]cluster.Follower, error) {
	out, err := p.query(ctx, followersSQL)
	if err != nil {
		return nil, fmt.Errorf("followers: %w", err)
	}
	var rows []struct {
		Slot      string `json:"slot"`
		At        string `json:"at"`
		Streaming bool   `json:"streaming"`
		Lost      bool   `json:"lost"`
	}
	if err := json.Unmarshal([]byte(out), &rows); err != nil {
		return nil, fmt.Errorf("followers: %w", err)
	}
	var followers []cluster.Follower
	for _, r := range rows {
		at, err := cluster.ParsePosition(r.At)
		if err != nil {
			return nil, fmt.Errorf("followers: %w", err)
		}
		name, ok := parseSlot(r.Slot)
		if !ok {
			continue
		}
		followers = append(followers, cluster.Follower{Name: name, Slot: r.Slot, At: at, Streaming: r.Streaming, Lost: r.Lost})
	}
	return followers, nil
}
