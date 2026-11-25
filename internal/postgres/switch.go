package postgres

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

const usersSQL = `SELECT r.oid FROM pg_auth_members m JOIN pg_authid r ON r.oid = m.roleid
  WHERE m.member = (SELECT oid FROM pg_authid WHERE rolname = '` + cluster.AdminUser + `') AND m.admin_option`

const sequencesSQL = `SELECT coalesce(json_agg(json_build_object('name', format('%I.%I', schemaname, sequencename),
    'value', coalesce(last_value, start_value), 'called', last_value IS NOT NULL) ORDER BY schemaname, sequencename), '[]'::json)
  FROM pg_sequences;`

const carriedUsersSQL = `SELECT coalesce(json_agg(json_build_object('name', r.rolname, 'verifier', r.rolpassword, 'login', r.rolcanlogin,
    'memberof', coalesce((SELECT json_agg(g.rolname ORDER BY g.rolname) FROM pg_auth_members m JOIN pg_authid g ON g.oid = m.roleid
      WHERE m.member = r.oid), '[]'::json)) ORDER BY r.rolname), '[]'::json)
  FROM pg_authid r WHERE r.oid IN (` + usersSQL + `);`

type sequenceRow struct {
	Name   string `json:"name"`
	Value  int64  `json:"value"`
	Called bool   `json:"called"`
}

type userRow struct {
	Name     string   `json:"name"`
	Verifier *string  `json:"verifier"`
	Login    bool     `json:"login"`
	MemberOf []string `json:"memberof"`
}

// Carried reads each sequence's value in every database a following carries, and the roles admin made, with their passwords as Postgres keeps them.
func (p *Postgres) Carried(ctx context.Context) (cluster.Carried, error) {
	dbs, err := p.followed(ctx)
	if err != nil {
		return cluster.Carried{}, fmt.Errorf("carried: %w", err)
	}
	var result cluster.Carried
	for _, d := range dbs {
		out, err := p.queryIn(ctx, d.Name, sequencesSQL)
		if err != nil {
			return cluster.Carried{}, fmt.Errorf("carried in the database %s: %w", d.Name, err)
		}
		var rows []sequenceRow
		if err := json.Unmarshal([]byte(out), &rows); err != nil {
			return cluster.Carried{}, fmt.Errorf("carried in the database %s: %w", d.Name, err)
		}
		for _, s := range rows {
			result.Sequences = append(result.Sequences, cluster.Sequence{Database: d.OID, Name: s.Name, Value: s.Value, Called: s.Called})
		}
	}
	out, err := p.query(ctx, carriedUsersSQL)
	if err != nil {
		return cluster.Carried{}, fmt.Errorf("carried: %w", err)
	}
	var users []userRow
	if err := json.Unmarshal([]byte(out), &users); err != nil {
		return cluster.Carried{}, fmt.Errorf("carried: %w", err)
	}
	for _, u := range users {
		user := cluster.User{Name: u.Name, Login: u.Login, MemberOf: u.MemberOf}
		if u.Verifier != nil {
			user.Verifier = *u.Verifier
		}
		result.Users = append(result.Users, user)
	}
	return result, nil
}

const levelSequencesSQL = `\o /dev/null
SELECT set_config('mtr.sequences', convert_from(decode(:'sequences', 'base64'), 'UTF8'), true);
SELECT pg_catalog.setval(to_regclass(s.name), s.value, s.called)
  FROM json_to_recordset(current_setting('mtr.sequences')::json) AS s(name text, value bigint, called boolean)
  WHERE to_regclass(s.name) IS NOT NULL;`

const levelUsersSQL = `\o /dev/null
SELECT set_config('mtr.users', convert_from(decode(:'users', 'base64'), 'UTF8'), true);
DO $l$
DECLARE
  u record;
  g text;
  admin_role oid := (SELECT oid FROM pg_authid WHERE rolname = '` + cluster.AdminUser + `');
  carried text[] := ARRAY(SELECT x->>'name' FROM json_array_elements(current_setting('mtr.users')::json) x);
BEGIN
  FOR u IN SELECT x->>'name' AS name, x->>'verifier' AS verifier, (x->>'login')::boolean AS login, x->'memberof' AS memberof
           FROM json_array_elements(current_setting('mtr.users')::json) x LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_authid WHERE rolname = u.name) THEN
      EXECUTE format('CREATE ROLE %I', u.name);
    END IF;
    EXECUTE format('ALTER ROLE %I %s PASSWORD %s', u.name, CASE WHEN u.login THEN 'LOGIN' ELSE 'NOLOGIN' END, coalesce(quote_literal(u.verifier), 'NULL'));
    IF NOT EXISTS (SELECT 1 FROM pg_auth_members WHERE member = admin_role AND roleid = (SELECT oid FROM pg_authid WHERE rolname = u.name) AND admin_option) THEN
      EXECUTE format('GRANT %I TO %I WITH ADMIN TRUE, INHERIT FALSE, SET FALSE', u.name, '` + cluster.AdminUser + `');
    END IF;
    FOR g IN SELECT json_array_elements_text(u.memberof) LOOP
      IF EXISTS (SELECT 1 FROM pg_authid WHERE rolname = g) AND NOT EXISTS (SELECT 1 FROM pg_auth_members m
          WHERE m.member = (SELECT oid FROM pg_authid WHERE rolname = u.name) AND m.roleid = (SELECT oid FROM pg_authid WHERE rolname = g)) THEN
        EXECUTE format('GRANT %I TO %I', g, u.name);
      END IF;
    END LOOP;
    FOR g IN SELECT r.rolname FROM pg_auth_members m JOIN pg_authid r ON r.oid = m.roleid
             WHERE m.member = (SELECT oid FROM pg_authid WHERE rolname = u.name)
               AND r.rolname NOT IN (SELECT json_array_elements_text(u.memberof)) LOOP
      EXECUTE format('REVOKE %I FROM %I', g, u.name);
    END LOOP;
  END LOOP;
  FOR g IN SELECT rolname FROM pg_authid WHERE oid IN (` + usersSQL + `) AND rolname <> ALL (carried) LOOP
    BEGIN
      EXECUTE format('DROP ROLE %I', g);
    EXCEPTION WHEN dependent_objects_still_exist THEN
      EXECUTE format('ALTER ROLE %I NOLOGIN', g);
    END;
  END LOOP;
END $l$;
\o
SELECT coalesce(string_agg(rolname, ' ' ORDER BY rolname), '') FROM pg_authid
  WHERE oid IN (` + usersSQL + `) AND rolname <> ALL (ARRAY(SELECT x->>'name' FROM json_array_elements(current_setting('mtr.users')::json) x));
\o /dev/null`

// Level gives this cluster the server's sequence values, each in the database of its OID, and the roles admin made; a role it does not carry is dropped, or made NOLOGIN when it owns something.
func (p *Postgres) Level(ctx context.Context, c cluster.Carried) error {
	dbs, err := p.followed(ctx)
	if err != nil {
		return fmt.Errorf("level: %w", err)
	}
	for _, d := range dbs {
		rows := []sequenceRow{}
		for _, s := range c.Sequences {
			if s.Database == d.OID {
				rows = append(rows, sequenceRow{Name: s.Name, Value: s.Value, Called: s.Called})
			}
		}
		if len(rows) == 0 {
			continue
		}
		sequences, err := json.Marshal(rows)
		if err != nil {
			return fmt.Errorf("level: %w", err)
		}
		set := fmt.Sprintf(`\set sequences '%s'`, base64.StdEncoding.EncodeToString(sequences))
		if _, err := p.write(ctx, d.Name, []string{set, levelSequencesSQL}); err != nil {
			return fmt.Errorf("level in the database %s: %w", d.Name, err)
		}
	}
	shaped := []userRow{}
	for _, u := range c.Users {
		row := userRow{Name: u.Name, Login: u.Login, MemberOf: append([]string{}, u.MemberOf...)}
		if u.Verifier != "" {
			row.Verifier = &u.Verifier
		}
		shaped = append(shaped, row)
	}
	users, err := json.Marshal(shaped)
	if err != nil {
		return fmt.Errorf("level: %w", err)
	}
	set := fmt.Sprintf(`\set users '%s'`, base64.StdEncoding.EncodeToString(users))
	kept, err := p.write(ctx, maintenance, []string{set, levelUsersSQL})
	if err != nil {
		return fmt.Errorf("level: %w", err)
	}
	if kept != "" {
		p.log.Warn("roles admin made that the switch does not carry own something and are kept, unable to log in", "roles", kept)
	}
	p.log.Info("the sequences and the roles are levelled", "sequences", len(c.Sequences), "roles", len(c.Users))
	return nil
}

const endSubscriptionSQL = `SELECT EXISTS (SELECT 1 FROM pg_subscription WHERE subname = '` + subscription + `' AND subdbid = (SELECT oid FROM pg_database WHERE datname = current_database())) AS subscribed \gset
\if :subscribed
ALTER SUBSCRIPTION ` + subscription + ` DISABLE;
ALTER SUBSCRIPTION ` + subscription + ` SET (slot_name = NONE);
DROP SUBSCRIPTION ` + subscription + `;
\endif`

// EndSubscription ends this cluster's subscription in every database and leaves the slots to the cluster that holds them.
func (p *Postgres) EndSubscription(ctx context.Context) error {
	dbs, err := p.followed(ctx)
	if err != nil {
		return fmt.Errorf("end subscription: %w", err)
	}
	for _, d := range dbs {
		if _, err := p.write(ctx, d.Name, []string{endSubscriptionSQL}); err != nil {
			return fmt.Errorf("end subscription in the database %s: %w", d.Name, err)
		}
	}
	p.log.Info("the subscriptions are ended")
	return nil
}
