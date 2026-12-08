"""What both gates check the same way. Each gate passes its own way to reach a member's Postgres (`sql`), the client (`client`) and its check."""

import json
import os
import subprocess
import threading

ADMIN = "admin"
DB = "gate"


def closed(db):
    """How Postgres refuses a login to a database of a closed cluster."""
    return f'too many connections for database "{db}"'


CLOSED = closed("postgres")
OWNER = "mtr-gate.owner"

# The large object that holds a switch back is made once the follower's primary subscribed, so its asks saw none, and before it applies: it asks for
# the switch as soon as it streams, close from its first record. Its pg_subscription is locked against the change that turns the subscriptions on
# from before it is seen subscribed until after the object is made, in a session whose input the gate holds open, so the lock ends with it; the hold
# ends once the follower streams from its slots.
SUBSCRIBED = "SELECT NOT pg_is_in_recovery() AND count(*) > 0 AND bool_and(NOT subenabled) FROM pg_subscription"
LOCK_SUBSCRIPTIONS = "BEGIN; LOCK TABLE pg_subscription IN SHARE MODE;"
SUBSCRIPTIONS_LOCKED = "SELECT count(*) FROM pg_locks WHERE relation = 'pg_subscription'::regclass AND mode = 'ShareLock' AND granted"
STREAMS = "SELECT count(*) FROM pg_replication_slots s JOIN pg_stat_get_wal_senders() w ON w.pid = s.active_pid WHERE s.slot_name LIKE 'mtr\\_%'"


def hold_switch(members, sql, session, client, wait):
    """Started before the follower is built, whose members members() names: the large object made through client, (True, its oid) once the follower streams, or (False, why).
    session(member) is a psql of the member's own Postgres that reads its input from the pipe it is given and ends at the end of it."""
    made = make_hold(members, sql, session, client, wait)
    if made[0] and not wait("the follower streams from its slots", lambda: client(STREAMS)[1] not in ("", "0"), 120):
        return False, "the follower never streamed from its slots"
    return made


def make_hold(members, sql, session, client, wait):
    found = wait("the follower's primary subscribed", lambda: next((m for m in members() if sql(m, SUBSCRIBED) == "t"), None), 600)
    if not found:
        return False, "the follower's primary never subscribed"
    hold = session(found)
    locked = lambda: sql(found, SUBSCRIPTIONS_LOCKED) == "1"
    try:
        try:
            hold.stdin.write(LOCK_SUBSCRIPTIONS + "\n")
            hold.stdin.flush()
        except OSError as e:
            return False, f"the session to lock the follower's subscriptions ended: {e}"
        if not wait("the follower's subscriptions are locked", lambda: locked() or None, 30):
            return False, "the follower's subscriptions were never locked"
        if sql(found, SUBSCRIBED) != "t":
            return False, "the follower applied before its subscriptions were locked"
        ok, out, err = client("SELECT lo_from_bytea(0, 'x')")
        if not ok:
            return False, first_line(err)
        return (True, out) if locked() else (False, "the follower's subscriptions were no longer locked once the object was made")
    finally:
        end(hold)


def end(session):
    """Closes a session's input, which ends its psql and the transaction it holds open."""
    try:
        session.stdin.close()
    except OSError:
        pass
    try:
        session.wait(30)
    except subprocess.TimeoutExpired:
        session.kill()
        session.wait()


def holding_switch(members, sql, session, client, wait):
    """hold_switch in a thread of its own, and the list its answer is put in."""
    held = []
    thread = threading.Thread(target=lambda: held.append(hold_switch(members, sql, session, client, wait)), daemon=True)
    thread.start()
    return thread, held


def owner():
    return str(os.getpid())


def gone(value):
    """True when the process a label's owner value names no longer runs; a value that is no pid counts as gone."""
    try:
        os.kill(int(value), 0)
    except (ProcessLookupError, ValueError):
        return True
    except PermissionError:
        return False
    return False


def rows(sql, member):
    out = sql(member, "SELECT n FROM gate_writes", timeout=10, db=DB)
    return None if out is None else {int(x) for x in out.split()}


def rule_of(sql, primary):
    return sql(primary, "SHOW synchronous_standby_names") or ""


def member_file(p):
    """The member file's JSON from the output of a cat of it; empty when there is none."""
    if p.returncode != 0 or "\n" not in p.stdout:
        return {}
    try:
        return json.loads(p.stdout.split("\n", 1)[1])
    except ValueError:
        return {}


def check_encryption(check, sql, client, primary, standbys):
    sessions = sql(primary, "SELECT count(*) || ' ' || count(*) FILTER (WHERE s.ssl AND s.version = 'TLSv1.3' AND s.client_dn ~ '^/O=[^/]+/OU=[^/]+/CN=slot-[0-9]+$') "
                            "FROM pg_stat_replication r JOIN pg_stat_ssl s USING (pid) WHERE r.client_addr IS NOT NULL")
    want = f"{standbys} {standbys}"
    check("dayone: every replication connection is TLS 1.3 and carries a member's certificate, bound to its namespace and endpoint (pg_stat_ssl joined with pg_stat_replication)",
          sessions == want, f"saw '{sessions}', expected '{want}': connections, and those encrypted with a slot certificate naming an organization and an organizational unit")
    ok, out, err = client("SELECT current_user || ' ' || ssl || ' ' || version FROM pg_stat_ssl WHERE pid = pg_backend_pid()")
    check("dayone: the client's session is user admin and encrypted with TLS 1.3 (pg_stat_ssl for its own backend)",
          ok and out == f"{ADMIN} true TLSv1.3", f"saw '{out}' {err[:120]}, expected '{ADMIN} true TLSv1.3'")


def check_strangers(check, psql, password, stranger, own):
    """psql(user, **options) connects from the client to the primary's Postgres port; stranger and own are a foreign and a slot certificate's directory."""
    refused = lambda rc, out: rc != 0 and not out
    rc, out, err = psql(ADMIN, password=password, ssl="disable")
    check("dayone: admin with the right password and no encryption is refused on the Postgres port", refused(rc, out) and "no pg_hba.conf entry" in err,
          f"expected a refusal with 'no pg_hba.conf entry'; saw rc {rc}, '{first_line(err)}'")
    rc, out, err = psql("postgres", password="whatever")
    check("dayone: the superuser over TLS is refused on the Postgres port", refused(rc, out) and "rejects connection" in err,
          f"expected a refusal with 'rejects connection'; saw rc {rc}, '{first_line(err)}'")
    rc, out, err = psql("matriarch", sql="IDENTIFY_SYSTEM", replication=True)
    check("dayone: replication over TLS without a client certificate is refused on the Postgres port", refused(rc, out),
          f"expected a refusal; saw rc {rc}, out '{out[:80]}', '{first_line(err)}'")
    rc, out, err = psql(ADMIN, password=password, sql="IDENTIFY_SYSTEM", replication=True)
    check("dayone: admin with its password cannot replicate", refused(rc, out), f"expected a refusal; saw rc {rc}, out '{out[:80]}', '{first_line(err)}'")
    rc, out, err = psql("matriarch", sql="IDENTIFY_SYSTEM", replication=True, cert=stranger)
    crc, cout, cerr = psql("matriarch", sql="IDENTIFY_SYSTEM", replication=True, cert=own)
    check("dayone: replication with a certificate of another authority is refused, the same command with a slot's certificate is let in",
          bool(stranger) and bool(own) and refused(rc, out) and crc == 0 and bool(cout),
          f"stranger '{stranger}': rc {rc}, out '{out[:60]}', '{first_line(err)}'; own '{own}': rc {crc}, out '{cout[:60]}', '{first_line(cerr)}'")


def check_no_message(check, client):
    """A logical message is written into the log every follower replays: admin must not write one, in either form, in the postgres database or one made from template1."""
    said = [client(f"SELECT pg_logical_emit_message(true, 'mtr/gate', {payload})", db) for payload in ("'x'::text", "'\\x00'::bytea") for db in ("postgres", DB)]
    check("dayone: admin is refused pg_logical_emit_message, as text and as bytea, in the postgres database and in one it made",
          all(not ok and "permission denied for function pg_logical_emit_message" in err for ok, _, err in said),
          "; ".join(first_line(err) or out for _, out, err in said))


def check_admin(check, client):
    """admin is no superuser: it cannot make one."""
    ok, out, err = client("CREATE ROLE gate_super SUPERUSER", "postgres")
    check("dayone: admin cannot create a superuser", not ok and "permission denied" in err, first_line(err) or out)


def first_line(text):
    return (text.splitlines() or ["no output"])[0][:160]
