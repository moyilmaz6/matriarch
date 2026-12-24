#!/usr/bin/env python3
"""The Docker gate: real members, a real S3 server, and Matriarch doing everything from day one.

Day one by the product: three empty members found the cluster through S3, start as standbys and vote. Everything is encrypted: each member
has a certificate of the cluster's own authority (made by gate/issue, standing in for cert-manager) and the application's password in a file, laid down as Kubernetes lays
down a Secret; the client is admin, in the database gate it creates, verify-full. All S3 holds is sealed with the run's key file, also laid
down as a Secret: a stored byte flipped and an agent with another key are refused. Then, on that cluster:
  password  the password changed in its file reaches Postgres by itself; the old one refused, writes go on with the new
  kill      the primary killed while a client writes; a new one voted in, the old one back as a standby
  cutoff    the primary cut off; it stops itself, a new one is voted in, the old one rewinds and returns
  replace   a disk lost for good; a new member rebuilds from S3 and is admitted, the old one removed and erased on the cluster's yes
  s3down    a shipped piece deleted inside an unfinished segment, so the shipped end stops at it; S3 stopped; writes go on, a lost member is
            copied from a live one and admitted; shipping resumes when S3 returns and fills the deleted piece's log from the primary's disk
  resize    3 to 5 members and back by changing the desired count, one change at a time
  relay     the primary's Postgres stopped and started under its running agent; a primary is voted in, no receiver stays on a standby
  rewind    the cut-off primary is rewound once; one rewound while its source is killed waits marked, never runs, and votes by the log it keeps
  restore   restores from S3 into new clusters, to the end and to a moment; each its own identity, refusing an old member; a restore across a missing piece refused
  recover   two of three members lost, a config with recover.lost and a new store copied in: the survivor founds a new cluster with two new members, which holds its rows
  retire    the primary cut off with writes of its own, another voted in, the third member's disk removed: the old primary is not rewound until `take retire`, then it is
  outside   four members, two standbys paused, a removal only the removed member receives, the primary removed: the removed member leads under a full majority, then steps down
  follow    a second cluster, built ahead from the first cluster's folder to follow it, is refused before it claims while something cannot be
            carried, then claims, asks for the first cluster's slot and is founded from it, its switch held by a large object; the first cluster's
            schema frozen; a failover in the follower keeps following, one in the first cluster breaks it; the following ended by unfollow
  switch    the second cluster takes the endpoint by itself under load once no large object holds the switch back: the cluster that hands over keeps
            the application out and stops at the switch, its folder's "stopped here" marker written; the sequences and users are carried, nothing
            confirmed is missing or doubled
  switchkill  the first cluster's primary killed once its switch record is held, green opens on the new primary's yes; the first cluster stops at
            the switch
  switchopen  green's primary killed as soon as the record is confirmed, the new one opens; killed after it serves, a new one serves
  replica   a read replica in an install of its own, naming the cluster's endpoint, fills from the store and replays its log from there, never
            reaching the primary and outside the commit rule, and serves reads judged against the store; its certificate, which may only serve,
            is refused for replication; with the store stopped it stops serving reads, and serves again once the store is back

Nine runs, run from the repository root with the scenarios by name; each scenario runs on its own after day one:
  python3 gate/gate.py dayone password kill cutoff replace s3down resize
  python3 gate/gate.py dayone restore recover
  python3 gate/gate.py dayone settings relay rewind retire outside
  python3 gate/gate.py dayone follow
  python3 gate/gate.py dayone switch
  python3 gate/gate.py dayone switchkill
  python3 gate/gate.py dayone switchopen
  python3 gate/gate.py dayone replica
  python3 gate/gate.py dayone single
With no names it runs the first.
Everything it creates in Docker is named mtr-gate-<run id>-* and labelled with its owner; it is removed at the end, also after a failure or Ctrl-C,
and what a run that no longer exists left is removed at the start; runs may go side by side.
"""

import base64
import concurrent.futures
import json
import os
import platform
import random
import re
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import types
import uuid
from datetime import datetime, timezone

import common
from common import ADMIN, CLOSED, DB, first_line

RUN = uuid.uuid4().hex[:8]
PREFIX = f"mtr-gate-{RUN}-"
NETWORK = PREFIX + "net"
IMAGE = "postgres:19.0"
S3_IMAGE = "versity/versitygw:v1.10.0"
S3 = PREFIX + "s3"
CLIENT = PREFIX + "client"
BUCKET = "mtr-gate"
ACCESS = "mtrgate"
SECRET = "mtrgate-" + uuid.uuid4().hex[:16]
BIN = ""
ARCH = {"arm64": "arm64", "aarch64": "arm64", "x86_64": "amd64"}[platform.machine()]
DATA = "/var/lib/postgresql/matriarch"
PGDATA = DATA + "/pgdata"
CONFIG = "/var/lib/postgresql/matriarch.json"
READY = "/var/lib/postgresql/ready"
PIDFILE = "/var/lib/postgresql/agent.pid"
TLS_DIR = "/etc/matriarch/tls"
REPLICA_CERTIFICATE_DIR = "/etc/matriarch/replica-certificate"
APP_DIR = "/etc/matriarch/app"
CREDENTIALS_DIR = "/etc/matriarch/credentials"
ARCHIVE_KEY_DIR = "/etc/matriarch/archive-key"
ARCHIVE_KEY = ARCHIVE_KEY_DIR + "/key"
RUN_DIR = "/run/matriarch"
KEY = base64.b64encode(os.urandom(32)).decode()
CLIENT_KEY = "/tmp/archive.key"
PASSWORD_FILE = APP_DIR + "/password"
PKI = "/tmp/pki"
PEERS_PORT = 7400
WRITE_DOOR = 6432
READ_DOOR = 6433
AGENT = "/usr/local/bin/matriarch"
READLOG = "/usr/local/bin/readlog"
READSTORE = "/usr/local/bin/readstore"
ISSUE = "/usr/local/bin/issue"
PASSWORD_SECRET = "gate-password"
ISSUER = "gate-issuer"
# NAMESPACE is the namespace every certificate of the Docker gate names: its agents run outside Kubernetes, and only the endpoint tells their databases apart.
NAMESPACE = "gate"
SEGMENT = 16 << 20
SEALED = len(b"MTR1") + 8 + 12 + 16
STRANDED = 1_000_000
REWINDS = "/tmp/pg_rewinds"
HOLD = "/tmp/pg_rewind_hold"
SCENARIOS = ["dayone", "password", "settings", "kill", "cutoff", "replace", "s3down", "resize", "relay", "rewind", "retire", "outside", "restore", "recover", "follow", "switch", "switchkill", "switchopen", "replica", "single"]
FIRST_RUN = ["dayone", "password", "kill", "cutoff", "replace", "s3down", "resize"]

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
subnet = ""

results = []
everyone = []


# ---------------------------------------------------------------- plumbing


def say(text):
    print(f"[{time.strftime('%H:%M:%S')}] {text}", flush=True)


def check(name, ok, detail=""):
    results.append(ok)
    print(f"{'PASS' if ok else 'FAIL'}  {name}{'  (' + detail + ')' if detail else ''}", flush=True)
    return ok


def info(name, detail):
    print(f"INFO  {name}  ({detail})", flush=True)


def run(args, timeout=60, input=None, check=True, env=None):
    p = subprocess.run(args, capture_output=True, text=True, timeout=timeout, input=input, env=env)
    if check and p.returncode != 0:
        raise RuntimeError(f"{' '.join(args)} exited {p.returncode}: {p.stderr.strip()}")
    return p


def docker(*args, timeout=60, input=None, check=True):
    return run(["docker", *args], timeout=timeout, input=input, check=check)


def owned():
    return ["--label", f"{common.OWNER}={common.owner()}"]


def in_container(container, command, timeout=15, check=True, input=None):
    flags = ["-i"] if input is not None else []
    return docker("exec", *flags, container, "sh", "-c", command, timeout=timeout, check=check, input=input)


def quote(s):
    return "'" + s.replace("'", "'\"'\"'") + "'"


def wait_until(what, probe, timeout, quiet=False, every=0.5):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        value = probe()
        if value:
            return value
        time.sleep(every)
    if not quiet:
        say(f"gave up waiting: {what}")
    return None


def lsn(text):
    hi, lo = text.split("/")
    return int(hi, 16) << 32 | int(lo, 16)


class Stopwatch:
    def __init__(self):
        self.at = time.monotonic()

    def __str__(self):
        return f"{time.monotonic() - self.at:.1f}s"


# ---------------------------------------------------------------- S3


def s3_url():
    return "http://" + docker("port", S3, "7070/tcp").stdout.split()[0]


def s3(method, key, check=False):
    p = run(["curl", "-s", "-o", "-", "-w", "\n%{http_code}", "-X", method, "--aws-sigv4", "aws:amz:us-east-1:s3",
             "--user", f"{ACCESS}:{SECRET}", "-H", "x-amz-content-sha256: UNSIGNED-PAYLOAD", f"{s3_url()}/{key}"], timeout=10, check=False)
    body, _, code = p.stdout.rpartition("\n")
    return int(code) if code.isdigit() else 0, body


def start_s3():
    docker("run", "-d", *owned(), "--name", S3, "--network", NETWORK, "-p", "127.0.0.1::7070", "-e", f"ROOT_ACCESS_KEY={ACCESS}",
           "-e", f"ROOT_SECRET_KEY={SECRET}", S3_IMAGE, "--port", ":7070", "--keep-alive", "posix", "/tmp")
    made = wait_until("the bucket is created", lambda: s3("PUT", BUCKET)[0] == 200, 30)
    if not made:
        raise RuntimeError("the S3 server did not create the bucket")
    say(f"S3 at {S3}:7070, bucket {BUCKET}")


def readstore(cluster, name):
    return f"AWS_ACCESS_KEY_ID={quote(ACCESS)} AWS_SECRET_ACCESS_KEY={quote(SECRET)} {READSTORE} -key {CLIENT_KEY} -store {quote(cluster.place)} {quote(name)}"


def read_store(cluster, name):
    """The plaintext of one object of the cluster's store, opened with the run's key by readstore in the client; None when it is absent or does not open."""
    p = in_container(CLIENT, readstore(cluster, name), check=False)
    return p.stdout if p.returncode == 0 else None


def claims_of(cluster):
    """Every founding claim in the cluster's store, each the identity it claims with."""
    code, body = s3("GET", f"{BUCKET}?list-type=2&prefix={cluster.prefix}/foundings/")
    keys = [c.split("</Key>")[0] for c in body.split("<Key>")[1:]] if code == 200 else []
    return [json.loads(b) for k in keys if (b := read_store(cluster, k[len(cluster.prefix) + 1:]))]


def folder(cluster):
    """The cluster's live folder in its store, its identity: of the folders the founding claims name, the one that holds its identity marker and no "stopped here" marker."""
    claimed = {c.get("Cluster", "") for c in claims_of(cluster)}
    live = [c for c in claimed if c and read_store(cluster, f"{c}/identity.json") and read_store(cluster, f"{c}/stopped.json") is None]
    return live[0] if len(live) == 1 else ""


def folder_url(cluster):
    """The cluster's folder as archive.restoreFrom names it."""
    return f"{cluster.place}/{folder(cluster)}"


def place_doc(cluster, name):
    """A marker in the cluster's folder."""
    body = read_store(cluster, f"{folder(cluster)}/{name}")
    return json.loads(body) if body is not None else None


def s3_raw(key):
    """An object's bytes as the store holds them."""
    p = subprocess.run(["curl", "-s", "-f", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user", f"{ACCESS}:{SECRET}",
                        "-H", "x-amz-content-sha256: UNSIGNED-PAYLOAD", f"{s3_url()}/{key}"], capture_output=True, timeout=10)
    return p.stdout if p.returncode == 0 else None


def s3_put_raw(key, body):
    p = subprocess.run(["curl", "-s", "-f", "-X", "PUT", "--data-binary", "@-", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user", f"{ACCESS}:{SECRET}",
                        "-H", "x-amz-content-sha256: UNSIGNED-PAYLOAD", f"{s3_url()}/{key}"], input=body, capture_output=True, timeout=10)
    return p.returncode == 0


def listed(cluster, prefix):
    return [k for k, _ in listed_sizes(cluster, prefix)]


def listed_sizes(cluster, prefix):
    """The keys under prefix in the cluster's folder with the bytes each object holds, as one listing gives them."""
    code, body = s3("GET", f"{BUCKET}?list-type=2&prefix={cluster.prefix}/{folder(cluster)}/{prefix}")
    if code != 200:
        return []
    return [(c.split("<Key>")[1].split("</Key>")[0], int(c.split("<Size>")[1].split("</Size>")[0]) if "<Size>" in c else 0)
            for c in body.split("<Contents>")[1:]]


def shipped_history(cluster):
    """The newest history number with a piece in the store and where its shipped log ends, as one listing reads it: the end of the run that holds the
    segment the newest copy that counts starts in, or of its first run, so a hole after that copy is where it ends."""
    numbers = {int(k.split("/")[-2], 16) for k in listed(cluster, "log/") if ".history-" not in k}
    term = max(numbers, default=0)
    runs = log_runs(cluster, term)
    if not runs:
        return term, 0
    counting = newest_counting(cluster, term, runs)
    begin = copy_start(counting) // SEGMENT * SEGMENT if counting else runs[0][0]
    return term, next((r for r in runs if r[0] <= begin < r[1]), runs[0])[1]


def log_runs(cluster, number):
    """The stretches of one history number's log the store holds without a hole, [from, to), first first."""
    runs = []
    for _, start, end in sorted(log_spans(cluster, number), key=lambda s: s[1]):
        if runs and start <= runs[-1][1]:
            runs[-1][1] = max(runs[-1][1], end)
        else:
            runs.append([start, end])
    return runs


def newest_counting(cluster, number, runs):
    """The manifest key of the newest copy of one history number whose log one run holds from its first segment's start to its end; None when none does."""
    copies = sorted((k for k in copy_keys(cluster) if copy_term(k) == number), key=lambda k: k.split("/")[-1].split("-")[4])
    held = [k for k in copies if any(r[0] <= copy_start(k) // SEGMENT * SEGMENT and copy_end(k) <= r[1] for r in runs)]
    return held[-1] if held else None


def shipped_end(cluster):
    return shipped_history(cluster)[1]


def copy_keys(cluster):
    """The manifest keys of the place's copies: copies/<started>/manifest-<T>-<START>-<END>-<taken>.zst, written last."""
    return [k for k in listed(cluster, "copies/") if k.split("/")[-1].startswith("manifest-")]


def copy_term(key):
    return int(key.split("/")[-1].split("-")[1], 16)


def copy_start(key):
    return int(key.split("/")[-1].split("-")[2], 16)


def copy_end(key):
    return int(key.split("/")[-1].split("-")[3], 16)


def full_copies(cluster):
    return sorted(k.split("/")[-2] for k in copy_keys(cluster))


def log_keys(cluster, number):
    """The file names of the pieces and seals of one history number, as <segment>-<from>.raw and <segment>.zst are kept, and its history file's."""
    return [k.split("/")[-1] for k in listed(cluster, f"log/{number:08X}/")]


def segment_number(name):
    return int(name[8:16], 16) * (2**32 // SEGMENT) + int(name[16:24], 16)


def log_spans(cluster, number):
    """The pieces and seals of one history number as one listing places them, (name, from, to): a seal holds its segment, and a piece runs from
    where its name says over the log its size holds, the size less what sealing adds."""
    spans = []
    for key, size in listed_sizes(cluster, f"log/{number:08X}/"):
        name = key.split("/")[-1]
        if ".history-" in name:
            continue
        if name.endswith(".zst"):
            start = segment_number(name) * SEGMENT
            spans.append((name, start, start + SEGMENT))
        elif size > SEALED:
            start = int(name[25:41], 16)
            spans.append((name, start, start + size - SEALED))
    return spans


def wait_shipped(cluster, primary, why):
    target = member_sql(primary, "SELECT pg_current_wal_lsn()")
    if not target:
        return False
    return bool(wait_until(why, lambda: shipped_end(cluster) >= lsn(target), 30))


# ---------------------------------------------------------------- members and clusters


class Member:
    count = 0

    def __init__(self, cluster):
        Member.count += 1
        self.number = Member.count
        self.name = f"{PREFIX}m{self.number}"
        self.ip = f"{subnet}.{10 + self.number}"
        self.cluster = cluster
        self.identity = ""


class Cluster:
    def __init__(self, name, binaries, members=3, archive=None, store="", key=KEY):
        self.name = PREFIX + name
        self.prefix = f"{store or name}-{RUN}"
        self.place = f"http://{S3}:7070/{BUCKET}/{self.prefix}"
        self.binaries = binaries
        self.members = []
        self.password = secrets.token_urlsafe(18)
        self.authority = self.name
        self.ca = f"{PKI}/{self.authority}/authority/ca.crt"
        self.controller = ""
        self.key = key
        self.config = {"name": self.name, "members": self.name, "new": True, "instances": members,
                       "archive": {"store": self.place, "key": "gate-key", "credentials": "gate-s3", **(archive or {})},
                       "app": {"passwordSecret": PASSWORD_SECRET}, "certificates": {"issuer": {"name": ISSUER}}}
        self.write_config()

    def endpoint(self):
        """The endpoint the cluster serves, which its certificates name as cert-manager's do."""
        return self.config.get("endpoint", self.name)

    def config_file(self):
        return os.path.join(self.binaries, self.name + ".json")

    def write_config(self):
        with open(self.config_file(), "w") as f:
            json.dump(self.config, f)
        os.chmod(self.config_file(), 0o644)

    def set_members(self, n):
        self.config["instances"] = n
        self.write_config()
        for m in self.members:
            docker("cp", self.config_file(), f"{m.name}:{CONFIG}")
        docker("cp", self.config_file(), f"{CLIENT}:/tmp/{self.name}.json")


def agent_command(member):
    return f"{AGENT} agent -config {CONFIG} -data {DATA} -address {member.ip} -tls {TLS_DIR} -password {PASSWORD_FILE} -archive-key {ARCHIVE_KEY}"


def as_root(container, command, timeout=15):
    return docker("exec", "-u", "root", container, "sh", "-c", command, timeout=timeout)


def issue(pki, holder, name, endpoint, dns=(), serves_only=False):
    """gate/issue in the client, standing in for cert-manager: the authority of `pki` is made when missing; the certificate of one holder, bound to the gate's namespace and the endpoint as cert-manager's are, lands in its own directory."""
    out = f"{PKI}/{pki}/{holder}"
    flags = f" -dns {','.join(dns)}" if dns else ""
    flags += " -serves-only" if serves_only else ""
    in_container(CLIENT, f"mkdir -p {out} && {ISSUE} -authority {PKI}/{pki}/authority -name {name} -namespace {NAMESPACE} -endpoint {endpoint}{flags} -out {out}", timeout=30)
    return out


def lay_down(m, holder="", pki=""):
    """The member's certificate, of the cluster's authority unless another pki is named, the application's password, the archive's credentials and the key file, root:postgres 0440 in 0750 directories, as a mounted Secret is."""
    c = m.cluster
    src = issue(pki or c.authority, m.name, holder or f"slot-{m.number}", c.endpoint(), [m.name, c.name])
    lay_certificate(m, src, TLS_DIR)
    as_root(m.name, f"mkdir -p {APP_DIR} {CREDENTIALS_DIR} {ARCHIVE_KEY_DIR}")
    as_root(m.name, f"chown -R root:postgres {APP_DIR} {CREDENTIALS_DIR} {ARCHIVE_KEY_DIR} && chmod 0750 {APP_DIR} {CREDENTIALS_DIR} {ARCHIVE_KEY_DIR}")
    as_root(m.name, f"umask 0227; printf %s {quote(ACCESS)} > {CREDENTIALS_DIR}/AWS_ACCESS_KEY_ID; printf %s {quote(SECRET)} > {CREDENTIALS_DIR}/AWS_SECRET_ACCESS_KEY; chown root:postgres {CREDENTIALS_DIR}/*")
    as_root(m.name, f"umask 0227; printf '%s\\n' {quote(c.key)} > {ARCHIVE_KEY}; chown root:postgres {ARCHIVE_KEY}")
    as_root(m.name, f"mkdir -p {RUN_DIR} && chown postgres:postgres {RUN_DIR}")
    write_password(m, c.password)


def lay_certificate(m, src, into):
    """A certificate directory issued in the client, laid down in the member's container at into, root:postgres 0440 in a 0750 directory."""
    here = os.path.join(m.cluster.binaries, os.path.basename(into) + "-" + m.name)
    os.makedirs(here)
    docker("cp", f"{CLIENT}:{src}/.", here)
    as_root(m.name, f"mkdir -p {into}")
    docker("cp", here + "/.", f"{m.name}:{into}")
    as_root(m.name, f"chown -R root:postgres {into} && chmod 0750 {into} && chmod 0440 {into}/*")


def write_password(m, password):
    """Replaces the password file whole, so a reader never sees it half written."""
    as_root(m.name, f"umask 0227; printf %s {quote(password)} > {PASSWORD_FILE}.new && chown root:postgres {PASSWORD_FILE}.new && mv {PASSWORD_FILE}.new {PASSWORD_FILE}")


def controller_tls(cluster):
    if not cluster.controller:
        cluster.controller = issue(cluster.name, "controller", "controller", cluster.endpoint())
    return cluster.controller


def add_member(cluster):
    """A new, empty member: its own container, run with an init that reaps a killed postmaster; its agent mints its identity."""
    m = Member(cluster)
    script = f"until [ -e {READY} ]; do sleep 0.2; done; echo $$ > {PIDFILE}; exec {agent_command(m)}"
    docker("create", "--init", *owned(), "--name", m.name, "--network", NETWORK, "--ip", m.ip, "--network-alias", cluster.name,
           "--user", "postgres",
           "--entrypoint", "sh", IMAGE, "-c", script)
    everyone.append(m)
    docker("cp", os.path.join(cluster.binaries, "matriarch"), f"{m.name}:{AGENT}")
    docker("cp", os.path.join(cluster.binaries, "readlog"), f"{m.name}:{READLOG}")
    docker("start", m.name)
    docker("cp", cluster.config_file(), f"{m.name}:{CONFIG}")
    lay_down(m)
    in_container(m.name, f"touch {READY}")
    m.identity = wait_until(f"{m.name} has an identity", lambda: member_file(m).get("id"), 15)
    cluster.members.append(m)
    say(f"{m.name} at {m.ip} is member {m.identity} of {cluster.name}")
    return m


def member_file(member):
    return common.member_file(in_container(member.name, f"cat {DATA}/member 2>/dev/null", check=False))


def member_sql(member, sql, timeout=5, db="postgres"):
    """Ask a member's own Postgres over its socket, the only way in for the superuser; None when it does not answer."""
    p = in_container(member.name, f"timeout {timeout} {BIN}/psql -h {DATA} -U postgres -d {db} -XAtq -c {quote(sql)}",
                     timeout=timeout + 5, check=False)
    return p.stdout.strip() if p.returncode == 0 else None


def member_session(member):
    """A psql of a member's own Postgres over its socket that reads its input from a pipe and ends at the end of it."""
    return subprocess.Popen(["docker", "exec", "-i", member.name, f"{BIN}/psql", "-h", DATA, "-U", "postgres", "-d", "postgres", "-XAtq"],
                            stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, text=True)


def read_log(member):
    """What the agent reads from the member's disk: end, cluster, term and membership."""
    p = in_container(member.name, f"{READLOG} -data {PGDATA}", check=False, timeout=30)
    try:
        return json.loads(p.stdout)
    except ValueError:
        return {"error": (p.stdout.strip() + " " + p.stderr.strip()).strip()}


def running(member):
    return docker("inspect", "-f", "{{.State.Running}}", member.name, check=False).stdout.strip() == "true"


def primaries(cluster):
    return [m for m in cluster.members if running(m) and member_sql(m, "SELECT NOT pg_is_in_recovery()") == "t"]


def follows(member, primary):
    return member_sql(member, "SELECT status || ' ' || coalesce(sender_host, '') FROM pg_stat_wal_receiver") == f"streaming {primary.ip}"


def term_of(member):
    return member_file(member)["vote"]["Term"]


def history_number(member):
    out = member_sql(member, "SELECT left(pg_walfile_name(pg_current_wal_lsn()), 8)")
    return int(out, 16) if out else None


def rule_of(primary):
    return common.rule_of(member_sql, primary)


def rule_shape(primary):
    """The count and the names of the commit rule as Postgres holds it: `ANY n ("a", "b", ...)`."""
    text = rule_of(primary)
    count = re.match(r"ANY (\d+) \(", text)
    return (int(count.group(1)) if count else 0), set(re.findall(r'"([^"]+)"', text))


def rule_holds(primary, members, outside=False):
    """The rule lists every member of its membership, the primary's own name included when it is one; it asks one fewer than a majority of them, a full majority for an outside primary."""
    count, names = rule_shape(primary)
    return names == {m.identity for m in members} and count == len(members) // 2 + 1 - (0 if outside else 1)


def check_rule(primary, members, label, outside=False):
    if primary is None:
        return check(f"{label}: the commit rule lists every member of its membership", False, "no primary to ask")
    ok = wait_until(f"{label}: the rule is {len(members)} names", lambda: rule_holds(primary, members, outside), 20, quiet=True)
    count, names = rule_shape(primary)
    want = len(members) // 2 + 1 - (0 if outside else 1)
    return check(f"{label}: the commit rule lists all {len(members)} members of its membership{'' if outside else ', its primary included,'} and asks {want}",
                 bool(ok), f"saw {rule_of(primary)}; names missing {sorted({m.identity for m in members} - names)}, extra {sorted(names - {m.identity for m in members})}, count {count}")


def one_primary_followed(cluster):
    found = primaries(cluster)
    if len(found) != 1:
        return None
    primary = found[0]
    if all(follows(m, primary) for m in cluster.members if m is not primary):
        return primary
    return None


def founded_primary(cluster):
    """One primary followed by the other members, looked for once the founding is published: until then a follower's founder runs out of recovery, followed by the members built ahead."""
    return one_primary_followed(cluster) if place_doc(cluster, "founded.json") else None


def settled(primary, cluster):
    """Nothing of the primary's is left to confirm: its last membership change is finished by a term start, and every other member holds that term start."""
    log = read_log(primary)
    if "termAt" not in log or lsn(log["changeAt"]):
        return False
    held = member_sql(primary, f"SELECT count(*) FROM pg_stat_replication WHERE flush_lsn >= '{log['termAt']}'")
    return held == str(len(cluster.members) - 1)


def rows(member):
    return common.rows(member_sql, member)


def unanswered(member):
    """Why a member gave no rows, asked once more: Postgres's own words, or its replay position and row count when it answers now."""
    q = "SELECT pg_last_wal_replay_lsn() || ' ' || (SELECT count(*) FROM gate_writes)"
    p = in_container(member.name, f"timeout 5 {BIN}/psql -h {DATA} -U postgres -d {DB} -XAtq -c {quote(q)}", timeout=10, check=False)
    return f"asked again: {p.stdout.strip()}" if p.returncode == 0 else f"asked again: {first_line(p.stderr)}"


def missing(confirmed, present):
    if present is None:
        return "no answer"
    gone = sorted(confirmed - present)
    return f"{len(confirmed)} confirmed" + (f", missing {gone[:10]}" if gone else "")


def caught_up(member, primary):
    target = member_sql(primary, "SELECT pg_current_wal_lsn()")
    if not target:
        return False
    return bool(wait_until(f"{member.name} catches up",
                           lambda: (r := member_sql(member, "SELECT pg_last_wal_replay_lsn()")) and lsn(r) >= lsn(target), 30))


def take(cluster, kind, member, act, timeout=60, quiet=False):
    """The cluster's yes for one taking-away, asked of the members the way the controller asks; asked again until it is given. An unfollow names the following's slot in place of a member."""
    who, name = (["-follower", member], member) if kind == "unfollow" else (["-member", member.identity], member.name)

    def ask():
        p = docker("exec", CLIENT, AGENT, "take", "-config", f"/tmp/{cluster.name}.json", "-act", act, "-kind", kind,
                   *who, "-tls", controller_tls(cluster), timeout=15, check=False)
        return p.returncode == 0
    return bool(wait_until(f"the cluster's yes to {kind} {name}", ask, timeout, quiet))


def remove_for_good(cluster, member, why):
    """Removed with the cluster's yes, then erased with its yes, and only then is the disk gone."""
    refused = not take(cluster, "erase", member, f"erase-{member.identity}", timeout=3, quiet=True)
    removed = take(cluster, "remove", member, f"remove-{member.identity}")
    erased = removed and take(cluster, "erase", member, f"erase-{member.identity}")
    if erased:
        docker("rm", "-f", "-v", member.name, check=False)
    if member in cluster.members:
        cluster.members.remove(member)
    check(f"{why}: erasing {member.name} is refused while it is a member, then removing and erasing it get the cluster's yes",
          refused and removed and erased, f"erase refused first {refused}, removed {removed}, erased {erased}")


def admitted(cluster, new, primary, why):
    """A new member follows the primary, the commit rule tightens to it, and its admission is in the primary's log."""
    started = time.monotonic()
    following = wait_until(f"{new.name} follows the primary", lambda: follows(new, primary), 90)
    followed_at = time.monotonic()
    tightened = following and wait_until(f"the rule names {new.name}", lambda: f'"{new.identity}"' in rule_of(primary), 60)
    tightened_at = time.monotonic()
    admission = tightened and wait_until(f"{new.name} is admitted", lambda: new.identity in read_log(primary).get("members", []), 30)
    check(f"{why}: {new.name} rebuilds, follows the primary and is admitted by the majority", bool(admission),
          f"follows after {followed_at - started:.1f}s" if following else "never follows")
    if admission:
        info(f"{why}: admission", f"commit rule tightened {tightened_at - followed_at:.1f}s after it followed, "
             f"the admission record in the log {time.monotonic() - tightened_at:.1f}s later")
    return bool(admission)


# ---------------------------------------------------------------- the client


def client_sql(cluster, sql, timeout=8, password=None, verbose=False, read=False, db=DB):
    """One connection as admin through the cluster's name to a member's write door, or its read door, to the database db; the server is verified by name; verbose errors carry their SQLSTATE."""
    conn = (f"host={cluster.name} port={READ_DOOR if read else WRITE_DOOR} user={ADMIN} dbname={db} password={password or cluster.password} "
            f"sslmode=verify-full sslrootcert={cluster.ca} connect_timeout=2{'' if read else ' target_session_attrs=read-write'}")
    flags = ["-v", "VERBOSITY=verbose"] if verbose else []
    p = docker("exec", CLIENT, "timeout", str(timeout), "psql", conn, "-XAtq", *flags, "-c", sql, timeout=timeout + 5, check=False)
    confirmed = p.returncode == 0 and "WARNING" not in p.stderr
    return confirmed, p.stdout.strip(), p.stderr.strip()


class Writer(threading.Thread):
    """Writes rows one at a time; a write is confirmed only when its commit returned success with no warning. With another cluster on the endpoint, a write the cluster refuses as closed is tried on the other, which it then keeps writing to."""

    def __init__(self, cluster):
        super().__init__(daemon=True)
        self.cluster = cluster
        self.other = None
        self.stop = threading.Event()
        self.held = threading.Event()
        self.writing = threading.Lock()
        self.confirmed = {}
        self.unknown = []
        self.why = {}
        self.next = 1

    def run(self):
        while not self.stop.is_set():
            if self.held.is_set():
                time.sleep(0.1)
                continue
            with self.writing:
                n = self.next
                self.next += 1
                ok, _, err = client_sql(self.cluster, f"INSERT INTO gate_writes VALUES ({n})")
                if not ok and self.other is not None and common.closed(DB) in err:
                    ok, _, err = client_sql(self.other, f"INSERT INTO gate_writes VALUES ({n})")
                    if ok:
                        self.cluster, self.other = self.other, self.cluster
                if ok:
                    self.confirmed[n] = time.monotonic()
                else:
                    self.unknown.append(n)
                    first = (err.splitlines() or ["timed out"])[0][:90]
                    self.why[first] = self.why.get(first, 0) + 1
            if not ok:
                time.sleep(0.2)

    def hold(self):
        self.held.set()
        with self.writing:
            pass

    def resume(self):
        self.held.clear()

    def confirmed_after(self, moment):
        return [t for t in list(self.confirmed.values()) if t > moment]


def hold_confirmed(cluster, writer, why):
    """Every write confirmed so far is on every member, once each has replayed past the primary's position."""
    confirmed = set(writer.confirmed)
    primary = wait_until("one primary, followed by the others", lambda: one_primary_followed(cluster), 30)
    if not primary:
        return check(f"{why}: one primary, followed by every member", False)
    ok = all([caught_up(m, primary) for m in cluster.members if m is not primary])
    on = {m: rows(m) for m in cluster.members}
    bad = [f"{m.name}: {missing(confirmed, on[m])}" + (f" ({unanswered(m)})" if on[m] is None else "") for m in cluster.members if on[m] is None or not confirmed <= on[m]]
    return check(f"{why}: every confirmed write is on each of the {len(cluster.members)} members", ok and not bad,
                 "; ".join(bad) or f"{len(confirmed)} confirmed")


# ---------------------------------------------------------------- encryption and strangers


def in_client(argv, timeout):
    return docker("exec", CLIENT, *argv, timeout=timeout + 5, check=False)


def psql_as(ca, host, user, sql="SELECT 1", password=None, ssl="verify-full", cert=None, replication=False, timeout=10, via=in_client):
    """One connection from the client to one member by name; the server is verified against the authority's certificate in `ca` unless ssl is disable."""
    parts = [f"host={host}", "port=5432", f"user={user}", "dbname=postgres", "connect_timeout=3", f"sslmode={ssl}"]
    if ssl != "disable":
        parts.append(f"sslrootcert={ca}")
    if password:
        parts.append(f"password={password}")
    if cert:
        parts += [f"sslcert={cert}/tls.crt", f"sslkey={cert}/tls.key"]
    if replication:
        parts.append("replication=true")
    p = via(["timeout", str(timeout), "psql", " ".join(parts), "-XAtqw", "-c", sql], timeout)
    return p.returncode, p.stdout.strip(), p.stderr.strip()


def peers_request(ca, host, certificate=None, via=in_client):
    """One request to a member's peers port the way a member sends it; the status line that comes back, empty when none comes."""
    request = "'POST /v1/exchange HTTP/1.1\\r\\nHost: x\\r\\nContent-Length: 2\\r\\nConnection: close\\r\\n\\r\\n{}'"
    if certificate:
        command = (f"(printf {request}; sleep 1) | timeout 8 openssl s_client -connect {host}:{PEERS_PORT} -quiet -CAfile {ca} "
                   f"-cert {certificate}/tls.crt -key {certificate}/tls.key 2>&1")
    else:
        command = f'timeout 8 bash -c "exec 3<>/dev/tcp/{host}/{PEERS_PORT}; printf {request} >&3; head -n 1 <&3" 2>&1'
    out = via(["sh", "-c", command], 15).stdout
    return next((line.strip() for line in out.splitlines() if line.startswith("HTTP/")), "")


def check_encryption(cluster, primary):
    common.check_encryption(check, member_sql, lambda sql: client_sql(cluster, sql), primary, len(cluster.members) - 1)


def check_strangers(cluster, primary):
    psql = lambda user, **options: psql_as(cluster.ca, primary.name, user, **options)
    common.check_strangers(check, psql, cluster.password, issue("stranger", "slot-9", "slot-9", cluster.endpoint()), issue(cluster.name, "probe", "slot-8", cluster.endpoint()))


# ---------------------------------------------------------------- set-up and day one


def remove_leftovers():
    """What a run that no longer exists left in Docker: its containers, then its network."""
    containers = docker("ps", "-a", "--filter", f"label={common.OWNER}", "--format", f'{{{{.Names}}}}\t{{{{.Label "{common.OWNER}"}}}}').stdout
    left = [f[0] for f in (line.split("\t") for line in containers.splitlines()) if len(f) == 2 and common.gone(f[1])]
    if left:
        docker("rm", "-f", "-v", *left, check=False)
    networks = docker("network", "ls", "--filter", f"label={common.OWNER}", "--format", f'{{{{.Name}}}}\t{{{{.Label "{common.OWNER}"}}}}').stdout
    for name, value in (line.split("\t") for line in networks.splitlines() if "\t" in line):
        if common.gone(value):
            docker("network", "rm", name, check=False)


def create_network():
    """The run's own network, on the first /24 of 10.231.0.0/16 no other network holds, tried in a random order so runs side by side seldom meet."""
    global subnet
    for n in random.sample(range(256), 256):
        p = docker("network", "create", *owned(), "--subnet", f"10.231.{n}.0/24", NETWORK, check=False)
        if p.returncode == 0:
            subnet = f"10.231.{n}"
            return
        if "overlap" not in p.stderr.lower():
            raise RuntimeError(f"docker network create exited {p.returncode}: {p.stderr.strip()}")
    raise RuntimeError("every 10.231.N.0/24 overlaps a network")


def find_bin():
    """Postgres's programs are where the image's own pg_config says."""
    global BIN
    BIN = docker("run", "--rm", "--pull=never", "--entrypoint", "pg_config", IMAGE, "--bindir", timeout=60).stdout.strip()
    say(f"{IMAGE} keeps Postgres's programs in {BIN}")
    return BIN


def build_binaries(into):
    env = dict(os.environ, GOOS="linux", GOARCH=ARCH, CGO_ENABLED="0")
    run(["go", "build", "-o", os.path.join(into, "matriarch"), "./cmd/matriarch"], timeout=120, env=env)
    run(["go", "build", "-o", os.path.join(into, "readlog"), "./gate/readlog"], timeout=120, env=env)
    run(["go", "build", "-o", os.path.join(into, "readstore"), "./gate/readstore"], timeout=120, env=env)
    run(["go", "build", "-o", os.path.join(into, "issue"), "./gate/issue"], timeout=120, env=env)
    say(f"built the binaries for linux/{ARCH}")


def start_client(binaries):
    docker("run", "-d", "--init", *owned(), "--name", CLIENT, "--network", NETWORK, "--user", "postgres", "--entrypoint", "sleep", IMAGE, "infinity")
    docker("cp", os.path.join(binaries, "matriarch"), f"{CLIENT}:{AGENT}")
    docker("cp", os.path.join(binaries, "readstore"), f"{CLIENT}:{READSTORE}")
    docker("cp", os.path.join(binaries, "issue"), f"{CLIENT}:{ISSUE}")
    in_container(CLIENT, f"umask 0077; printf '%s\\n' {quote(KEY)} > {CLIENT_KEY}")


def day_one(binaries):
    """Three empty members and a config that says new: one claims the place, founds privately and publishes; all rebuild from S3 and vote."""
    watch = Stopwatch()
    cluster = Cluster("db", binaries)
    docker("cp", cluster.config_file(), f"{CLIENT}:/tmp/{cluster.name}.json")
    for _ in range(3):
        add_member(cluster)
    primary = wait_until("one primary, followed by the other two", lambda: one_primary_followed(cluster), 120)
    check("dayone: three empty members found the cluster; exactly one primary appears and the other two follow it",
          primary is not None, f"{primary.name}, term {term_of(primary)}, after {watch}" if primary else "")
    if not primary:
        return None, None
    identity, founded = place_doc(cluster, "identity.json"), place_doc(cluster, "founded.json")
    check("dayone: the place carries the identity minted by the founding and the founded marker",
          bool(identity and founded and identity["Cluster"] and founded["Cluster"] == identity["Cluster"]),
          f"identity {identity and identity['Cluster']}, founder {identity and identity['Founder']}")
    check_rule(primary, cluster.members, "dayone")
    logs = {m.name: read_log(m).get("cluster") for m in cluster.members}
    check("dayone: every member's log carries that identity", identity is not None and set(logs.values()) == {identity["Cluster"]},
          ", ".join(f"{n} {c}" for n, c in logs.items()))
    term, number = term_of(primary), history_number(primary)
    check("dayone: the history number on the primary equals its term", term == number, f"term {term}, history {number}")
    founder = next((m for m in cluster.members if identity and m.identity == identity["Founder"]), None)
    early = founder and [line for line in docker("logs", founder.name, check=False).stderr.splitlines() if '"component":"cable"' in line]
    info("dayone: the founder's cable lines before the place was founded", f"{len(early or [])} lines logged")

    ok = wait_until("admin creates the database gate", lambda: (r := client_sql(cluster, f"CREATE DATABASE {DB}", db="postgres"))[0] or "already exists" in r[2], 30)
    ok = ok and wait_until("the table is created", lambda: client_sql(cluster, "CREATE TABLE IF NOT EXISTS gate_writes (n int PRIMARY KEY)")[0], 30)
    writer = Writer(cluster)
    writer.start()
    got = wait_until("confirmed writes", lambda: len(writer.confirmed) >= 10, 30)
    check("dayone: the client's writes are confirmed through the write door", bool(ok and got), f"{len(writer.confirmed)} confirmed")
    standby = wait_until("the read door reaches a standby", lambda: client_sql(cluster, "SELECT pg_is_in_recovery()", read=True)[1] == "t", 30)
    check("dayone: a connection through the read door is served by a standby", bool(standby))
    check_encryption(cluster, primary)
    check_strangers(cluster, primary)
    common.check_no_message(check, lambda sql, db: client_sql(cluster, sql, db=db))
    common.check_admin(check, lambda sql, db: client_sql(cluster, sql, db=db))
    check_record_origin(cluster, primary)
    shipped = wait_shipped(cluster, primary, "the primary ships its log")
    check("dayone: the primary ships the log to S3", shipped, f"shipped to {shipped_end(cluster):X}")
    check_sealed(cluster, primary)
    say(f"day one took {watch}")
    return cluster, writer


def check_record_origin(cluster, primary):
    """A database made from template0 lets PUBLIC write a record until Matriarch revokes it there; a record written from it in that moment changes nothing the agents read."""
    before = read_log(primary)
    made = client_sql(cluster, "CREATE DATABASE gate_zero TEMPLATE template0", db="postgres")
    wrote = client_sql(cluster, "SELECT pg_logical_emit_message(true, 'mtr/serving', '{\"Number\": 99}')", db="gate_zero")
    after = read_log(primary)
    kept = [k for k in ("cluster", "term", "members", "serving", "number") if after.get(k) != before.get(k)]
    if wrote[0]:
        check("dayone: a record admin writes from a database made from template0 changes nothing the agents read",
              "error" not in after and not kept, f"changed {kept or 'nothing'} {after.get('error', '')}")
        info("dayone: the record from template0's copy", f"skipped by the agent {logged(primary, 'another database than postgres')} times in its log")
    else:
        info("dayone: a record from a database made from template0 was not exercised",
             f"made {made[0] or first_line(made[2])}; not written: {first_line(wrote[2])}")
    revoked = wait_until("writing a record is revoked in gate_zero",
                         lambda: "permission denied" in client_sql(cluster, "SELECT pg_logical_emit_message(true, 'gate', 'x')", db="gate_zero")[2] or None, 15)
    check("dayone: Matriarch revokes writing a record in a database made from template0", bool(revoked))
    client_sql(cluster, "DROP DATABASE gate_zero", db="postgres")


def check_sealed(cluster, primary):
    """All the store holds is sealed with the run's key: a marker's bytes are not its plaintext, a segment whose stored bytes are altered is refused by fetch-log, and an agent with another key refuses the store."""
    raw = s3_raw(f"{BUCKET}/{cluster.prefix}/{folder(cluster)}/identity.json") or b""
    plain = read_store(cluster, f"{folder(cluster)}/identity.json") or ""
    check("dayone: the identity marker is stored sealed: its bytes are not its plaintext, which the key opens",
          raw.startswith(b"MTR1") and bool(plain) and b"Cluster" not in raw, f"{len(raw)} bytes stored, {len(plain)} bytes plaintext")

    check_tamper(cluster, primary)

    other = Cluster("otherkey", cluster.binaries, store="db", key=base64.b64encode(os.urandom(32)).decode())
    stranger = add_member(other)
    refused = wait_until(f"{stranger.name} refuses the store", lambda: any(
        "not founded with this key" in line for line in docker("logs", stranger.name, check=False).stderr.splitlines()), 30)
    docker("kill", stranger.name, check=False)
    check(f"dayone: {stranger.name}, an agent with another key on the same store, refuses it as not founded with its key", bool(refused))


def finished_seals(cluster, term):
    """The seals of the finished segments of one history number: log/<T>/<segment>.zst, the whole segment, written once and never changed."""
    return [k for k in log_keys(cluster, term) if ".history-" not in k and k.endswith(".zst")]


def check_tamper(cluster, primary):
    """A finished segment's seal with one byte flipped is refused by fetch-log; the seal is put back whatever happens."""
    member_sql(primary, "SELECT pg_switch_wal()")
    term = wait_until("a finished segment is sealed in the store", lambda: (t := shipped_history(cluster)[0]) and finished_seals(cluster, t) and t, 30)
    seal = finished_seals(cluster, term)[0] if term else ""
    key = f"{BUCKET}/{cluster.prefix}/{folder(cluster)}/log/{term:08X}/{seal}" if seal else ""
    body = s3_raw(key) if key else None
    if not check("dayone: the store holds a finished segment's seal, to alter", bool(body), f"history {term}"):
        return
    segment = seal[:24]
    fetch = f"{AGENT} fetch-log -config {CONFIG} -segment {SEGMENT} -strict -archive-key {ARCHIVE_KEY} {segment} /tmp/fetched-{segment}"
    before = in_container(primary.name, fetch, check=False, timeout=30)
    altered = body[:-1] + bytes([body[-1] ^ 1])
    try:
        took = s3_put_raw(key, altered) and s3_raw(key) == altered
        after = in_container(primary.name, fetch, check=False, timeout=30)
    finally:
        restored = s3_put_raw(key, body) and s3_raw(key) == body
        in_container(primary.name, f"rm -f /tmp/fetched-{segment}", check=False)
    check(f"dayone: fetch-log serves segment {segment}, and refuses it once a byte of its seal is flipped; the seal is put back",
          before.returncode == 0 and took and after.returncode != 0 and "does not open" in after.stderr and restored,
          f"before exit {before.returncode}, altered {took}, after exit {after.returncode}: {first_line(after.stderr)}, put back {restored}")


# ---------------------------------------------------------------- kill and cut off (step 2, unchanged)


def failover(cluster, label, old, old_term, writer, lost_at):
    def new_primary():
        found = [m for m in primaries(cluster) if m is not old]
        return found[0] if len(found) == 1 else None

    primary = wait_until("a new primary", new_primary, 60)
    term = term_of(primary) if primary else 0
    check(f"{label}: exactly one new primary appears, in a higher term", primary is not None and term > old_term,
          f"{primary.name}, term {term} after {old_term}" if primary else "")
    appeared_at = time.monotonic()
    resumed = wait_until("writes succeed again", lambda: writer.confirmed_after(appeared_at), 60)
    check(f"{label}: the client's writes succeed again", bool(resumed))
    if resumed:
        times = sorted(t for t in list(writer.confirmed.values()) if lost_at - 2 <= t <= min(resumed))
        gap = max((b - a for a, b in zip(times, times[1:])), default=0)
        info(f"{label}: writes not possible", f"{gap:.1f}s, the longest wait between two confirmed writes around losing the primary")
    return primary


def scenario_password(cluster, writer):
    """The password changed in its file on every member: the primary puts it into Postgres by itself, the old one is refused, writes go on."""
    old, new = cluster.password, secrets.token_urlsafe(18)
    changed = time.monotonic()
    for m in cluster.members:
        if running(m):
            write_password(m, new)
    say("the application's password changed in every member's password file")
    reached = wait_until("the new password is accepted", lambda: client_sql(cluster, "SELECT 1", password=new)[0], 60)
    took = time.monotonic() - changed
    cluster.password = new
    flipped = time.monotonic()
    ok, out, err = client_sql(cluster, "SELECT 1", password=old)
    check("password: a password changed in its file reaches Postgres by itself; the new one is accepted", bool(reached), f"after {took:.1f}s" if reached else "never accepted in 60s")
    check("password: the old password is refused", not ok and "password authentication failed" in err,
          f"expected a refusal with 'password authentication failed'; saw ok {ok}, '{first_line(err)}'")
    resumed = wait_until("writes go on with the new password", lambda: len(writer.confirmed_after(flipped)) >= 3, 30)
    check("password: the writer's commits are confirmed with the new password", bool(resumed))


def scenario_settings(cluster, writer):
    """A setting Postgres reloads reaches every member; a value Postgres refuses is reported by every member, which keeps the last it accepted; one that needs a restart is reported by every member; a setting Matriarch runs on is refused at parse; the probe names a setting the image does not know; a lowered synchronous_commit is in the primary's answer."""
    def live():
        return [m for m in cluster.members if running(m)]

    def restart():
        return {m.name: (status_answer(cluster, m) or {}).get("Restart") or [] for m in live()}

    def every_member_waits():
        now = restart()
        return all("max_connections" in names for names in now.values()) and now

    reconfigure(cluster, postgres={"settings": {"work_mem": "7MB"}})
    reloaded = wait_until("every member runs work_mem 7MB", lambda: all(member_sql(m, "SHOW work_mem") == "7MB" for m in live()) or None, 30)
    check("settings: work_mem, which Postgres reloads, reaches every member", bool(reloaded),
          ", ".join(f"{m.name} {member_sql(m, 'SHOW work_mem')}" for m in live()))

    def refused():
        return {m.name: (status_answer(cluster, m) or {}).get("SettingsRefused") or "" for m in live()}

    reconfigure(cluster, postgres={"settings": {"work_mem": "seven"}})
    said = wait_until("every member says Postgres refuses work_mem", lambda: all("work_mem" in why for why in refused().values()) or None, 30)
    check("settings: a work_mem Postgres refuses is reported by every member, which keeps work_mem 7MB", bool(said) and all(member_sql(m, "SHOW work_mem") == "7MB" for m in live()),
          json.dumps(refused()))

    higher = str(int(member_sql(the_primary(cluster), "SHOW max_connections")) + 10)
    reconfigure(cluster, postgres={"settings": {"work_mem": "7MB", "max_connections": higher}})
    waits = wait_until("every member says max_connections waits for a restart", every_member_waits, 30)
    check("settings: max_connections, which needs a restart, is reported by every member as waiting for one", bool(waits), json.dumps(waits or restart()))
    reconfigure(cluster, postgres=None)
    back = wait_until("no member waits for a restart", lambda: not any(restart().values()) or None, 30)
    check("settings: set back, no member waits for a restart and work_mem is Postgres's default again",
          bool(back) and all(member_sql(m, "SHOW work_mem") == "4MB" for m in live()), json.dumps(restart()))

    ok, _, err = client_sql(cluster, "CREATE EXTENSION pg_visibility")
    check("settings: admin cannot create an extension the config does not list", not ok and "permission denied to create extension" in err, first_line(err))
    reconfigure(cluster, postgres={"extensions": ["pg_visibility"]})
    created = wait_until("admin creates pg_visibility once the config lists it", lambda: client_sql(cluster, "CREATE EXTENSION IF NOT EXISTS pg_visibility")[0] or None, 30)
    check("settings: admin creates an extension the config lists", bool(created))
    client_sql(cluster, "DROP EXTENSION IF EXISTS pg_visibility")
    reconfigure(cluster, postgres=None)

    refused = dict(cluster.config, postgres={"settings": {"synchronous_commit": "off"}})
    path = os.path.join(cluster.binaries, "refused.json")
    with open(path, "w") as f:
        json.dump(refused, f)
    os.chmod(path, 0o644)
    docker("cp", path, f"{CLIENT}:/tmp/refused.json")
    p = in_container(CLIENT, f"{AGENT} agent -config /tmp/refused.json -address 127.0.0.1", check=False)
    check("settings: a config that sets synchronous_commit is refused at parse, naming why", p.returncode != 0 and "synchronous_commit is refused, Matriarch runs on it" in p.stderr,
          first_line(p.stderr))

    out = docker("exec", "-u", "root", CLIENT, "sh", "-c", f"{AGENT} probe -settings work_mem,gate_unknown_setting,gate.custom && cat /dev/termination-log",
                 check=False).stdout
    try:
        probe = json.loads(out)
    except ValueError:
        probe = {}
    major = int(IMAGE.split(":")[1].split(".")[0])
    check("settings: the probe, run in a container of the image, says its major and names only the setting it does not know",
          probe.get("major") == major and probe.get("unknown") == ["gate_unknown_setting"], out.strip())

    primary = the_primary(cluster)
    lowered = "role gate_lowered"
    member_sql(primary, "CREATE ROLE gate_lowered")
    member_sql(primary, "ALTER ROLE gate_lowered SET synchronous_commit = off")
    said = wait_until("the primary's answer names the lowered role", lambda: lowered in ((status_answer(cluster, primary) or {}).get("Lowered") or []) or None, 30)
    check("settings: ALTER ROLE ... SET synchronous_commit = off appears in the primary's Lowered", bool(said), json.dumps((status_answer(cluster, primary) or {}).get("Lowered")))
    member_sql(primary, "DROP ROLE gate_lowered")
    hold_confirmed(cluster, writer, "settings")


def rewind_mark(member):
    """A rewind leaves backup_label.old behind; its time tells a rewind now from an earlier one."""
    return in_container(member.name, f"stat -c %Y {PGDATA}/backup_label.old 2>/dev/null || echo none").stdout.strip()


def scenario_kill(cluster, writer):
    primary = one_primary_followed(cluster)
    mark, old_term = rewind_mark(primary), term_of(primary)
    time.sleep(1)
    killed_at = time.monotonic()
    docker("kill", primary.name)
    info("kill: killed the primary while writing", f"{primary.name}, term {old_term}")
    new = failover(cluster, "kill", primary, old_term, writer, killed_at)
    if not new:
        return
    time.sleep(2)
    docker("start", primary.name)
    back = wait_until("the old primary follows the new one", lambda: follows(primary, new), 60)
    check("kill: the old primary comes back as a standby of the new primary", bool(back))
    info("kill: rewind on the returned member", "pg_rewind ran" if rewind_mark(primary) != mark else "none needed")
    hold_confirmed(cluster, writer, "kill")


class Stranded(threading.Thread):
    """One write through the cut-off primary's own socket; confirmed only on success with no warning."""

    def __init__(self, member, n):
        super().__init__(daemon=True)
        self.member, self.n = member, n
        self.confirmed, self.waited = False, 0.0

    def run(self):
        started = time.monotonic()
        p = in_container(self.member.name, f"timeout 90 {BIN}/psql -h {DATA} -U postgres -d {DB} -XAtq "
                                           f"-c {quote(f'INSERT INTO gate_writes VALUES ({self.n})')}", timeout=95, check=False)
        self.waited = time.monotonic() - started
        self.confirmed = p.returncode == 0 and "WARNING" not in p.stderr


def scenario_cutoff(cluster, writer):
    primary = one_primary_followed(cluster)
    mark, old_term = rewind_mark(primary), term_of(primary)
    time.sleep(1)
    cut_at = time.monotonic()
    docker("network", "disconnect", NETWORK, primary.name)
    say(f"cut {primary.name} off the network while the client writes")
    stranded = [Stranded(primary, STRANDED + i) for i in range(3)]
    for s in stranded:
        s.start()
    stopped = wait_until("the cut-off primary stops itself", lambda: member_sql(primary, "SELECT pg_is_in_recovery()") == "t", 60)
    check("cutoff: the cut-off primary stops itself while it is still cut off", bool(stopped))
    for s in stranded:
        s.join(timeout=15)
    confirmed = [s.n for s in stranded if s.confirmed]
    hung = all(not s.is_alive() and s.waited >= 2 for s in stranded)
    check("cutoff: its commits hang and are never confirmed", hung and not confirmed,
          f"confirmed {confirmed}, each waited {', '.join(f'{s.waited:.1f}s' for s in stranded)} before failing")
    new = failover(cluster, "cutoff", primary, old_term, writer, cut_at)
    if not new:
        return
    docker("network", "connect", "--ip", primary.ip, "--alias", cluster.name, NETWORK, primary.name)
    say(f"reconnected {primary.name}")
    back = wait_until("the cut-off primary follows the new one", lambda: follows(primary, new), 90)
    rewound = rewind_mark(primary) != mark
    check("cutoff: the old primary rewinds its tail and comes back as a standby of the new primary", bool(back) and rewound,
          "pg_rewind ran" if rewound else "no rewind")

    hold_confirmed(cluster, writer, "cutoff")
    at = read_log(new).get("lineage", [{}])[-1].get("At", 0)
    fork = at // SEGMENT
    wait_shipped(cluster, new, "the new primary ships past the fork")
    past = [name for name, _, end in log_spans(cluster, old_term) if end > at]
    check("cutoff: the archive holds no piece of the old history past the fork; the fork's segment is also the new history's",
          not past and any(segment_number(k) == fork for k in log_keys(cluster, term_of(new)) if ".history-" not in k),
          f"old pieces past the fork at {at:X}: {past}" if past else f"fork at {at:X}")
    on = [rows(m) for m in cluster.members]
    held = {s.n for s in stranded} & set().union(*(r for r in on if r is not None))
    check("cutoff: no write held only by the cut-off primary survives", not held, f"found {sorted(held)}" if held else "")
    unknown, confirmed = set(writer.unknown), set(writer.confirmed)
    present = [r & unknown for r in on if r is not None]
    check("cutoff: an unconfirmed write is absent or present, the same on every member, and never counted as confirmed",
          len(present) == len(on) and all(p == present[0] for p in present) and not unknown & confirmed,
          f"{len(unknown)} unconfirmed, {len(present[0]) if present else 0} of them present")
    term, number = term_of(new), history_number(new)
    check("cutoff: the history number on the primary equals its term", term == number, f"term {term}, history {number}")
    compare_end_of_log(next(m for m in cluster.members if m is not new), new)
    lost_history(cluster, writer)


def postgres_pid(member, title):
    """The pid of the member's Postgres process whose title starts with title, such as startup or walreceiver."""
    out = in_container(member.name, f"for p in /proc/[0-9]*; do tr '\\0' ' ' < $p/cmdline 2>/dev/null | grep -q '^postgres: {title}' && echo ${{p#/proc/}}; done",
                       check=False).stdout.split()
    return out[0] if out else ""


def lost_history(cluster, writer):
    """A term won and lost before anyone holds its log: a standby's replay is held, the primary killed, the winner killed before anything
    reaches the standby, and the old primary voted in again past it. The lost term's primary rewinds on its return. The standby is then
    handed the lost term's real history file, as Postgres keeps one fetched from a lost primary or the archive; its agent rewinds it the
    ordinary way: the file becomes a stub, Postgres starts again and follows the primary."""
    primary, held = a_standby(cluster)
    winner = next(m for m in cluster.members if m not in (primary, held))
    startup = postgres_pid(held, "startup")
    in_container(held.name, f"kill -STOP {startup} && kill -TERM {postgres_pid(held, 'walreceiver')}")
    behind = wait_until(f"{held.name} stops receiving and falls behind", lambda: member_sql(held, "SELECT count(*) FROM pg_stat_wal_receiver") == "0"
                        and lsn(member_sql(winner, "SELECT pg_last_wal_receive_lsn()") or "0/0") > lsn(member_sql(held, "SELECT pg_last_wal_receive_lsn()") or "F/0"), 15)
    docker("kill", primary.name)
    won = behind and wait_until(f"{winner.name} wins the next term", lambda: winner in primaries(cluster), 60)
    lost = term_of(winner) if won else 0
    docker("kill", winner.name)
    in_container(held.name, f"kill -CONT {startup}")
    docker("start", primary.name)
    again = won and wait_until(f"{primary.name} is voted in again", lambda: primary in primaries(cluster) and follows(held, primary), 60)
    numbers = [f["Number"] for f in read_log(primary).get("lineage") or []] if again else []
    name = f"{lost:08X}.history"
    taken = os.path.join(cluster.binaries, name)
    docker("cp", f"{winner.name}:{PGDATA}/pg_wal/{name}", taken, check=False)
    docker("start", winner.name)
    rejoined = wait_until(f"{winner.name}, the lost term's primary, rewinds and follows", lambda: follows(winner, primary), 90)
    leftover = in_container(winner.name, f"ls {PGDATA}/pg_wal | grep -c '^{lost:08X}' ; grep -c stub {PGDATA}/pg_wal/{name}", check=False).stdout.split()
    info("cutoff: the lost term's primary after its rewind", f"{leftover[0] if leftover else '?'} files of history {lost} in pg_wal, the history file a stub: {leftover[1:] == ['1']}")
    if not (rejoined and lost and lost not in numbers and os.path.exists(taken)):
        check("cutoff: a term is won and lost before anyone holds its log", False,
              f"held behind {bool(behind)}, won {lost}, voted in again {bool(again)}, lineage {numbers}, lost primary back {bool(rejoined)}")
        return
    with open(taken) as f:
        content = f.read()
    started = member_sql(held, "SELECT pg_postmaster_start_time()")
    in_container(held.name, f"cd {PGDATA}/pg_wal && cat > {name}.planted && mv {name}.planted {name} && touch archive_status/{name}.done", input=content)
    say(f"planted the lost term's {name} on {held.name}; the primary's lineage is {numbers}")

    def healed():
        stub = "stub" in in_container(held.name, f"cat {PGDATA}/pg_wal/{name}", check=False).stdout
        restarted = member_sql(held, "SELECT pg_postmaster_start_time()")
        return stub and restarted is not None and restarted != started and follows(held, primary)
    watch = Stopwatch()
    ok = wait_until(f"{held.name} is rewound and follows again", healed, 60)
    took = str(watch)
    hold_confirmed(cluster, writer, "cutoff, the lost term")
    logged = sum(1 for line in docker("logs", held.name, check=False).stderr.splitlines()
                 if "the history of a skipped term became a stub" in line and name in line)
    check("cutoff: a standby holding the history of a lost term is rewound once, the file becomes a stub, Postgres starts again and follows the primary",
          bool(ok) and logged == 1, f"after {took}, rewound {logged} times" if ok else f"the file still real or not following, rewound {logged} times")


def compare_end_of_log(member, primary):
    """Postgres's end of the last record it replayed against the end of the log the code reads, with following stopped and Postgres stopped.
    The agent is paused meanwhile and stops following the way it does; resumed, it starts Postgres as a standby again."""
    in_container(member.name, f"kill -STOP $(cat {PIDFILE})")
    in_container(member.name, f"printf \"primary_conninfo = ''\\n\" > {PGDATA}/matriarch-follow.conf && {BIN}/pg_ctl -D {PGDATA} reload >/dev/null")
    stopped = wait_until("the standby stops receiving", lambda: member_sql(member, "SELECT count(*) FROM pg_stat_wal_receiver") == "0", 15)
    time.sleep(1)
    replayed = member_sql(member, "SELECT pg_last_wal_replay_lsn()")
    received = member_sql(member, "SELECT pg_last_wal_receive_lsn()")
    in_container(member.name, f"{BIN}/pg_ctl -D {PGDATA} -w -m fast stop >/dev/null", timeout=60)
    code = read_log(member).get("end", "")
    ok = bool(stopped and replayed) and code.count("/") == 1 and lsn(code) == lsn(replayed)
    check("cutoff: end of log read from the stopped member's disk equals the end of the last record its Postgres replayed",
          ok, f"code {code}, pg_last_wal_replay_lsn {replayed}, pg_last_wal_receive_lsn {received}")
    in_container(member.name, f"kill -CONT $(cat {PIDFILE})")
    back = wait_until("the member follows again", lambda: follows(member, primary), 30)
    check("cutoff: its agent starts it again as a standby that follows the primary", bool(back))


# ---------------------------------------------------------------- a disk lost and replaced


def a_standby(cluster):
    primary = one_primary_followed(cluster)
    return primary, next(m for m in cluster.members if m is not primary)


def scenario_replace(cluster, writer):
    primary, lost = a_standby(cluster)
    docker("kill", lost.name)
    say(f"{lost.name}'s disk is lost for good; its container is kept stopped until the cluster's yes to erase it")
    other = next(m for m in cluster.members if m not in (primary, lost))
    stopped = take(cluster, "stop", lost, f"stop-{lost.identity}", timeout=20)
    refused = not take(cluster, "stop", other, f"stop-{other.identity}", timeout=3, quiet=True)
    check("replace: stopping the member that is down gets the cluster's yes, stopping another member while it is down does not",
          stopped and refused, f"stop of {lost.name} {stopped}, stop of {other.name} refused {refused}")
    new = add_member(cluster)
    primary = one_primary_followed_or_any(cluster, lost)
    if not admitted(cluster, new, primary, "replace"):
        return
    remove_for_good(cluster, lost, "replace")
    check_rule(primary, cluster.members, "replace")
    check("replace: the commit rule names the new member and not the old one",
          f'"{new.identity}"' in rule_of(primary) and lost.identity not in rule_of(primary), rule_of(primary))
    hold_confirmed(cluster, writer, "replace")


def one_primary_followed_or_any(cluster, *gone):
    live = [m for m in cluster.members if m not in gone]
    found = [m for m in live if member_sql(m, "SELECT NOT pg_is_in_recovery()") == "t"]
    return found[0] if found else None


# ---------------------------------------------------------------- S3 down


def hole_in_the_log(cluster, primary):
    """One piece in the middle of an unfinished segment after the newest copy that counts, deleted from the store while the primary's disk still
    holds its log: the shipped end stops at it. Its history number and the log it held, None when the store holds no such piece."""

    def pieces_after_copy():
        term = shipped_history(cluster)[0]
        runs = log_runs(cluster, term)
        counting = newest_counting(cluster, term, runs)
        copied = copy_end(counting) if counting else 0
        sealed = {segment_number(s) for s in finished_seals(cluster, term)}
        pieces = sorted((s for s in log_spans(cluster, term) if s[0].endswith(".raw") and s[1] >= copied and segment_number(s[0]) not in sealed),
                        key=lambda s: s[1])
        last = [s for s in pieces if s[0][:24] == pieces[-1][0][:24]] if pieces else []
        return (term, last) if len(last) >= 3 else None

    found = wait_until("an unfinished segment after the newest copy holds three pieces", pieces_after_copy, 30)
    if not check("s3down: the store holds three pieces of an unfinished segment after the newest copy, to delete the middle one", bool(found)):
        return None
    term, pieces = found
    name, start, end = pieces[len(pieces) // 2]
    s3("DELETE", f"{BUCKET}/{cluster.prefix}/{folder(cluster)}/log/{term:08X}/{name}")
    say(f"deleted piece {name}, the log from {start:X} to {end:X}, while the primary's disk still holds it")
    shipped = shipped_end(cluster)
    check(f"s3down: with piece {name} deleted, the shipped end stops at it", shipped == start, f"shipped to {shipped:X}")
    return term, name, start, end


def scenario_s3down(cluster, writer):
    primary = one_primary_followed(cluster)
    hole = hole_in_the_log(cluster, primary)
    copies = full_copies(cluster)
    docker("stop", S3)
    stopped_at = time.monotonic()
    say("stopped the S3 server")
    going = wait_until("writes confirmed with S3 down", lambda: len(writer.confirmed_after(stopped_at + 3)) >= 5, 30)
    check("s3down: writes continue with S3 down", bool(going))
    warned = wait_until("the primary logs that the cable cannot reach the store", lambda: any(
        "the cable cannot reach the store; the primary holds the unshipped log up to its limit" in line
        for line in docker("logs", primary.name, check=False).stderr.splitlines()), 30)
    check("s3down: the primary says why its log is not shipped", bool(warned))
    primary, lost = a_standby(cluster)
    docker("kill", lost.name)
    say(f"{lost.name}'s disk is lost while S3 is down")
    new = add_member(cluster)
    if admitted(cluster, new, primary, "s3down"):
        cloned = any("copying directly from a live member" in line for line in docker("logs", new.name, check=False).stderr.splitlines())
        check("s3down: the new member copied directly from a live member", cloned)
        remove_for_good(cluster, lost, "s3down")
    hold_confirmed(cluster, writer, "s3down")
    docker("start", S3)
    say("started the S3 server again")
    primary = one_primary_followed(cluster) or primary
    resumed = wait_shipped(cluster, primary, "shipping resumes")
    term = shipped_history(cluster)[0]
    numbers = {segment_number(k) for k in log_keys(cluster, term) if ".history-" not in k}
    gaps = sorted(set(range(min(numbers), max(numbers) + 1)) - numbers) if numbers else []
    check("s3down: shipping resumes when S3 returns, without a gap", resumed and bool(numbers) and not gaps,
          f"shipped to {shipped_end(cluster):X}, gaps {gaps}")
    if hole:
        number, name, start, end = hole
        filled = any(r[0] <= start and end <= r[1] for r in log_runs(cluster, number))
        check(f"s3down: the cable's new run fills the log of piece {name} from the primary's disk", filled)
    time.sleep(2)
    info("s3down: copies in the place", f"{len(copies)} before the outage, {len(full_copies(cluster))} after; "
         "a fresh one is ordered when log was let go or a hole follows the newest copy")


# ---------------------------------------------------------------- 3 to 5 and back


def scenario_resize(cluster, writer):
    cluster.set_members(5)
    say("the desired count is 5")
    for _ in range(2):
        primary = one_primary_followed(cluster)
        new = add_member(cluster)
        if not admitted(cluster, new, primary, f"resize to {len(cluster.members)}"):
            return
    primary = one_primary_followed(cluster)
    members = read_log(primary).get("members", [])
    check("resize: the cluster has 5 members", len(members) == 5, f"{len(members)} members")
    check_rule(primary, cluster.members, "resize at 5")
    hold_confirmed(cluster, writer, "resize at 5")
    cluster.set_members(3)
    say("the desired count is 3")
    for _ in range(2):
        primary, leaving = a_standby(cluster)
        remove_for_good(cluster, leaving, f"resize to {len(cluster.members) - 1}")
    primary = one_primary_followed(cluster)
    members = read_log(primary).get("members", []) if primary else []
    check("resize: back at 3 members", len(members) == 3, f"{len(members)} members")
    check_rule(primary, cluster.members, "resize back at 3")
    hold_confirmed(cluster, writer, "resize back at 3")


# ---------------------------------------------------------------- the primary's Postgres bounced


def relays(cluster):
    """The members whose receiver streams from a server that is itself in recovery, or from one that is no member."""
    found = []
    for m in cluster.members:
        if not running(m):
            continue
        sender = member_sql(m, "SELECT sender_host FROM pg_stat_wal_receiver WHERE status = 'streaming'")
        if not sender:
            continue
        source = next((s for s in cluster.members if s.ip == sender), None)
        if source is None or member_sql(source, "SELECT pg_is_in_recovery()") == "t":
            found.append(f"{m.name} from {source.name if source else sender}")
    return found


def scenario_relay(cluster, writer):
    primary = one_primary_followed(cluster)
    in_container(primary.name, f"{BIN}/pg_ctl -D {PGDATA} -m fast -w stop >/dev/null", timeout=60)
    stopped_at = time.monotonic()
    say(f"stopped {primary.name}'s Postgres; its agent keeps running")
    seen, standby_after, elected = [], None, None
    while not elected and time.monotonic() - stopped_at < 60:
        seen += relays(cluster)
        if standby_after is None and member_sql(primary, "SELECT pg_is_in_recovery()") == "t":
            standby_after = time.monotonic() - stopped_at
        elected = one_primary_followed(cluster)
    check("relay: the stopped primary's agent starts its Postgres again, as a standby at the same address", standby_after is not None,
          f"after {standby_after:.1f}s" if standby_after is not None else "never answered as a standby in 60s")
    check("relay: a primary is voted in and every other member follows it", elected is not None,
          f"{elected.name}, term {term_of(elected)}, after {time.monotonic() - stopped_at:.1f}s" if elected else "")
    for _ in range(4):
        time.sleep(1)
        seen += relays(cluster)
    check("relay: no member's receiver is connected to a standby, at any sample from the stop to a few seconds after the election (pg_stat_wal_receiver, then pg_is_in_recovery on the server it names)",
          not seen, f"saw {sorted(set(seen))}" if seen else "")
    hold_confirmed(cluster, writer, "relay")


# ---------------------------------------------------------------- rewinds and the mark


def watch_rewinds(member):
    """pg_rewind in this member is wrapped: each real run is counted in REWINDS, and waits while the file HOLD exists; a dry run passes straight through."""
    real = f"{BIN}/pg_rewind"
    if in_container(member.name, f"test -e {real}.real", check=False).returncode == 0:
        return
    script = f"printf '%s\\n' '#!/bin/sh' 'for a in \"$@\"; do [ \"$a\" = --dry-run ] && exec {real}.real \"$@\"; done' 'echo run >> {REWINDS}' 'while [ -e {HOLD} ]; do sleep 0.05; done' 'exec {real}.real \"$@\"' > {real} && chmod 0755 {real}"
    as_root(member.name, f"mv {real} {real}.real && {script}")


def rewinds_run(member):
    out = in_container(member.name, f"wc -l < {REWINDS} 2>/dev/null || echo 0", check=False).stdout.strip()
    return int(out) if out.isdigit() else 0


def is_marked(member):
    return in_container(member.name, f"test -e {DATA}/rewinding", check=False).returncode == 0


def postgres_runs(member):
    return in_container(member.name, f"{BIN}/pg_ctl status -D {PGDATA} >/dev/null 2>&1", check=False).returncode == 0


def mark_appears(member, timeout):
    p = in_container(member.name, f"timeout {timeout} sh -c 'until [ -e {DATA}/rewinding ]; do sleep 0.02; done'", timeout=timeout + 5, check=False)
    return p.returncode == 0


def peers_exchange(cluster, member, kind, body, identity=None):
    """One message to a member's peers port as the controller sends it, addressed to an identity when one is given; the answer's body, None when none comes. Asked over HTTP/1.0, so an answer is never chunked."""
    payload = json.dumps({"cluster": cluster.name, "kind": kind, "body": body} | ({"identity": identity} if identity else {}))
    request = f"POST /v1/exchange HTTP/1.0\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {len(payload)}\r\nConnection: close\r\n\r\n{payload}"
    tls = controller_tls(cluster)
    command = (f"(cat; sleep 1) | timeout 8 openssl s_client -connect {member.name}:{PEERS_PORT} -quiet -CAfile {cluster.ca} "
               f"-cert {tls}/tls.crt -key {tls}/tls.key 2>/dev/null")
    out = docker("exec", "-i", CLIENT, "sh", "-c", command, timeout=15, check=False, input=request).stdout
    start, end = out.find("{"), out.rfind("}")
    if " 200" not in out.split("\n", 1)[0] or start < 0:
        return None
    try:
        return json.loads(out[start:end + 1]).get("body")
    except ValueError:
        return None


def member_status(cluster, member):
    answer = peers_exchange(cluster, member, "status_request", {})
    return answer.get("Status") if answer else None


def says_yes_to_first(cluster, member, candidate):
    """The question a candidate asks before it campaigns, in a term well past the member's own; True only when the member answers yes."""
    log = read_log(candidate)
    body = {"Candidate": candidate.identity, "Term": term_of(member) + 5, "History": {"Term": log.get("history", 0), "End": lsn(log.get("end") or "0/0")}}
    answer = peers_exchange(cluster, member, "ask_first", body)
    return bool(answer and answer.get("Yes"))


def cut_off_with_tail(cluster, writer, old, label, first_id):
    """The old primary ends its segment (pg_switch_wal, so the fork lies on a segment boundary) and is cut off; three writes through its own socket are never confirmed.
    Returns the new primary, the stranded writes and the moment of the cut."""
    watch_rewinds(old)
    old_term = term_of(old)
    writer.hold()
    switched = member_sql(old, "SELECT pg_switch_wal()")
    if switched:
        for m in cluster.members:
            if m is not old:
                wait_until(f"{m.name} replays the end of the segment", lambda m=m: (r := member_sql(m, "SELECT pg_last_wal_replay_lsn()")) and lsn(r) >= lsn(switched) - 1, 20)
    cut_at = time.monotonic()
    docker("network", "disconnect", NETWORK, old.name)
    say(f"{label}: cut {old.name} off after ending its segment")
    stranded = [Stranded(old, first_id + i) for i in range(3)]
    for s in stranded:
        s.start()
    writer.resume()
    wait_until("the cut-off primary stops itself", lambda: member_sql(old, "SELECT pg_is_in_recovery()") == "t", 60)
    for s in stranded:
        s.join(timeout=15)
    new = failover(cluster, label, old, old_term, writer, cut_at)
    return new, stranded


def reconnect(cluster, member):
    docker("network", "connect", "--ip", member.ip, "--alias", cluster.name, NETWORK, member.name)
    say(f"reconnected {member.name}")


def scenario_rewind(cluster, writer):
    first = one_primary_followed(cluster)
    new, stranded = cut_off_with_tail(cluster, writer, first, "rewind", STRANDED + 100)
    if not new:
        return
    reconnect(cluster, first)
    back = wait_until(f"{first.name} follows the new primary", lambda: follows(first, new) and not is_marked(first), 90)
    ran = rewinds_run(first)
    check("rewind: the cut-off primary is rewound once (pg_rewind runs counted), its mark is gone and it follows the new primary", bool(back) and ran == 1,
          f"{ran} runs, {'follows' if back else 'does not follow'}")
    writer.hold()
    synced = caught_up(first, new)
    held, theirs = rows(first), rows(new)
    stray = {s.n for s in stranded} & ((held or set()) | (theirs or set()))
    check("rewind: it holds exactly the new primary's rows, and none of the writes only it held", bool(synced) and held is not None and held == theirs and not stray,
          f"caught up {bool(synced)}, {len(held or ())} rows against {len(theirs or ())}, stray {sorted(stray)}")
    writer.resume()

    old = new
    newer, stranded = cut_off_with_tail(cluster, writer, old, "rewind again", STRANDED + 200)
    if not newer:
        return
    as_root(old.name, f"touch {HOLD}")
    reconnect(cluster, old)
    if not check("rewind again: the old primary's disk is marked when it is to be rewound", mark_appears(old, 90)):
        as_root(old.name, f"rm -f {HOLD}")
        return
    quiet = []
    for _ in range(4):
        quiet.append(not postgres_runs(old) and is_marked(old))
        time.sleep(0.3)
    heard, yes = member_status(cluster, old) is not None, says_yes_to_first(cluster, old, newer)
    check("rewind again: while the mark is there its Postgres never runs (pg_ctl status), it answers a status request and gives no yes to a candidate's question",
          all(quiet) and heard and not yes and is_marked(old), f"quiet and marked in {sum(quiet)} of {len(quiet)} samples, status answered {heard}, yes given {yes}")
    docker("kill", newer.name)
    as_root(old.name, f"rm -f {HOLD}")
    say(f"killed {newer.name}, the source of {old.name}'s rewind, while the mark is on its disk")
    third = next(m for m in cluster.members if m is not old and m is not newer)
    before = rewinds_run(old)
    ran_while_marked = []

    def third_leads():
        runs = postgres_runs(old)
        ran_while_marked.append(runs and is_marked(old))
        return third in primaries(cluster)
    elected = wait_until(f"{third.name}, with {newer.name} still down, is voted in", third_leads, 120)
    voted = elected and member_file(old).get("vote", {}).get("VotedFor") == third.identity
    check(f"rewind again: with {newer.name} still down, {third.name} is voted in, with the vote of {old.name}, the marked disk", bool(elected) and bool(voted),
          f"{third.name} leads" if elected else "no primary in 120s")
    if not elected:
        return
    elected_at = time.monotonic()
    resumed = wait_until("writes succeed again", lambda: len(writer.confirmed_after(elected_at)) >= 3, 60)
    check("rewind again: writes continue", bool(resumed))
    followed = wait_until(f"{old.name} is rewound from {third.name} and follows it", lambda: follows(old, third) and not is_marked(old), 120)
    runs = rewinds_run(old) - before
    check(f"rewind again: {old.name}'s Postgres did not run while it was marked, it is rewound from {third.name} and follows it",
          bool(followed) and runs >= 1 and not any(ran_while_marked), f"pg_rewind ran {runs} times, Postgres ran while marked in {sum(ran_while_marked)} of {len(ran_while_marked)} samples")

    docker("start", newer.name)
    back = wait_until(f"{newer.name} follows {third.name}", lambda: follows(newer, third) and not is_marked(newer), 120)
    check(f"rewind again: the killed member {newer.name} is started and follows {third.name}", bool(back))

    writer.hold()
    confirmed = set(writer.confirmed)
    live = [m for m in cluster.members if running(m)]
    synced = all([caught_up(m, third) for m in live if m is not third])
    on = {m: rows(m) for m in live}
    bad = [f"{m.name}: {missing(confirmed, on[m])}" for m in live if on[m] is None or not confirmed <= on[m]]
    check(f"rewind again: every confirmed write is on each of the {len(live)} members", synced and not bad, "; ".join(bad) or f"{len(confirmed)} confirmed")
    writer.resume()


# ---------------------------------------------------------------- retire and an outside primary


def the_primary(cluster):
    found = primaries(cluster)
    return found[0] if len(found) == 1 else None


def status_answer(cluster, member):
    return peers_exchange(cluster, member, "status_request", {})


def scenario_retire(cluster, writer):
    """The old primary holds writes of its own and a member's disk is gone, so the new primary cannot name a disk to rewind it from: it waits for the platform's word, `take retire`."""
    first = one_primary_followed(cluster)
    new, stranded = cut_off_with_tail(cluster, writer, first, "retire", STRANDED + 300)
    if not new:
        return
    third = next(m for m in cluster.members if m is not first and m is not new)
    runs = rewinds_run(first)
    number = history_number(new)
    shipped = wait_until(f"the new term's history is in the store while {third.name} still streams", lambda: any(k.startswith(f"{number:08X}.history-") for k in log_keys(cluster, number)), 15)
    docker("kill", first.name)
    docker("rm", "-f", "-v", third.name)
    cluster.members.remove(third)
    removed_at = time.monotonic()
    say(f"retire: removed {third.name}'s container and volume, the platform's part")
    alone = wait_until(f"{new.name}, alone, steps down", lambda: member_sql(new, "SELECT pg_is_in_recovery()", timeout=3) == "t", 30)
    reconnect(cluster, first)
    docker("start", first.name)
    started = wait_until(f"{first.name}'s Postgres runs", lambda: postgres_runs(first) and member_sql(first, "SELECT pg_is_in_recovery()", timeout=3) == "t", 20)
    check(f"retire: with the new term's history in the store and nobody heard but itself, the new primary steps down, and the old primary's Postgres starts and stays up",
          bool(shipped) and bool(alone) and bool(started), f"history shipped {bool(shipped)}, stepped down {bool(alone)}, started {bool(started)}")

    def names_it():
        return next((m for m in (new, first) if first.identity in ((member_status(cluster, m) or {}).get("CannotRewind") or [])), None)
    namer = wait_until(f"a primary says it cannot name {first.name}'s disk", names_it, 90)
    stays = rewinds_run(first) == runs and not follows(first, new)
    check(f"retire: the new primary lists {first.name} in CannotRewind and the old primary is not rewound", bool(namer) and stays,
          f"named by {namer.name if namer else 'nobody'}, pg_rewind ran {rewinds_run(first) - runs} times, follows {follows(first, new)}, "
          f"said {[(m.name, (s := member_status(cluster, m) or {}).get('Role'), s.get('History'), s.get('CannotRewind')) for m in (new, first)]}")
    late = writer.confirmed_after(removed_at + 2)
    check("retire: no write is confirmed while the disk cannot be named", not late, f"{len(late)} confirmed after the third member was gone")
    yes = take(cluster, "retire", third, f"retire-{third.identity}")
    retired_at = time.monotonic()
    check(f"retire: matriarch take retire for {third.name} gets the cluster's yes", yes)
    if not yes:
        return
    primary = wait_until(f"{first.name} is rewound and follows", lambda: (p := one_primary_followed(cluster)) and not is_marked(first) and p, 120)
    ran = rewinds_run(first) - runs
    check(f"retire: the old primary is rewound once, its mark is gone and it follows the primary", bool(primary) and ran == 1,
          f"{ran} rewinds, {'follows ' + primary.name if primary else 'does not follow'}")
    if not primary:
        return
    resumed = wait_until("writes succeed again", lambda: len(writer.confirmed_after(retired_at)) >= 3, 60)
    check("retire: writes resume", bool(resumed))
    hold_confirmed(cluster, writer, "retire")
    held, theirs = rows(first), rows(primary)
    stray = {s.n for s in stranded} & ((held or set()) | (theirs or set()))
    check("retire: none of the writes only the old primary held survives", not stray, f"found {sorted(stray)}")

    joiner = add_member(cluster)
    if not admitted(cluster, joiner, primary, "retire"):
        return
    remove_for_good(cluster, third, "retire")
    listed = read_log(primary).get("members", [])
    check(f"retire: {third.name} is no longer a member", third.identity not in listed and joiner.identity in listed, f"members {listed}")
    check_rule(primary, cluster.members, "retire")
    hold_confirmed(cluster, writer, "retire, with the new member")


def scenario_outside(cluster, writer):
    """Four members; two standbys paused; the removal of a third reaches only that member; the primary is gone. The removed member holds the newest log and leads under a full majority."""
    if len(cluster.members) != 3:
        check("outside: the scenario starts from three members", False, f"{len(cluster.members)} members")
        return
    primary = wait_until("one primary", lambda: the_primary(cluster), 60)
    joiner = add_member(cluster)
    if not primary or not admitted(cluster, joiner, primary, "outside"):
        return
    primary = wait_until("one primary, followed by the other three", lambda: one_primary_followed(cluster), 60)
    if not check_rule(primary, cluster.members, "outside, four members"):
        return
    removed, *paused = [m for m in cluster.members if m is not primary]
    old_term = term_of(primary)
    writer.hold()
    confirmed = set(writer.confirmed)
    if not wait_until(f"{primary.name}'s term start after the admission is held by the other three", lambda: settled(primary, cluster), 30):
        check("outside: the admission is finished before two members are paused", False)
        writer.resume()
        return
    docker("pause", *[m.name for m in paused])
    try:
        yes = take(cluster, "remove", removed, f"remove-{removed.identity}", timeout=5, quiet=True)
        holds = not yes and wait_until(f"{removed.name}'s log holds its removal", lambda: (m := read_log(removed).get("members")) and removed.identity not in m
                                   and primary.identity in m and len(m) == 3, 30)
        check(f"outside: the removal of {removed.name} is in its own log and has no yes while the two other members are paused and {primary.name} is still there",
              bool(holds), f"yes {yes}, its members {read_log(removed).get('members')}")
        if holds:
            docker("rm", "-f", "-v", primary.name)
            cluster.members.remove(primary)
            say(f"outside: removed {primary.name}'s container and volume")
    finally:
        docker("unpause", *[m.name for m in paused])
    if not holds:
        writer.resume()
        return

    led, last, led_term, end = False, None, old_term, time.monotonic() + 90
    while time.monotonic() < end:
        if member_sql(removed, "SELECT NOT pg_is_in_recovery()", timeout=3) == "t":
            led, last, led_term = True, rule_shape(removed), term_of(removed)
            if {m.identity for m in paused} <= last[1] and removed.identity not in last[1]:
                break
        elif led:
            break
        time.sleep(0.2)
    count, names = last or (0, set())
    check(f"outside: {removed.name} is voted in, in a higher term, and Postgres is told to wait for both other members and a full majority of its rule",
          led and {m.identity for m in paused} <= names and removed.identity not in names and count == len(names) // 2 + 1 and led_term > old_term,
          f"led {led}, rule {count} of {sorted(names)}, term {led_term} after {old_term}")

    def another():
        found = primaries(cluster)
        return found[0] if len(found) == 1 and found[0] is not removed else None
    new = wait_until(f"{removed.name} steps down and another member is voted in", another, 90)
    check(f"outside: {removed.name} steps down and a member is voted in, in a higher term still", new is not None and term_of(new) > led_term,
          f"{new.name if new else 'no primary'}, term {term_of(new) if new else None} after {led_term}")
    writer.resume()
    if not new:
        return
    following = wait_until(f"{removed.name} follows {new.name}", lambda: follows(removed, new), 60)
    answer = status_answer(cluster, removed) or {}
    check(f"outside: {removed.name} follows the new primary and answers as removed", bool(following) and removed.identity in (answer.get("Membership") or {}).get("Removed", []),
          f"follows {bool(following)}, removed list {(answer.get('Membership') or {}).get('Removed')}")
    since = time.monotonic()
    resumed = wait_until("writes succeed again", lambda: len(writer.confirmed_after(since)) >= 3, 60)
    check("outside: writes resume", bool(resumed))
    hold_confirmed(cluster, writer, "outside")
    on = {m: rows(m) for m in cluster.members}
    bad = [f"{m.name}: {missing(confirmed, on[m])}" for m in cluster.members if on[m] is None or not confirmed <= on[m]]
    check("outside: no row confirmed before the pause is missing on any member", not bad, "; ".join(bad) or f"{len(confirmed)} confirmed")


# ---------------------------------------------------------------- restore and going back in time


def server_moment(primary):
    return int(member_sql(primary, "SELECT (extract(epoch FROM clock_timestamp()) * 1000000)::bigint"))


def scenario_restore(cluster, writer):
    primary = one_primary_followed(cluster)
    writer.hold()
    before = set(writer.confirmed)
    unknown_before = set(writer.unknown)
    time.sleep(0.5)
    moment = server_moment(primary)
    time.sleep(0.5)
    writer.resume()
    wait_until("writes after the moment", lambda: len(set(writer.confirmed) - before) >= 10, 30)
    writer.hold()
    confirmed = set(writer.confirmed)
    after = confirmed - before
    shipped = wait_shipped(cluster, primary, "everything written is shipped")
    check("restore: every confirmed write is shipped before the restores begin", shipped)

    until = datetime.fromtimestamp(moment / 1e6, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    whole = Cluster("r1", cluster.binaries, archive={"restoreFrom": [folder_url(cluster)]})
    back = Cluster("r2", cluster.binaries, archive={"restoreFrom": [folder_url(cluster)], "restoreUntil": until})
    for c in (whole, back):
        docker("cp", c.config_file(), f"{CLIENT}:/tmp/{c.name}.json")
        for _ in range(3):
            add_member(c)
    watch = Stopwatch()
    up = {}
    for c in (whole, back):
        up[c] = wait_until(f"{c.name} has one primary, followed", lambda c=c: one_primary_followed(c), 150)
        check(f"restore: {c.name} is founded from the first cluster's place; one primary, followed by the other two", bool(up[c]),
              f"after {watch}")
    if not all(up.values()):
        return

    on = {m: rows(m) for m in whole.members}
    bad = [f"{m.name}: {missing(confirmed, on[m])}" for m in whole.members if on[m] is None or not confirmed <= on[m]]
    check("restore: the restored cluster holds every write confirmed before the restore", not bad, "; ".join(bad) or f"{len(confirmed)} confirmed")

    on = {m: rows(m) for m in back.members}
    wrong = []
    for m in back.members:
        r = on[m]
        if r is None:
            wrong.append(f"{m.name}: no answer")
        elif not before <= r or r & after or not r <= before | unknown_before:
            wrong.append(f"{m.name}: {len(before - r)} confirmed before missing, {len(r & after)} confirmed after present")
    check("restore: going back in time holds exactly the writes confirmed before the moment", not wrong,
          "; ".join(wrong) or f"{len(before)} before {until}, {len(after)} after")

    own = client_sql(whole, "SELECT current_user")
    theirs = client_sql(whole, "SELECT 1", password=cluster.password)
    check(f"restore: {whole.name} takes its own password and refuses the first cluster's", own[0] and own[1] == ADMIN and not theirs[0] and "password authentication failed" in theirs[2],
          f"own: ok {own[0]} '{own[1]}' {own[2][:80]}; the first cluster's: ok {theirs[0]}, '{first_line(theirs[2])}'")
    target = up[whole].name
    foreign_cert = issue(cluster.name, "foreign", "slot-7", whole.endpoint())
    rc, out, err = psql_as(whole.ca, target, "matriarch", sql="IDENTIFY_SYSTEM", replication=True, cert=foreign_cert)
    crc, cout, cerr = psql_as(whole.ca, target, "matriarch", sql="IDENTIFY_SYSTEM", replication=True, cert=issue(whole.name, "probe", "slot-8", whole.endpoint()))
    check(f"restore: a certificate of the first cluster's authority is refused for replication by {whole.name}; its own authority's is let in",
          rc != 0 and not out and crc == 0 and bool(cout), f"first cluster's: rc {rc}, out '{out[:60]}', '{first_line(err)}'; own: rc {crc}, '{first_line(cerr)}'")

    ids = [(place_doc(c, "identity.json") or {}).get("Cluster") for c in (cluster, whole, back)]
    logs = {c.name: {read_log(m).get("cluster") for m in c.members} for c in (whole, back)}
    check("restore: each restored cluster has its own identity, carried by its members' logs",
          all(ids) and len(set(ids)) == 3 and logs[whole.name] == {ids[1]} and logs[back.name] == {ids[2]},
          f"identities {ids}")

    first = one_primary_followed(cluster)
    old = next(m for m in cluster.members if m is not first)
    docker("kill", old.name)
    docker("network", "disconnect", NETWORK, old.name)
    docker("cp", whole.config_file(), f"{old.name}:{CONFIG}")
    docker("network", "connect", "--ip", old.ip, "--alias", whole.name, NETWORK, old.name)
    docker("start", old.name)
    say(f"{old.name}, a member of the first cluster, is started in {whole.name}")
    foreign = wait_until(f"{old.name} reports its disk foreign", lambda: any(
        "the disk belongs to another cluster" in line for line in docker("logs", "--since", "60s", old.name, check=False).stderr.splitlines()), 45)
    restored_primary = one_primary_followed(whole)
    replicas = member_sql(restored_primary, "SELECT string_agg(application_name, ',') FROM pg_stat_replication") or ""
    members = read_log(restored_primary).get("members", [])
    check(f"restore: a member of the first cluster is refused by {whole.name} and reports its disk foreign",
          bool(foreign) and old.identity not in replicas and old.identity not in members and old.identity not in rule_of(restored_primary),
          f"foreign reported {bool(foreign)}, followers {replicas}")
    cluster.members.remove(old)
    restore_across_a_hole(cluster)
    writer.resume()


def restore_across_a_hole(cluster):
    """One shipped piece deleted between the newest copy and the last piece, with the first cluster's primary stopped so its cable cannot take a fresh copy past the hole: a restore to the end refuses rather than promote a short history."""
    primary = one_primary_followed(cluster)
    if not check("restore: the first cluster has one primary, followed, before the hole is made", bool(primary)):
        return
    docker("stop", primary.name)
    say(f"stopped {primary.name}, the first cluster's primary, so its cable takes no copy past the hole")
    try:
        refuse_across_a_hole(cluster)
    finally:
        docker("start", primary.name)
        check("restore: the first cluster has one primary, followed, once its primary is started again",
              bool(wait_until("the first cluster has one primary again", lambda: one_primary_followed(cluster), 90)))


def refuse_across_a_hole(cluster):
    term, end = shipped_history(cluster)
    copied = max((copy_end(k) for k in copy_keys(cluster)), default=0)
    between = sorted((k for k in log_keys(cluster, term) if ".history-" not in k
                      and (copied - 1) // SEGMENT < segment_number(k) < (end - 1) // SEGMENT), key=segment_number)
    segments = sorted({k[:24] for k in between})
    if not check("restore: the first cluster's place holds a segment between its newest copy and its last piece", bool(segments),
                 f"history {term}, copy ends at {copied:X}, shipped to {end:X}"):
        return
    hole = segments[len(segments) // 2]
    for k in [k for k in between if k.startswith(hole)]:
        s3("DELETE", f"{BUCKET}/{cluster.prefix}/{folder(cluster)}/log/{term:08X}/{k}")
    say(f"deleted every piece and seal of segment {hole} from the first cluster's place")
    holed = Cluster("r3", cluster.binaries, archive={"restoreFrom": [folder_url(cluster)]})
    for _ in range(3):
        add_member(holed)
    watch = Stopwatch()
    refused = wait_until(f"{holed.name}'s founder refuses the restore", lambda: next((m for m in holed.members if any(
        "a piece is missing from the archive" in line for line in docker("logs", m.name, check=False).stderr.splitlines())), None), 60)
    founded = place_doc(holed, "founded.json")
    writable = client_sql(holed, "SELECT 1", timeout=5)[0]
    check(f"restore: with {hole} missing, {holed.name}'s founder refuses the restore to the end; no primary appears",
          bool(refused) and not founded and not writable and not one_primary_followed(holed),
          f"refused by {refused.name} after {watch}" if refused else f"founded {bool(founded)}, writable {writable}")
    if not refused:
        return
    time.sleep(6)
    logs = docker("logs", refused.name, check=False).stderr.splitlines()
    restores = sum("a piece is missing from the archive" in line for line in logs)
    reported = any("it is tried again when the source has a newer copy" in line for line in logs)
    check(f"restore: while the place is unchanged, {refused.name} does not restore again and reports why",
          restores == 1 and reported, f"{restores} restores refused, reason reported {reported}")


# ---------------------------------------------------------------- a majority of disks lost


RECOVER_ROW = 3_000_000


def scenario_recover(cluster, writer):
    """Two of the cluster's three members are lost and the disk of the third is kept. A config copied in declares the two lost and restores from the old cluster's folder, the store kept: the survivor founds a new cluster in a new folder and two new members join it."""
    kept = one_primary_followed(cluster)
    if not kept:
        check("recover: one primary, followed, before the loss", False)
        return
    writer.hold()
    shipped = wait_shipped(cluster, kept, "everything written is shipped to the old store")
    old_id = (place_doc(cluster, "identity.json") or {}).get("Cluster")
    lost_ids = [i for i in read_log(kept).get("members", []) if i != kept.identity]
    lost = [m for m in everyone if m.identity in lost_ids]
    source, confirmed = rows(kept), set(writer.confirmed)
    check("recover: the cluster has three members, two of which are the members to lose, and the survivor holds every confirmed write",
          bool(shipped) and bool(old_id) and len(lost) == 2 and source is not None and confirmed <= source,
          f"lost {lost_ids}, found {[m.name for m in lost]}, {missing(confirmed, source)}")
    if len(lost) != 2:
        return
    for m in lost:
        docker("kill", m.name)
    say(f"recover: killed {lost[0].name} and {lost[1].name}; {kept.name}'s disk is kept")

    lines = {"recover": {"lost": lost_ids, "by": "gate"}, "archive": {"restoreFrom": [f"{cluster.place}/{old_id}"]}}
    check("recover: the declaration has the shape the question prints: the lost members in recover.lost and the old cluster's folder, <store>/<old cluster id>, in archive.restoreFrom",
          f"{cluster.place}/{old_id}" == folder_url(cluster) and set(lines["recover"]["lost"]) == {m.identity for m in lost},
          f"restoreFrom {lines['archive']['restoreFrom']}, folder {folder_url(cluster)}")
    second = Cluster(cluster.name[len(PREFIX):], cluster.binaries, archive=lines["archive"], store=cluster.prefix.removesuffix(f"-{RUN}"))
    second.config.update({"new": False, "recover": lines["recover"]})
    second.password = cluster.password
    second.write_config()
    kept.cluster = second
    second.members.append(kept)
    docker("cp", second.config_file(), f"{kept.name}:{CONFIG}")
    docker("cp", second.config_file(), f"{CLIENT}:/tmp/{second.name}.json")
    watch = Stopwatch()
    for _ in range(2):
        add_member(second)
    primary = wait_until("the new cluster has one primary, followed by the other two", lambda: one_primary_followed(second), 120)
    check("recover: the survivor founds a new cluster with two new members; exactly one primary appears and the other two follow it", primary is not None, f"after {watch}")
    if not primary:
        return
    identity = place_doc(second, "identity.json") or {}
    old_identity, old_stopped = json.loads(read_store(cluster, f"{old_id}/identity.json") or "{}"), json.loads(read_store(cluster, f"{old_id}/stopped.json") or "{}")
    check("recover: the live folder of the same store holds a new identity whose FromCluster is the old cluster, beside the old cluster's folder, stopped here",
          bool(identity.get("Cluster")) and identity.get("Cluster") != old_id and identity.get("FromCluster") == old_id
          and second.place == cluster.place and old_identity.get("Cluster") == old_id and old_stopped.get("Cluster") == old_id,
          f"identity {identity.get('Cluster')}, from {identity.get('FromCluster')}, old {old_id}, stopped {old_stopped}")
    logs = {m.name: read_log(m).get("cluster") for m in second.members}
    check("recover: every member's log carries the new identity", set(logs.values()) == {identity.get("Cluster")}, ", ".join(f"{n} {c}" for n, c in logs.items()))
    synced = all([caught_up(m, primary) for m in second.members if m is not primary])
    on = {m: rows(m) for m in second.members}
    wrong = [f"{m.name}: {len(on[m] or ())} rows" for m in second.members if on[m] != source]
    check("recover: every member of the new cluster holds exactly the rows the survivor held", synced and not wrong,
          "; ".join(wrong) or f"{len(source)} rows")
    check_rule(primary, second.members, "recover")
    wrote = wait_until("a write is confirmed in the new cluster",
                       lambda: client_sql(second, f"INSERT INTO gate_writes VALUES ({RECOVER_ROW}) ON CONFLICT DO NOTHING")[0], 60)
    check("recover: writes resume in the new cluster", bool(wrote))
    if wrote:
        found = [m.name for m in second.members if m is not primary and caught_up(m, primary) and RECOVER_ROW not in (rows(m) or set())]
        check("recover: the new write reaches every member", not found, f"missing on {found}")

    again = next((m for m in lost if m in cluster.members), lost[0])
    docker("cp", second.config_file(), f"{again.name}:{CONFIG}")
    docker("start", again.name)
    say(f"recover: {again.name}, a member of the old cluster, is started again with the new config")
    foreign = wait_until(f"{again.name} reports its disk foreign", lambda: any(
        "the disk belongs to another cluster" in line for line in docker("logs", "--since", "60s", again.name, check=False).stderr.splitlines()), 45)
    replicas = member_sql(primary, "SELECT coalesce(string_agg(application_name, ','), '-') FROM pg_stat_replication")
    members, rule = read_log(primary).get("members", []), member_sql(primary, "SHOW synchronous_standby_names")
    check(f"recover: {again.name}, started again, reports its disk foreign", bool(foreign))
    check(f"recover: {again.name} never joins: it is no follower, no member and not in the commit rule",
          bool(replicas) and bool(members) and bool(rule) and again.identity not in replicas and again.identity not in members and again.identity not in rule,
          f"followers {replicas}, members {members}, rule {rule}")


# ---------------------------------------------------------------- a cluster that follows


SECOND_DB = "gate_two"


def second_database(cluster, label):
    """A second database admin makes, with a sequence-fed table, so a following carries more than one."""
    made = [(r[0] or "already exists" in r[2], r[1], r[2]) for r in [client_sql(cluster, f"CREATE DATABASE {SECOND_DB}", db="postgres")]]
    made += [client_sql(cluster, sql, db=SECOND_DB) for sql in ("CREATE TABLE IF NOT EXISTS gate_two_seq (n bigserial PRIMARY KEY, v int)",
                                                                 "INSERT INTO gate_two_seq (v) SELECT g FROM generate_series(1, 5) g")]
    return check(f"{label}: admin makes a second database with a sequence-fed table", all(ok for ok, _, _ in made),
                 "; ".join(first_line(err) for ok, _, err in made if not ok))


FOLLOWINGS_LEFT = ("SELECT (SELECT count(*) FROM pg_publication WHERE pubname LIKE 'mtr\\_%') || ' ' || "
                   "(SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE 'mtr\\_%') || ' ' || "
                   "(SELECT count(*) FROM pg_event_trigger WHERE evtname LIKE 'mtr\\_freeze%') || ' ' || "
                   "(SELECT count(*) FROM pg_namespace WHERE nspname = 'mtr')")


def scenario_follow(cluster, writer):
    """A second cluster, green, is built ahead from the first cluster's folder to follow it with its authority, password and place, while the client writes to the first.
    Refused before it claims while something cannot be carried; once it is gone it claims, asks for the slot and founds; the first cluster's schema frozen; green's failover keeps following, the first cluster's breaks it; unfollow ends it."""
    if not second_database(cluster, "follow"):
        return
    user, password = "gate_follow_user", secrets.token_urlsafe(12)
    made = [client_sql(cluster, sql) for sql in ("CREATE TABLE gate_nopk (n int)", "CREATE UNLOGGED TABLE gate_unlogged (n int PRIMARY KEY)", "SELECT lo_from_bytea(0, 'x')",
                                                 f"CREATE ROLE {user} LOGIN PASSWORD '{password}'")]
    if not check("follow: a table without a primary key, an unlogged table, a large object and a role admin made are on the first cluster", all(ok for ok, _, _ in made),
                 "; ".join(first_line(err) for ok, _, err in made if not ok)):
        return
    wait_shipped(cluster, the_primary(cluster), "the first cluster ships the log that made them, so green's check on its disks built ahead sees them")
    green = Cluster("green-follow", cluster.binaries, archive={"restoreFrom": [folder_url(cluster)]})
    green.config.update({"endpoint": cluster.name, "change": {"follows": cluster.name, "followsMembers": cluster.name}})
    green.write_config()
    green.authority, green.ca, green.password, green.controller = cluster.authority, cluster.ca, cluster.password, controller_tls(cluster)
    docker("cp", green.config_file(), f"{CLIENT}:/tmp/{green.name}.json")
    for _ in range(3):
        add_member(green)

    def refusal():
        for m in green.members:
            refused = (status_answer(green, m) or {}).get("Refused") or ""
            if all(part in refused for part in (f"tables without a primary key: {DB}.public.gate_nopk", f"unlogged tables: {DB}.public.gate_unlogged", "large objects: 1")):
                return refused
        return None
    refused = wait_until("green's members built ahead name what cannot be carried", refusal, 90)
    check("follow: green's refusal, on its disks built ahead, names the table without a primary key, the unlogged table and the large object", bool(refused), refused or "")
    claimed = claims_of(green)
    check("follow: green is refused before it claims: its store holds no founding claim", refused and not claimed, f"{claimed}")
    created, dropped = client_sql(cluster, "CREATE TABLE gate_probe (n int PRIMARY KEY)"), client_sql(cluster, "DROP TABLE gate_probe")
    check("follow: while green is refused, the first cluster still takes a CREATE TABLE from admin", created[0] and dropped[0], first_line(created[2] or dropped[2]))
    hold = hold_switch(cluster, green)
    for sql in ("DROP TABLE gate_nopk, gate_unlogged", "SELECT lo_unlink(oid) FROM pg_largeobject_metadata"):
        client_sql(cluster, sql)

    watch = Stopwatch()
    primary = wait_until("green is founded and has one primary, followed by the other two", lambda: founded_primary(green), 150)
    check("follow: once they are dropped green founds; one primary, followed by the other two", primary is not None, f"after {watch}")
    switch_held(cluster, hold, "follow")
    if not primary:
        return
    ok, _, err = client_sql(green, "SELECT 1", db="postgres")
    rc, _, user_err = psql_as(green.ca, primary.name, user, password=password)
    check("follow: admin and a role admin made cannot log in to green: every database is closed", not ok and CLOSED in err and rc != 0 and CLOSED in user_err,
          f"admin: {first_line(err)}; {user}: {first_line(user_err)}")
    ok, _, err = client_sql(cluster, "CREATE TABLE gate_frozen (n int PRIMARY KEY)", verbose=True)
    check("follow: on the first cluster CREATE TABLE from admin fails with MX001", not ok and "MX001" in err and "schema changes are frozen" in err, first_line(err))
    ok, _, err = client_sql(cluster, "CREATE DATABASE gate_frozen", db="postgres")
    check("follow: on the first cluster CREATE DATABASE from admin is refused while it is followed", not ok and "permission denied to create database" in err, first_line(err))
    ok, _, err = client_sql(cluster, "CREATE TEMP TABLE gate_temp (n int); CREATE INDEX IF NOT EXISTS gate_writes_n ON gate_writes (n)")
    check("follow: on the first cluster a temporary table and CREATE INDEX from admin pass", ok, first_line(err))
    ok, _, err = client_sql(cluster, "INSERT INTO gate_two_seq (v) SELECT g FROM generate_series(6, 10) g", db=SECOND_DB)
    check("follow: admin writes rows to the second database while green follows", ok, first_line(err))

    old_term = term_of(primary)
    docker("kill", primary.name)
    say(f"follow: killed green's primary {primary.name}")
    newer = wait_until("green has a new primary", lambda: next(iter([m for m in primaries(green) if m is not primary]), None), 60)
    check("follow: green votes in a new primary, in a higher term", newer is not None and term_of(newer) > old_term,
          f"{newer.name}, term {term_of(newer)} after {old_term}" if newer else "")
    if not newer:
        return
    docker("start", primary.name)
    since = time.monotonic()
    wait_until("writes go on on the first cluster", lambda: len(writer.confirmed_after(since)) >= 10, 30)
    writer.hold()
    confirmed = set(writer.confirmed)
    first = the_primary(cluster)
    same = wait_until("green holds every row of the first cluster", lambda: first and (g := rows(newer)) is not None and g == rows(first) and confirmed <= g, 30)
    counted = (member_sql(newer, "SELECT count(*) || ' ' || count(DISTINCT n) FROM gate_writes", db=DB) or "0 -1").split()
    two = [member_sql(m, "SELECT count(*) || ' ' || max(n) FROM gate_two_seq", db=SECOND_DB) for m in (first, newer)] if first else [None, None]
    check("follow: after green's failover its new primary keeps following; with writes held, every row confirmed on the first cluster is on green exactly once, and so are the rows of the second database",
          bool(same) and counted[0] == counted[1] and two[0] is not None and two[0] == two[1],
          f"{missing(confirmed, rows(newer))}, rows and distinct rows on green {' '.join(counted)}; the second database's rows and highest id {two}")
    writer.resume()

    blue, blue_term = the_primary(cluster), term_of(the_primary(cluster))
    killed_at = time.monotonic()
    docker("kill", blue.name)
    say(f"follow: killed the first cluster's primary {blue.name}")
    blue_new = failover(cluster, "follow", blue, blue_term, writer, killed_at)
    broken = wait_until("green says its following is broken", lambda: (status_answer(green, newer) or {}).get("Broken") or None, 45)
    check("follow: the first cluster's primary is killed, and green's Broken names the newer term",
          bool(broken) and f"newer than term {blue_term}" in broken, broken or "no Broken from green's primary")
    docker("start", blue.name)
    if not blue_new:
        return
    wait_until(f"{blue.name} follows {blue_new.name}", lambda: follows(blue, blue_new), 60)

    followers = (status_answer(cluster, blue_new) or {}).get("Followers") or []
    slot = followers[0]["Slot"] if followers else ""
    for m in green.members:
        docker("rm", "-f", "-v", m.name, check=False)
    say("follow: removed green's containers")
    yes = bool(slot) and take(cluster, "unfollow", slot, f"unfollow-{slot}", timeout=30)
    release_switch(cluster)
    left = {db: member_sql(blue_new, FOLLOWINGS_LEFT, db=db) for db in ("postgres", DB, SECOND_DB)}
    created = client_sql(cluster, "CREATE TABLE gate_after (n int PRIMARY KEY)")
    database = client_sql(cluster, "CREATE DATABASE gate_after", db="postgres")
    check("follow: with green removed, unfollow of the slot the first cluster lists gets the yes; its publications, slots and freezes are gone in every database, and CREATE TABLE and CREATE DATABASE pass",
          yes and set(left.values()) == {"0 0 0 0"} and created[0] and database[0],
          f"slot {slot or 'none listed'}, yes {yes}, publications slots triggers schemas left {left}, create table {first_line(created[2]) if not created[0] else 'passed'}, "
          f"create database {first_line(database[2]) if not database[0] else 'passed'}")


# ---------------------------------------------------------------- the switch


def hold_switch(cluster, green):
    """Started before green's members are added: the large object that holds green's switch back, made once green's primary subscribed and before it applies."""
    return common.holding_switch(lambda: list(green.members), member_sql, member_session, lambda sql: client_sql(cluster, sql), wait_until)


def switch_held(cluster, holding, label):
    thread, held = holding
    thread.join(300)
    made, why = held[0] if held else (False, "still waiting")
    ok, out, err = client_sql(cluster, "SELECT count(*) FROM pg_largeobject_metadata")
    check(f"{label}: the large object that holds the switch back was made once green's primary subscribed and before it applies", made and ok and out == "1", why if not made else first_line(err) if err else out)


def release_switch(cluster):
    client_sql(cluster, "SELECT lo_unlink(oid) FROM pg_largeobject_metadata")


def green_follows(cluster, label):
    """Green, built ahead from the first cluster's folder to follow it with its authority, password and place, as in follow, its switch held back by a large object; it and its one primary, or None."""
    green = Cluster(f"green-{label}", cluster.binaries, archive={"restoreFrom": [folder_url(cluster)]})
    green.config.update({"endpoint": cluster.config.get("endpoint", cluster.name), "change": {"follows": cluster.name, "followsMembers": cluster.name}})
    green.write_config()
    green.authority, green.ca, green.password, green.controller = cluster.authority, cluster.ca, cluster.password, controller_tls(cluster)
    docker("cp", green.config_file(), f"{CLIENT}:/tmp/{green.name}.json")
    hold = hold_switch(cluster, green)
    for _ in range(3):
        add_member(green)
    watch = Stopwatch()
    primary = wait_until("green is founded and has one primary, followed by the other two", lambda: founded_primary(green), 150)
    check(f"{label}: green follows the first cluster; one primary, followed by the other two", primary is not None, f"after {watch}")
    switch_held(cluster, hold, label)
    return green, primary


def reconfigure(cluster, **changes):
    """The config changed on every running member; a change to None removes the key."""
    for key, value in changes.items():
        if value is None:
            cluster.config.pop(key, None)
        else:
            cluster.config[key] = value
    cluster.write_config()
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(cluster.members) + 1) as ex:
        list(ex.map(lambda target: docker("cp", cluster.config_file(), target, check=False),
                    [f"{m.name}:{CONFIG}" for m in cluster.members] + [f"{CLIENT}:/tmp/{cluster.name}.json"]))
    say(f"{cluster.name}'s config: {', '.join(f'{k} {v}' for k, v in changes.items())}")


def primary_status(cluster):
    primary = the_primary(cluster)
    return (status_answer(cluster, primary) or {}) if primary else {}


def serves(cluster):
    return bool(primary_status(cluster).get("Serves"))


def primary_rows(cluster):
    primary = the_primary(cluster)
    return rows(primary) if primary else None


def counted_rows(cluster):
    """The rows and the distinct rows on the cluster's primary."""
    primary = the_primary(cluster)
    return ((member_sql(primary, "SELECT count(*) || ' ' || count(DISTINCT n) FROM gate_writes", db=DB) if primary else None) or "0 -1").split()


def write_stop(writer, since):
    times = sorted(t for t in list(writer.confirmed.values()) if t >= since)
    return max((b - a for a, b in zip(times, times[1:])), default=0)


def logged(member, line):
    return sum(line in text for text in docker("logs", member.name, check=False).stderr.splitlines())


def held_on(cluster, writer, label, why):
    """With writes held, every confirmed row is on the cluster's primary exactly once."""
    writer.hold()
    confirmed = set(writer.confirmed)
    on, counted = primary_rows(cluster), counted_rows(cluster)
    check(f"{label}: {why}; with writes held, every confirmed row is on {cluster.name} exactly once",
          on is not None and confirmed <= on and counted[0] == counted[1], f"{missing(confirmed, on)}, rows and distinct rows {' '.join(counted)}")
    writer.resume()


def stopped_here(cluster, label):
    """The first cluster stops at the switch: its folder holds its "stopped here" marker, naming it."""
    member = next((m for m in cluster.members if read_log(m).get("cluster")), None)
    folder = read_log(member).get("cluster") if member else None
    marker = folder and wait_until(f"{cluster.name}'s folder holds its stopped here marker", lambda: read_store(cluster, f"{folder}/stopped.json"), 60)
    check(f"{label}: {cluster.name} stops at the switch: its folder holds its \"stopped here\" marker, naming it",
          bool(marker) and json.loads(marker).get("Cluster") == folder, marker or f"no marker in {folder}")


def switched_to(old, new, writer, label, since, user, password):
    """The switch from old to new under load: new serves and old does not; old keeps admin and a role it made out; the role and the sequences of both databases are right on new; new's schema is not frozen."""
    up = wait_until(f"{new.name} serves and {old.name} does not", lambda: serves(new) and not serves(old), 90)
    check(f"{label}: {new.name} serves the endpoint, {old.name} does not", bool(up), f"after {time.monotonic() - since:.1f}s")
    if not up:
        return False
    moved = wait_until("the client writes to the cluster that serves", lambda: writer.cluster is new and len(writer.confirmed_after(time.monotonic() - 2)) >= 3, 30)
    info(f"{label}: writes not possible", f"{write_stop(writer, since):.1f}s, the longest wait between two confirmed writes around the switch" if moved else "the client never moved")
    old_primary, new_primary = the_primary(old), the_primary(new)
    if not check(f"{label}: each cluster has one primary", old_primary is not None and new_primary is not None):
        return False
    ok, _, err = client_sql(old, "SELECT 1", db="postgres")
    rc, _, user_err = psql_as(old.ca, old_primary.name, user, password=password)
    check(f"{label}: admin and a role it made are refused by {old.name} as closed", not ok and CLOSED in err and rc != 0 and CLOSED in user_err,
          f"admin: {first_line(err)}; {user}: {first_line(user_err)}")
    rc, out, err = psql_as(new.ca, new_primary.name, user, password=password, sql="SELECT rolcanlogin FROM pg_roles WHERE rolname = current_user")
    check(f"{label}: the role admin made logs in to {new.name} with its password, with its own login flag", rc == 0 and out == "t", f"rc {rc}, '{out}', {first_line(err)}")
    for db, table in ((DB, "gate_seq"), (SECOND_DB, "gate_two_seq")):
        highest = member_sql(old_primary, f"SELECT max(n) FROM {table}", db=db) or "0"
        ok, out, err = client_sql(new, f"INSERT INTO {table} (v) VALUES (0) RETURNING n", db=db)
        given = int(out.splitlines()[0]) if ok and out else 0
        check(f"{label}: the sequence-fed table of {db} goes on on {new.name} past the highest value of {old.name}", ok and given > int(highest),
              f"{new.name} gave {given}, {old.name}'s highest {highest}; {first_line(err) if not ok else ''}")
    ok, _, err = client_sql(new, "CREATE TABLE gate_after_switch (n int PRIMARY KEY)", verbose=True)
    check(f"{label}: on {new.name} CREATE TABLE from admin passes: the first cluster stopped and follows nothing, so no freeze remains", ok, first_line(err))
    return True


def scenario_switch(cluster, writer):
    """Green takes the endpoint by itself while the client writes, refused while a large object exists; the first cluster keeps admin out and stops at the switch; green takes over the sequences of both databases and the roles admin made."""
    if not second_database(cluster, "switch"):
        return
    made = [client_sql(cluster, sql) for sql in ("CREATE TABLE gate_seq (n bigserial PRIMARY KEY, v int)", "INSERT INTO gate_seq (v) SELECT g FROM generate_series(1, 5) g")]
    if not check("switch: a sequence-fed table is made on the first cluster", all(ok for ok, _, _ in made), "; ".join(first_line(err) for ok, _, err in made if not ok)):
        return
    green, primary = green_follows(cluster, "switch")
    if not primary:
        return
    writer.other = green
    user, password = "gate_blue_user", secrets.token_urlsafe(12)
    made = [client_sql(cluster, sql) for sql in (f"CREATE ROLE {user} LOGIN PASSWORD '{password}'", "INSERT INTO gate_seq (v) SELECT g FROM generate_series(1, 5) g")]
    made.append(client_sql(cluster, "INSERT INTO gate_two_seq (v) SELECT g FROM generate_series(6, 10) g", db=SECOND_DB))
    check("switch: a role admin made and sequence values of both databases are made on the first cluster while green follows", all(ok for ok, _, _ in made),
          "; ".join(first_line(err) for ok, _, err in made if not ok))
    refused = wait_until("green's primary says the switch is refused", lambda: "large objects: 1" in (primary_status(green).get("Refused") or "") or None, 45)
    check("switch: with a large object, green's Refused names large objects: 1", bool(refused) and serves(cluster) and not serves(green), primary_status(green).get("Refused") or "")
    since = time.monotonic()
    release_switch(cluster)
    if not switched_to(cluster, green, writer, "switch", since, user, password):
        return
    stopped_here(cluster, "switch")
    held_on(green, writer, "switch", "green took the endpoint under load")


def scenario_switchkill(cluster, writer):
    """The first cluster's primary killed once a majority holds the switch record, green's primary paused meanwhile: green opens on the new primary's yes, and the first cluster stops at the switch."""
    green, primary = green_follows(cluster, "switchkill")
    if not primary:
        return
    writer.other = green
    blue, blue_term = the_primary(cluster), term_of(the_primary(cluster))
    number = read_log(blue).get("number") or 0
    release_switch(cluster)

    def majority_switched():
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:
            logs = list(ex.map(read_log, cluster.members))
        return sum((log.get("number") or 0) > number for log in logs) >= 2
    held = wait_until("a majority of the first cluster's members hold the switch record", majority_switched, 60, every=0)
    paused = primary
    docker("pause", paused.name)
    docker("kill", blue.name)
    opened_before = logged(paused, "this cluster serves the endpoint") > 0
    say(f"switchkill: paused green's primary {paused.name}, killed the first cluster's primary {blue.name}")
    check("switchkill: a majority of the first cluster's members hold the switch record (readlog)", bool(held))
    info("switchkill: green had opened before the pause", str(opened_before))
    voted = wait_until("the first cluster has a new primary", lambda: next((m for m in primaries(cluster) if m is not blue), None), 60)
    check("switchkill: the first cluster votes in a new primary, in a higher term", voted is not None and term_of(voted) > blue_term,
          f"{voted.name}, term {term_of(voted)} after {blue_term}" if voted else "")
    docker("unpause", paused.name)
    docker("start", blue.name)
    resumed = time.monotonic()
    opened = wait_until("green serves", lambda: serves(green) and not serves(cluster), 90)
    check("switchkill: after the unpause green opens on the new primary's yes; the first cluster does not serve", bool(opened), f"after {time.monotonic() - resumed:.1f}s")
    if not opened:
        return
    wrote = wait_until("writes go on on green", lambda: writer.cluster is green and len(writer.confirmed_after(time.monotonic() - 2)) >= 3, 30)
    check("switchkill: the client's writes go on on green", bool(wrote))
    held_on(green, writer, "switchkill", "the first cluster's primary lost after its record")
    stopped_here(cluster, "switchkill")


def scenario_switchopen(cluster, writer):
    """(c) Green's primary killed as soon as the first cluster's record is confirmed: the new primary opens. (d) Green's primary killed after it serves: a new one serves and nothing is lost."""
    green, primary = green_follows(cluster, "switchopen")
    if not primary:
        return
    writer.other = green
    blue = the_primary(cluster)
    release_switch(cluster)
    confirmed = wait_until("the first cluster's switch record is confirmed", lambda: "handed to" in ((status_answer(cluster, blue) or {}).get("Switch") or "") or None, 60, every=0)
    g = primary
    docker("kill", g.name)
    killed_at = time.monotonic()
    say(f"switchopen: killed green's primary {g.name}")
    check("switchopen: the first cluster's switch record is confirmed", bool(confirmed))
    opened = wait_until("green's new primary opens", lambda: (p := the_primary(green)) is not None and p is not g and serves(green), 90)
    check("switchopen: green's primary is killed as soon as the first cluster's record is confirmed, and its new primary opens", bool(opened),
          f"after {time.monotonic() - killed_at:.1f}s")
    docker("start", g.name)
    if not opened:
        return
    wrote = wait_until("writes go on on green", lambda: writer.cluster is green and len(writer.confirmed_after(killed_at)) >= 3, 30)
    check("switchopen: the client's writes go on on green", bool(wrote))
    held_on(green, writer, "switchopen", "green's primary lost after the record")

    g = the_primary(green)
    docker("kill", g.name)
    killed_at = time.monotonic()
    say(f"switchopen: killed green's primary {g.name}, which serves")
    again = wait_until("green serves again", lambda: (p := the_primary(green)) is not None and p is not g and serves(green), 60)
    wrote = again and wait_until("writes go on on green", lambda: len(writer.confirmed_after(killed_at)) >= 3, 30)
    check("switchopen: green's primary is killed after it serves; a new one serves and writes go on", bool(again) and bool(wrote))
    held_on(green, writer, "switchopen", "green's primary lost after it serves")
    docker("start", g.name)


# ---------------------------------------------------------------- a read replica in another region


def add_replica(cluster):
    """A read replica of the cluster's endpoint in an install of its own, as another region runs it: its own container and config, a certificate named replica-0 of the install's own authority, and its Postgres's certificate of the cluster's authority, which may only serve, as cert-manager gives it from the home issuer; the write name is never reached here."""
    install = PREFIX + "eu"
    endpoint = cluster.config.get("endpoint", cluster.name)
    config = {"name": install, "members": install, "archive": {"store": cluster.place, "key": "gate-key", "credentials": "gate-s3"},
              "app": {"passwordSecret": PASSWORD_SECRET}, "certificates": {"issuer": {"name": ISSUER}},
              "replica": {"endpoint": endpoint, "writeName": f"{endpoint}.home", "instances": 1}}
    r = Member(cluster)
    script = f"until [ -e {READY} ]; do sleep 0.2; done; echo $$ > {PIDFILE}; exec {agent_command(r)} -replica-certificate {REPLICA_CERTIFICATE_DIR}"
    docker("create", "--init", *owned(), "--name", r.name, "--network", NETWORK, "--ip", r.ip, "--network-alias", install,
           "--user", "postgres", "--entrypoint", "sh", IMAGE, "-c", script)
    everyone.append(r)
    docker("cp", os.path.join(cluster.binaries, "matriarch"), f"{r.name}:{AGENT}")
    docker("cp", os.path.join(cluster.binaries, "readlog"), f"{r.name}:{READLOG}")
    docker("start", r.name)
    write_replica_config(r, config)
    lay_down(r, "replica-0", install)
    certificate = issue(cluster.authority, "replica-certificate", "replica", endpoint, [r.name, cluster.name], serves_only=True)
    lay_certificate(r, certificate, REPLICA_CERTIFICATE_DIR)
    in_container(r.name, f"touch {READY}")
    r.identity = wait_until(f"{r.name} has an identity", lambda: member_file(r).get("id"), 15)
    say(f"{r.name} at {r.ip} is read replica {r.identity} in the install {install}")
    return r, config, certificate


def write_replica_config(replica, config):
    path = os.path.join(replica.cluster.binaries, config["name"] + ".json")
    with open(path, "w") as f:
        json.dump(config, f)
    os.chmod(path, 0o644)
    docker("cp", path, f"{replica.name}:{CONFIG}")


def replica_read(cluster, replica, sql):
    """One connection as admin to the replica's own read door; None when it is not served."""
    conn = (f"host={replica.name} port={READ_DOOR} user={ADMIN} dbname={DB} password={cluster.password} "
            f"sslmode=verify-full sslrootcert={cluster.ca} connect_timeout=2")
    p = docker("exec", CLIENT, "timeout", "8", "psql", conn, "-XAtq", "-c", sql, timeout=13, check=False)
    return p.stdout.strip() if p.returncode == 0 else None


def scenario_replica(cluster, writer):
    replica, config, certificate = add_replica(cluster)
    asker = types.SimpleNamespace(name=config["name"], ca=f"{PKI}/{config['name']}/authority/ca.crt", controller=issue(config["name"], "controller", "controller", config["replica"]["endpoint"]))
    status = lambda: peers_exchange(asker, replica, "status_request", {}) or {}
    serves = lambda: (status().get("Status") or {}).get("ServesReads")
    reached = lambda primary: member_sql(primary, f"SELECT count(*) FROM pg_stat_activity WHERE client_addr = '{replica.ip}'")
    filled = wait_until("the read replica fills from the store and replays the cluster's log", lambda: (status().get("Status") or {}).get("Cluster"), 120)
    primary = the_primary(cluster)
    senders = member_sql(primary, "SELECT count(*) FROM pg_stat_replication") if primary else None
    check("replica: the read replica fills from the store and replays the cluster's log from there; the primary has no connection from it and streams only to the members",
          bool(filled) and bool(primary) and reached(primary) == "0" and senders == str(len(cluster.members) - 1),
          f"cluster {filled}, connections from it {reached(primary) if primary else 'no primary'}, senders {senders}")
    if not primary:
        return
    check_rule(primary, cluster.members, "replica: outside the cluster")
    fresh = wait_until("the read replica serves reads", serves, 60)
    confirmed = set(writer.confirmed)
    held = wait_until("the read replica holds every confirmed write", lambda: confirmed <= (rows(replica) or set()), 60)
    door = replica_read(cluster, replica, "SELECT pg_is_in_recovery()")
    check("replica: it judges itself fresh against what the store holds, holds every write confirmed before, and its read door serves its own Postgres",
          bool(fresh and held) and door == "t", f"lag {status().get('Lag')} µs, door {door}, missing {sorted(confirmed - (rows(replica) or set()))[:10]}")
    runs = lambda answer: {name: int(value) for name, value in ((answer or {}).get("Matched") or {}).items()}
    mine, theirs = runs(status()), runs(status_answer(cluster, primary))
    check("replica: it runs each setting a standby must match at least as high as the primary", bool(theirs) and all(mine.get(n, -1) >= v for n, v in theirs.items()),
          f"replica {mine}, primary {theirs}")
    rc, out, err = psql_as(cluster.ca, primary.name, "matriarch", sql="IDENTIFY_SYSTEM", replication=True, cert=certificate)
    check("replica: a replication connection with the read replica's certificate is refused by the primary", rc != 0 and not out, f"rc {rc}, out '{out[:60]}', '{first_line(err)}'")

    docker("stop", S3)
    say("stopped the S3 server")
    dark = wait_until("the read replica stops serving reads", lambda: serves() is False, 30)
    door = replica_read(cluster, replica, "SELECT 1")
    check("replica: with the store stopped it cannot tell how far behind it is, stops serving reads, and its read door serves nothing",
          bool(dark) and door is None, f"lag {status().get('Lag')} µs, door {door}")
    docker("start", S3)
    say("started the S3 server again")
    confirmed = set(writer.confirmed)
    back = wait_until("the read replica serves reads again", serves, 60)
    caught = wait_until("it holds every write confirmed while the store was stopped", lambda: confirmed <= (rows(replica) or set()), 90)
    check("replica: with the store back it catches up from it and serves reads again", bool(back and caught) and reached(primary) == "0",
          f"{len(confirmed)} confirmed, missing {sorted(confirmed - (rows(replica) or set()))[:10]}, lag {status().get('Lag')} µs")


# ---------------------------------------------------------------- one instance


def standin_flush(member):
    """How far Matriarch's stand-in told Postgres the log is held, as the one synchronous standby; None when it is not streaming as one."""
    out = member_sql(member, "SELECT flush_lsn FROM pg_stat_replication WHERE application_name = 'store' AND sync_state = 'sync'")
    return lsn(out) if out else None


def held_by_store(one, member, label):
    """The stand-in never reports a position the store does not hold: its flush, read first, is at most the shipped end read after it."""
    flushed = standin_flush(member)
    end = shipped_end(one)
    check(f"single: {label}: the stand-in reports no log the store does not hold", flushed is not None and flushed <= end,
          f"stand-in at {flushed or 0:X}, the store holds to {end:X}")


def single_serves(one, member, why, timeout):
    return wait_until(why, lambda: running(member) and client_sql(one, "SELECT pg_is_in_recovery()", db="postgres")[1] == "f", timeout)


def scenario_single(cluster, writer):
    """One instance on a folder of its own: a commit gets its yes only once the store holds its log, it waits while S3 is down, the instance restarts on its disk, and with the disk gone it is restored from the store with every confirmed write."""
    one = Cluster("one", cluster.binaries, members=1)
    docker("cp", one.config_file(), f"{CLIENT}:/tmp/{one.name}.json")
    m = add_member(one)
    served = single_serves(one, m, "the one instance serves writes", 120)
    rule, standin = member_sql(m, "SHOW synchronous_standby_names"), standin_flush(m)
    check("single: one empty instance founds the cluster and serves writes; the commit rule names the store and Matriarch's stand-in is its synchronous standby",
          bool(served) and rule == "store" and standin is not None, f"rule {rule}, stand-in at {standin or 0:X}")
    if not served:
        return
    ok = wait_until("admin creates the database gate", lambda: (r := client_sql(one, f"CREATE DATABASE {DB}", db="postgres"))[0] or "already exists" in r[2], 30)
    ok = ok and wait_until("the table is created", lambda: client_sql(one, "CREATE TABLE IF NOT EXISTS gate_writes (n int PRIMARY KEY)")[0], 30)
    w = Writer(one)
    w.start()
    got = wait_until("confirmed writes on one instance", lambda: len(w.confirmed) >= 10, 30)
    check("single: the client's writes are confirmed through the write door", bool(ok and got), f"{len(w.confirmed)} confirmed")
    reads = client_sql(one, "SELECT pg_is_in_recovery()", read=True)[1]
    check("single: the read door reaches the one instance", reads == "f", f"in recovery: {reads}")
    held_by_store(one, m, "while writing")

    w.hold()
    docker("stop", S3)
    stopped_at = time.monotonic()
    say("stopped the S3 server")
    pending = {}
    commit = threading.Thread(target=lambda: pending.update(r=client_sql(one, "INSERT INTO gate_writes VALUES (-1)", timeout=90)), daemon=True)
    commit.start()
    commit.join(6)
    waits = commit.is_alive()
    check("single: with S3 down a commit waits for the store", waits, "" if waits else f"returned {pending.get('r')}")
    docker("start", S3)
    say("started the S3 server again")
    commit.join(60)
    yes = not commit.is_alive() and pending.get("r", (False,))[0]
    check("single: once S3 is back the waiting commit gets its yes", bool(yes), f"after {time.monotonic() - stopped_at:.1f}s" if yes else f"{pending.get('r')}")
    if yes:
        w.confirmed[-1] = time.monotonic()
    w.resume()
    going = wait_until("writes confirmed after S3 returns", lambda: len(w.confirmed_after(time.monotonic() - 1)) >= 1, 30)
    check("single: writes are confirmed again after S3 returns", bool(going))
    held_by_store(one, m, "after S3 returns")

    number = history_number(m)
    killed_at = time.monotonic()
    docker("kill", m.name)
    say(f"killed the one instance {m.name}")
    time.sleep(1)
    docker("start", m.name)
    back = single_serves(one, m, "the one instance restarts on its disk", 60)
    w.hold()
    confirmed, present = set(w.confirmed), rows(m)
    again = history_number(m)
    check("single: killed, it restarts on its disk on its own history and holds every confirmed write", bool(back) and present is not None and confirmed <= present and again == number,
          f"history {number} then {again}, {missing(confirmed, present)}, back after {time.monotonic() - killed_at:.1f}s")
    w.resume()
    wait_until("writes confirmed after the restart", lambda: len(w.confirmed_after(time.monotonic() - 1)) >= 3, 30)

    w.hold()
    confirmed = set(w.confirmed)
    number = history_number(m)
    lost_at = time.monotonic()
    docker("rm", "-f", "-v", m.name)
    one.members.remove(m)
    say(f"{m.name} and its disk are gone")
    new = add_member(one)
    restored = single_serves(one, new, "the new instance is restored from the store and serves", 120)
    present, again = rows(new), history_number(new)
    check("single: with the disk gone it is restored from the store onto the next history number with every confirmed write",
          bool(restored) and present is not None and confirmed <= present and again is not None and number is not None and again > number,
          f"history {number} then {again}, {missing(confirmed, present)}, serving after {time.monotonic() - lost_at:.1f}s")
    w.resume()
    resumed = wait_until("writes confirmed after the restore", lambda: len(w.confirmed_after(time.monotonic() - 1)) >= 3, 30)
    check("single: writes are confirmed again after the restore", bool(resumed))
    held_by_store(one, new, "after the restore")
    w.stop.set()


# ---------------------------------------------------------------- cleanup


def agent_warnings():
    for m in everyone:
        logs = docker("logs", m.name, check=False).stderr.splitlines()
        noted = [line for line in logs if '"level":"WARN"' in line or '"level":"ERROR"' in line]
        print(f"---- {m.name}: {len(noted)} agent warnings", *noted[-12:], sep="\n")


STATE = [("role, receive and replay positions", "SELECT pg_is_in_recovery(), pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn(), pg_postmaster_start_time()"),
         ("primary_conninfo", "SHOW primary_conninfo"),
         ("wal receiver", "SELECT status, sender_host, written_lsn, flushed_lsn, latest_end_lsn, last_msg_receipt_time FROM pg_stat_wal_receiver"),
         ("walsenders", "SELECT application_name, state, sync_state, sent_lsn, replay_lsn, s.ssl, s.client_dn FROM pg_stat_replication r LEFT JOIN pg_stat_ssl s USING (pid)"),
         ("the commit rule", "SHOW synchronous_standby_names")]


def dump_logs():
    for m in everyone:
        if docker("ps", "-a", "-q", "--filter", f"name=^{m.name}$").stdout.strip() == "":
            continue
        up = running(m)
        print(f"==== {m.name} at {m.ip} in {m.cluster.name}, running {up}", flush=True)
        if up:
            print(f"---- {m.name} member file", json.dumps(member_file(m)), sep="\n")
            print(f"---- {m.name} readlog", json.dumps(read_log(m)), sep="\n")
            script = "; ".join(f"echo '-- {label}'; timeout 5 {BIN}/psql -h {DATA} -U postgres -d postgres -XAtq -c {quote(sql)} 2>&1" for label, sql in STATE)
            print(f"---- {m.name} state", in_container(m.name, script, check=False, timeout=40).stdout, sep="\n")
        logs = docker("logs", "--tail", "400", m.name, check=False).stderr.splitlines()
        print(f"---- {m.name} last 40 agent lines", *logs[-40:], sep="\n")
        if up:
            print(f"---- {m.name} postgres.log", in_container(m.name, f"tail -n 15 {DATA}/postgres.log", check=False).stdout, sep="\n")
            print(f"---- {m.name} pg_wal", in_container(m.name, f"ls {PGDATA}/pg_wal | tail -n 12", check=False).stdout, sep="\n")
            in_container(m.name, f"kill -QUIT $(cat {PIDFILE})", check=False)
            time.sleep(0.5)
            stacks = [line for line in docker("logs", "--tail", "3000", m.name, check=False).stderr.splitlines()
                      if "matriarch/internal" in line or line.startswith("goroutine ")]
            print(f"---- {m.name} agent goroutines", *stacks[-60:], sep="\n")


def clean_up(binaries):
    names = subprocess.run(["docker", "ps", "-a", "--filter", f"label={common.OWNER}={common.owner()}", "--format", "{{.Names}}"],
                           capture_output=True, text=True).stdout.split()
    if names:
        subprocess.run(["docker", "rm", "-f", "-v", *names], capture_output=True)
    subprocess.run(["docker", "network", "rm", NETWORK], capture_output=True)
    shutil.rmtree(binaries, ignore_errors=True)


def interrupted(*_):
    raise KeyboardInterrupt


def main():
    chosen = sys.argv[1:] or FIRST_RUN
    unknown = [s for s in chosen if s not in SCENARIOS]
    if unknown:
        sys.exit(f"unknown scenario {', '.join(unknown)}; choose from {', '.join(SCENARIOS)}")
    if subprocess.run(["docker", "info"], capture_output=True).returncode != 0:
        subprocess.run(["orbctl", "start"], check=True)
    signal.signal(signal.SIGTERM, interrupted)
    binaries = tempfile.mkdtemp(prefix=PREFIX)
    started = time.monotonic()
    failed = False
    timings = []
    try:
        os.chdir(REPO)
        remove_leftovers()
        find_bin()
        build_binaries(binaries)
        create_network()
        start_s3()
        start_client(binaries)
        watch = Stopwatch()
        cluster, writer = day_one(binaries)
        timings.append(("dayone", str(watch)))
        if cluster:
            for name in [s for s in SCENARIOS if s in chosen and s != "dayone"]:
                watch = Stopwatch()
                say(f"---- {name}")
                globals()[f"scenario_{name}"](writer.cluster, writer)
                timings.append((name, str(watch)))
            writer.stop.set()
            info("why writes were not confirmed", "; ".join(f"{count}x {why}" for why, count in sorted(writer.why.items(), key=lambda x: -x[1])))
    except KeyboardInterrupt:
        say("interrupted")
        failed = True
    except Exception as e:
        say(f"error: {e!r}")
        failed = True
    finally:
        try:
            agent_warnings()
            if failed or not all(results):
                dump_logs()
        finally:
            clean_up(binaries)
    for name, took in timings:
        print(f"TIME  {name}  {took}")
    failed = failed or not results or not all(results)
    say(f"{'FAILED' if failed else 'PASSED'}: {results.count(True)} passed, {results.count(False)} failed, {time.monotonic() - started:.0f}s")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
