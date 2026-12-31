#!/usr/bin/env python3
"""The Kubernetes gate on k3d, run from the repository root: python3 -B gate/kubernetes.py [--keep] [dayone SCENARIO...]

Scenarios are in SCENARIOS; no names runs RUN_A. Needs docker, mise, kubectl and helm. --keep leaves the cluster and its kubeconfig.
"""

import base64
import concurrent.futures
import contextlib
import hashlib
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import secrets
import tempfile
import threading
import time
import urllib.parse

import common
import gate as g

from gate import Stopwatch, info, say, wait_until

CLUSTER = f"mtrgate-{g.RUN}"
K3D = ["mise", "x", "k3d@5.9.0", "--", "k3d"]
K3S_IMAGE = "rancher/k3s:v1.35.12-k3s1"
SERVER = f"k3d-{CLUSTER}-server-0"
NODES = [f"k3d-{CLUSTER}-agent-{i}" for i in range(3)]
TAINT = "matriarch-gate/control-plane=true:NoExecute"
STORAGE = "/var/lib/rancher/k3s/storage"
IMAGE = f"matriarch:gate-{g.RUN}"
IMAGE2 = f"{IMAGE}-2"
IMAGE_MUTE = f"{IMAGE}-mute"
BROKEN_IMAGE = "localhost:1/none:1"
SHAPE = "matriarch.io/shape"
IMAGES = [g.IMAGE, g.S3_IMAGE]
OLD_IMAGE = "postgres:18"
RELEASED = "ghcr.io/moyilmaz6/matriarch:0.2.6"
NS = "mtrgate"
NAME = "db"
CREDENTIALS = "s3-credentials"
KEY_SECRET = "archive-key"
S3_PORT = 7070
METRICS_PORT = 9090
OPERATOR_NS = "matriarch-system"
RELEASE = "matriarch"
CERT_MANAGER_VERSION = "v1.21.3"
CERT_MANAGER_CHART = "oci://quay.io/jetstack/charts/cert-manager"
PASSWORD_SECRET = "gate-password"
PASSWORD = secrets.token_urlsafe(18)
ISSUER = "gate-ca"
CA_SECRET = "gate-ca"
SELF_SIGNED = "gate-selfsigned"
CLIENT = "client"
DATA = "/var/lib/matriarch"
PGDATA = DATA + "/pgdata"
BIN = ""
POD_PREFIX = f"{NAME}-slot-"
RUN_A = ["dayone", "standby", "ended", "primary", "wipe", "resize", "renew", "hung", "outage"]
SCENARIOS = RUN_A + ["silent", "badday", "roll", "trial", "exits", "rebuild", "replica", "upgrade", "moves", "rotate", "single", "cancel", "unheard", "gone", "later", "twice"]
REPLACE_AFTER = 30
CANCEL_WITHIN = 40
ROTATE_ARCHIVE = {"copyEvery": "20s", "keep": "20s"}
POSTGRES = {"cpu": "1", "memory": "512Mi"}
APP_SECRET = f"{NAME}-app"
URI_FILE = f"{g.APP_DIR}/uri"
READ_URI_FILE = f"{g.APP_DIR}/read-uri"
WRITE_SERVICE = NAME
READ_SERVICE = f"{NAME}-read"
WRITERS_SERVICE = f"{NAME}-writers"
READERS_SERVICE = f"{NAME}-readers"

work = ""
kubeconfig = ""
operator_image = ""
config = {}
api_down = False
run_b = False
run_rotate = False
run_upgrade = False
run_cancel = False
run_unheard = False
node_of = {}


def k3d(*args, timeout=150, check=True):
    return g.run([*K3D, *args], timeout=timeout, check=check)


def kubectl(*args, timeout=30, input=None, check=True, namespaced=True, ns=NS):
    base = ["kubectl", "--kubeconfig", kubeconfig, *(["-n", ns] if namespaced else [])]
    return g.run([*base, *args], timeout=timeout, input=input, check=check)


def pool(fn, items):
    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(items))) as ex:
        return list(ex.map(fn, items))


def nothing(argv):
    return subprocess.CompletedProcess(argv, 1, "", "no running container")


def pod_exec(pod, argv, container="postgres", timeout=15, input=None, ns=NS):
    if not api_down:
        flags = ["-i"] if input is not None else []
        return kubectl("exec", *flags, "-c", container, pod, "--", *argv, timeout=timeout, check=False, input=input, ns=ns)
    node = node_of[pod]
    ids = g.run(["docker", "exec", node, "crictl", "ps", "-q", "--state", "running", "--label", f"io.kubernetes.pod.name={pod}",
                 "--label", f"io.kubernetes.container.name={container}"], timeout=10, check=False).stdout.split()
    if not ids:
        return nothing(argv)
    return g.run(["docker", "exec", node, "crictl", "exec", ids[0], *argv], timeout=timeout, check=False)


def program(name):
    return f"{BIN}/{name}" if BIN else name


def pod_sql(pod, sql, timeout=5, db="postgres", ns=NS):
    p = pod_exec(pod, ["timeout", str(timeout), program("psql"), "-h", DATA, "-U", "postgres", "-d", db, "-XAtq", "-c", sql], timeout=timeout + 8, ns=ns)
    return p.stdout.strip() if p.returncode == 0 else None


def pod_session(pod, ns=NS):
    return subprocess.Popen(["kubectl", "--kubeconfig", kubeconfig, "-n", ns, "exec", "-i", "-c", "postgres", pod, "--",
                             program("psql"), "-h", DATA, "-U", "postgres", "-d", "postgres", "-XAtq"],
                            stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, text=True)


def pods_of(component, name=NAME, ns=NS, of="cluster"):
    p = kubectl("get", "pods", "-l", f"matriarch.io/{of}={name},matriarch.io/component={component}", "-o", "json", check=False, ns=ns)
    if p.returncode != 0:
        return []
    return [i for i in json.loads(p.stdout)["items"] if not i["metadata"].get("deletionTimestamp")]


def member_pods(name=NAME):
    return pods_of("member", name)


def from_environment():
    p = kubectl("get", "pods", "-l", f"matriarch.io/cluster={NAME}", "-o", "json", check=False)
    found = []
    for pod in json.loads(p.stdout)["items"] if p.returncode == 0 else []:
        for c in pod["spec"].get("initContainers", []) + pod["spec"]["containers"]:
            refs = [e["name"] for e in c.get("env", []) if any(k in e.get("valueFrom", {}) for k in ("secretKeyRef", "configMapKeyRef"))]
            if c.get("envFrom") or refs:
                found.append(f"{pod['metadata']['name']}/{c['name']}")
    return found


def pod_info(name, cluster=NAME):
    for p in member_pods(cluster):
        if p["metadata"]["name"] == name:
            claim = next((v["persistentVolumeClaim"]["claimName"] for v in p["spec"]["volumes"] if "persistentVolumeClaim" in v), "")
            box = next((c for c in p["status"].get("containerStatuses", []) if c["name"] == "postgres"), {})
            return {"name": name, "uid": p["metadata"]["uid"], "container": box.get("containerID", ""), "restarts": box.get("restartCount"), "node": p["spec"].get("nodeName", ""), "claim": claim, "ip": p["status"].get("podIP", ""),
                    "running": p["status"].get("phase") == "Running"}
    return None


def live_names(name=NAME):
    if api_down:
        return sorted(n for n in node_of if n.startswith(POD_PREFIX))
    return sorted(p["metadata"]["name"] for p in member_pods(name) if p["status"].get("phase") == "Running")


def claims(component="member", name=NAME):
    p = kubectl("get", "pvc", "-l", f"matriarch.io/cluster={name},matriarch.io/component={component}", "-o", "json", check=False)
    return [i["metadata"]["name"] for i in json.loads(p.stdout)["items"]] if p.returncode == 0 else []


def member_file(pod):
    return common.member_file(pod_exec(pod, ["cat", f"{DATA}/member"]))


def identity(pod):
    return member_file(pod).get("id")


def term_of(pod):
    return member_file(pod).get("vote", {}).get("Term", 0)


def is_primary(pod):
    return pod_sql(pod, "SELECT NOT pg_is_in_recovery()") == "t"


def primaries(names=None):
    names = names or live_names()
    return [n for n, up in zip(names, pool(is_primary, names)) if up]


def rule_ids(primary):
    return re.findall(r'"([^"]+)"', pod_sql(primary, "SHOW synchronous_standby_names") or "")


def rule_of(primary):
    return common.rule_of(pod_sql, primary)


ACTING = ("removing ", "erasing ", "retiring ", "cutting off ", "setting aside ", "clearing ", "stopping ", "handing over ", "adding a disk", "starting the pod")


def housekeeping_idle(name):
    doc = report_doc(report(name))
    return not doc or not (str(doc.get("doing", "")).startswith(ACTING) or doc.get("seated"))


def settled(count, name=NAME, but=None):
    names = [n for n in live_names(name) if n != but]
    if len(names) != count:
        return None
    found = primaries(names)
    if len(found) != 1 or not housekeeping_idle(name):
        return None
    return found[0] if pod_sql(found[0], "SELECT count(*) FROM pg_stat_replication WHERE state = 'streaming' AND application_name NOT LIKE 'follower:%'") == str(count - 1) else None


def a_standby(count=3):
    primary = settled(count)
    return primary, [n for n in live_names() if n != primary][-1]


def rows(pod):
    return common.rows(pod_sql, pod)


def client_lines(name):
    p = pod_exec(CLIENT, ["cat", f"/tmp/{name}"], container=CLIENT)
    return None if p.returncode != 0 else [line.split(None, 2) for line in p.stdout.splitlines() if line.strip()]


def confirmed():
    return {int(n): float(t) for n, t, *_ in client_lines("confirmed") or []}


def hold():
    pod_exec(CLIENT, ["touch", "/tmp/hold"], container=CLIENT)
    return wait_until("the client is idle", lambda: pod_exec(CLIENT, ["test", "-e", "/tmp/idle"], container=CLIENT).returncode == 0, 30)


def resume():
    pod_exec(CLIENT, ["rm", "-f", "/tmp/hold"], container=CLIENT)


def longest_gap(since):
    times = sorted(confirmed().values())
    times = [t for t in times if t >= since]
    return max((b - a for a, b in zip(times, times[1:])), default=0)


def writes_resume(why, after, timeout=60):
    return wait_until(f"{why}: writes are confirmed again", lambda: sum(t > after for t in confirmed().values()) >= 3, timeout)


def hold_confirmed(why, count, but=None):
    hold()
    try:
        done = set(confirmed())
        primary = wait_until("one primary, followed by the others", lambda: settled(count, but=but), 60)
        if not primary:
            return g.check(f"{why}: one primary, followed by every member", False)
        target = pod_sql(primary, "SELECT pg_current_wal_lsn()")
        names = [n for n in live_names() if n != but]
        caught = [bool(target) and bool(wait_until(f"{n} catches up", lambda n=n: (r := pod_sql(n, "SELECT pg_last_wal_replay_lsn()")) and g.lsn(r) >= g.lsn(target), 30))
                  for n in names if n != primary]
        on = dict(zip(names, pool(rows, names)))
        bad = [f"{n}: {g.missing(done, on[n])}" for n in names if on[n] is None or not done <= on[n]]
        return g.check(f"{why}: every confirmed write is on each of the {count} members", bool(done) and all(caught) and not bad,
                       "; ".join(bad) or f"{len(done)} confirmed")
    finally:
        resume()


WRITER = r'''
gate() { sed 's#/postgres?#/gate?#' /etc/matriarch/app/uri; }
until out=$(psql "$(cat /etc/matriarch/app/uri)" -XAtq -c "CREATE DATABASE gate" 2>&1) || [[ "$out" == *"already exists"* ]]; do sleep 1; done
until psql "$(gate)" -XAtq -c "CREATE TABLE IF NOT EXISTS gate_writes (n int PRIMARY KEY)" >/dev/null 2>&1; do sleep 1; done
n=0
while true; do
  if [ -e /tmp/hold ]; then touch /tmp/idle; sleep 0.1; continue; fi
  rm -f /tmp/idle
  CONN=$(gate)
  n=$((n+1))
  out=$(timeout 8 psql "$CONN" -XAtq -c "INSERT INTO gate_writes VALUES ($n)" 2>&1)
  if [ $? -eq 0 ] && [[ "$out" != *WARNING* ]]; then
    echo "$n $(date +%s.%N)" >> /tmp/confirmed
  else
    echo "$n $(date +%s.%N) ${out%%$'\n'*}" >> /tmp/unknown
    sleep 0.2
  fi
done
'''


def slot_name(slot):
    return f"slot-{slot}.{NAME}-members.{NS}.svc.cluster.local"


def slot_of(pod):
    return int(pod.rsplit("-", 1)[1])


def secret(name, ns=NS):
    p = kubectl("get", "secret", name, "-o", "json", check=False, ns=ns)
    if p.returncode != 0:
        return None
    return {k: base64.b64decode(v).decode() for k, v in (json.loads(p.stdout).get("data") or {}).items()}


def expected_uris(password):
    pw = urllib.parse.quote(password, safe="")
    tail = f"sslmode=verify-full&sslrootcert={g.APP_DIR}/ca.crt"
    return (f"postgresql://admin:{pw}@{WRITE_SERVICE}:5432/postgres?target_session_attrs=read-write&connect_timeout=2&{tail}",
            f"postgresql://admin:{pw}@{READ_SERVICE}:5432/postgres?connect_timeout=2&{tail}")


def in_client(argv, timeout):
    return pod_exec(CLIENT, argv, container=CLIENT, timeout=timeout + 8)


def client_psql(uri_file, sql, timeout=10, verbose=False, db=common.DB):
    flags = "-v VERBOSITY=verbose " if verbose else ""
    to = g.quote(f"s#/postgres?#/{db}?#")
    p = in_client(["sh", "-c", f'timeout {timeout} psql "$(sed {to} {uri_file})" -XAtq {flags}-c {g.quote(sql)}'], timeout)
    return p.returncode == 0, p.stdout.strip(), p.stderr.strip()


def read_answers(count=40, client=in_client, sql="SELECT pg_is_in_recovery() || ' ' || host(inet_server_addr())", db="postgres"):
    script = f'uri=$(sed "s#/postgres?#/{db}?#" {READ_URI_FILE}); seq {count} | xargs -P 8 -I{{}} timeout 10 psql "$uri" -XAtq -c "{sql}" 2>&1'
    return client(["bash", "-c", script], 2 * count).stdout.splitlines()


def check_read_name(what, pods, timeout=60, also=()):
    seen = {}

    def served():
        want, may = ({f"true {(pod_info(n) or {}).get('ip')}" for n in names} for names in (pods, also))
        answers = read_answers()
        seen.clear()
        for answer in answers:
            seen[answer[:100]] = seen.get(answer[:100], 0) + 1
        return len(answers) == 40 and want <= set(seen) <= want | may
    ok = bool(pods) and wait_until(f"the read name reaches {sorted(pods)} and no other member", served, timeout)
    return g.check(what, bool(ok), f"wanted {sorted(pods)}, the last 40 answered {seen}")


def build_and_save(into):
    g.docker("buildx", "build", "--load", "--provenance=false", "-t", IMAGE, ".", timeout=900)
    g.docker("save", "-o", os.path.join(into, "images.tar"), IMAGE, *IMAGES, timeout=300)
    say(f"built {IMAGE} and saved {len(IMAGES) + 1} images")


def create_cluster():
    zones = [arg for i in range(3) for arg in ("--k3s-node-label", f"topology.kubernetes.io/zone=zone-{i}@agent:{i}")]
    disabled = [arg for what in ("traefik", "metrics-server", "servicelb") for arg in ("--k3s-arg", f"--disable={what}@server:0")]
    k3d("cluster", "create", CLUSTER, "--image", K3S_IMAGE, "--servers", "1", "--agents", "3", "--no-lb",
        "--kubeconfig-update-default=false", "--kubeconfig-switch-context=false", "--wait", "--timeout", "120s",
        "--runtime-label", f"{common.OWNER}={common.owner()}@all",
        *disabled, "--k3s-arg", f"--node-taint={TAINT}@server:0", "--k3s-arg", "--kubelet-arg=sync-frequency=5s@agent:*", *zones)
    with open(kubeconfig, "w") as f:
        f.write(k3d("kubeconfig", "get", CLUSTER).stdout)
    os.chmod(kubeconfig, 0o600)
    say(f"k3d cluster {CLUSTER}: one server, three agents, one zone each")


def import_images(archive, nodes=NODES):
    def load(node):
        with open(archive, "rb") as f:
            p = subprocess.run(["docker", "exec", "-i", node, "ctr", "-n", "k8s.io", "images", "import", "-"], stdin=f, capture_output=True,
                               text=True, timeout=180)
        if p.returncode != 0:
            raise RuntimeError(f"importing the images into {node} failed: {p.stderr.strip()[-300:]}")
    pool(load, nodes)
    say(f"the images are in {len(nodes)} nodes")


def apply(*objects, ns=NS):
    kubectl("apply", "-f", "-", input=json.dumps({"apiVersion": "v1", "kind": "List", "items": list(objects)}), ns=ns)


def start_s3():
    kubectl("create", "namespace", NS, namespaced=False)
    kubectl("create", "secret", "generic", CREDENTIALS, f"--from-literal=AWS_ACCESS_KEY_ID={g.ACCESS}", f"--from-literal=AWS_SECRET_ACCESS_KEY={g.SECRET}")
    set_key(g.KEY)
    g.run(["go", "build", "-o", os.path.join(work, "readstore"), "./gate/readstore"], timeout=120)
    apply(
        {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "s3", "labels": {"app": "s3"}}, "spec": {**({"nodeName": SERVER, "tolerations": [{"operator": "Exists"}]} if run_unheard else {}), "containers": [{
            "name": "s3", "image": g.S3_IMAGE, "imagePullPolicy": "IfNotPresent", "args": ["--port", f":{S3_PORT}", "--keep-alive", "posix", "/tmp"],
            "env": [{"name": "ROOT_ACCESS_KEY", "value": g.ACCESS}, {"name": "ROOT_SECRET_KEY", "value": g.SECRET}],
            "ports": [{"containerPort": S3_PORT}]}]}},
        {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "s3"},
         "spec": {"selector": {"app": "s3"}, "ports": [{"port": S3_PORT}]}},
    )
    kubectl("wait", "--for=condition=Ready", "pod/s3", "--timeout=90s", timeout=100)
    with s3_forward() as port:
        if not wait_until("the bucket is created", lambda: s3_request(port, "PUT", g.BUCKET)[0] == 200, 30):
            raise RuntimeError("the S3 server did not create the bucket")
    say(f"S3 at s3.{NS}.svc.cluster.local:{S3_PORT}, bucket {g.BUCKET}")


@contextlib.contextmanager
def s3_forward():
    forward = subprocess.Popen(["kubectl", "--kubeconfig", kubeconfig, "-n", NS, "port-forward", "pod/s3", f":{S3_PORT}"],
                               stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    try:
        port = re.search(r"127\.0\.0\.1:(\d+)", forward.stdout.readline())
        if not port:
            raise RuntimeError("the port-forward to the S3 server did not start")
        yield port.group(1)
    finally:
        forward.terminate()


def s3_request(port, method, key):
    p = g.run(["curl", "-s", "-o", "-", "-w", "\n%{http_code}", "-X", method, "--aws-sigv4", "aws:amz:us-east-1:s3", "--user", f"{g.ACCESS}:{g.SECRET}",
               "-H", "x-amz-content-sha256: UNSIGNED-PAYLOAD", f"http://127.0.0.1:{port}/{key}"], timeout=10, check=False)
    body, _, code = p.stdout.rpartition("\n")
    return (int(code) if code.isdigit() else 0), body


def set_key(lines):
    with open(os.path.join(work, "archive.key"), "w") as f:
        f.write(lines + "\n")
    os.chmod(os.path.join(work, "archive.key"), 0o600)
    made = kubectl("create", "secret", "generic", KEY_SECRET, f"--from-file=key={os.path.join(work, 'archive.key')}", "--dry-run=client", "-o", "json")
    kubectl("apply", "-f", "-", input=made.stdout)


def key_id(line):
    return hashlib.sha256(b"matriarch key id\x00" + base64.b64decode(line)).digest()[:8].hex()


def store_doc(suffix, name):
    with s3_forward() as port:
        p = subprocess.run([os.path.join(work, "readstore"), "-key", os.path.join(work, "archive.key"),
                            "-store", f"http://127.0.0.1:{port}/{g.BUCKET}/{store_name(suffix)}", name],
                           capture_output=True, text=True, timeout=20, env=dict(os.environ, AWS_ACCESS_KEY_ID=g.ACCESS, AWS_SECRET_ACCESS_KEY=g.SECRET))
    return json.loads(p.stdout) if p.returncode == 0 else None


def store_raw(suffix, name):
    with s3_forward() as port:
        p = subprocess.run(["curl", "-s", "-f", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user", f"{g.ACCESS}:{g.SECRET}",
                            "-H", "x-amz-content-sha256: UNSIGNED-PAYLOAD", f"http://127.0.0.1:{port}/{g.BUCKET}/{store_name(suffix)}/{name}"],
                           capture_output=True, timeout=10)
    return p.stdout if p.returncode == 0 else None


def store_name(suffix=""):
    return f"{NAME}-{g.RUN}{suffix}"


def store_url(suffix=""):
    return f"http://s3.{NS}.svc.cluster.local:{S3_PORT}/{g.BUCKET}/{store_name(suffix)}"


def stored_at(suffix, prefix):
    with s3_forward() as port:
        code, body = s3_request(port, "GET", f"{g.BUCKET}?list-type=2&prefix={store_name(suffix)}/{prefix}")
    objects = re.findall(r"<Contents>.*?</Contents>", body, re.S) if code == 200 else []
    return {re.search(r"<Key>(.*?)</Key>", o)[1][len(store_name(suffix)) + 1:]: re.search(r"<LastModified>(.*?)</LastModified>", o)[1] for o in objects}


def store_claims(suffix=""):
    return [c for name in stored_at(suffix, "foundings/") if (c := store_doc(suffix, name))]


def folder(suffix=""):
    claimed = {c.get("Cluster", "") for c in store_claims(suffix)}
    live = [c for c in claimed if c and store_doc(suffix, f"{c}/identity.json") and store_doc(suffix, f"{c}/stopped.json") is None]
    return live[0] if len(live) == 1 else ""


def folder_doc(name, suffix=""):
    return store_doc(suffix, f"{folder(suffix)}/{name}")


def spec_of(cfg):
    pg, ar = cfg.get("postgres", {}), cfg.get("archive", {})
    spec = {"password": PASSWORD_SECRET, "issuer": {"name": ISSUER, "kind": "Issuer"},
            "backup": {"store": ar["store"], "key": ar["key"], **{k: ar[k] for k in ("credentials", "authority", "copyEvery", "keep", "hold") if k in ar}}}
    spec.update({k: cfg[k] for k in ("instances", "endpoint", "replica", "recover", "reads", "timing") if k in cfg})
    spec.update({k: pg[k] for k in ("image", "storage", "storageClass", "cpu", "memory", "settings", "extensions") if k in pg})
    if "restoreFrom" in ar or "restoreUntil" in ar:
        spec["restore"] = {k: ar[v] for k, v in (("from", "restoreFrom"), ("until", "restoreUntil")) if v in ar}
    return spec


def install(cfg, ns=NS):
    apply({"apiVersion": "matriarch.moyilmaz.com/v1alpha1", "kind": "Postgres", "metadata": {"name": cfg["name"], "namespace": ns}, "spec": spec_of(cfg)}, ns=ns)


def hand_over(members):
    config["instances"] = members
    install(config)


def helm(*args, timeout=240):
    return g.run(["helm", "--kubeconfig", kubeconfig, *args], timeout=timeout)


def start_cert_manager():
    helm("install", "cert-manager", CERT_MANAGER_CHART, "--version", CERT_MANAGER_VERSION, "-n", "cert-manager", "--create-namespace",
         "--set", "crds.enabled=true", "--wait", "--timeout", "300s", timeout=330)
    apply_when_accepted({"apiVersion": "cert-manager.io/v1", "kind": "ClusterIssuer", "metadata": {"name": SELF_SIGNED}, "spec": {"selfSigned": {}}}, ns=NS)
    say(f"cert-manager {CERT_MANAGER_VERSION} runs; the ClusterIssuer {SELF_SIGNED} is made")


def apply_when_accepted(*objects, ns):
    last = []

    def tried():
        p = kubectl("apply", "-f", "-", input=json.dumps({"apiVersion": "v1", "kind": "List", "items": list(objects)}), check=False, ns=ns, timeout=60)
        last[:] = [p.stderr.strip()]
        return p.returncode == 0
    if not wait_until("cert-manager accepts the objects", tried, 120):
        raise RuntimeError(f"cert-manager did not accept the objects: {last[0][-300:]}")


def make_issuer(ns, root_from=None):
    if root_from:
        copy_secret(CA_SECRET, CA_SECRET, False, ns=ns)
    else:
        apply_when_accepted({"apiVersion": "cert-manager.io/v1", "kind": "Certificate", "metadata": {"name": CA_SECRET}, "spec": {
            "isCA": True, "commonName": f"gate-ca-{ns}", "secretName": CA_SECRET, "duration": "87600h",
            "privateKey": {"algorithm": "ECDSA", "size": 256}, "issuerRef": {"name": SELF_SIGNED, "kind": "ClusterIssuer", "group": "cert-manager.io"}}}, ns=ns)
        if not wait_until(f"the CA Secret of {ns}", lambda: (secret(CA_SECRET, ns) or {}).get("tls.crt"), 90):
            raise RuntimeError(f"cert-manager made no CA in {ns}")
    apply_when_accepted({"apiVersion": "cert-manager.io/v1", "kind": "Issuer", "metadata": {"name": ISSUER}, "spec": {"ca": {"secretName": CA_SECRET}}}, ns=ns)
    kubectl("wait", "--for=condition=Ready", f"issuer/{ISSUER}", "--timeout=60s", timeout=70, ns=ns)


def set_password(ns):
    kubectl("create", "secret", "generic", PASSWORD_SECRET, f"--from-literal=password={PASSWORD}", ns=ns)


def start_operator():
    global operator_image
    repository, _, tag = IMAGE.rpartition(":")
    helm("install", RELEASE, os.path.join(g.REPO, "charts", "matriarch"), "-n", OPERATOR_NS, "--create-namespace",
         "--set", f"image.repository={repository}", "--set", f"image.tag={tag}", "--set", "image.pullPolicy=IfNotPresent", "--wait", "--timeout", "180s", timeout=200)
    operator_image = IMAGE
    say(f"the operator runs {IMAGE} in {OPERATOR_NS}")


def set_operator_image(image):
    global operator_image
    repository, _, tag = image.rpartition(":")
    helm("upgrade", RELEASE, os.path.join(g.REPO, "charts", "matriarch"), "-n", OPERATOR_NS, "--reuse-values",
         "--set", f"image.repository={repository}", "--set", f"image.tag={tag}", "--wait", "--timeout", "180s", timeout=200)
    operator_image = image


def start_client():
    if not wait_until("the application's Secret exists", lambda: secret(APP_SECRET), 90):
        raise RuntimeError(f"the Secret {APP_SECRET} was not made in 90s")
    apply({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": CLIENT}, "spec": {
        "automountServiceAccountToken": False, "enableServiceLinks": False, "terminationGracePeriodSeconds": 1,
        "containers": [{"name": CLIENT, "image": g.IMAGE, "imagePullPolicy": "IfNotPresent", "command": ["bash", "-c", WRITER],
                        "volumeMounts": [{"name": "app", "mountPath": g.APP_DIR, "readOnly": True}]}],
        "volumes": [{"name": "app", "secret": {"secretName": APP_SECRET, "defaultMode": 0o440}}]}})


def day_one():
    watch = Stopwatch()
    config.update({"name": NAME, "instances": 3,
                   "postgres": {**POSTGRES, **({"image": OLD_IMAGE} if run_upgrade else {})}, "archive": {"store": store_url(), "credentials": CREDENTIALS, "key": KEY_SECRET, **(ROTATE_ARCHIVE if run_rotate else {})},
                   "timing": {"primaryLost": "2s", "recoverAfter": f"{CANCEL_WITHIN if run_cancel else 0}s", **({"replaceAfter": f"{REPLACE_AFTER}s"} if run_b else {})}})
    hand_over(3)
    start_client()
    primary = wait_until("one primary, followed by the other two", lambda: settled(3), 120)
    g.check("dayone: the operator makes three members; exactly one primary appears and the other two follow it", primary is not None,
            f"{primary}, term {term_of(primary)}, after {watch}" if primary else "")
    if not primary:
        return False
    ready = wait_until("every member pod is ready", lambda: len(pods := member_pods()) == 3 and all(is_ready(p) for p in pods), 60)
    g.check("dayone: every member pod is ready once the cluster is settled", bool(ready), f"{[(p['metadata']['name'], is_ready(p)) for p in member_pods()]}")
    pods = [pod_info(n) for n in live_names()]
    g.check("dayone: no container of ours takes anything from a Secret or a ConfigMap through its environment", not from_environment(), "; ".join(from_environment()) or "none")
    g.check("dayone: the members sit on three nodes, one zone each, each on its own disk",
            len({p["node"] for p in pods}) == 3 and len({p["claim"] for p in pods}) == 3 and len(claims()) == 3,
            ", ".join(f"{p['name']} on {p['node']}" for p in pods))
    got = wait_until("confirmed writes", lambda: len(confirmed()) >= 10, 60)
    g.check("dayone: the client's writes are confirmed through the endpoint's write name with the Secret's uri", bool(got), f"{len(confirmed())} confirmed")
    check_secrets()
    check_endpoint(primary)
    common.check_encryption(g.check, pod_sql, app_psql, primary, 2)
    check_strangers(primary)
    common.check_no_message(g.check, lambda sql, db: client_psql(URI_FILE, sql, db=db))
    common.check_admin(g.check, lambda sql, db: client_psql(URI_FILE, sql, db=db))
    check_reads(primary)
    check_healthy("dayone")
    say(f"day one took {watch}")
    return True


def operator_pod():
    p = kubectl("get", "pods", "-l", f"app.kubernetes.io/name={RELEASE}", "-o", "jsonpath={.items[0].metadata.name}", check=False, ns=OPERATOR_NS)
    return p.stdout.strip() if p.returncode == 0 else ""


def report(name=NAME, path="status", ns=NS):
    where = f"status/{ns}/{name}" if path == "status" else path
    try:
        p = kubectl("get", "--raw", f"/api/v1/namespaces/{OPERATOR_NS}/services/{RELEASE}:{METRICS_PORT}/proxy/{where}", check=False, timeout=20, namespaced=False)
    except subprocess.TimeoutExpired:
        return ""
    return p.stdout if p.returncode == 0 else ""


def report_doc(text):
    try:
        doc = json.loads(text)
    except ValueError:
        return {}
    return doc if isinstance(doc, dict) else {}


def answer_of(text):
    return report_doc(text).get("answer", "")


def events(name=NAME, ns=NS):
    p = kubectl("get", "events", "--field-selector", f"involvedObject.name={name},involvedObject.kind=Postgres", "-o", "json", check=False, ns=ns)
    return [(e.get("reason", ""), e.get("message", "")) for e in json.loads(p.stdout)["items"]] if p.returncode == 0 else []


def check_healthy(label, said_before=0):
    text = wait_until("the operator says healthy", lambda: (t := report()) and answer_of(t) == "healthy" and t, 120)
    g.check(f"{label}: /status, read through the API server's service proxy, answers healthy", bool(text), f"saw '{answer_of(report()) or 'no answer'}': {report()[:300]}")
    said = wait_until("a healthy event", lambda: [r for r, _ in events()].count("Healthy") > said_before, 60)
    g.check(f"{label}: a new healthy event is on the Postgres object", bool(said), f"{said_before} before, events {sorted(r for r, _ in events())}")


def zone_counts():
    counts = {f"zone-{i}": 0 for i in range(3)}
    for p in member_pods():
        labels = p["metadata"].get("labels", {})
        if "matriarch.io/leaving" not in labels:
            zone = labels.get("topology.kubernetes.io/zone", "")
            counts[zone] = counts.get(zone, 0) + 1
    return counts


def check_spread(label):
    even = wait_until("the staying members are spread over the zones", lambda: (c := zone_counts()) and max(c.values()) - min(c.values()) <= 1 and c, 60)
    g.check(f"{label}: no zone holds two more of the staying members than another", bool(even), f"members per zone {zone_counts()}")


def check_secrets():
    app, root = secret(APP_SECRET) or {}, secret(CA_SECRET) or {}
    keys = {"uri", "read-uri", "username", "dbname", "password", "ca.crt"}
    uri, read_uri = expected_uris(app.get("password", ""))
    g.check("dayone: the application's Secret has uri, read-uri, username, dbname, password and ca.crt, and the two strings are the ones the plan gives; the password is the user's",
            keys <= set(app) and app.get("username") == common.ADMIN and app.get("dbname") == "postgres" and app.get("uri") == uri and app.get("read-uri") == read_uri
            and app.get("password") == PASSWORD,
            f"keys {sorted(app)}; uri {'equal' if app.get('uri') == uri else 'got ' + app.get('uri', '') + ' expected ' + uri}; "
            f"read-uri {'equal' if app.get('read-uri') == read_uri else 'got ' + app.get('read-uri', '') + ' expected ' + read_uri}")
    holders = {n: secret(f"{NAME}-cert-slot-{slot_of(n)}") or {} for n in live_names()}
    authority = (root.get("ca.crt") or root.get("tls.crt", "")).strip()
    g.check("dayone: cert-manager made a certificate Secret for each of the three slots, and each carries the issuer's ca.crt, which is the application's ca.crt",
            bool(authority) and app.get("ca.crt", "").strip() == authority
            and all({"tls.crt", "tls.key", "ca.crt"} <= set(h) and h["ca.crt"].strip() == authority for h in holders.values()),
            f"issuer keys {sorted(root)}; holders {', '.join(f'{n} {sorted(h)}' for n, h in holders.items())}")


def check_endpoint(primary):
    wanted = {WRITE_SERVICE: f"{WRITERS_SERVICE}.{NS}.svc.cluster.local", READ_SERVICE: f"{READERS_SERVICE}.{NS}.svc.cluster.local"}
    got = {}
    for name in wanted:
        p = kubectl("get", "service", name, "-o", "json", check=False)
        got[name] = json.loads(p.stdout) if p.returncode == 0 else {}
    g.check("dayone: the write name and the read name are each a Service of type ExternalName pointing at the cluster's own name",
            all(s.get("spec", {}).get("type") == "ExternalName" and s["spec"].get("externalName") == wanted[n] for n, s in got.items()),
            "; ".join(f"{n} -> {s.get('spec', {}).get('type')} {s.get('spec', {}).get('externalName')}" for n, s in got.items()))
    objects = [("service", n) for n in wanted] + [("secret", APP_SECRET)]
    labels = {}
    for kind, name in objects:
        p = kubectl("get", kind, name, "-o", "jsonpath={.metadata.labels}", check=False)
        labels[name] = json.loads(p.stdout) if p.returncode == 0 and p.stdout else {}
    g.check("dayone: the endpoint's Services and Secrets carry matriarch.io/endpoint and no matriarch.io/cluster label",
            all(l.get("matriarch.io/endpoint") == NAME and "matriarch.io/cluster" not in l for l in labels.values()),
            "; ".join(f"{n} {sorted(l)}" for n, l in labels.items()))
    ok, out, err = client_psql(URI_FILE, "SELECT pg_is_in_recovery()")
    g.check("dayone: psql with the Secret's uri connects with verify-full through the endpoint's one write name to the writable member", ok and out == "f", f"saw '{out}' {err[:120]}")
    ok, out, err = client_psql(READ_URI_FILE, "SELECT pg_is_in_recovery()")
    g.check("dayone: psql with the Secret's read-uri connects with verify-full through the endpoint's read name to a standby", ok and out == "t", f"saw '{out}' {err[:120]}")


def app_psql(sql):
    return client_psql(URI_FILE, sql)


def put_files(directory, files):
    if pod_exec(CLIENT, ["mkdir", "-p", directory], container=CLIENT).returncode != 0:
        return False
    return all(pod_exec(CLIENT, ["sh", "-c", f"cat > {directory}/{name} && chmod 600 {directory}/{name}"], container=CLIENT, input=content).returncode == 0
               for name, content in files.items())


def make_stranger():
    curve = "-newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes"
    script = (f"cd /tmp && rm -rf stranger && mkdir stranger && cd stranger && openssl req -x509 {curve} -keyout ca.key -out ca.crt -subj /CN=stranger -days 1 2>/dev/null && "
              f"openssl req {curve} -keyout tls.key -out tls.csr -subj /CN=slot-9 2>/dev/null && "
              "openssl x509 -req -in tls.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out tls.crt -days 1 2>/dev/null && chmod 600 tls.key")
    return "/tmp/stranger" if pod_exec(CLIENT, ["sh", "-c", script], container=CLIENT, timeout=30).returncode == 0 else ""


def certificate_of(name):
    held = secret(name)
    return {"tls.crt": held["tls.crt"], "tls.key": held["tls.key"]} if held and held.get("tls.crt") and held.get("tls.key") else None


def own_certificate(primary):
    name = f"{NAME}-cert-slot-{slot_of(primary)}"
    held = wait_until(f"{name} is read holding tls.crt and tls.key", lambda: certificate_of(name), 30)
    put = held and wait_until(f"{name}'s certificate is in the client", lambda: put_files("/tmp/own", held), 30)
    return "/tmp/own" if put else ""


def check_strangers(primary):
    host, ca = slot_name(slot_of(primary)), f"{g.APP_DIR}/ca.crt"
    stranger, own = make_stranger(), own_certificate(primary)
    psql = lambda user, **options: g.psql_as(ca, host, user, via=in_client, **options)
    common.check_strangers(g.check, psql, (secret(APP_SECRET) or {}).get("password", ""), stranger, own)
    sent = [g.peers_request(ca, host, c, via=in_client) for c in (None, stranger, own)]
    g.check("dayone: plain HTTP on the peers port never gets 200", " 200" not in sent[0], f"expected no 200; saw '{sent[0] or 'no status line'}'")
    g.check("dayone: a request with a stranger's certificate gets no status line on the peers port", sent[1] == "", f"expected none; saw '{sent[1]}'")
    g.check("dayone: the same request with a slot's certificate gets a status line, so the refusal above is the certificate's", bool(own) and sent[2] != "",
            f"own '{own}': saw '{sent[2] or 'no status line'}'")


def check_reads(primary):
    standbys = [n for n in live_names() if n != primary]
    check_read_name("dayone: 40 connections with read-uri are all served by the two standbys, each by some, and none by the primary", standbys)


def recreated(name, old_uid, timeout=90):
    return wait_until(f"{name} is back", lambda: (p := pod_info(name)) and p["uid"] != old_uid and p["running"] and p, timeout)


def evict(pod):
    body = {"apiVersion": "policy/v1", "kind": "Eviction", "metadata": {"name": pod, "namespace": NS}, "deleteOptions": {"gracePeriodSeconds": 2}}
    return kubectl("create", "--raw", f"/api/v1/namespaces/{NS}/pods/{pod}/eviction", "-f", "-", input=json.dumps(body), check=False, namespaced=False).returncode == 0


def scenario_standby():
    primary, victim = a_standby()
    before, ident = pod_info(victim), identity(victim)
    g.check("standby: Kubernetes may evict one member", bool(wait_until(f"{victim} is evicted", lambda: evict(victim), 30)))
    g.check("standby: it may not evict a second while the first is away", not evict(primary))
    after = recreated(victim, before["uid"])
    again = wait_until("the member's identity", lambda: identity(victim), 60) if after else None
    g.check("standby: its pod is recreated in the same slot, on the same disk, with the same member identity",
            bool(after) and after["claim"] == before["claim"] and again == ident, f"claim {before['claim']}, identity {ident}")
    g.check("standby: it follows the primary again, and no disk was added", bool(wait_until("it follows", lambda: settled(3), 60)) and len(claims()) == 3)
    hold_confirmed("standby", 3)
    reaped(victim)


def postmaster(pod):
    p = pod_exec(pod, ["head", "-n", "1", f"{PGDATA}/postmaster.pid"])
    return p.stdout.strip() if p.returncode == 0 else ""


def defunct(pod):
    p = pod_exec(pod, ["sh", "-c", "cat /proc/[0-9]*/stat 2>/dev/null"])
    return [line.split(")")[0].split("(")[-1] for line in p.stdout.splitlines() if ") Z " in line and "(postgres)" in line]


def reaped(victim):
    pid = wait_until("the postmaster's pid", lambda: postmaster(victim), 30)
    before = pod_info(victim)
    pod_exec(victim, ["kill", "-9", pid])
    say(f"killed {victim}'s postmaster, pid {pid}, with SIGKILL")
    back = wait_until("Postgres is started again", lambda: (n := postmaster(victim)) and n != pid and pod_sql(victim, "SELECT 1") == "1" and n, 60)
    after = pod_info(victim) or {}
    same = bool(before["container"]) and (after.get("uid"), after.get("container"), after.get("restarts")) == (before["uid"], before["container"], before["restarts"])
    g.check("standby: the agent starts Postgres again after its postmaster was killed, in the same container", bool(back) and same,
            f"pid {pid} then {back}; container {before['container']} restarts {before['restarts']}, then {after.get('container')} restarts {after.get('restarts')}")
    g.check("standby: the member follows the primary again", bool(wait_until("it follows", lambda: settled(3), 60)))
    left = wait_until("no defunct postgres process", lambda: not defunct(victim), 10)
    g.check("standby: no defunct postgres process is left in the pod", bool(left), ", ".join(defunct(victim)))


def clearings():
    return event_count("DeletePod")


def scenario_ended():
    primary, victim = a_standby()
    before, ident = pod_info(victim), identity(victim)
    seen = clearings()
    kubectl("patch", "pod", victim, "--type=merge", "-p", '{"spec":{"activeDeadlineSeconds":1}}')
    say(f"gave {victim} an active deadline of one second")
    cleared = wait_until("the operator clears the ended pod", lambda: clearings() > seen, 30)
    failed = bool(cleared)
    after = recreated(victim, before["uid"], 90) if failed else None
    again = wait_until("the member's identity", lambda: identity(victim), 60) if after else None
    g.check("ended: a pod that ended in phase Failed is cleared by the operator and recreated in its slot, on the same disk, with the same member identity",
            bool(failed) and bool(after) and after["claim"] == before["claim"] and again == ident, f"claim {before['claim']}, identity {ident}")
    g.check("ended: the member follows the primary again, and no disk was added", bool(wait_until("it follows", lambda: settled(3), 60)) and len(claims()) == 3)
    hold_confirmed("ended", 3)


def scenario_primary():
    primary = settled(3)
    ident, term = identity(primary), term_of(primary)
    old = pod_info(primary)
    before = live_names()
    uri = (secret(APP_SECRET) or {}).get("uri")
    started = time.time()
    kubectl("delete", "pod", primary, "--grace-period=2", "--wait=false")
    say(f"deleted {primary}, the primary, term {term}")

    def new_primary():
        found = [n for n in primaries() if identity(n) != ident]
        return found[0] if len(found) == 1 else None
    new = wait_until("a new primary", new_primary, 90)
    g.check("primary: exactly one new primary appears, a different member in a higher term", new is not None and term_of(new) > term,
            f"{new}, term {term_of(new) if new else 0} after {term}")
    if new:
        survivors = set(before) - {primary, new}
        check_read_name("primary: within 10 s of the new primary the read name reaches the surviving standby, never the new primary", survivors, 10, also=[primary])
    resumed = writes_resume("primary", time.time())
    g.check("primary: the client's writes succeed again", bool(resumed))
    ok, out, err = client_psql(URI_FILE, "SELECT pg_is_in_recovery()")
    g.check("primary: the client reconnects through the same name: the Secret's uri is unchanged and a new connection with it reaches the new primary",
            bool(uri) and (secret(APP_SECRET) or {}).get("uri") == uri and ok and out == "f", f"saw '{out}' {err[:120]}")
    info("primary: writes not possible", f"{longest_gap(started - 2):.1f}s, the longest wait between two confirmed writes")
    back = recreated(primary, old["uid"])
    g.check("primary: the old primary's pod is recreated on its disk and follows the new primary",
            bool(back) and back["claim"] == old["claim"] and bool(wait_until("all follow", lambda: settled(3), 90)))
    now = settled(3)
    check_read_name("primary: with the old primary back as a standby, the read name reaches exactly the standbys", [n for n in live_names() if n != now] if now else [])
    hold_confirmed("primary", 3)


def membership_events(pod):
    script = (f"cd {PGDATA}/pg_wal && for f in $(ls | grep -E '^[0-9A-F]{{24}}$' | sort | tail -n 40); do {program("pg_waldump")} -p . -r LogicalMessage $f 2>/dev/null; done"
              " | grep 'prefix \"mtr/'")
    events = []
    for line in pod_exec(pod, ["sh", "-c", script], timeout=60).stdout.splitlines():
        found = re.search(r'prefix "mtr/(\w+)"; payload \(\d+ bytes\): ([0-9A-Fa-f ]+)', line)
        if not found or found.group(1) not in ("admission", "membership"):
            continue
        try:
            change = json.loads(bytes.fromhex(found.group(2).replace(" ", "")))["Change"]
        except (ValueError, KeyError):
            continue
        before, after = set(change["From"]["Members"]), set(change["To"]["Members"])
        events += [("admission", i) for i in sorted(after - before)] + [("removal", i) for i in sorted(before - after)]
    return events


HELD = "SELECT host(inet_server_addr()) || ' ' || extract(epoch FROM clock_timestamp()) || ' ' || coalesce(max(n), 0) FROM gate_writes"
MAX_LAG = 10


def scenario_wipe():
    primary, victim = a_standby()
    before, old = pod_info(victim), identity(victim)
    if not g.check("wipe: the disk's folder is on its node", bool(empty_disk(before)), f"{before['claim']} on {before['node']}"):
        return
    kubectl("delete", "pod", victim, "--grace-period=2", "--wait=true", timeout=60)
    say(f"emptied {victim}'s disk on {before['node']} and deleted its pod")

    def returned():
        return (i := identity(victim)) and i != old and i
    new = wait_until("the member comes back with a new identity", returned, 120)
    g.check("wipe: the member comes back with a new identity, on the same claim", bool(new) and (pod_info(victim) or {}).get("claim") == before["claim"],
            f"{old} then {new}")
    if not new:
        return

    answers = []

    def swapped():
        answers.extend(read_answers(10, sql=HELD, db=common.DB))
        current = settled(3)
        ids = rule_ids(current) if current else []
        return current if new in ids and old not in ids and len(ids) == 3 and identity(current) in ids else None

    done = wait_until("the new member is admitted and the old one is gone from the membership", swapped, 120)
    g.check("wipe: the new member is admitted and the old identity leaves the membership; no disk was added or erased", bool(done) and len(claims()) == 3,
            rule_of(done) if done else "")
    events = membership_events(primary)
    admitted = events.index(("admission", new)) if ("admission", new) in events else -1
    removed = events.index(("removal", old)) if ("removal", old) in events else -1
    g.check("wipe: in the primary's log the new member's admission comes before the record that removes the old one", 0 <= admitted < removed,
            f"admission at {admitted}, removal at {removed}, events {events[-8:]}")
    ip, writes = (pod_info(victim) or {}).get("ip"), confirmed()
    stale = [a for a in answers if "does not exist" in a]
    for host, at, held in (a.split() for a in answers if re.fullmatch(r"[0-9.]+ [0-9.]+ [0-9]+", a)):
        if host == ip and any(n > int(held) and when < float(at) - MAX_LAG for n, when in writes.items()):
            stale.append(f"{host} held {held} at {at}")
    g.check(f"wipe: every read the returning pod answers holds the writes confirmed {MAX_LAG} s before", not stale, f"{stale[:3]}")
    check_spread("wipe")
    hold_confirmed("wipe", 3)


def scenario_resize():
    hand_over(5)
    say("the desired count is 5")
    five = wait_until("five members, all in the commit rule", lambda: (p := settled(5)) and len(rule_ids(p)) == 5 and p, 150)
    ids = rule_ids(five) if five else []
    g.check("resize: the cluster has 5 members and the commit rule lists all 5, the primary included, and asks 2",
            bool(five) and len(ids) == 5 and rule_of(five).startswith("ANY 2 (") and len(claims()) == 5, rule_of(five) if five else "")
    check_read_name("resize: at 5 the read name reaches the four standbys and not the primary", [n for n in live_names() if n != five] if five else [], 90)
    hold_confirmed("resize at 5", 5)
    hand_over(3)
    say("the desired count is 3")

    def three():
        current = settled(3)
        return current if current and len(claims()) == 3 and rule_of(current).startswith("ANY 1 (") and len(rule_ids(current)) == 3 else None
    back = wait_until("three members again", three, 180)
    g.check("resize: back at 3 members, 3 disks, and the commit rule lists all 3, the primary included, and asks 1", bool(back), rule_of(back) if back else "")
    check_spread("resize")
    hold_confirmed("resize back at 3", 3)


def served_serial(host):
    command = (f"echo | timeout 10 openssl s_client -starttls postgres -connect {host}:5432 -CAfile {g.APP_DIR}/ca.crt -verify_return_error "
               f"-verify_hostname {host} 2>/dev/null | openssl x509 -noout -serial")
    out = in_client(["sh", "-c", command], 15).stdout.strip()
    return out.partition("=")[2] if out.startswith("serial=") else ""


def senders(pod):
    return pod_sql(pod, "SELECT string_agg(pid::text, ',' ORDER BY pid) FROM pg_stat_replication")


def scenario_renew():
    primary = wait_until("one primary, followed by the others", lambda: settled(3), 60)
    if not g.check("renew: one primary, followed by the others, before the certificate is taken away", bool(primary), f"members {live_names()}"):
        return
    host, holder = slot_name(slot_of(primary)), f"{NAME}-cert-slot-{slot_of(primary)}"
    pod, pid, walsenders, serial = pod_info(primary), postmaster(primary), senders(primary), served_serial(host)
    if not g.check("renew: the primary's name serves a certificate that verifies against the authority and its own name", bool(serial), f"{host}, serial '{serial}'"):
        return
    kubectl("delete", "secret", holder)
    started = time.time()
    say(f"deleted {holder}; {primary} served serial {serial}")
    changed = wait_until("the served certificate changes", lambda: (s := served_serial(host)) and s != serial and s, 90)
    took = time.time() - started
    held = secret(holder) or {}
    g.check("renew: the Secret has tls.crt again and the serial served at the slot name changes within 90 s", bool(changed) and "tls.crt" in held,
            f"serial {serial} then {changed or 'unchanged'} after {took:.0f}s, Secret keys {sorted(held)}")
    after = pod_info(primary) or {}
    same = (after.get("uid"), after.get("container"), after.get("restarts")) == (pod["uid"], pod["container"], pod["restarts"])
    g.check("renew: the container, its restart count, the postmaster's pid and the walsenders' pids are unchanged", same and postmaster(primary) == pid and senders(primary) == walsenders,
            f"container {pod['container']} restarts {pod['restarts']} postmaster {pid} walsenders {walsenders}; "
            f"then {after.get('container')} restarts {after.get('restarts')} postmaster {postmaster(primary)} walsenders {senders(primary)}")
    g.check("renew: writes go on", bool(writes_resume("renew", time.time())))
    hold_confirmed("renew", 3)


def connection_times(count, uri_file=URI_FILE):
    script = (f'for i in $(seq {count}); do s=$EPOCHREALTIME; out=$(timeout 15 psql "$(cat {uri_file})" -XAtq -c "SELECT 1" 2>&1); rc=$?; '
              'echo "$rc $s $EPOCHREALTIME $(printf %s "$out" | head -n 1)"; done')
    results = []
    for line in in_client(["bash", "-c", script], 15 * count).stdout.splitlines():
        rc, began, ended, *out = line.split(None, 3)
        results.append((int(rc), float(ended) - float(began), " ".join(out), float(began)))
    return results


def at_once(uri_file, count):
    return all(rc == 0 and took < 1.5 for _ in range(count) for rc, took, _, _ in connection_times(1, uri_file))


def client_zone_member():
    node = kubectl("get", "pod", CLIENT, "-o", "jsonpath={.spec.nodeName}", check=False).stdout.strip()
    return next((n for n in live_names() if (pod_info(n) or {}).get("node") == node), None)


def scenario_hung():
    victim = client_zone_member()
    primary = settled(3)
    if victim and victim == primary:
        kubectl("delete", "pod", primary, "--grace-period=2", "--wait=false")
        say(f"{primary} sits in the client's zone; deleted it so another becomes primary")
        wait_until("a new primary and everyone back", lambda: (p := settled(3)) and p != primary and p, 120)
        victim, primary = client_zone_member(), settled(3)
    if not g.check("hung: a standby sits in the client's zone", bool(victim) and victim != primary, f"primary {primary}, victim {victim}, members {live_names()}"):
        return
    wait_until("the victim's name resolves", lambda: in_client(["getent", "hosts", slot_name(slot_of(victim))], 10).returncode == 0, 60)
    node, group = cgroup_of(victim)
    freeze(node, group, True)
    stopped = time.time()
    say(f"froze {victim}'s cgroup on {node}, a standby in the client's zone; the primary is {primary}")
    try:
        unready = wait_until("the victim's pod is not ready", lambda: (p := (pods_now() or {}).get(victim)) and not is_ready(p), 15)
        resolves = in_client(["getent", "hosts", slot_name(slot_of(victim))], 10).returncode == 0
        routed = wait_until("both names leave the frozen door", lambda: at_once(URI_FILE, 1) and at_once(READ_URI_FILE, 15), 10)
        writes, reads = connection_times(5), connection_times(5, READ_URI_FILE)
        writing = writes_resume("hung", stopped, 30)
    finally:
        freeze(node, group, False)
        say(f"continued {victim}'s cgroup")
    g.check("hung: the frozen member's pod is not ready within 15 s", bool(unready), victim)
    g.check("hung: the frozen member's name still resolves", resolves, slot_name(slot_of(victim)))
    g.check("hung: within 10 s of the pod turning not ready both names connect at once, past the frozen door in the client's zone", bool(routed))
    for what, times in (("uri", writes), ("read-uri", reads)):
        g.check(f"hung: 5 connections with the Secret's {what} each succeed in under 1.5 s while the member is frozen",
                len(times) == 5 and all(rc == 0 and out == "1" and took < 1.5 for rc, took, out, _ in times),
                "; ".join(f"{began - stopped:.1f}s after the freeze: rc {rc} {took:.1f}s '{out[:200]}'" for rc, took, out, began in times))
    g.check("hung: the writer keeps confirming while the member is frozen", bool(writing))
    g.check("hung: the member is ready and follows the primary again once continued",
            bool(wait_until("the pod is ready", lambda: (p := (pods_now() or {}).get(victim)) and is_ready(p), 60)) and bool(wait_until("all follow", lambda: settled(3), 90)))
    hold_confirmed("hung", 3)


def scenario_outage():
    global api_down
    primary = settled(3)
    names = live_names()
    node_of.update({n: pod_info(n)["node"] for n in names})
    node_of[CLIENT] = kubectl("get", "pod", CLIENT, "-o", "jsonpath={.spec.nodeName}").stdout.strip()
    term = term_of(primary)
    g.docker("stop", "-t", "2", SERVER, timeout=60)
    api_down = True
    say("stopped the control plane")
    answers = kubectl("get", "nodes", "--request-timeout=5s", namespaced=False, check=False, timeout=15).returncode == 0
    g.check("outage: kubectl gets no answer while the server is stopped", not answers)
    cid = g.run(["docker", "exec", node_of[primary], "crictl", "ps", "-q", "--state", "running", "--label", f"io.kubernetes.pod.name={primary}",
                 "--label", "io.kubernetes.container.name=postgres"], timeout=10).stdout.split()[0]
    started = time.time()
    g.docker("exec", node_of[primary], "crictl", "stop", "-t", "0", cid, timeout=30)
    say(f"killed {primary}'s container on {node_of[primary]}, the primary, term {term}")

    def primary_in_higher_term():
        found = [n for n in primaries() if term_of(n) > term]
        return found[0] if len(found) == 1 else None
    new = wait_until("a primary in a higher term", primary_in_higher_term, 90)
    g.check("outage: with the control plane stopped, exactly one primary is voted in, in a higher term", new is not None,
            f"{new}, term {term_of(new) if new else 0} after {term}")
    g.check("outage: the client keeps writing through the slot names", bool(writes_resume("outage", time.time())))
    info("outage: writes not possible", f"{longest_gap(started - 2):.1f}s, the longest wait between two confirmed writes")
    restarted = wait_until("the killed container is restarted in place", lambda: pod_exec(primary, ["true"]).returncode == 0, 60)
    g.check("outage: the killed container is restarted in place, with no control plane", bool(restarted))
    g.docker("start", SERVER, timeout=60)
    say("started the control plane")
    back = wait_until("the API answers", lambda: kubectl("get", "nodes", "--request-timeout=5s", namespaced=False, check=False, timeout=15).returncode == 0, 90)
    api_down = False
    g.check("outage: the API answers again", bool(back))
    g.check("outage: the old primary follows the new one", bool(wait_until("all follow", lambda: settled(3), 90)))
    hold_confirmed("outage", 3)


def cgroup_of(pod):
    node = pod_info(pod)["node"]
    cid = g.run(["docker", "exec", node, "crictl", "ps", "-q", "--state", "running", "--label", f"io.kubernetes.pod.name={pod}",
                 "--label", "io.kubernetes.container.name=postgres"], timeout=10).stdout.split()[0]
    root = json.loads(g.run(["docker", "exec", node, "crictl", "inspect", cid], timeout=15).stdout)["info"]["pid"]
    group = g.run(["docker", "exec", node, "cat", f"/proc/{root}/cgroup"], timeout=10).stdout.strip().rpartition("::")[2]
    return node, f"/sys/fs/cgroup{group}"


def host_pids(pod):
    node, group = cgroup_of(pod)
    return node, [int(pid) for pid in g.docker("exec", node, "cat", f"{group}/cgroup.procs", timeout=10).stdout.split()]


def freeze(node, group, frozen):
    g.docker("exec", node, "sh", "-c", f"echo {int(frozen)} > {group}/cgroup.freeze", timeout=20)


def signal_pids(node, pids, name):
    g.docker("exec", node, "kill", f"-{name}", *map(str, pids), timeout=20)


def claim_slot(claim):
    p = kubectl("get", "pvc", claim, "-o", "json", check=False)
    return json.loads(p.stdout)["metadata"].get("labels", {}).get("matriarch.io/slot") if p.returncode == 0 else None


def scenario_silent():
    primary, victim = a_standby()
    old, before = identity(victim), pod_info(victim)
    slot, names = slot_of(victim), set(live_names())
    node, group = cgroup_of(victim)
    freeze(node, group, True)
    say(f"froze {victim}'s processes on {node}, {old}")
    try:
        dropped = wait_until(f"{primary} stops listing {victim}",
                             lambda: pod_sql(primary, f"SELECT count(*) FROM pg_stat_replication WHERE application_name = '{old}'") == "0" and time.monotonic(), 60)
        g.check("silent: the primary stops listing the frozen member", bool(dropped))
        appeared = wait_until("a disk is made for the replacement", lambda: len(claims()) > 3 and time.monotonic(), REPLACE_AFTER + 90)
        took = appeared - dropped if appeared and dropped else 0
        g.check(f"silent: the replacement's disk appears no sooner than {REPLACE_AFTER} s after the primary dropped the member (2 s of sampling slack)",
                bool(appeared) and took >= REPLACE_AFTER - 2, f"{took:.1f}s after, claims {claims()}")
        fresh = wait_until("the replacement's pod", lambda: next((n for n in live_names() if n not in names), None), 60)
        new = wait_until("the replacement's identity", lambda: fresh and identity(fresh), 90)
        swapped = new and wait_until("the replacement is admitted and the old member removed",
                                     lambda: new in rule_ids(primary) and old not in rule_ids(primary) and len(rule_ids(primary)) == 3, 120)
        found = membership_events(primary)
        admitted = found.index(("admission", new)) if ("admission", new) in found else -1
        removed = found.index(("removal", old)) if ("removal", old) in found else -1
        g.check("silent: in the primary's log the replacement's admission comes before the record that removes the silent member", bool(swapped) and 0 <= admitted < removed,
                f"admission at {admitted}, removal at {removed}, events {found[-8:]}")
        time.sleep(10)
        g.check("silent: the old claim keeps its slot and no further disk is made", claim_slot(before["claim"]) == str(slot) and len(claims()) == 4,
                f"claim {before['claim']} in slot {claim_slot(before['claim'])} of {slot}, claims {claims()}")
        text = wait_until("the operator says healthy", lambda: (t := report()) and answer_of(t) == "healthy" and t, 90)
        listed = bool(text) and any(old in entry for entry in report_doc(text).get("seated") or [])
        g.check("silent: /status answers healthy and lists the silent member's slot as seated", bool(text) and listed, (text or report())[:400])
    finally:
        freeze(node, group, False)
        say(f"continued {victim}'s processes")
    gone = wait_until("the old member is erased", lambda: before["claim"] not in claims() and len(claims()) == 3, 120)
    g.check("silent: unfrozen, the old member answers as removed and its disk is erased", bool(gone), f"claims {claims()}")
    check_spread("silent")
    hold_confirmed("silent", 3)


def empty_disk(info):
    pv = kubectl("get", "pvc", info["claim"], "-o", "jsonpath={.spec.volumeName}").stdout.strip()
    folder = next((d for d in g.docker("exec", info["node"], "ls", STORAGE).stdout.split() if d == f"{pv}_{NS}_{info['claim']}"), None)
    if folder:
        g.docker("exec", info["node"], "sh", "-c", f"until find {STORAGE}/{folder} -mindepth 1 -delete 2>/dev/null; do sleep 0.1; done")
    return folder


def scenario_badday():
    primary = settled(3)
    victims = [pod_info(n) for n in live_names() if n != primary]
    lost = {v["name"]: identity(v["name"]) for v in victims}
    old_app = secret(APP_SECRET) or {}
    old_cluster = (folder_doc("identity.json") or {}).get("Cluster")
    emptied_ok = all([empty_disk(v) for v in victims])
    if not g.check("badday: both disks' folders are on their nodes and the old cluster's identity is in its folder of the store", emptied_ok and bool(old_cluster),
                   f"{[v['claim'] for v in victims]}, identity {old_cluster}"):
        return
    kubectl("delete", "pod", *lost, "--grace-period=2", "--wait=true", timeout=60)
    emptied = time.monotonic()
    say(f"emptied the disks of {', '.join(lost)} and deleted their pods; the primary {primary} stays")

    def called_lost(text):
        _, _, named = report_doc(text).get("question", "").partition("Not serving, lost: ")
        return set(re.split(r", | and ", re.split(r"[;.]", named, maxsplit=1)[0])) if named else set()

    def asked():
        text = report()
        return text if answer_of(text) == "needs you" and set(lost.values()) <= called_lost(text) else None
    text = wait_until("the operator asks which members are gone", asked, 90)
    g.check("badday: the answer is needs you and its question calls both wiped members lost",
            bool(text), f"after {time.monotonic() - emptied:.0f}s; {(text or report())[:500]}")
    if not text:
        return
    question, old_folder = report_doc(text).get("question", ""), f"{store_url()}/{old_cluster}"
    g.check("badday: the question ends with the lines to paste into the spec: both wiped members in recover.lost, and the old cluster's folder in restore.from",
            "recover: {lost: [" in question and all(f'"{i}"' in question for i in lost.values()) and f'restore: {{from: ["{old_folder}"]}}' in question,
            question[-400:])

    config.update({"recover": {"lost": list(lost.values()), "by": "gate"}})
    config["archive"] = {**config["archive"], "restoreFrom": [old_folder]}
    declared, healthy_before = time.time(), [r for r, _ in events()].count("Healthy")
    hand_over(3)
    say("declared the two members lost, restoring from the old cluster's folder in the same store")
    healed = wait_until("a new cluster of three, and the operator says healthy", lambda: settled(3) and (t := report()) and answer_of(t) == "healthy" and t, 180)
    g.check("badday: after the declaration one primary is followed by two members and the answer is healthy again", bool(healed), (report() or "no answer")[:400])
    new_app = secret(APP_SECRET) or {}
    g.check("badday: the application keeps the user's password and the issuer's authority",
            bool(new_app.get("password")) and new_app.get("password") == old_app.get("password") == PASSWORD and bool(new_app.get("ca.crt")) and new_app.get("ca.crt") == old_app.get("ca.crt"),
            f"password changed {new_app.get('password') != old_app.get('password')}, authority changed {new_app.get('ca.crt') != old_app.get('ca.crt')}")
    g.check("badday: writes resume", bool(writes_resume("badday", declared, 90)))
    uri, _ = expected_uris(old_app.get("password", ""))
    p = in_client(["sh", "-c", f"timeout 10 psql {g.quote(uri)} -XAtq -c 'SELECT 1'"], 10)
    g.check("badday: the same password still connects", p.returncode == 0, f"rc {p.returncode}, '{common.first_line(p.stderr)}'")
    identity_doc = folder_doc("identity.json") or {}
    old_stopped = store_doc("", f"{old_cluster}/stopped.json") or {}
    g.check("badday: the live folder of the same store holds a new identity that comes from the old cluster, and the old folder is still there, stopped here",
            bool(identity_doc.get("Cluster")) and identity_doc.get("Cluster") != old_cluster and identity_doc.get("FromCluster") == old_cluster
            and (store_doc("", f"{old_cluster}/identity.json") or {}).get("Cluster") == old_cluster and old_stopped.get("Cluster") == old_cluster,
            f"identity {identity_doc.get('Cluster')}, from {identity_doc.get('FromCluster')}, old {old_cluster}, stopped {json.dumps(old_stopped)[:200]}")
    loss = wait_until("loss.json is in the new folder", lambda: folder_doc("loss.json"), 60) or {}
    g.check("badday: loss.json is in the new folder and names the old cluster and both declared members",
            loss.get("old") == old_cluster and {d.get("Member") for d in loss.get("declared") or []} == set(lost.values()), json.dumps(loss)[:400])
    said = wait_until("a loss event", lambda: "Loss" in [r for r, _ in events()], 60)
    g.check("badday: a loss event is on the Postgres object", bool(said), f"events {sorted({r for r, _ in events()})}")
    check_healthy("badday", healthy_before)
    hold_confirmed("badday", 3)


def scenario_cancel():
    primary, old, disks, before = settled(3), folder(), set(claims()), json.dumps(config)
    standbys = {n: identity(n) for n in live_names() if n != primary}

    def told():
        items = json.loads(kubectl("get", "configmap", "-l", f"matriarch.io/cluster={NAME}", "-o", "json").stdout)["items"]
        return any(json.loads(v)["recover"].get("lost") for i in items for k, v in i["data"].items() if k == "config.json")

    def untouched():
        cut = [c["metadata"]["name"] for c in json.loads(kubectl("get", "pvc", "-o", "json").stdout)["items"] if "matriarch.io/cut-off" in c["metadata"].get("annotations", {})]
        return not cut and not told() and set(claims()) == disks and folder() == old

    def declare():
        config.update({"recover": {"lost": list(standbys.values()), "by": "gate"}})
        config["archive"] = {**config["archive"], "restoreFrom": [f"{store_url()}/{old}"]}
        install(config)
        return time.time()

    def cancel():
        config.clear()
        config.update(json.loads(before))
        install(config)

    def asked():
        return wait_until("the operator asks which members are gone", lambda: all(i in report_doc(report()).get("question", "") for i in ("gone for good", *standbys.values())), 120)

    def starts():
        found = wait_until("the status says when the rebuild starts and how to cancel it", lambda: re.search(r"rebuild declared in recover.lost starts at (\S+)\. To cancel it", report()), 30)
        return found[1] if found else ""

    groups = [cgroup_of(n) for n in standbys]
    for node, group in groups:
        freeze(node, group, True)
    say(f"cancel: froze both standbys, {standbys}")
    try:
        question = asked()
        declare()
        counting = starts()
    finally:
        for node, group in groups:
            freeze(node, group, False)
    g.check("cancel: with both standbys unreachable the operator asks, and once they are declared lost the status says when the rebuild starts and how to cancel it", bool(question) and bool(counting), report()[:600])
    refused_lost = wait_until("the declared members serve again", lambda: "is declared gone but still serves" in report(), 60)
    time.sleep(CANCEL_WITHIN + 10)
    g.check("cancel: the members come back during the countdown, so it stops: past its end no disk is given up and no instance is told", bool(refused_lost) and untouched(), report()[:600])
    since = time.time()
    cancel()
    well = wait_until("the operator says healthy", lambda: settled(3) and answer_of(report()) == "healthy", 90)
    g.check("cancel: with the lines put back the same database is healthy on the same disks, and writes go on", bool(well) and untouched() and bool(writes_resume("cancel", since)), report()[:600])
    hold_confirmed("cancel", 3)

    primary, kept = settled(3), set(confirmed())
    standbys = {n: identity(n) for n in live_names() if n != primary}
    for victim in [pod_info(n) for n in standbys]:
        empty_disk(victim)
    kubectl("delete", "pod", *standbys, "--grace-period=2", "--wait=true", timeout=60)
    say(f"cancel: emptied the disks of {', '.join(standbys)}; {primary} stays")
    question = asked()
    declare()
    counting = starts()
    cancel()
    time.sleep(CANCEL_WITHIN + 10)
    g.check("cancel: cancelled during the countdown, past its end no disk is given up, no instance is told, and the operator asks again", bool(question) and bool(counting) and untouched() and bool(asked()), report()[:600])

    declared = declare()
    counting = starts()
    restarted = restart_operator("cancel")
    again = starts()
    g.check("cancel: declared again, the operator restarted during the countdown keeps its end", restarted and bool(counting) and again == counting, f"{counting}, then {again}")
    began = wait_until("the instances are told", lambda: told() and time.time(), CANCEL_WITHIN + 60)
    g.check("cancel: left to run out, the instances are told no sooner than the countdown's end", bool(began) and began - declared >= CANCEL_WITHIN - 1, f"after {began - declared if began else 0:.0f}s of {CANCEL_WITHIN}")
    cancel()
    late = wait_until("the status says it cannot be cancelled", lambda: "has started and cannot be cancelled" in report(), 60)
    rebuilt = wait_until("a new cluster of three", lambda: folder() not in ("", old) and settled(3), 240)
    g.check("cancel: cancelled too late, the status says so and the rebuild finishes", bool(late) and bool(rebuilt), report()[:600])
    declare()
    well = wait_until("the operator says healthy", lambda: settled(3) and answer_of(report()) == "healthy", 120)
    on = well and wait_until("every confirmed row is there", lambda: (r := rows(settled(3))) is not None and kept <= r, 60)
    g.check("cancel: with the lines put back it is healthy, and holds every write confirmed before the loss", bool(on), report()[:600])
    hold_confirmed("cancel", 3)


def question():
    return report_doc(report()).get("question") or ""


def asked_for():
    asked = question()
    lost, places = re.search(r'lost: \[(.*?)\]', asked), re.search(r'from: \[(.*?)\]', asked)
    return (json.loads(f"[{lost[1]}]"), json.loads(f"[{places[1]}]")) if "gone for good" in asked and lost and places else None


def asked_lost(label):
    asked = wait_until("the operator asks which members are gone", asked_for, 240)
    g.check(f"{label}: the operator asks which members are gone and how to declare them", bool(asked), report()[:900])
    return asked or ([], [])


def declare_lost(lost, places):
    config["recover"] = {"lost": lost, "by": "gate"}
    config["archive"] = {**config["archive"], "restoreFrom": places}
    install(config)


def cut_off(name=NAME):
    disks = json.loads(kubectl("get", "pvc", "-l", f"matriarch.io/cluster={name}", "-o", "json").stdout)["items"]
    return [d["metadata"]["name"] for d in disks if "matriarch.io/cut-off" in d["metadata"].get("annotations", {})]


def check_recovered(label, name, kept, declared=False, within=300):
    def healthy():
        if declared and (asked := asked_for()) and not set(asked[0]) <= set(config["recover"]["lost"]):
            info(f"{label}: asked again, and answered again", f"{asked[0]}")
            declare_lost(*asked)
        return answer_of(report()) == "healthy" and settled(3, name)
    now = wait_until("a cluster of three, and the operator says healthy", healthy, within)
    on = now and wait_until("every confirmed row is there", lambda: (r := rows(now)) is not None and kept <= r, 60)
    g.check(f"{label}: {name} is healthy, and holds every write confirmed before", bool(on), f"{len(kept)} confirmed; {report()[:700]}")
    return now


def lose(label, name, every=False):
    primary = wait_until(f"{name} is settled", lambda: settled(3, name), 120)
    if every:
        hold()
        time.sleep(10)
    kept = set(confirmed())
    victims = [pod_info(n, name) for n in live_names(name) if every or n != primary]
    for victim in victims:
        empty_disk(victim)
    kubectl("delete", "pod", *[v["name"] for v in victims], "--grace-period=2", "--wait=true", timeout=60)
    say(f"{label}: emptied the disks of {', '.join(v['name'] for v in victims)}")
    return kept


def policy(verb, name, pods, sources):
    kubectl(verb, "-f", "-", input=json.dumps({"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy", "metadata": {"name": name}, "spec": {
        "podSelector": pods, "policyTypes": ["Ingress"], "ingress": [{"from": sources}]}}))


def only_the_namespace(verb):
    policy(verb, "unheard", {"matchLabels": {"unheard": "yes"}}, [{"podSelector": {}}])


def without_the_unheard(verb):
    heard = {"matchExpressions": [{"key": "unheard", "operator": "DoesNotExist"}]}
    policy(verb, "heard", {**heard, "matchLabels": {"matriarch.io/component": "member"}},
           [{"podSelector": heard}, {"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": OPERATOR_NS}}}])


def unhear():
    kubectl("label", "pod", *live_names(), "unheard=yes", "--overwrite")
    only_the_namespace("apply")
    kubectl("delete", "pod", "--all", "--grace-period=2", "--wait=true", ns=OPERATOR_NS, timeout=60)
    return wait_until("no member answers the operator", lambda: "no slot answers" in report(), 90)


def scenario_unheard():
    lost, old, before = [identity(n) for n in live_names()], folder(), json.dumps(config)
    unheard, since = unhear(), time.time()
    time.sleep(3 * REPLACE_AFTER)
    g.check("unheard: when only the operator cannot reach the members, it does not ask which are gone, and writes go on",
            bool(unheard) and "gone for good" not in question() and bool(writes_resume("unheard", since)), report()[:700])
    declare_lost(lost, [f"{store_url()}/{old}"])
    time.sleep(REPLACE_AFTER)
    g.check("unheard: declared lost all the same, no disk is given up, and writes go on", not cut_off() and folder() == old and bool(writes_resume("unheard", time.time())), report()[:700])
    config.clear()
    config.update(json.loads(before))
    install(config)
    only_the_namespace("delete")
    g.check("unheard: heard again, the same database is healthy", bool(wait_until("healthy", lambda: settled(3) and answer_of(report()) == "healthy" and folder() == old, 120)), report()[:700])
    hold_confirmed("unheard", 3)

    fresh = [f"k3d-{CLUSTER}-fresh-{i}-0" for i in range(3)]
    for i in range(3):
        k3d("node", "create", f"{CLUSTER}-fresh-{i}", "--cluster", CLUSTER, "--role", "agent", "--image", K3S_IMAGE, "--runtime-label", f"{common.OWNER}={common.owner()}",
            "--k3s-node-label", f"topology.kubernetes.io/zone=zone-{i}", "--wait", timeout=120)
    import_images(os.path.join(work, "images.tar"), fresh)
    kubectl("cordon", *NODES, namespaced=False)
    primary, url = settled(3), secret(APP_SECRET).get("uri", "")
    address = pod_info(primary)["ip"]
    kept, before = set(confirmed()), folder()
    kubectl("delete", "pod", CLIENT, "--grace-period=1", "--wait=true", timeout=60)
    for namespace in ("kube-system", "cert-manager", OPERATOR_NS):
        kubectl("delete", "pod", "--field-selector", f"spec.nodeName!={SERVER}", "--grace-period=2", "--wait=true", ns=namespace, timeout=120)
    for namespace in ("cert-manager", OPERATOR_NS):
        kubectl("wait", "--for=condition=Available", "deployment", "--all", "--timeout=120s", ns=namespace, timeout=130)
    apply({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": CLIENT}, "spec": {"terminationGracePeriodSeconds": 1, "containers": [
        {"name": CLIENT, "image": g.IMAGE, "imagePullPolicy": "IfNotPresent", "command": ["sleep", "infinity"], "volumeMounts": [{"name": "app", "mountPath": g.APP_DIR, "readOnly": True}]}],
        "volumes": [{"name": "app", "secret": {"secretName": APP_SECRET, "defaultMode": 0o440}}]}})
    kubectl("wait", "--for=condition=Ready", f"pod/{CLIENT}", "--timeout=60s", timeout=70)

    took = []

    def old_primary_writes():
        took.append(len(took))
        p = in_client(["sh", "-c", f'timeout 5 psql "$(sed "s#/postgres?#/{common.DB}?hostaddr={address}\\&#" {URI_FILE})" -XAtq -c "INSERT INTO gate_writes VALUES ({-len(took)})"'], 10)
        took[-1] = p.stderr.strip()[-300:]
        return True if p.returncode == 0 else False if "too many connections" in p.stderr else None
    unhear()
    for node in NODES:
        g.docker("exec", node, "sh", "-c", "kill -STOP $(pidof k3s || pgrep -o k3s)", timeout=20)
    say(f"unheard: stopped the kubelets of {', '.join(NODES)}; their members run on, unseen by Kubernetes and the operator")
    writes = old_primary_writes()
    g.check("unheard: the old primary still takes writes, unseen", writes, f"{primary} at {address}: {took[-1]}")
    lost, places = asked_lost("unheard")
    g.check("unheard: the question says to check first whether the application still works", "First check whether your application still works" in question(), question()[:400])
    declare_lost(lost, places)
    refused = wait_until("the operator says a declared member still serves", lambda: "is declared gone but still serves" in report(), 180)
    time.sleep(20)
    g.check("unheard: while the new pods hear the old primary no new cluster is founded, the operator says it still serves, and it takes writes",
            bool(refused) and folder() == before and old_primary_writes(), f"{took[-1]}; {report()[:500]}")
    without_the_unheard("apply")
    kubectl("delete", "pod", "-l", "matriarch.io/component=member,!unheard", "--grace-period=2", "--wait=false")
    healthy = wait_until("a new cluster is healthy", lambda: answer_of(report()) == "healthy", 300)
    founded = time.time()
    closed = wait_until("the old primary takes no more writes", lambda: old_primary_writes() is False, 60)
    info("unheard: the old primary took writes after the new cluster was healthy", f"{time.time() - founded:.0f}s")
    g.check("unheard: a new cluster is healthy, and the old primary, still unseen, stops taking writes by itself", bool(healthy) and bool(closed), f"{took[-1]}; {report()[:700]}")
    time.sleep(20)
    g.check("unheard: it stays closed", old_primary_writes() is False, took[-1])
    for node in NODES:
        g.docker("exec", node, "sh", "-c", "kill -CONT $(pidof k3s || pgrep -o k3s)", timeout=20)
    say("unheard: the old nodes are back")
    without_the_unheard("delete")
    only_the_namespace("delete")
    time.sleep(60)
    check_recovered("unheard: with the old nodes back", NAME, kept)


def damage_newest_copy():
    names = stored_at("", f"{folder()}/copies/")
    copies = sorted({n.split("/")[2] for n in names if "/manifest-" in n})
    packs = [n for n in stored_at("", f"{folder()}/packs/") if copies and copies[-1] in n]
    with s3_forward() as port:
        for pack in packs:
            key = f"{g.BUCKET}/{store_name()}/{pack}"
            size = len(store_raw("", pack) or b"")
            subprocess.run(["curl", "-s", "-f", "-X", "PUT", "--data-binary", "@-", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user", f"{g.ACCESS}:{g.SECRET}",
                            "-H", "x-amz-content-sha256: UNSIGNED-PAYLOAD", f"http://127.0.0.1:{port}/{key}"], input=bytes(size), capture_output=True, timeout=20, check=True)
    say(f"damaged {len(packs)} packs of the newest of {len(copies)} copies, {copies[-1:]}")
    return len(copies) > 1 and bool(packs)


def scenario_gone():
    old = folder()
    config["archive"] = {**config["archive"], "copyEvery": "30s"}
    install(config)
    wait_until("three copies", lambda: len({n.split("/")[2] for n in stored_at("", f"{old}/copies/") if "/manifest-" in n}) >= 3, 180)
    config["archive"]["copyEvery"] = "24h"
    install(config)
    time.sleep(45)
    hold()
    kept, groups = set(confirmed()), [cgroup_of(n) for n in live_names()]
    time.sleep(5)
    for node, group in groups:
        freeze(node, group, True)
    say("gone: froze every member")
    damaged = damage_newest_copy()
    lost, places = asked_lost("gone")
    g.check("gone: with no member answering it names all three", len(lost) == 3 and damaged, f"{lost}")
    declare_lost(lost, places)
    check_recovered("gone: rebuilt from an older copy, as the newest is damaged", NAME, kept, declared=True)
    g.check("gone: the damaged copy was tried and an older one used", any(len(set(re.findall(r'"filling the disk".*?"copy":"([^"]+)"', kubectl("logs", n, "-c", "postgres", check=False).stdout))) > 1 for n in live_names()))
    resume()
    for node, group in groups:
        with contextlib.suppress(Exception):
            freeze(node, group, False)
    time.sleep(20)
    check_recovered("gone: with the old members let go", NAME, kept)
    g.check("gone: writes resume", bool(writes_resume("gone", time.time())))


def upgrade_to_second():
    unlink()
    config["postgres"]["image"] = g.IMAGE
    install(config)
    second = cluster_name(2)
    wait_until(f"the endpoint's names point at {second}", lambda: alias_targets() == alias_wanted(second), 400)
    wait_until(f"{NAME}'s pods and disks are gone", lambda: removed(NAME), 180)
    return second


def scenario_twice():
    second = upgrade_to_second()
    check_recovered("twice: upgraded", second, set(confirmed()))
    old = folder()
    kept = lose("twice", second, every=True)
    declare_lost(*asked_lost("twice"))
    claim = wait_until("the recovery is claimed", lambda: next((c for c in store_claims() if c.get("TakesOver") == old), None), 240)
    founder = claim and next((n for n in live_names(second) if identity(n) == claim["Founder"]), None)
    if not g.check("twice: the recovery is claimed, and its founder runs", bool(founder), f"{claim}"):
        return
    victims = [pod_info(founder, second), pod_info(next(n for n in live_names(second) if n != founder and identity(n) in claim["Membership"]["Members"]), second)]
    for victim in victims:
        empty_disk(victim)
    kubectl("delete", "pod", *[v["name"] for v in victims], "--grace-period=0", "--force", "--wait=true", timeout=60)
    kubectl("delete", "service", WRITE_SERVICE)
    g.check("twice: the disks of the founder and one more are lost before the new cluster is founded", store_doc("", f"{claim['Cluster']}/founded.json") is None, founder)
    lost, places = asked_lost("twice: a loss in the middle of the recovery")
    g.check("twice: it names the founder, and the same archive as before", claim["Founder"] in lost and places == [f"{store_url()}/{old}"], f"{lost} from {places}")
    declare_lost(lost, places)
    check_recovered("twice: recovered after a second loss", second, kept, declared=True)
    resume()
    g.check("twice: writes resume", bool(writes_resume("twice", time.time())))


def run_released(name):
    set_operator_image(RELEASED)
    wait_until("the members run the released image", lambda: settled(3, name) and answer_of(report()) == "healthy" and all(RELEASED in json.dumps(p["spec"]) for p in member_pods(name)), 300)


def scenario_later():
    run_released(NAME)
    first = lose("later", NAME)
    set_operator_image(IMAGE)
    declare_lost(*asked_lost("later: cluster 1"))
    check_recovered("later: cluster 1", NAME, first, declared=True)
    second = upgrade_to_second()
    check_recovered("later: upgraded with the old recover lines still in the file", second, first)
    own = folder()

    run_released(second)
    kept = lose("later", second, every=True)
    lost, places = asked_lost("later: cluster 2")
    declare_lost(lost, places)
    time.sleep(40)
    info("later: v0.2.6 follows the answer for cluster 2", folder() != own)
    set_operator_image(IMAGE)
    check_recovered("later: once Matriarch is upgraded it follows the answer for cluster 2", second, kept, declared=True)
    resume()
    recovered = folder()
    g.check("later: the old folder is stopped and a new one is live", recovered not in ("", own), f"{own}, then {recovered}")

    set_operator_image(RELEASED)
    since = time.time()
    time.sleep(60)
    g.check("later: with Matriarch rolled back to v0.2.6 the database keeps serving", folder() == recovered and bool(writes_resume("later", since + 50)), f"{folder()}")
    set_operator_image(IMAGE)
    check_recovered("later: and is healthy once Matriarch is upgraded again", second, kept)

    config["recover"]["by"] = "someone else"
    install(config)
    primary = settled(3, second)
    victim = pod_info(next(n for n in live_names(second) if n != primary), second)
    empty_disk(victim)
    kubectl("delete", "pod", victim["name"], "--grace-period=2", "--wait=true", timeout=60)
    time.sleep(10)
    check_recovered("later: with another name in the lines, a lost disk is still replaced", second, kept)

    hold()
    time.sleep(10)
    kept = set(confirmed())
    kubectl("delete", "postgres", NAME, "--wait=true", timeout=120)
    kubectl("delete", "pods,pvc,configmaps,services", "-l", f"matriarch.io/config={NAME}", "--grace-period=1", "--wait=true", timeout=180)
    say("later: nothing of the database is left in Kubernetes")
    install(config)
    lost, places = asked_lost("later: the Kubernetes objects gone")
    g.check("later: with old recover lines in the file it asks, and founds nothing by itself", folder() == recovered, f"{recovered}, then {folder()}")
    declare_lost(lost, places)
    check_recovered("later: rebuilt from the newest folder", second, kept, declared=True)
    resume()
    g.check("later: writes resume", bool(writes_resume("later", time.time())))


def pods_now():
    p = kubectl("get", "pods", "-l", f"matriarch.io/cluster={NAME},matriarch.io/component=member", "-o", "json", check=False)
    return {i["metadata"]["name"]: i for i in json.loads(p.stdout)["items"]} if p.returncode == 0 else None


def is_ready(pod):
    return any(c["type"] == "Ready" and c["status"] == "True" for c in pod["status"].get("conditions", []))


def shapes():
    return {n: p["metadata"].get("annotations", {}).get(SHAPE, "") for n, p in (pods_now() or {}).items()}


def sample_pods(names, uids, stop, seen):
    while not stop.is_set():
        tick = time.monotonic()
        pods = pods_now()
        if pods is not None:
            down = [n for n in names if n not in pods or pods[n]["metadata"].get("deletionTimestamp") or not is_ready(pods[n])]
            seen["most"] = max(seen["most"], len(down))
            for n in names:
                pod = pods.get(n)
                if n not in seen["stopped"] and (pod is None or pod["metadata"].get("deletionTimestamp") or pod["metadata"]["uid"] != uids[n]):
                    seen["stopped"][n] = time.time()
        stop.wait(max(0.0, 0.5 - (time.monotonic() - tick)))


def event_count(reason):
    p = kubectl("get", "events", "--field-selector", f"involvedObject.name={NAME},involvedObject.kind=Postgres", "-o", "json", check=False)
    return sum(e.get("count", 1) for e in json.loads(p.stdout)["items"] if e.get("reason") == reason) if p.returncode == 0 else 0


def rolled_events():
    return event_count("Rolled")


def agent_pid(pod):
    node, pids = host_pids(pod)
    script = "for p in " + " ".join(map(str, pids)) + '; do printf "%s " "$p"; tr "\\0" " " < /proc/$p/cmdline; echo; done'
    for line in g.docker("exec", node, "sh", "-c", script, timeout=20).stdout.splitlines():
        if m := re.match(r"(\d+) \S+ agent ", line):
            return node, pids, int(m.group(1))
    raise RuntimeError(f"no agent among the processes of {pod}")


def alive(node, pids):
    script = "for p in " + " ".join(map(str, pids)) + '; do test -e /proc/$p && echo $p; done; true'
    return g.docker("exec", node, "sh", "-c", script, timeout=20, check=False).stdout.split()


def last_rewind(pod):
    return pod_exec(pod, ["sh", "-c", f"stat -c '%i %Y' {PGDATA}/backup_label.old 2>/dev/null; true"]).stdout.strip()


def handovers_asked():
    return event_count("HandedOver")


def roll_image():
    archive = os.path.join(work, "image2.tar")
    g.docker("tag", IMAGE, IMAGE2)
    g.docker("save", "-o", archive, IMAGE2, timeout=120)
    import_images(archive)
    primary = wait_until("one primary, followed by the others, after the import", lambda: settled(3), 60)
    before = pods_now()
    rewound = last_rewind(primary)
    names = sorted(before)
    uids = {n: before[n]["metadata"]["uid"] for n in names}
    first = min((n for n in names if n != primary), key=slot_of)
    old_shapes, idents, old_claims = shapes(), {n: identity(n) for n in names}, set(claims())
    seen = {"most": 0, "stopped": {}}
    stop = threading.Event()
    sampler = threading.Thread(target=sample_pods, args=(names, uids, stop, seen))
    sampler.start()
    asked_before = handovers_asked()
    set_operator_image(IMAGE2)
    say(f"the operator's image is {IMAGE2}")

    def first_leads():
        pod = (pods_now() or {}).get(first)
        return bool(pod) and pod["metadata"]["uid"] != uids[first] and primaries() == [first] and time.time()
    asked = wait_until(f"the handover to {first} is asked or it leads", lambda: handovers_asked() > asked_before and time.time() or first_leads(), 200)
    led = wait_until(f"{first}, replaced first, leads", first_leads, 60)
    replaced_by_then = set(seen["stopped"])
    g.check("roll: one standby's pod is replaced first and the primary changes to that member while no other pod is replaced",
            bool(led) and replaced_by_then == {first}, f"{first} leads; replaced by then {sorted(replaced_by_then)}")

    def follows():
        pod = (pods_now() or {}).get(primary)
        return bool(pod) and pod_sql(primary, "SELECT pg_is_in_recovery()") == "t" and (pod["metadata"]["uid"], primary in seen["stopped"])
    following = wait_until("the old primary follows the new primary", follows, 90)
    g.check("roll: the old primary's pod keeps its UID until it follows", following == (uids[primary], False), f"{following}")

    def replaced():
        now = pods_now() or {}
        return all(n in now and now[n]["metadata"]["uid"] != uids[n] for n in names) and settled(3)
    done = wait_until("every pod is replaced and the cluster follows its primary", replaced, 240)
    stop.set()
    sampler.join()
    g.check("roll: every member pod is replaced and one primary is followed by the others", bool(done))
    g.check("roll: sampled twice a second, never more than one member pod is missing or not ready", seen["most"] <= 1, f"at most {seen['most']}")
    order = sorted(seen["stopped"], key=seen["stopped"].get)
    g.check("roll: the old primary's pod is replaced after the first new member leads, the others one after another",
            len(order) == 3 and order[0] == first and bool(led) and seen["stopped"].get(primary, 0) > led, f"order {order}, first {first}, primary {primary}")
    now = pods_now() or {}
    new_shapes = shapes()
    g.check("roll: every pod carries a new shape and the new image",
            len(now) == 3 and all(new_shapes[n] and new_shapes[n] != old_shapes[n] and now[n]["spec"]["initContainers"][0]["image"] == IMAGE2 for n in names),
            f"{old_shapes} then {new_shapes}")
    g.check("roll: the members and their claims are the same as before",
            all(identity(n) == idents[n] for n in names) and set(claims()) == old_claims, f"{idents}, claims {sorted(claims())}")
    after = settled(3)
    g.check("roll: the old primary returns as a standby, without a rewind", bool(after) and after != primary and last_rewind(primary) == rewound,
            f"primary now {after}, the label of its last copy or rewind {rewound!r} then {last_rewind(primary)!r}")
    if led and asked:
        info("roll: writes not possible around the handover", f"{longest_gap(min(asked, led) - 2):.1f}s, the longest wait between two confirmed writes from the handover on")
    hold_confirmed("roll", 3)
    return new_shapes


def probe_pods():
    p = kubectl("get", "pods", "-l", f"matriarch.io/cluster={NAME},matriarch.io/component=probe", "-o", "jsonpath={.items[*].metadata.name}", check=False)
    return p.stdout.split() if p.returncode == 0 else None


def roll_broken(good):
    before = {n: p["metadata"]["uid"] for n, p in (pods_now() or {}).items()}
    rolled = rolled_events()
    config["postgres"] = {**POSTGRES, "image": BROKEN_IMAGE}
    hand_over(3)
    say(f"postgres.image is {BROKEN_IMAGE}")
    said = wait_until("the answer is needs you, naming the probe and Kubernetes' reason",
                      lambda: (d := report_doc(report())) and d.get("answer") == "needs you"
                      and re.search(r"The probe of the image \S+ failed: .*(ErrImagePull|ImagePullBackOff)", d.get("question", "")) and d, 120)
    g.check("roll: the answer is needs you and its question names the probe pod and Kubernetes' reason", bool(said), report()[:400])
    now = pods_now() or {}
    kept = [n for n in before if n in now and now[n]["metadata"]["uid"] == before[n]]
    g.check("roll: every member keeps its pod and no stop is asked", len(kept) == len(before) and rolled_events() == rolled,
            f"kept {kept} of {sorted(before)}, stops said {rolled} then {rolled_events()}")
    resumed = writes_resume("roll, broken change", time.time())
    g.check("roll: the client's writes go on", bool(resumed))
    healthy = [r for r, _ in events()].count("Healthy")
    config["postgres"] = dict(POSTGRES)
    hand_over(3)
    say("postgres.image is the default again")
    check_healthy("roll, set back", healthy)
    gone = wait_until("no probe pod is left", lambda: probe_pods() == [], 60)
    g.check("roll: set back, the probe pod of the broken image is deleted", bool(gone), f"{probe_pods()}")
    g.check("roll: every pod is in the object's shape and kept its UID", shapes() == good and all((pods_now() or {}).get(n, {}).get("metadata", {}).get("uid") == u for n, u in before.items()),
            f"{good} then {shapes()}")


def roll_restart():
    primary = wait_until("one primary, followed by the others", lambda: settled(3), 60)
    before = pods_now() or {}
    names = sorted(before)
    uids = {n: before[n]["metadata"]["uid"] for n in names}
    old_shapes = shapes()
    seen = {"most": 0, "stopped": {}}
    stop = threading.Event()
    sampler = threading.Thread(target=sample_pods, args=(names, uids, stop, seen))
    sampler.start()
    asked_before, rolled = handovers_asked(), rolled_events()
    config["postgres"] = {**POSTGRES, "settings": {"max_connections": "77"}}
    hand_over(3)
    say("postgres.settings sets max_connections to 77")
    waits = wait_until("the report says it waits for a restart", lambda: "waits for a restart: max_connections" in report_doc(report()).get("why", "") or None, 120)
    g.check("roll, restart: the report says it waits for a restart of max_connections", bool(waits), report()[:300])

    def restarted():
        now = pods_now() or {}
        return (all(n in now and (n == primary or now[n]["metadata"]["uid"] != uids[n]) for n in names) and settled(3)
                and all(pod_sql(n, "SHOW max_connections") == "77" for n in names))
    done = wait_until("every member restarts on max_connections 77", restarted, 240)
    stop.set()
    sampler.join()
    g.check("roll, restart: every standby's pod is restarted, and every member runs max_connections 77", bool(done))
    g.check("roll, restart: sampled twice a second, never more than one member pod is missing or not ready", seen["most"] <= 1, f"at most {seen['most']}")
    order = sorted(seen["stopped"], key=seen["stopped"].get)
    g.check("roll, restart: a standby is restarted first, the primary hands over, and each standby is stopped on the cluster's yes",
            bool(order) and order[0] != primary and handovers_asked() > asked_before and rolled_events() >= rolled + len(names) - 1,
            f"order {order}, primary {primary}, handovers {asked_before} then {handovers_asked()}, stops {rolled} then {rolled_events()}")
    g.check("roll, restart: every pod keeps its shape", shapes() == old_shapes, f"{old_shapes} then {shapes()}")
    hold_confirmed("roll, restart", 3)


def roll_agent():
    primary, victim = a_standby()
    before, ident = pod_info(victim), identity(victim)
    node, pids, agent = agent_pid(victim)
    signal_pids(node, [agent], "KILL")
    say(f"killed {victim}'s agent, host pid {agent}, on {node}")
    gone = wait_until("every process of the container is gone", lambda: not alive(node, pids), 30)
    g.check("roll: its Postgres is gone with the agent", bool(gone), f"still there: {alive(node, pids)}")
    back = wait_until("the container starts again", lambda: (p := pod_info(victim)) and p["running"] and p["restarts"] == before["restarts"] + 1 and p["uid"] == before["uid"] and p, 90)
    g.check("roll: the container starts again in the same pod", bool(back))
    g.check("roll: the member returns as the same member and follows the primary", bool(wait_until("it follows", lambda: settled(3) and identity(victim) == ident, 90)))
    hold_confirmed("roll, agent killed", 3)


def scenario_roll():
    good = roll_image()
    roll_broken(good)
    roll_agent()
    roll_restart()


def build_mute():
    anchor = "func (a *Member) campaign(ctx context.Context, ask cluster.AskFirst) error {"
    src, image = os.path.join(work, "mute-src"), os.path.join(work, "mute-image")
    os.makedirs(src)
    os.makedirs(image)
    for name in ("go.mod", "go.sum", "cmd", "internal", "api", "config", "endpoint", "status"):
        path = os.path.join(g.REPO, name)
        if os.path.isdir(path):
            shutil.copytree(path, os.path.join(src, name))
        elif os.path.exists(path):
            shutil.copy(path, src)
    loop = os.path.join(src, "internal", "member", "loop.go")
    with open(loop) as f:
        text = f.read()
    if text.count(anchor) != 1:
        raise RuntimeError(f"the mute build: the line {anchor!r} matches {text.count(anchor)} times in internal/member/loop.go, and must match exactly once")
    with open(loop, "w") as f:
        f.write(text.replace(anchor, anchor + "\n\treturn nil"))
    g.run(["go", "build", "-C", src, "-o", os.path.join(image, "matriarch"), "./cmd/matriarch"], timeout=120, env=dict(os.environ, GOOS="linux", GOARCH=g.ARCH, CGO_ENABLED="0"))
    with open(os.path.join(image, "Dockerfile"), "w") as f:
        f.write("FROM scratch\nCOPY matriarch /matriarch\nUSER 65532:65532\nENTRYPOINT [\"/matriarch\"]\n")
    g.docker("buildx", "build", "--load", "--provenance=false", "-t", IMAGE_MUTE, image, timeout=120)
    archive = os.path.join(work, "image-mute.tar")
    g.docker("save", "-o", archive, IMAGE_MUTE, timeout=120)
    import_images(archive)
    say(f"built {IMAGE_MUTE}, whose campaign does nothing, and loaded it into the nodes")


def scenario_trial():
    build_mute()
    primary = wait_until("one primary, followed by the others, after the import", lambda: settled(3), 60)
    led = term_of(primary)
    before = pods_now()
    names = sorted(before)
    uids = {n: before[n]["metadata"]["uid"] for n in names}
    old_shapes, old_image = shapes(), operator_image
    first = min((n for n in names if n != primary), key=slot_of)
    set_operator_image(IMAGE_MUTE)
    say(f"the operator's image is {IMAGE_MUTE}")
    asked = wait_until(f"{first}'s pod is replaced", lambda: (p := (pods_now() or {}).get(first)) and p["metadata"]["uid"] != uids[first] and time.time(), 200)
    g.check("trial: the lowest standby's pod is replaced", bool(asked), first)
    if not asked:
        return
    leader = wait_until("an old member leads again, followed by the others", lambda: (found := settled(3)) and found != first and term_of(found) > led and found, 120)
    g.check("trial: an old member leads again", bool(leader) and ((pods_now() or {}).get(leader) or {}).get("metadata", {}).get("uid") == uids[leader], f"{leader}")
    g.check("trial: the client's writes go on", bool(writes_resume("trial", asked)))
    asking = wait_until("the answer says needs you, naming the slot and the member that leads",
                        lambda: (t := report()) and answer_of(t) == "needs you" and f"slot {slot_of(first)}" in report_doc(t).get("question", "")
                        and identity(leader) in report_doc(t).get("question", "") and t, 90)
    g.check("trial: the answer is needs you and its question names the slot and the member that leads", bool(asking), (asking or report())[:500])
    time.sleep(20)
    now = pods_now() or {}
    others = [n for n in names if n != first]
    g.check("trial: no further pod is replaced", all(n in now and now[n]["metadata"]["uid"] == uids[n] and not now[n]["metadata"].get("deletionTimestamp") for n in others),
            f"{sorted(n for n in others if n not in now or now[n]['metadata']['uid'] != uids[n])} changed")
    info("trial: writes not possible around the handover that did not hold", f"{longest_gap(asked - 2):.1f}s, the longest wait between two confirmed writes from the handover on")
    trial_uid, rolled, healthy = now[first]["metadata"]["uid"], rolled_events(), [r for r, _ in events()].count("Healthy")
    set_operator_image(old_image)
    say(f"the operator's image is {old_image} again")
    back = recreated(first, trial_uid, 150)
    g.check("trial: set back, the trial pod is replaced on the cluster's yes", bool(back) and rolled_events() > rolled, f"stops said {rolled} then {rolled_events()}")
    check_healthy("trial, set back", healthy)
    g.check("trial: every pod is in the object's shape", shapes() == old_shapes, f"{old_shapes} then {shapes()}")
    hold_confirmed("trial", 3)


def scenario_exits():
    primary, victim = a_standby()
    before, old = pod_info(victim), identity(victim)
    others = {n: pod_info(n)["uid"] for n in live_names() if n != victim}
    pid = wait_until("the postmaster's pid", lambda: postmaster(victim), 30)
    healthy = [r for r, _ in events()].count("Healthy")
    pod_exec(victim, ["sh", "-c", f"echo 18 > {PGDATA}/PG_VERSION"])
    pod_exec(victim, ["kill", "-9", pid])
    say(f"wrote another major into {victim}'s PG_VERSION and killed its postmaster, pid {pid}")
    asked = []

    def swapped():
        if (t := report()) and answer_of(t) == "needs you":
            asked.append(report_doc(t).get("question", ""))
        current = settled(3, but=victim)
        ids = rule_ids(current) if current else []
        return current if current and old not in ids and len(ids) == 3 else None
    done = wait_until("the member is replaced and the old identity leaves the membership", swapped, 150)
    g.check("exits: the member that cannot start is replaced, and the old identity leaves the membership", bool(done), rule_of(done) if done else "")
    g.check("exits: no question is asked while it is replaced", not asked, "; ".join(asked))
    now = {n: (pod_info(n) or {}).get("uid") for n in others}
    g.check("exits: no other pod is replaced", now == others, f"{others} then {now}")
    gone = wait_until("the old member is erased", lambda: before["claim"] not in claims() and len(claims()) == 3, 120)
    g.check("exits: the old member's disk is erased and no disk is left over", bool(gone), f"claims {claims()}")
    check_healthy("exits", healthy)
    g.check("exits: the client's writes go on", bool(writes_resume("exits", time.time())))
    check_spread("exits")
    hold_confirmed("exits", 3)


def scenario_rebuild():
    primary = wait_until("one primary, followed by the others", lambda: settled(3), 60)
    if not g.check("rebuild: one primary, followed by the others, before the schedule is set", bool(primary)):
        return
    old_claims, old_ids = set(claims()), set(rule_ids(primary))
    healthy = [r for r, _ in events()].count("Healthy")
    before = time.time()
    config["timing"] = {**config["timing"], "rebuildEvery": "30s"}
    hand_over(3)
    say("timing.rebuildEvery is 30s")
    try:
        def rebuilt():
            current = settled(3)
            ids = set(rule_ids(current)) if current else set()
            return current if current and len(ids) == 3 and len(ids - old_ids) >= 1 and len(set(claims()) - old_claims) >= 1 else None
        done = wait_until("one standby is replaced and the cluster is whole again", rebuilt, 240)
        g.check("rebuild: one standby is replaced on the schedule and the cluster is whole again", bool(done), f"members {sorted(old_ids)} then {rule_of(done) if done else ''}")
        g.check("rebuild: the primary stays", bool(done) and identity(primary) in rule_ids(done) and primaries() == [primary], f"{primary} leads: {primaries()}")
        g.check("rebuild: the client's writes go on", bool(writes_resume("rebuild", before)))
        young = wait_until("the age of the last proven restore drops", lambda: (r := report()) and (age := report_doc(r).get("numbers", {}).get("provenRestoreAgeSeconds")) is not None and age < time.time() - before and r, 120)
        g.check("rebuild: the age of the last proven restore is below the time since the schedule began", bool(young), (young or report())[:400])
    finally:
        config["timing"] = {k: v for k, v in config["timing"].items() if k != "rebuildEvery"}
        hand_over(3)
        say("timing.rebuildEvery is set back")
    gone = wait_until("the disks are as many as the members", lambda: len(claims()) == 3, 120)
    g.check("rebuild: the replaced disk is erased and no disk is left over", bool(gone), f"claims {claims()}")
    check_healthy("rebuild, set back", healthy)
    check_spread("rebuild")
    hold_confirmed("rebuild", 3)


REPLICA_NS = f"{NS}-eu"
REPLICA_NAME = f"{NAME}-eu"
REPLICA_KEY = f"{REPLICA_NAME}-replica-key"
REGION_CLIENT = "region-client"


def copy_secret(name, to, labels, ns=REPLICA_NS):
    doc = json.loads(kubectl("get", "secret", name, "-o", "json").stdout)
    meta = {"name": to, "namespace": ns} | ({"labels": doc["metadata"].get("labels", {})} if labels else {})
    apply({"apiVersion": "v1", "kind": "Secret", "metadata": meta, "type": doc.get("type", "Opaque"), "data": doc.get("data", {})}, ns=ns)


def in_region(argv, timeout):
    return pod_exec(REGION_CLIENT, argv, container=REGION_CLIENT, timeout=timeout + 8, ns=REPLICA_NS)


def region_psql(uri_file, sql, timeout=10, db=common.DB):
    to = g.quote(f"s#/postgres?#/{db}?#")
    p = in_region(["sh", "-c", f'timeout {timeout} psql "$(sed {to} {uri_file})" -XAtq -c {g.quote(sql)}'], timeout)
    return p.returncode == 0, p.stdout.strip(), p.stderr.strip()


def replica_pods():
    return pods_of("replica", REPLICA_NAME, ns=REPLICA_NS)


def replicas_ready(count):
    pods = replica_pods()
    return pods if len(pods) == count and all(is_ready(p) for p in pods) else None


def scenario_replica():
    primary = settled(3)
    member_ids = {identity(n) for n in live_names()}
    kubectl("create", "namespace", REPLICA_NS, namespaced=False)
    copy_secret(CREDENTIALS, CREDENTIALS, False)
    copy_secret(KEY_SECRET, KEY_SECRET, False)
    set_password(REPLICA_NS)
    make_issuer(REPLICA_NS, root_from=NS)
    say(f"copied the credentials and the key into {REPLICA_NS}, with the password and the home CA; the region's controller writes the application's Secret")
    replica = {"name": REPLICA_NAME, "postgres": dict(POSTGRES),
               "archive": {"store": store_url(), "credentials": CREDENTIALS, "key": KEY_SECRET},
               "replica": {"endpoint": NAME, "writeName": f"{WRITE_SERVICE}.{NS}.svc.cluster.local", "instances": 2},
               "timing": {"primaryLost": "2s"}}
    install(replica, ns=REPLICA_NS)
    apply({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": REGION_CLIENT}, "spec": {
        "automountServiceAccountToken": False, "enableServiceLinks": False, "terminationGracePeriodSeconds": 1,
        "containers": [{"name": REGION_CLIENT, "image": g.IMAGE, "imagePullPolicy": "IfNotPresent", "command": ["sleep", "infinity"],
                        "volumeMounts": [{"name": "app", "mountPath": g.APP_DIR, "readOnly": True}]}],
        "volumes": [{"name": "app", "secret": {"secretName": APP_SECRET, "defaultMode": 0o440}}]}}, ns=REPLICA_NS)

    held = lambda: secret(REPLICA_KEY, REPLICA_NS) or {}
    kept = wait_until(f"{REPLICA_KEY} holds the certificate cert-manager made", lambda: {"tls.key", "tls.crt", "ca.crt"} <= set(held()) and held(), 120)
    home_authority = (secret(APP_SECRET) or {}).get("ca.crt", "").strip()
    g.check(f"replica: {REPLICA_KEY} holds the replicas' key and a certificate cert-manager made from the same root as the home cluster's; no certificate was copied",
            bool(kept) and bool(home_authority) and kept["ca.crt"].strip() == home_authority and secret(f"{NAME}-replica-certificate", REPLICA_NS) is None,
            f"secret keys {sorted(kept or held())}")

    ready = wait_until("both replica pods are ready", lambda: replicas_ready(2), 240)
    names = sorted(p["metadata"]["name"] for p in ready or [])
    zones = {p["metadata"].get("labels", {}).get("topology.kubernetes.io/zone") for p in ready or []}
    owned = {next((v["persistentVolumeClaim"]["claimName"] for v in p["spec"]["volumes"] if "persistentVolumeClaim" in v), "") for p in ready or []}
    g.check(f"replica: {REPLICA_NAME}-replica-0 and -1 are ready in {REPLICA_NS}, each on its own disk, in two zones",
            names == [f"{REPLICA_NAME}-replica-0", f"{REPLICA_NAME}-replica-1"] and len(owned) == 2 and len(zones) == 2,
            f"pods {names}, claims {sorted(owned)}, zones {sorted(z or '' for z in zones)}")
    if not ready:
        return
    idents = {n: wait_until(f"{n}'s identity", lambda n=n: common.member_file(pod_exec(n, ["cat", f"{DATA}/member"], ns=REPLICA_NS)).get("id"), 60) for n in names}

    ips = ", ".join(f"'{(p.get('status') or {}).get('podIP')}'" for p in ready)
    reached = pod_sql(primary, f"SELECT count(*) FROM pg_stat_activity WHERE host(client_addr) IN ({ips})")
    senders = pod_sql(primary, "SELECT count(*) FROM pg_stat_replication")
    g.check("replica: the primary has no connection from a read replica, streams only to the two other members, and the commit rule names exactly the three members",
            reached == "0" and senders == "2" and set(rule_ids(primary)) == member_ids,
            f"connections from the replicas {reached}, senders {pod_sql(primary, 'SELECT string_agg(application_name, chr(44)) FROM pg_stat_replication')}; rule {rule_of(primary)}")

    wanted = {WRITE_SERVICE: f"{WRITE_SERVICE}.{NS}.svc.cluster.local", READ_SERVICE: f"{REPLICA_NAME}-readers.{REPLICA_NS}.svc.cluster.local"}
    got = {n: (json.loads(p.stdout) if (p := kubectl("get", "service", n, "-o", "json", check=False, ns=REPLICA_NS)).returncode == 0 else {}) for n in wanted}
    g.check(f"replica: in {REPLICA_NS} the region's write name is an ExternalName pointing at the home write name, and its read name one pointing at the replica install's own name",
            all(svc.get("spec", {}).get("type") == "ExternalName" and svc["spec"].get("externalName") == wanted[n] for n, svc in got.items()),
            "; ".join(f"{n} -> {svc.get('spec', {}).get('type')} {svc.get('spec', {}).get('externalName')}" for n, svc in got.items()))
    budget = kubectl("get", "poddisruptionbudget", "-o", "name", check=False, ns=REPLICA_NS).stdout.strip()
    g.check("replica: the replica install has no disruption budget", budget == "", budget)

    replica_ips = {f"true {(p.get('status') or {}).get('podIP')}" for p in replica_pods()}
    seen = {}

    def served():
        answers = read_answers(client=in_region)
        seen.clear()
        for answer in answers:
            seen[answer[:100]] = seen.get(answer[:100], 0) + 1
        return len(answers) == 40 and set(seen) == replica_ips
    g.check("replica: 40 connections with the copied Secret's read-uri, resolved in the region and verified in full against the home authority, are all served by the two read replicas, each by some",
            bool(wait_until("the region's read name reaches both replicas", served, 60)), f"wanted {sorted(replica_ips)}, the last 40 answered {seen}")
    ok, out, err = region_psql(URI_FILE, "SELECT pg_is_in_recovery()")
    g.check("replica: the copied Secret's uri, resolved in the region, reaches the home primary through the home write name", ok and out == "f", f"saw '{out}' {err[:120]}")
    ok, _, err = region_psql(URI_FILE, f"INSERT INTO gate_writes VALUES ({10_000_000 + int(time.time()) % 1_000_000})")
    g.check("replica: a write through the region's write name is confirmed", ok, err[:160])

    done = set(confirmed())
    holds = wait_until("both replicas hold every confirmed write", lambda: all(done <= (common.rows(lambda pod, sql, **k: pod_sql(pod, sql, ns=REPLICA_NS, **k), n) or set()) for n in names), 60)
    g.check("replica: each read replica holds every write confirmed before, replayed from the store", bool(holds), f"{len(done)} confirmed")

    def reported():
        doc = report_doc(report(REPLICA_NAME, ns=REPLICA_NS))
        return doc if doc.get("answer") == "healthy" and set(idents.values()) <= set(doc.get("numbers", {}).get("lagSeconds") or {}) else None
    g.check("replica: the replica install's /status has the lag of both replicas and the answer is healthy",
            bool(wait_until("its /status reports both", reported, 90)), report(REPLICA_NAME, ns=REPLICA_NS)[:400])

    kubectl("delete", "namespace", REPLICA_NS, "--wait=true", namespaced=False, timeout=180)
    say(f"deleted the namespace {REPLICA_NS}")
    after = settled(3)
    g.check("replica: with the region gone the primary streams to the same two members and the commit rule is the same",
            bool(after) and pod_sql(after, "SELECT count(*) FROM pg_stat_replication") == "2" and set(rule_ids(after)) == member_ids, f"rule {rule_of(after) if after else 'no primary'}")
    check_healthy("replica")
    hold_confirmed("replica", 3)


ONE_NS = f"{NS}-one"
ONE_NAME = f"{NAME}-one"
ONE_POD = f"{ONE_NAME}-slot-0"
ONE_SCRATCH = f"{ONE_NAME}-scratch"


def one_sql(sql, timeout=5):
    return pod_sql(ONE_POD, sql, timeout=timeout, ns=ONE_NS)


def one_psql(sql, timeout):
    p = pod_exec(ONE_POD, ["timeout", str(timeout), f"{BIN}/psql", "-h", DATA, "-U", "postgres", "-d", "postgres", "-XAtq", "-c", sql], timeout=timeout + 8, ns=ONE_NS)
    return p.returncode == 0, (p.stdout if p.returncode == 0 else p.stderr or f"exit {p.returncode}").strip()


def one_lines():
    for name, _, _ in one_objects("pods", "member"):
        print(f"---- {name} last 40 agent lines", kubectl("logs", name, "-c", "postgres", "--tail=40", check=False, timeout=20, ns=ONE_NS).stdout, sep="\n", flush=True)
        print(f"---- {name} postgres.log", pod_exec(name, ["tail", "-n", "12", f"{DATA}/postgres.log"], ns=ONE_NS).stdout, sep="\n", flush=True)


def one_objects(kind, component):
    p = kubectl("get", kind, "-l", f"matriarch.io/cluster={ONE_NAME},matriarch.io/component={component}", "-o", "json", check=False, ns=ONE_NS)
    items = json.loads(p.stdout)["items"] if p.returncode == 0 else []
    return [(i["metadata"]["name"], i["metadata"]["uid"], bool(i["metadata"].get("deletionTimestamp"))) for i in items]


def one_serves():
    return one_sql("SELECT pg_is_in_recovery()") == "f" and one_sql("SHOW synchronous_standby_names") == "store"


def one_history():
    out = one_sql("SELECT left(pg_walfile_name(pg_current_wal_lsn()), 8)")
    return int(out, 16) if out else None


def one_rows():
    out = one_sql("SELECT n FROM gate_one", timeout=10)
    return None if out is None else {int(x) for x in out.split()}


def scenario_single():
    kubectl("create", "namespace", ONE_NS, namespaced=False)
    copy_secret(CREDENTIALS, CREDENTIALS, False, ns=ONE_NS)
    copy_secret(KEY_SECRET, KEY_SECRET, False, ns=ONE_NS)
    set_password(ONE_NS)
    make_issuer(ONE_NS)
    one = {"name": ONE_NAME, "instances": 1, "postgres": dict(POSTGRES),
           "archive": {"store": store_url("-one"), "credentials": CREDENTIALS, "key": KEY_SECRET},
           "timing": {"primaryLost": "2s", "rebuildEvery": "30s"}}
    install(one, ns=ONE_NS)
    start = len(g.results)
    served = wait_until("the one instance serves with the store as its synchronous standby", one_serves, 180)
    g.check("single: the operator makes one disk and one pod; the instance founds the cluster and its commit rule names the store", bool(served),
            f"pods {one_objects('pods', 'member')}, claims {one_objects('pvc', 'member')}")
    if not served:
        one_lines()
        return
    made = one_psql("CREATE TABLE IF NOT EXISTS gate_one (n int PRIMARY KEY)", 5)
    inserts = {n: one_psql(f"INSERT INTO gate_one VALUES ({n})", 15) for n in range(1, 21)}
    written = {n for n, (ok, _) in inserts.items() if ok}
    refused = [why for ok, why in [made, *inserts.values()] if not ok]
    g.check("single: commits on the one instance get their yes", made[0] and len(written) == 20,
            f"{len(written)} of 20 confirmed" + (f"; first refused: {refused[0][:200]}" if refused else ""))

    began = time.time()
    proving = wait_until("the scratch proof's pod and claim appear", lambda: one_objects("pods", "scratch") and one_objects("pvc", "scratch"), 120)
    g.check(f"single: the scratch proof runs on the schedule as {ONE_SCRATCH}, a pod and a claim of its own", bool(proving) and proving[0][0] == ONE_SCRATCH, f"{proving}")
    cleared = proving and wait_until("the scratch proof leaves no pod and no claim", lambda: not one_objects("pods", "scratch") and not one_objects("pvc", "scratch"), 180)
    proven = cleared and wait_until("the age of the last proven restore drops", lambda: (age := report_doc(report(ONE_NAME, ns=ONE_NS)).get("numbers", {}).get("provenRestoreAgeSeconds")) is not None and age < time.time() - began, 60)
    g.check("single: the proof is filed and leaves no claim behind", bool(cleared and proven), report(ONE_NAME, ns=ONE_NS)[:300])

    number = one_history()
    old_pod = one_objects("pods", "member")
    old_claim = one_objects("pvc", "member")
    kubectl("delete", "pvc", old_claim[0][0], "--wait=false", ns=ONE_NS)
    say(f"deleted the claim {old_claim[0][0]}; its pod still holds it")
    time.sleep(10)
    pods, claims_now = one_objects("pods", "member"), one_objects("pvc", "member")
    waiting = "restored from the store once Kubernetes reports its old pod and disk gone" in report(ONE_NAME, ns=ONE_NS)
    g.check("single: while the old pod and claim exist the operator makes no new disk and no new pod, and the report says it waits",
            pods == old_pod and [c[1] for c in claims_now] == [old_claim[0][1]] and waiting, f"pods {pods}, claims {claims_now}, waiting said {waiting}")
    lost_at = time.monotonic()
    kubectl("delete", "pod", ONE_POD, "--grace-period=2", "--wait=false", ns=ONE_NS)
    say(f"deleted the pod {ONE_POD}")
    restored = wait_until("a new disk and pod, restored from the store", lambda: (c := one_objects("pvc", "member")) and c[0][1] != old_claim[0][1] and one_serves(), 240)
    present, again = one_rows(), one_history()
    g.check("single: once the old pod and claim are gone it is restored from the store onto the next history number with every confirmed write",
            bool(restored) and present is not None and written <= present and again is not None and number is not None and again > number,
            f"history {number} then {again}, {len(present or ())} of {len(written)} rows, serving after {time.monotonic() - lost_at:.1f}s")
    if not all(g.results[start:]):
        one_lines()
    kubectl("delete", "namespace", ONE_NS, "--wait=false", namespaced=False)
    say(f"deleting the namespace {ONE_NS}; the cluster's own deletion finishes it")


EXTENSION = "gate_only"


def cluster_name(n):
    return NAME if n == 1 else f"{NAME}-{n}"


def alias_wanted(cluster):
    return {WRITE_SERVICE: f"{cluster}-writers.{NS}.svc.cluster.local", READ_SERVICE: f"{cluster}-readers.{NS}.svc.cluster.local"}


def alias_targets():
    got = {}
    for name in alias_wanted(NAME):
        p = kubectl("get", "service", name, "-o", "jsonpath={.spec.externalName}", check=False)
        got[name] = p.stdout.strip() if p.returncode == 0 else ""
    return got


def endpoint_objects():
    p = kubectl("get", "service,secret", "-l", f"matriarch.io/endpoint={NAME}", "-o", "json", check=False)
    items = json.loads(p.stdout)["items"] if p.returncode == 0 else []
    return {f"{i['kind']}/{i['metadata']['name']}": i["metadata"]["uid"] for i in items}, (secret(APP_SECRET) or {}).get("password", "")


def said(reason, *words):
    return [m for r, m in events() if r == reason and all(w in m for w in words)]


def removed(name, *words):
    return not member_pods(name) and not claims(name=name) and bool(said("RemoveCluster", f"Removed the cluster {name}:", *words))


def refused(*words):
    refusal = report_doc(report()).get("refusal", "")
    return refusal if all(w in refusal for w in words) else None


def hold_switch():
    def members():
        return [p["metadata"]["name"] for p in pods_of("member", of="config") if p["metadata"]["labels"].get("matriarch.io/cluster") != NAME]
    return common.holding_switch(members, pod_sql, pod_session, lambda sql: client_psql(URI_FILE, sql), wait_until)


def switch_held(holding, cluster):
    thread, held = holding
    thread.join(600)
    made, why = held[0] if held else (False, "still waiting")
    ok, out, err = client_psql(URI_FILE, "SELECT count(*) FROM pg_largeobject_metadata")
    g.check(f"upgrade: the large object that holds {cluster}'s switch back was made once its primary subscribed and before it applies", made and ok and out == "1", why if not made else err[:200] or out)


def unlink():
    return client_psql(URI_FILE, "SELECT lo_unlink(oid) FROM pg_largeobject_metadata")[0]


HOLD_APPLY = "BEGIN; LOCK TABLE gate_writes IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(600)"


def hold_apply(primary):
    threading.Thread(target=lambda: pod_sql(primary, HOLD_APPLY, timeout=600, db=common.DB), daemon=True).start()
    held = "SELECT count(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation WHERE c.relname = 'gate_writes' AND l.mode = 'AccessExclusiveLock' AND l.granted"
    return bool(wait_until("the follower's apply is held", lambda: pod_sql(primary, held, db=common.DB) == "1" or None, 30))


def release_apply(primary):
    pod_sql(primary, f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query = '{HOLD_APPLY}'", db=common.DB)


def built_besides(serving, but=()):
    p = kubectl("get", "configmaps", "-l", f"matriarch.io/config={NAME}", "-o", "json", check=False)
    items = json.loads(p.stdout)["items"] if p.returncode == 0 else []
    names = sorted({i["metadata"]["labels"].get("matriarch.io/cluster", "") for i in items} - {serving, *but})
    return next((n for n in names if re.fullmatch(rf"{re.escape(NAME)}-\d+", n)), None)


LOGICAL_SLOTS = "SELECT count(*) FROM pg_replication_slots WHERE slot_type = 'logical'"
FREEZES = "SELECT count(*) FROM pg_event_trigger WHERE evtname LIKE 'mtr\\_freeze%'"


def scenario_upgrade():
    primary = settled(3)
    serving = folder()
    directory = "/run/matriarch/extension"
    script = (f"mkdir -p {directory} && printf %s {g.quote(chr(10).join(['default_version = ' + chr(39) + '1.0' + chr(39), 'relocatable = true', '']))} > {directory}/{EXTENSION}.control"
              f" && echo '-- no objects' > {directory}/{EXTENSION}--1.0.sql"
              f" && {program('psql')} -h {DATA} -U postgres -d {common.DB} -XAtq -c {g.quote(f'CREATE EXTENSION {EXTENSION}')}")
    tries = []

    def made():
        tries.append(pod_exec(primary, ["sh", "-c", script], timeout=20))
        return tries[-1].returncode == 0
    if not g.check(f"upgrade: an extension no image holds, {EXTENSION}, is made in the database {common.DB} on {NAME}",
                   wait_until("the extension is made before the agent removes its files", made, 20), tries[-1].stderr.strip()[-300:]):
        return
    pods = {p["metadata"]["name"]: p["metadata"]["uid"] for p in member_pods()}
    endpoint = endpoint_objects()
    config["postgres"]["image"] = g.IMAGE
    install(config)
    say(f"upgrade: postgres.image is {g.IMAGE}; {NAME} runs {OLD_IMAGE}")
    refused_build = wait_until("a cluster is built", lambda: built_besides(NAME), 120)
    building = refused_build and wait_until(f"{refused_build} is built", lambda: said("BuildCluster", f"cluster {refused_build} "), 60)
    g.check(f"upgrade: the operator builds {refused_build} from {NAME}, said in a BuildCluster event", bool(building), f"{said('BuildCluster')}")
    if not refused_build:
        return

    refusal = wait_until(f"{refused_build} is refused, naming the extension", lambda: refused(refused_build, EXTENSION, common.DB, g.IMAGE), 300)
    since = time.time()
    g.check(f"upgrade: {refused_build}'s check stops the upgrade: the refusal on /status names the extension, its database and the image; {NAME} still serves on its own pods",
            bool(refusal) and report_doc(report()).get("serves") is True and {p["metadata"]["name"]: p["metadata"]["uid"] for p in member_pods()} == pods
            and bool(writes_resume("upgrade", since)), (refusal or report_doc(report()).get("refusal", ""))[:400])
    claimed = [c for c in store_claims() if c.get("FromCluster") == serving]
    slots, freezes = pod_sql(primary, LOGICAL_SLOTS, db=common.DB), pod_sql(primary, FREEZES, db=common.DB)
    g.check(f"upgrade: the refused build leaves nothing behind: no claim in the store from {NAME}'s folder, no slot and no freeze on {NAME}",
            not claimed and slots == "0" and freezes == "0", f"claims {claimed}, logical slots {slots}, freezes {freezes}")
    config["postgres"]["image"] = OLD_IMAGE
    install(config)
    say(f"upgrade: postgres.image is {OLD_IMAGE} again")
    gone = wait_until(f"{refused_build} is removed", lambda: removed(refused_build, "no longer asks"), 180)
    primary = gone and wait_until(f"{NAME} is settled", lambda: settled(3), 60)
    dropped = primary and pod_sql(primary, f"DROP EXTENSION {EXTENSION}", db=common.DB) is not None
    g.check(f"upgrade: with postgres.image set back the operator removes {refused_build}, said in a RemoveCluster event, and {EXTENSION} is dropped",
            bool(dropped), f"{said('RemoveCluster')}")
    if not dropped:
        return
    switching = hold_switch()
    config["postgres"]["image"] = g.IMAGE
    install(config)
    say(f"upgrade: postgres.image is {g.IMAGE} again")
    built = wait_until("a cluster is built again", lambda: built_besides(NAME), 120)
    building = built and wait_until(f"{built} is built", lambda: said("BuildCluster", f"cluster {built} "), 60)
    g.check(f"upgrade: with the extension fixed the operator builds {built} from {NAME} again, said in a BuildCluster event", bool(building), f"{said('BuildCluster')}")
    if not built:
        return
    up = wait_until(f"{built} is settled", lambda: settled(3, built), 300)
    major = up and pod_sql(up, "SHOW server_version_num")
    g.check(f"upgrade: {built} founds, upgraded by pg_upgrade: one primary on Postgres 19, followed by the other two", bool(up) and str(major).startswith("19"), f"{up}, {major}")
    switch_held(switching, built)
    if not up:
        return

    primary = settled(3)
    term = term_of(primary)
    kubectl("delete", "pod", primary, "--grace-period=2", "--wait=false")
    say(f"upgrade: deleted {primary}, the primary of {NAME}, term {term}")
    broken = wait_until(f"{built} is removed", lambda: said("RemoveCluster", f"cluster {built}:", "broken"), 150)
    g.check(f"upgrade: {NAME}'s primary lost breaks {built}'s following; the operator removes {built}, said in a RemoveCluster event", bool(broken), f"{said('RemoveCluster')}")
    again = wait_until("a cluster is built by itself", lambda: built_besides(NAME, but=(built,)), 300)
    building = again and wait_until(f"{again} is built", lambda: said("BuildCluster", f"cluster {again} "), 60)
    gone = wait_until(f"{built}'s pods and disks are gone", lambda: removed(built), 120)
    g.check(f"upgrade: the operator builds {again} by itself once {built} is gone, said in a BuildCluster event", bool(building) and bool(gone), f"{said('BuildCluster')}")
    if not again:
        return
    refusal = wait_until(f"{again} is refused while a large object exists", lambda: refused(again, "large objects: 1"), 240)
    g.check(f"upgrade: {again} is refused while a large object exists, and the refusal on /status names it", bool(refusal), report_doc(report()).get("refusal", "")[:400])
    switching = hold_switch()
    unlink()
    up = wait_until(f"{again} is settled", lambda: settled(3, again), 300)
    g.check(f"upgrade: once the large object is gone, {again} founds: one primary, followed by the other two", bool(up), f"{up}")
    switch_held(switching, again)
    if not up:
        return

    held = hold_apply(up)
    say(f"upgrade: {again}'s apply is held by a lock on {up}")
    try:
        unlink()
        not_live = held and wait_until("the switch is refused as not live, and db serves",
                                       lambda: (d := report_doc(report())) and f"the following of {again} is not live" in d.get("why", "") and d.get("serves") is True and d, 120)
        g.check(f"upgrade: with {again}'s apply held its switch is refused while its following is not live, and {NAME} serves", bool(not_live), json.dumps(not_live)[:400] if not_live else report()[:400])
    finally:
        kept = set(confirmed())
        release_apply(up)
    since = time.time()
    moved = wait_until(f"the endpoint's names point at {again}", lambda: alias_targets() == alias_wanted(again), 240)
    g.check(f"upgrade: once it applies again, the switch is asked again and {again} takes the endpoint: its write name and read name point at {again}'s own names", bool(moved), f"{alias_targets()}")
    g.check("upgrade: the client's writes go on through the Secret's strings", bool(writes_resume("upgrade", since, 120)))
    info("upgrade: the write stop", f"{longest_gap(since):.1f}s")
    gone = wait_until(f"{NAME}'s pods and disks are gone", lambda: removed(NAME, f"stopped at the change to {again}"), 180)
    g.check(f"upgrade: {NAME} stops at the switch: its pods and disks are removed, said in a RemoveCluster event", bool(gone),
            f"{said('RemoveCluster')}")
    after = endpoint_objects()
    g.check("upgrade: the endpoint's Services and Secrets are the same objects, and the application's password is the same", bool(endpoint[0]) and after == endpoint,
            f"before {endpoint[0]}, after {after[0]}, password {'same' if after[1] == endpoint[1] else 'changed'}")
    hold()
    try:
        done = set(confirmed())
        primary = wait_until(f"{again} is settled", lambda: settled(3, again), 120)
        on = primary and wait_until(f"{again} holds every confirmed row", lambda: (r := rows(primary)) is not None and done <= r, 90)
        g.check(f"upgrade: with writes held, every confirmed write is on {again}", bool(on), f"{len(done)} confirmed")
    finally:
        resume()
    if not on:
        return
    old = folder()
    config["postgres"]["image"] = OLD_IMAGE
    install(config)
    say(f"upgrade: postgres.image is {OLD_IMAGE} again; {again} runs {g.IMAGE}")
    back = cluster_name(int(again.rsplit("-", 1)[-1]) + 1)
    went_back("upgrade: the way back", again, old, back, 3, kept)


def serving_members(name, count):
    names = live_names(name)
    if len(names) != count:
        return None
    if count > 1:
        return settled(count, name)
    found = primaries(names)
    return found[0] if len(found) == 1 else None


def restart_operator(label):
    pod = operator_pod()
    kubectl("delete", "pod", pod, "--grace-period=2", "--wait=false", ns=OPERATOR_NS)
    say(f"{label}: deleted the operator's pod {pod}")
    return bool(wait_until("the operator answers again", lambda: (operator_pod() not in ("", pod) and report()) or None, 120))


def moved(label, before, old, after, count, why, restart=False, given_up=frozenset()):
    since = time.time()
    building = wait_until(f"{after} is built", lambda: said("BuildCluster", f"cluster {after} "), 180)
    g.check(f"{label}: the operator builds {after} from {before}, said in a BuildCluster event: {why}", bool(building), f"{said('BuildCluster')}")
    if restart:
        g.check(f"{label}: the operator restarted in the middle of the move answers again, knowing {after} from Kubernetes and the store alone", restart_operator(label))
    claim = wait_until(f"{after}'s claim takes {before}'s folder over", lambda: next((c for c in store_claims() if c.get("TakesOver") == old), None), 600)
    g.check(f"{label}: {after} claims once built ahead, naming {before}'s folder as the one it takes over", bool(claim), json.dumps(claim)[:300] if claim else "no claim")
    taken = wait_until(f"the endpoint's names point at {after}", lambda: alias_targets() == alias_wanted(after), 600)
    g.check(f"{label}: {before} stops at its \"stopped here\" marker, and {after} replays up to it and takes the endpoint", bool(taken), f"{alias_targets()}")
    claimed_at = next((at for name, at in stored_at("", "foundings/").items() if (store_doc("", name) or {}).get("TakesOver") == old), "")
    stopped_at = stored_at("", f"{old}/stopped.json").get(f"{old}/stopped.json", "")
    g.check(f"{label}: S3 took {after}'s claim no later than {before}'s \"stopped here\" marker", "" < claimed_at <= stopped_at, f"claim {claimed_at}, marker {stopped_at}")
    stopped = store_doc("", f"{old}/stopped.json") or {}
    last, end = stopped.get("Last", 0), (stopped.get("History") or {}).get("End", 0)
    g.check(f"{label}: {before}'s \"stopped here\" marker names the last record {after} replays through, which ends where the marker's history ends", 0 < last < end, json.dumps(stopped)[:300])
    primary = taken and wait_until(f"{after} serves with {count} members", lambda: serving_members(after, count), 300)
    g.check(f"{label}: {after} runs {count} members, one of them the primary", bool(primary), f"{live_names(after)}")
    if count > 1 and claim:
        members = (claim.get("Membership") or {}).get("Members") or []
        founded = store_doc("", f"{claim.get('Cluster')}/founded.json") or {}
        g.check(f"{label}: the claim names all {count} members, each built ahead, and {after} is founded before its first copy exists",
                len(members) == count and bool(founded) and not founded.get("Copy"), f"members {members}, founded {json.dumps(founded)[:200]}")
        g.check(f"{label}: no loss event is said", not said("Loss"), f"{said('Loss')}")
    g.check(f"{label}: the client's writes go on through the Secret's strings", bool(writes_resume(label, since, 180)))
    info(f"{label}: the write stop", f"{longest_gap(since):.1f}s")
    gone = wait_until(f"{before}'s pods and disks are gone", lambda: removed(before), 240)
    g.check(f"{label}: {before}'s pods and disks are removed, said in a RemoveCluster event", bool(gone), f"{said('RemoveCluster')}")
    if not primary:
        return None
    hold()
    try:
        done = set(confirmed()) - given_up
        on = wait_until(f"{after} holds every confirmed row", lambda: (r := rows(primary)) is not None and done <= r, 90)
        g.check(f"{label}: with writes held, every confirmed write{' but those the way back gave up' if given_up else ''} is on {after}", bool(on), f"{len(done)} confirmed")
    finally:
        resume()
    return primary, claim


GAVE_UP = re.compile(r"the way back gave up (\d+) commits of \S+?(?:, the first at (\S+?))?\.?$")


def went_back(label, before, old, after, count, kept):
    since = time.time()
    building = wait_until(f"{after} is built", lambda: said("BuildCluster", f"cluster {after} ", "older than"), 180)
    g.check(f"{label}: the operator builds {after} back from the folder {before} was upgraded from, said in a BuildCluster event", bool(building), f"{said('BuildCluster')}")
    claim = wait_until(f"{after}'s claim takes {before}'s folder over", lambda: next((c for c in store_claims() if c.get("TakesOver") == old), None), 600)
    g.check(f"{label}: the way back is a move back: {after}'s claim is founded from another folder than {before}'s and takes {before}'s over",
            bool(claim) and claim.get("FromCluster") not in ("", old), json.dumps(claim)[:300] if claim else "no claim")
    taken = wait_until(f"the endpoint's names point at {after}", lambda: alias_targets() == alias_wanted(after), 600)
    g.check(f"{label}: {before} stops, and {after} takes the endpoint", bool(taken), f"{alias_targets()}")
    primary = taken and wait_until(f"{after} serves with {count} members", lambda: serving_members(after, count), 300)
    major = primary and pod_sql(primary, "SHOW server_version_num")
    g.check(f"{label}: {after} runs Postgres 18 again with {count} members, one of them the primary", bool(primary) and str(major).startswith("18"), f"{live_names(after)}, {major}")
    g.check(f"{label}: the client's writes go on through the Secret's strings", bool(writes_resume(label, since, 180)))
    gone = wait_until(f"{before}'s pods and disks are gone", lambda: removed(before), 240)
    g.check(f"{label}: {before}'s pods and disks are removed, said in a RemoveCluster event", bool(gone), f"{said('RemoveCluster')}")
    if not primary:
        return None
    hold()
    try:
        on = wait_until(f"{after} holds every kept row", lambda: rows(primary), 90) or set()
        given_up = set(confirmed()) - on
        g.check(f"{label}: with writes held, every write confirmed before {before} took over is on {after}", kept <= on, f"{len(kept - on)} of {len(kept)} missing")
    finally:
        resume()
    counted = wait_until("a GivenUp event names the commits the way back gave up", lambda: next(filter(None, map(GAVE_UP.search, said("GivenUp"))), None), 300)
    commits = int(counted.group(1)) if counted else -1
    first_kept = min((n for n in on if given_up and n > min(given_up)), default=None)
    unknown = [int(n) for n, *_ in client_lines("unknown") or [] if given_up and int(n) > min(given_up) and (first_kept is None or int(n) < first_kept)]
    g.check(f"{label}: a GivenUp event names the commits the way back gave up, as many as the confirmed writes {after} does not hold and at most the writes of unknown outcome among them more, and when the first was made",
            len(given_up) <= commits <= len(given_up) + len(unknown) and (commits == 0 or bool(counted.group(2))),
            f"{counted.group(0) if counted else said('GivenUp') or report()[:400]}; {len(given_up)} confirmed writes given up, {len(unknown)} of unknown outcome among them")
    return primary, frozenset(given_up)


def scenario_moves():
    endpoint = endpoint_objects()
    old = folder()
    config["instances"] = 1
    install(config)
    say("moves: instances is 1")
    if not (done := moved("moves: 3 to 1", cluster_name(1), old, cluster_name(2), 1, "instances is 1", restart=True)):
        return
    kept, old = set(confirmed()), (done[1] or {}).get("Cluster", "")
    config["postgres"]["image"] = g.IMAGE
    install(config)
    say(f"moves: postgres.image is {g.IMAGE}; the instance runs {OLD_IMAGE}")
    done = moved("moves: a major upgrade on one instance", cluster_name(2), old, cluster_name(3), 1, "postgres.image is Postgres 19")
    major = done and pod_sql(done[0], "SHOW server_version_num")
    g.check(f"moves: {cluster_name(3)} runs Postgres 19, converted on its own disk", str(major).startswith("19"), f"{major}")
    if not done:
        return
    config["postgres"]["image"] = OLD_IMAGE
    install(config)
    say(f"moves: postgres.image is {OLD_IMAGE} again; the instance runs {g.IMAGE}")
    back = went_back("moves: the way back", cluster_name(3), (done[1] or {}).get("Cluster", ""), cluster_name(4), 1, kept)
    if not back:
        return
    old = folder()
    config["instances"] = 3
    install(config)
    say("moves: instances is 3")
    moved("moves: 1 to 3", cluster_name(4), old, cluster_name(5), 3, "instances is 3", given_up=back[1])
    after = endpoint_objects()
    g.check("moves: the endpoint's Services and Secrets are the same objects, and the application's password is the same", bool(endpoint[0]) and after == endpoint,
            f"before {endpoint[0]}, after {after[0]}, password {'same' if after[1] == endpoint[1] else 'changed'}")


def copies_from(position):
    own = folder()
    with s3_forward() as port:
        code, body = s3_request(port, "GET", f"{g.BUCKET}?list-type=2&prefix={store_name()}/{own}/copies/")
    keys = [chunk.split("</Key>")[0] for chunk in body.split("<Key>")[1:]] if code == 200 else []
    names = [k.rsplit("/", 1)[-1] for k in keys]
    return [n for n in names if n.startswith("manifest-") and int(n.split("-")[2], 16) >= position]


def scenario_rotate():
    old, new = g.KEY, base64.b64encode(os.urandom(32)).decode()
    old_id, new_id = key_id(old), key_id(new)
    own = folder()
    before = time.time()
    set_key(new + "\n" + old)
    say(f"the key file holds the new key {new_id} on top of {old_id}")

    def sealed_with(name):
        raw = store_raw("", f"{own}/{name}") or b""
        return raw[4:12].hex() if raw.startswith(b"MTR1") else ""
    markers = wait_until("the markers are sealed again under the new key", lambda: all(sealed_with(n) == new_id for n in ("identity.json", "founded.json")), 120)
    g.check("rotate: the identity and founded markers are sealed again under the new key and still open", bool(markers) and bool(folder_doc("identity.json")),
            f"identity {sealed_with('identity.json')}, founded {sealed_with('founded.json')}")
    primary = settled(3)
    switched = g.lsn(pod_sql(primary, "SELECT pg_switch_wal()") or "0/0") if primary else 0
    copied = bool(switched) and wait_until("a copy starts past the switch to a new segment", lambda: copies_from(switched), 60)
    g.check("rotate: after a switch to a new segment a copy starts in it, so no log it needs shares a segment with log sealed under the old key", bool(copied),
            f"switched at {switched:X}")
    named = wait_until("/status names the old key", lambda: (d := report_doc(report())) and old_id in (d.get("oldKeys") or []) and d, 180)
    g.check("rotate: once the copies and the log sealed with the old key aged out, /status names it as no longer needed, and not the new one",
            bool(named) and new_id not in (named.get("oldKeys") or []), f"after {time.time() - before:.0f}s; oldKeys {report_doc(report()).get('oldKeys')}")
    set_key(new)
    removed = time.time()
    gone = wait_until("/status names no old key", lambda: (d := report_doc(report())) and d.get("oldKeys") == [] and d, 120)
    g.check("rotate: with the old key's line gone, /status names no old key", bool(gone))
    g.check("rotate: the client's writes go on after the old key's line is gone", bool(writes_resume("rotate", removed)))

    primary, victim = a_standby()
    info, was = pod_info(victim), identity(victim)
    if not g.check("rotate: a standby's disk is emptied", bool(info) and bool(empty_disk(info)), f"{victim}"):
        return
    emptied = time.time()
    kubectl("delete", "pod", victim, "--grace-period=2", "--wait=true", timeout=60)
    say(f"emptied {victim}'s disk and deleted its pod")
    back = wait_until("the member comes back with a new identity", lambda: (i := identity(victim)) and i != was and i, 120)
    proven = bool(back) and wait_until("a restore from the store is proven since the disk was emptied",
                                       lambda: (age := report_doc(report()).get("numbers", {}).get("provenRestoreAgeSeconds")) is not None and age < time.time() - emptied, 60)
    g.check("rotate: the emptied disk is filled from the store with only the new key, and its member comes back", bool(proven), f"{was} then {back}")
    hold_confirmed("rotate", 3)


def dump():
    global api_down
    if api_down:
        subprocess.run(["docker", "start", SERVER], capture_output=True)
        wait_until("the API answers", lambda: kubectl("get", "nodes", "--request-timeout=5s", namespaced=False, check=False, timeout=15).returncode == 0, 40, quiet=True)
        api_down = False
    for args in (["get", "pods,pvc", "-o", "wide"], ["get", "services"], ["get", "secrets"], ["get", "events", "--sort-by=.lastTimestamp"], ["get", "postgres,certificates", "-o", "wide"]):
        print(f"---- kubectl {' '.join(args)}", kubectl(*args, check=False, timeout=20).stdout[-4000:], sep="\n", flush=True)
    print("---- the operator's log", kubectl("logs", f"deploy/{RELEASE}", check=False, timeout=20, ns=OPERATOR_NS).stdout, sep="\n", flush=True)
    try:
        said = report()[:1500]
    except Exception as e:
        said = f"unreadable: {e}"
    print("---- the operator's answer", said, sep="\n", flush=True)
    for pod, ns in [(p["metadata"]["name"], NS) for p in pods_of("member", of="config")] + [(p["metadata"]["name"], REPLICA_NS) for p in replica_pods()]:
        script = "; ".join(f"echo '-- {label}'; timeout 5 {program("psql")} -h {DATA} -U postgres -d postgres -XAtq -c {g.quote(sql)} 2>&1" for label, sql in g.STATE)
        print(f"---- {pod} member file", pod_exec(pod, ["cat", f"{DATA}/member"], ns=ns).stdout, sep="\n", flush=True)
        print(f"---- {pod} state", pod_exec(pod, ["sh", "-c", script], timeout=40, ns=ns).stdout, sep="\n", flush=True)
        print(f"---- {pod} last 40 agent lines", kubectl("logs", pod, "-c", "postgres", "--tail=40", check=False, timeout=20, ns=ns).stdout, sep="\n", flush=True)
        print(f"---- {pod} postgres.log", pod_exec(pod, ["tail", "-n", "12", f"{DATA}/postgres.log"], ns=ns).stdout, sep="\n", flush=True)
    print("---- the client's unconfirmed writes", *(" ".join(line) for line in (client_lines("unknown") or [])[-8:]), sep="\n", flush=True)
    failing = re.compile(r"CreateContainerConfigError|failed to sync|couldn't get|timed out waiting|MountVolume.SetUp failed|CreatePodSandbox")
    for node in NODES:
        p = g.docker("logs", "--since", "10m", node, check=False, timeout=20)
        lines = [line[:400] for line in (p.stdout + p.stderr).splitlines() if (POD_PREFIX in line or f"{REPLICA_NAME}-replica-" in line) and failing.search(line) and "event.go" not in line]
        print(f"---- {node} kubelet: the member pods' failures, last 12", *lines[-12:], sep="\n", flush=True)


def remove_leftovers():
    labels = g.docker("ps", "-a", "--filter", f"label={common.OWNER}", "--filter", "label=k3d.cluster",
                      "--format", '{{.Label "' + common.OWNER + '"}} {{.Label "k3d.cluster"}}').stdout.splitlines()
    for name in sorted({fields[1] for fields in map(str.split, labels) if len(fields) == 2 and common.gone(fields[0])}):
        k3d("cluster", "delete", name, check=False)
        say(f"removed the k3d cluster {name}, which a finished run left")


def clean_up(keep):
    if keep:
        print(f"KEPT  the cluster {CLUSTER}; KUBECONFIG={kubeconfig}; remove it with: {' '.join(K3D)} cluster delete {CLUSTER}", flush=True)
        return
    subprocess.run([*K3D, "cluster", "delete", CLUSTER], capture_output=True)
    shutil.rmtree(work, ignore_errors=True)


def main():
    global work, kubeconfig, run_b, BIN, run_rotate, run_upgrade, run_cancel, run_unheard
    args = sys.argv[1:]
    keep = "--keep" in args
    chosen = [a for a in args if a != "--keep"] or RUN_A
    unknown = [s for s in chosen if s not in SCENARIOS]
    if unknown:
        sys.exit(f"unknown scenario {', '.join(unknown)}; choose from {', '.join(SCENARIOS)}")
    run_b = bool({"silent", "badday", "cancel", "unheard", "gone"} & set(chosen))
    run_cancel = "cancel" in chosen
    run_rotate = "rotate" in chosen
    run_unheard = "unheard" in chosen
    run_upgrade = bool({"upgrade", "moves", "later", "twice"} & set(chosen))
    if run_upgrade:
        IMAGES.append(OLD_IMAGE)
    if subprocess.run(["docker", "info"], capture_output=True).returncode != 0:
        subprocess.run(["orbctl", "start"], check=True)
    signal.signal(signal.SIGTERM, g.interrupted)
    work = tempfile.mkdtemp(prefix=f"mtr-gate-k8s-{g.RUN}-")
    kubeconfig = os.path.join(work, "kubeconfig")
    started = time.monotonic()
    failed = False
    timings = []
    try:
        os.chdir(g.REPO)
        remove_leftovers()
        BIN = "" if run_upgrade else g.find_bin()
        built = {}
        thread = threading.Thread(target=lambda: built.update(error=_try(build_and_save, work)))
        thread.start()
        create_cluster()
        thread.join()
        if built.get("error"):
            raise built["error"]
        import_images(os.path.join(work, "images.tar"), [*NODES, SERVER] if run_unheard else NODES)
        start_s3()
        start_cert_manager()
        set_password(NS)
        make_issuer(NS)
        start_operator()
        watch = Stopwatch()
        up = day_one()
        timings.append(("dayone", str(watch)))
        if up:
            for name in [s for s in SCENARIOS if s in chosen and s != "dayone"]:
                watch = Stopwatch()
                say(f"---- {name}")
                globals()[f"scenario_{name}"]()
                timings.append((name, str(watch)))
            unconfirmed = client_lines("unknown") or []
            info("writes not confirmed", f"{len(unconfirmed)} of {len(unconfirmed) + len(confirmed())}")
    except KeyboardInterrupt:
        say("interrupted")
        failed = True
    except Exception as e:
        say(f"error: {e!r}")
        failed = True
    finally:
        try:
            if failed or not all(g.results):
                dump()
        finally:
            clean_up(keep)
    for name, took in timings:
        print(f"TIME  {name}  {took}")
    failed = failed or not g.results or not all(g.results)
    say(f"{'FAILED' if failed else 'PASSED'}: {g.results.count(True)} passed, {g.results.count(False)} failed, {time.monotonic() - started:.0f}s")
    sys.exit(1 if failed else 0)


def _try(fn, *args):
    try:
        fn(*args)
    except Exception as e:
        return e
    return None


if __name__ == "__main__":
    main()
