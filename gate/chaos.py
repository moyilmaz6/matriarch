#!/usr/bin/env python3
"""The chaos gate on k3d, run from the repository root: python3 -B gate/chaos.py [--seed N] [--minutes M] [--events A,B,C] [--keep] [ORDER...]

It breaks a database in an order of events and checks what Matriarch promises. An ORDER is one of KNOWN. --events runs exactly that list.
--seed runs random orders until M minutes have passed. Without any of them it runs every known order, then random ones. A seed always gives the same lists.
An order that begins with released makes its database with that version. Machines are 0, 1 and 2; 0 is the one whose Postgres takes the writes, again means the same as last time, and old means every machine of the database that a planned change replaces. EVENTS says what each event does. Needs docker, mise, kubectl and helm.
"""

import argparse
import contextlib
import json
import os
import random
import re
import signal
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import types

import gate as g
import kubernetes as k

from gate import say

RELEASED = "ghcr.io/moyilmaz6/matriarch:0.2.6"
BOUND = 420
STORED_WITHIN = 5
UNTOUCHED = 100
LENGTH = 14
ANSWER = ("recover", "restore")
OBJECTS = "pods,configmaps,services,secrets"
STUCK = "never stuck: healthy, or a true question that an answer resolves"
EMPTY = "the order tests what it is for"
WATCHING = {"start", "end", "built", "moved", "midway", "both", "born", "answer", "settle", "healthy", "serving", "tried", "replaced", "lost", "nothing", "alone"}
OF_DATABASE = ("-l", f"matriarch.io/config={k.NAME}")

KNOWN = {
    "upgrade": "upgrade,healthy,wipe:1+2,answer,healthy",
    "storage-alone": "wipe:0+1+2,answer,healthy",
    "mid-upgrade": "upgrade,built,restart,wipe:1+2,midway,answer,healthy",
    "storage-mid-upgrade": "upgrade,built,midway,no-storage,wipe:old,storage,answer,healthy",
    "mid-rebuild": "wipe:1+2,answer,born,restart,wipe:0+1,answer,healthy",
    "two-rebuilds": "wipe:1+2,answer,born,freeze:0,declare,born,release,both,wipe:0,healthy,alone",
    "older-file": "wipe:1+2,answer,healthy,vanish,answer,healthy",
    "stale-answer": "freeze:1+2,declare,release,serving,freeze:again,lost,nothing,release,serving,freeze:again,lost,nothing,healthy",
    "last-copy": "no-storage,cut:1+2,tried,wipe:0,lost,release,healthy",
    "silent": "freeze:1,replaced,release,healthy",
    "versions": "released,wipe:1+2,answer,healthy,upgrade,built,midway,ours,healthy,released,healthy,wipe:1,ours,healthy,wipe:1+2,answer,healthy",
}

WRITER = r'''
gate() { sed "s#/postgres?#/gate?$1#" /etc/matriarch/app/uri; }
until out=$(psql "$(cat /etc/matriarch/app/uri)" -XAtqc "CREATE DATABASE gate" 2>&1) || [[ "$out" == *"already exists"* ]]; do sleep 1; done
until psql "$(gate)" -XAtqc "CREATE TABLE IF NOT EXISTS gate_writes (n int PRIMARY KEY)" >/dev/null 2>&1; do sleep 1; done
where="concat_ws(' ', host(inet_server_addr()), (SELECT system_identifier FROM pg_control_system()), pg_walfile_name(pg_current_wal_insert_lsn()), pg_current_wal_insert_lsn())"
row='^[0-9a-f.:]+ [0-9]+ [0-9A-F]{24} [0-9A-F]+/[0-9A-F]+$'
write() {
  local start=$EPOCHREALTIME out
  if out=$(timeout 8 psql "$(gate "$2")" -XAtqc "INSERT INTO gate_writes VALUES ($1) RETURNING $where" 2>&1) && [[ "$out" =~ $row ]]; then
    echo "$1 $start $EPOCHREALTIME $out" >> /tmp/confirmed
  else
    echo "$1 $start $EPOCHREALTIME ${out%%$'\n'*}" >> /tmp/unknown
    sleep 0.2
  fi
}
session() {
  for ((i = $1; i < $1 + 99999; i++)); do echo "INSERT INTO gate_writes SELECT $i FROM pg_sleep(0.01) RETURNING concat_ws(' ', n, extract(epoch FROM clock_timestamp()), $where);" || return; done 2>/dev/null |
    psql "$(gate)" -XAtq -v ON_ERROR_STOP=1 2>&1 | while read -r n start out; do
      if [[ "$n" == WARNING: ]]; then
        warned=1
      elif [[ "$n$start" =~ ^[0-9.]+$ && "$out" =~ $row ]]; then
        [[ "$warned" ]] || echo "$n $start $EPOCHREALTIME $out" >> /tmp/confirmed
        warned=
      fi
    done
}
touch /tmp/addresses /tmp/confirmed /tmp/unknown
while sleep 1; do for ip in $(cat /tmp/addresses); do direct=$((direct-1)); write $direct "hostaddr=$ip\\&" & done; wait; done &
while sleep 0.2; do sessions=$((sessions+1)); session ${sessions}00000; done &
while true; do n=$((n+1)); write $n; done
'''


class Broken(Exception):
    pass


def lines_to_paste(question):
    pasted = {}
    for name, body in re.findall(r"(\w+): (\{[^{}]*\})", question):
        pasted[name] = json.loads(re.sub(r"([{,]\s*)(\w+):", r'\1"\2":', body))
        if "by" in pasted[name]:
            pasted[name]["by"] = "gate"
    return pasted


def in_node(node, *command):
    return g.docker("exec", node, *command, timeout=20).stdout.strip()


def container(node, pod, name):
    return in_node(node, "crictl", "ps", "-q", "--state", "running", "--label", f"io.kubernetes.pod.name={pod}", "--label", f"io.kubernetes.container.name={name}")


def pause(node, box, paused):
    in_node(node, "ctr", "-n", "k8s.io", "task", "pause" if paused else "resume", box)


def unless_gone(act, there):
    try:
        act()
    except RuntimeError:
        if there():
            raise


def network(node, box, cut):
    pid = json.loads(in_node(node, "crictl", "inspect", box))["info"]["pid"]
    for chain, device in (("INPUT", "-i"), ("OUTPUT", "-o")):
        in_node(node, "nsenter", "-t", str(pid), "-n", "iptables", "-A" if cut else "-D", chain, "!", device, "lo", "-j", "DROP")


class Order:
    def __init__(self, number, seed, events):
        self.suffix, self.seed, self.events = f"-{number}", seed, events
        self.file = k.spec_of({"instances": 3, "postgres": {**k.POSTGRES, "image": k.OLD_IMAGE}, "archive": {"store": k.store_url(self.suffix), "credentials": k.CREDENTIALS, "key": k.KEY_SECRET},
                               "timing": {"primaryLost": "2s", "replaceAfter": f"{k.REPLACE_AFTER}s", "recoverAfter": "20s"}})
        self.writes, self.firsts, self.given_up, self.timed, self.pastes = [], {}, {}, [], []
        self.pods, self.disks, self.ids, self.rule = {}, {}, {}, set()
        self.gone, self.held, self.current, self.home = set(), {}, k.NAME, ""
        self.lost_at = self.answered_at = self.returned = self.storage_off = self.paused = None
        self.births, self.ends, self.claims, self.rebuilds, self.rebuilds_before = {}, {}, set(), set(), set()
        self.before, self.broken, self.failed = None, None, 0
        self.whole, self.spared = None, set()
        self.over, self.blind = threading.Event(), (time.monotonic(), "")

    def run(self):
        k.kubectl("delete", "pod", k.CLIENT, "--ignore-not-found", "--grace-period=1", "--wait=true", timeout=60)
        k.kubectl("delete", "postgres", k.NAME, "--ignore-not-found", "--wait=true", timeout=120)
        watcher = threading.Thread(target=self.watch, daemon=True)
        try:
            self.happened("start")
            try:
                self.delete(OBJECTS + ",pvc", *OF_DATABASE)
                older = self.events[0] == "released"
                if older:
                    self.do("released")
                self.apply()
                k.WRITER = WRITER
                k.start_client()
                watcher.start()
                self.healthy()
            except Broken as broken:
                raise RuntimeError(f"the database never started: {broken}") from broken
            for event in self.events[older:]:
                self.do(event)
            self.happened("end")
            self.healthy()
        finally:
            self.over.set()
            if watcher.ident:
                watcher.join()
            self.release()
            self.storage()
            if k.operator_image != k.IMAGE:
                k.set_operator_image(k.IMAGE)

    def do(self, event):
        self.happened(event)
        name, _, machines = event.partition(":")
        if machines not in ("", "again", "old"):
            nodes = sorted(k.NODES, key=lambda node: (node != self.home, node))
            self.machines = {nodes[int(m)] for m in machines.split("+")}
        EVENTS[name][1](self, *([[p for p in self.disks.values() if (p.cluster == self.before if machines == "old" else p.node in self.machines)]] if machines else []))
        if self.broken:
            raise self.broken

    def happened(self, event):
        self.timed.append((time.time(), event))
        say(f"{event:<14} {EVENTS.get(event.partition(':')[0], ('',))[0]}")

    def edit(self, lines):
        self.file = {name: value for name, value in {**self.file, **lines}.items() if value is not None}
        self.apply()

    def apply(self):
        k.apply({"apiVersion": "matriarch.moyilmaz.com/v1alpha1", "kind": "Postgres", "metadata": {"name": k.NAME, "namespace": k.NS}, "spec": self.file})

    def delete(self, *what):
        def there():
            return set(k.kubectl("get", *what, "--ignore-not-found", "--no-headers", "-o", "custom-columns=:.metadata.uid").stdout.split())
        before = there()
        k.kubectl("delete", *what, "--ignore-not-found", "--grace-period=1", "--wait=false")
        self.until("what was deleted from Kubernetes is gone", lambda: not before & there())

    def watch(self):
        while not self.over.wait(1):
            began = time.monotonic()
            try:
                self.look()
                self.blind = (began, "")
            except Exception as e:
                self.blind = (self.blind[0], repr(e))

    def look(self):
        pods = {p["metadata"]["name"]: types.SimpleNamespace(
            name=p["metadata"]["name"], uid=p["metadata"]["uid"], ip=p["status"].get("podIP", ""), node=p["spec"].get("nodeName", ""), one=p["metadata"]["labels"].get("matriarch.io/mode") == "one",
            cluster=p["metadata"]["labels"]["matriarch.io/cluster"], runs=p["spec"]["initContainers"][0]["image"], claim=next(v["persistentVolumeClaim"]["claimName"] for v in p["spec"]["volumes"] if "persistentVolumeClaim" in v)) for p in k.pods_of("member", of="config")}
        read = k.pod_exec(k.CLIENT, ["sh", "-c", f"cat > /tmp/addresses; echo \"$(grep -v ^- /tmp/unknown | tail -n 1 | cut -d' ' -f2)\"; tail -n +{len(self.writes) + 1} /tmp/confirmed"], container=k.CLIENT, input=" ".join(p.ip for p in pods.values()))
        failed, *confirmed = read.stdout.splitlines() if read.returncode == 0 else [self.failed]
        self.failed = float(failed or 0)
        for line in confirmed:
            n, start, end, ip, system, file, lsn = line.split()
            self.confirmed(types.SimpleNamespace(n=int(n), start=float(start), end=float(end), ip=ip, system=system, line=int(file[:8], 16), lsn=g.lsn(lsn)))
        self.pods = pods
        self.disks.update({p.claim: p for p in pods.values()})
        if not self.writes:
            return
        writer = next((p for p in pods.values() if p.ip == self.writes[-1].ip), None)
        if writer:
            self.current, self.home = writer.cluster, writer.node
        for p in pods.values():
            if p.uid not in self.ids and p.name not in self.held and (known := k.identity(p.name)):
                self.ids[p.uid] = known
        if writer and self.writes[-1].end > time.time() - 5:
            self.rule = set(k.rule_ids(writer.name)) or {self.ids.get(writer.uid)}
        self.look_at_storage()

    def look_at_storage(self):
        if self.paused:
            return
        self.folders, known = k.store_folders(self.suffix) - {"foundings"}, set(self.births)
        self.ends |= {i: end for i in self.folders if i not in self.ends and (end := k.store_doc(self.suffix, f"{i}/stopped.json"))}
        for name in [f"{i}/identity.json" for i in self.folders if i not in known] + [n for n in k.stored_at(self.suffix, "foundings/") if n not in self.claims]:
            if birth := k.store_doc(self.suffix, name):
                self.births[birth["Cluster"]] = birth
                self.claims.add(name)
        named = {end["HandedTo"] for end in self.ends.values() if end.get("HandedTo")} - known - {i for i, birth in self.births.items() if birth.get("Follows")}
        new = (named | {i for i, birth in self.births.items() if birth.get("Declared")}) - self.rebuilds
        self.rebuilds |= new
        if len(new) > bool(self.answered_at):
            self.broken = self.broken or Broken("no rebuild without an answer to the open question", f"storage records the rebuild {' and '.join(sorted(new))}, and "
                                                + ("one answer allows one" if self.answered_at else "no answer was given since the last rebuild or the last confirmed write"))
        if new:
            self.answered_at = None

    def confirmed(self, w):
        this = (w.system, w.line)
        self.firsts.setdefault(this, w.end)
        later = [x for x, first in self.firsts.items() if self.firsts[this] < first < w.start]
        if later:
            self.broken = self.broken or Broken("never two databases taking writes", f"{w.ip} confirmed row {w.n} on history {this}, {w.start - self.firsts[later[0]]:.1f} s after history {later[0]} had confirmed its first")
        self.writes.append(w)
        if self.returned and w.start > self.returned:
            self.answered_at = self.returned = None

    def until(self, what, probe, bound=BOUND):
        end = time.monotonic() + bound
        while time.monotonic() < end:
            if self.broken:
                raise self.broken
            with contextlib.suppress(subprocess.TimeoutExpired):
                if found := probe():
                    return found
            time.sleep(0.5)
        if time.monotonic() - self.blind[0] > 60:
            raise RuntimeError(f"the test itself saw nothing for the last minute: {self.blind[1]}")
        raise Broken(STUCK, f"waited {bound:.0f} s in vain until {what}")

    def status(self):
        return k.report_doc(k.report())

    def is_healthy(self):
        said, made = self.status(), k.kubectl("get", "postgres", k.NAME, "-o", "json", check=False)
        if made.returncode or said.get("answer") != "healthy" or not said.get("settled") or self.held or self.paused:
            return False
        made, since = json.loads(made.stdout), self.timed[-1][0]
        seen = time.mktime(time.strptime(said["at"][:19], "%Y-%m-%dT%H:%M:%S")) - time.timezone
        return (made.get("status", {}).get("observedGeneration") == made["metadata"]["generation"] and made["status"].get("config") == said["config"]
                and seen > since + 2 and self.writes_last_after(since) and not self.rule & self.gone and self.rule == {self.ids.get(p.uid) for p in self.pods.values()} and {p.runs for p in self.pods.values()} == {k.operator_image})

    def writes_last_after(self, since):
        last = self.writes[-1] if self.writes else None
        return last and last.start > since and last.end > self.firsts[(last.system, last.line)] + STORED_WITHIN

    def open_question(self, though_held=False):
        question = self.status().get("question", "")
        pasted = lines_to_paste(question)
        if not pasted or all(self.file.get(name) == value for name, value in pasted.items()):
            return None
        named = {i for i in {*self.ids.values(), *self.gone} if i in json.dumps(pasted)}
        if named & self.away() and not though_held:
            say("the question names machines that can come back, so they are brought back")
            self.release()
        return (question, pasted) if named <= self.gone | self.away() else None

    def paste(self, question, pasted):
        say(f"the question: {question}")
        self.answered_at = at = time.time()
        self.returned = None if self.lost_at else at
        self.pastes.append(at)
        self.rebuilds_before = set(self.rebuilds)
        self.give_up(question, at)
        self.edit(pasted)

    def give_up(self, question, at):
        cut = re.search(r"cut at term (\d+), position ([0-9A-F]+/[0-9A-F]+)", question)
        if not cut or not self.writes:
            return
        last, cut = self.writes[-1], (int(cut[1]), g.lsn(cut[2]))
        stored = min(last.end, self.storage_off or last.end) - STORED_WITHIN
        mine = [w for w in self.writes if w.system == last.system]
        if cut[0] != last.line and self.firsts[(last.system, last.line)] < stored:
            say("this answer gives up no confirmed row: storage had time to hold the history that took the last writes, and the question's cut is on another one")
            return
        before = max((w.start for w in mine if (w.line, w.lsn) <= cut), default=0)
        kept = set().union(*(k.rows(p.name) or set() for p in self.pods.values() if p.cluster == self.current and p.name not in self.held and self.ids.get(p.uid) not in self.gone))
        lost = {w.n: at for w in mine if w.end > max(before, stored) and w.n not in kept}
        self.given_up = lost | self.given_up
        say(f"this answer gives up {len(lost)} confirmed rows: after the question's cut, on no disk that is left, and from the last {max((last.end - w.end for w in mine if w.n in lost), default=0):.1f} s of writes")

    def answering(self, what, done):
        for _ in range(5):
            found = self.until(f"{what} or it asks something new", lambda: done() or self.open_question())
            if not isinstance(found, tuple):
                return
            self.paste(*found)
        raise Broken(STUCK, f"five answers in a row, and still not: {what}")

    def declare(self):
        self.paste(*self.until("it asks about the machines that are away", lambda: self.open_question(though_held=True)))

    def answer(self, asked=True):
        since = time.time()
        found = self.until("writes are confirmed or it asks something new", lambda: self.writes[-1].start > since or self.open_question())
        if found is not True:
            self.paste(*found)
        elif asked:
            raise Broken(EMPTY, "writes were confirmed again before any question was asked")

    def born(self):
        self.answering("storage records the rebuild that was answered for", lambda: not self.lost_at or self.rebuilds > self.rebuilds_before)

    def sure(self, what, holds):
        since = time.monotonic()
        self.until("the test looked once more", lambda: self.blind[0] > since, 60)
        if not holds():
            raise Broken(EMPTY, f"it is not so that {what}")

    def healthy(self):
        self.release()
        self.storage()
        self.answering("it is healthy", self.is_healthy)
        self.before, self.lost_at, self.answered_at, self.storage_off = None, None, None, None
        self.check_rows()
        self.check_copies()

    def check_rows(self):
        wanted = {w.n: w for w in self.writes if w.n not in self.given_up}

        def missing():
            pod = next((p for p in self.pods.values() if p.ip == self.writes[-1].ip), None)
            held = k.rows(pod.name) if pod else None
            return None if held is None else [w for n, w in wanted.items() if n not in held] or True
        lost = self.until("the database that takes the writes can be read", missing, 60)
        if lost is not True:
            raise Broken("every confirmed row is there", f"{len(lost)} of {len(wanted)} confirmed rows are missing and were not given up, confirmed between "
                         + " and ".join(time.strftime("%H:%M:%S", time.localtime(f(w.end for w in lost))) for f in (min, max)) + f", rows {sorted(w.n for w in lost)[:5]}…")
        say(f"all {len(wanted)} confirmed rows are there, {len(self.given_up)} more were given up")

    def check_copies(self):
        whole = (self.current, self.file["instances"], set(self.births))
        thrown = self.spared - self.rule - self.gone if self.whole == whole else None
        if thrown:
            raise Broken("no copy is thrown away that nothing happened to", f"{', '.join(thrown)} was whole at the last healthy moment, no event touched its machine, and it is no member any more")
        self.whole, self.spared = whole, set(self.rule)

    def away(self):
        return {self.ids.get(uid) for uid, *_ in self.held.values()}

    def lose(self):
        left = self.rule - self.gone - self.away()
        if not self.lost_at and len(self.rule) > 1 and len(left) <= len(self.rule) // 2:
            self.rebuilds_before, self.lost_at = set(self.rebuilds), time.time()

    def wipe(self, pods):
        def there(p):
            return f"/{p.claim}\n" in k.kubectl("get", "pvc", "-o", "name").stdout
        pods = [p for p in pods if there(p)]
        self.gone |= {i for p in pods if (i := self.ids.get(p.uid) or k.identity(p.name))}
        k.pool(lambda p: unless_gone(lambda: k.empty_disk({"claim": p.claim, "node": p.node}), lambda: there(p)), pods)
        for p in pods:
            if p.one:
                k.kubectl("delete", "pvc", p.claim, "--wait=false")
        if pods:
            self.delete("pod", *[p.name for p in pods])
        self.lose()

    def hold(self, pods, how):
        def stop(p):
            if box := container(p.node, p.name, "postgres"):
                self.held[p.name] = (p.uid, how, p.node, box)
                unless_gone(lambda: how(p.node, box, True), lambda: container(p.node, p.name, "postgres") == box)
        k.pool(stop, [p for p in pods if p.name not in self.held and self.pods.get(p.name) == p])
        self.spared -= self.away()
        self.lose()

    def release(self):
        for name, (_, how, node, box) in list(self.held.items()):
            with contextlib.suppress(RuntimeError, ValueError):
                how(node, box, False)
            del self.held[name]
        if self.lost_at and len(self.rule - self.gone) > len(self.rule) // 2:
            answered_at, self.lost_at, self.returned = self.answered_at, None, time.time()
            if answered_at and self.rebuilds == self.rebuilds_before:
                self.given_up = {n: at for n, at in self.given_up.items() if at != answered_at}
                self.pastes.remove(answered_at)

    def kill(self):
        for p in self.pods.values():
            if p.ip == self.writes[-1].ip:
                k.kubectl("delete", "pod", p.name, "--ignore-not-found", "--grace-period=1", "--wait=false")

    def no_storage(self):
        node = k.kubectl("get", "pod", "s3", "-o", "jsonpath={.spec.nodeName}").stdout
        self.paused, self.storage_off = (node, container(node, "s3", "s3")), self.storage_off or time.time()
        pause(*self.paused, True)

    def storage(self):
        if self.paused:
            pause(*self.paused, False)
            self.paused = None

    def vanish(self):
        self.gone |= set(self.ids.values())
        k.kubectl("delete", "postgres", k.NAME, "--wait=true", timeout=120)
        self.delete(OBJECTS + ",pvc", *OF_DATABASE)
        self.lose()
        self.edit(dict.fromkeys(ANSWER))

    def change(self, **lines):
        self.before = self.current
        self.edit(lines)

    def serving(self):
        since = time.time()
        self.until("writes are confirmed", lambda: self.writes[-1].start > since)

    def tried(self):
        since = time.time()
        self.until("a write is tried", lambda: max(self.failed, self.writes[-1].start) > since)

    def replaced(self):
        self.until("a machine that is away is replaced", lambda: self.away() - self.rule)

    def nothing(self):
        end = time.monotonic() + UNTOUCHED
        self.until("nothing happens", lambda: time.monotonic() > end)

    def cause(self, promise, why):
        said, fault = self.status(), [event for _, event in self.timed if event.partition(":")[0] not in WATCHING][-1:] or ["the start"]
        says = next((said[name] for name in ("question", "refusal", "why", "doing") if said.get(name)), why) if promise == STUCK else why
        if promise == STUCK and (pasted := lines_to_paste(said.get("question") or "")) and all(self.file.get(name) == value for name, value in pasted.items()):
            says = f"its answer is in the file, and it still asks: {says}"
        elif promise == STUCK and self.rebuilds and self.lost_at and self.writes[-1].start < self.lost_at:
            says = f"a rebuild began and never took a write: {says}"
        return f"{promise}, after {fault[0]}: " + re.sub(r"\S*\d\S*", "…", str(says))[:200]

    def explain(self, promise, why):
        print(f"\nBROKEN  {promise}\n  {why}", flush=True)
        print(f"  replay: python3 -B gate/chaos.py --events {','.join(self.events)}   (seed {self.seed})")
        print("  events: " + ", ".join(f"{time.strftime('%H:%M:%S', time.localtime(at))} {event}" for at, event in self.timed))
        said = self.status()
        print("  status: " + json.dumps({name: said.get(name) for name in ("answer", "settled", "doing", "why", "question", "refusal")}, ensure_ascii=False))
        print("  the file: " + json.dumps({name: self.file.get(name) for name in ("image", "instances", "settings", *ANSWER)}, ensure_ascii=False))
        print("  members whose disks are gone: " + ", ".join(sorted(self.gone)))
        for i in {**self.births, **self.ends}:
            print(f"  in storage: {'rebuild ' if i in self.rebuilds else ''}{i} born {json.dumps(self.births.get(i))[:500]} ended {json.dumps(self.ends.get(i))[:300]}")
        for (system, line), first in self.firsts.items():
            on = [w for w in self.writes if (w.system, w.line) == (system, line)]
            print(f"  history {line} of {system}: {len(on)} rows from {time.strftime('%H:%M:%S', time.localtime(first))} to {time.strftime('%H:%M:%S', time.localtime(on[-1].end))}, at {', '.join(sorted({w.ip for w in on}))}")
        k.dump()

    def gaps(self):
        mine = [w for w in self.writes if w.n > 0]
        for a, b in zip(mine, mine[1:]):
            if (a.system, a.line) == (b.system, b.line):
                continue
            pasted = [at for at in self.pastes if a.end < at < b.end]
            fault = [event for at, event in self.timed if at < b.end and event.partition(":")[0] not in WATCHING][-1:]
            if pasted:
                yield "answer to writes", b.end - pasted[-1]
            elif a.system != b.system or fault in (["upgrade"], ["lower"], ["one"], ["three"]):
                yield "planned change", b.end - a.end
            elif fault == ["kill"]:
                yield "failover", b.end - a.end


EVENTS = {
    "upgrade": ("Postgres 18 becomes 19", lambda o: o.change(image=g.IMAGE)),
    "lower": ("max_connections goes down, which needs a new database", lambda o: o.change(settings={"max_connections": "40"})),
    "one": ("1 copy", lambda o: o.change(instances=1)),
    "three": ("3 copies", lambda o: o.change(instances=3)),
    "five": ("5 copies", lambda o: o.change(instances=5)),
    "wipe": ("those machines lose their disks", Order.wipe),
    "freeze": ("those machines' Postgres stands still", lambda o, pods: o.hold(pods, pause)),
    "cut": ("those machines lose their network", lambda o, pods: o.hold(pods, network)),
    "release": ("frozen and cut off machines return", Order.release),
    "kill": ("the pod that takes the writes is deleted", Order.kill),
    "restart": ("the operator's pod is deleted", lambda o: k.kubectl("delete", "pod", k.operator_pod(), "--ignore-not-found", "--grace-period=1", "--wait=false", ns=k.OPERATOR_NS)),
    "released": (f"Matriarch becomes {RELEASED}", lambda o: k.set_operator_image(RELEASED)),
    "ours": ("Matriarch becomes this build", lambda o: k.set_operator_image(k.IMAGE)),
    "no-storage": ("storage stands still", Order.no_storage),
    "storage": ("storage returns", Order.storage),
    "objects": ("everything but the disks is deleted from Kubernetes", lambda o: o.delete(OBJECTS, *OF_DATABASE)),
    "vanish": ("everything is deleted from Kubernetes, disks too, and the file without an answer is applied", Order.vanish),
    "answer": ("a question must open, and its lines are pasted", Order.answer),
    "settle": ("once a question is open, its lines are pasted, unless writes are confirmed again", lambda o: o.answer(asked=False)),
    "declare": ("once a question is open, its lines are pasted, although the machines it names are only frozen or cut off", Order.declare),
    "built": ("wait until a new database has a pod, answering every question", lambda o: o.answering("a new database has a pod", lambda: any(p.cluster != o.current for p in o.pods.values()))),
    "moved": ("wait until a new database takes the writes, answering every question", lambda o: o.answering("a new database takes the writes", lambda: o.current != o.before)),
    "midway": ("the planned change must still be under way", lambda o: o.sure("the old database has no end and takes the writes", lambda: o.current == o.before and not any(end.get("HandedTo") in {i for i, b in o.births.items() if b.get("Follows")} for end in o.ends.values()))),
    "lost": ("most machines must be away or gone", lambda o: o.sure("most machines are away or gone", lambda: o.lost_at)),
    "both": ("two rebuilds must be under way", lambda o: o.sure("two rebuilds began and no write was confirmed since", lambda: len(o.rebuilds) > 1 and o.writes[-1].start < o.lost_at)),
    "alone": ("one database must be open", lambda o: o.until("storage holds one database without an end", lambda: len(o.folders - set(o.ends)) == 1, 60)),
    "born": ("wait until the rebuild is recorded in storage, answering every question", Order.born),
    "serving": ("wait until writes are confirmed", Order.serving),
    "tried": ("wait until a write to the database was tried, confirmed or not", Order.tried),
    "replaced": ("wait until a machine that is away is no longer counted on", Order.replaced),
    "healthy": ("what was away returns; wait until it is healthy, answering every question", Order.healthy),
    "nothing": (f"watch for {UNTOUCHED} s that no rebuild starts", Order.nothing),
}


def draw(rng):
    held, hurt, events, major, copies, lowered, stored, unsure, single = set(), set(), [], 18, 3, False, True, False, False
    while len(events) < LENGTH or events[-1] != "healthy":
        lost = len(held | hurt) > 1 and not single
        calm = stored and not held and not hurt and not unsure
        free = sorted({0} - held if copies == 1 else {0, 1, 2} - held)
        pairs = [f"{a}+{b}" for a in free for b in free if a < b]
        what = rng.choice(["kill", "restart", "objects"] + ["healthy"] * (1 if len(events) < LENGTH else 50) + ["upgrade"] * 2 * (major == 18 and copies < 5) + ["lower"] * (copies == 3 and not lowered)
                          + ["one"] * (copies > 1 and calm) + ["three"] * (copies != 3) + ["five"] * (copies == 3 and not unsure) + ["no-storage"] * stored + ["storage"] * 3 * (not stored) + ["release"] * 3 * bool(held)
                          + [f"wipe:{m}" for m in rng.sample(free, min(2, len(free))) + rng.sample(pairs, min(2, len(pairs)))] + [f"{how}:{rng.choice([*map(str, free), *pairs])}" for how in ("freeze", "cut") if not held]
                          + ["stale", "silent"] * (calm and copies == 3) + ["vanish"] * stored + ["settle"] * 15 * (lost and stored))
        name, _, machines = what.partition(":")
        if what == "healthy":
            stored, held, hurt, unsure, single = True, set(), set(), False, copies == 1
        events += {"stale": "healthy,freeze:1+2,declare,release,serving,freeze:again,nothing,release", "silent": "healthy,freeze:0,replaced"}.get(what, what).split(",")
        if machines:
            (hurt if name == "wipe" else held).update(map(int, machines.split("+")))
            events += ["tried"] * (len(held) > 1 and rng.random() < 0.5) + ["serving"] * (copies > 1 and stored and not unsure and len(held | hurt) < 2 and rng.random() < 0.5)
        elif name in ("upgrade", "lower", "one", "three", "five"):
            anew = name in ("upgrade", "lower", "one") or copies == 1
            major, lowered, copies = 19 if name == "upgrade" else major, lowered or name == "lower", {"one": 1, "three": 3, "five": 5}.get(name, copies)
            events += rng.choice([[], ["built"], ["built"], ["moved"]]) if calm and anew else []
            unsure, single = True, single or copies == 1
        elif name in ("storage", "no-storage"):
            stored = name == "storage"
            events += ["serving"] * (copies > 1 and not stored and not held and not hurt and not unsure and rng.random() < 0.5)
        elif name in ("release", "silent"):
            held = {0} if name == "silent" else set()
        elif name == "vanish":
            held, hurt = set(), {0, 1, 2}
        elif name == "settle":
            events += ["born"] * (rng.random() < 0.3)
            hurt, held, unsure = set(), set(), True
    return events


def main():
    ask = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ask.add_argument("orders", nargs="*", metavar="ORDER")
    ask.add_argument("--seed", type=int)
    ask.add_argument("--minutes", type=float, default=30)
    ask.add_argument("--events", type=lambda text: text.split(","))
    ask.add_argument("--keep", action="store_true")
    asked = ask.parse_args()
    wrong = [o for o in asked.orders if o not in KNOWN] + [e for e in asked.events or [] if e.partition(":")[0] not in EVENTS]
    if wrong:
        sys.exit(f"unknown: {', '.join(wrong)}; the orders are {', '.join(KNOWN)}, and the events {', '.join(EVENTS)}")
    endless = not asked.orders and not asked.events
    seed = random.randrange(10**6) if asked.seed is None else asked.seed
    fixed = [("the given events", asked.events)] if asked.events else [(name, KNOWN[name].split(",")) for name in asked.orders or (KNOWN if asked.seed is None else [])]
    say(f"seed {seed}")
    signal.signal(signal.SIGTERM, g.interrupted)
    k.work = tempfile.mkdtemp(prefix=f"mtr-gate-chaos-{g.RUN}-")
    k.kubeconfig = os.path.join(k.work, "kubeconfig")
    k.IMAGES += [k.OLD_IMAGE, RELEASED]
    results, gaps = [], []
    try:
        k.prepare("")
        end = time.monotonic() + asked.minutes * 60
        rng = random.Random(seed)
        while fixed or endless and time.monotonic() < end:
            name, events = fixed.pop(0) if fixed else (f"random {len(results) + 1}", draw(rng))
            say(f"==== {name}: {','.join(events)}")
            order, watch = Order(len(results) + 1, seed, events), g.Stopwatch()
            try:
                order.run()
                result = "held"
            except Broken as broken:
                order.explain(*broken.args)
                result = f"BROKEN after {len(order.timed) - 1} events: {order.cause(*broken.args)}"
            except Exception as e:
                order.explain("none known: the test itself failed", repr(e))
                result = f"THE TEST FAILED: {e!r}"[:300]
            results.append((name, str(watch), result, order))
            say(f"==== {name}: {result}, {watch}")
            gaps += [(name, what, seconds) for what, seconds in order.gaps()]
    finally:
        k.clean_up(asked.keep)
    print(f"\nseed {seed}")
    for name, took, result, order in results:
        print(f"{name:<24} {result}, {took}\n{'':<24} --events {','.join(order.events)}")
    print(f"\n{'seconds without writes':<24}{'times':>7}{'median':>9}{'longest':>9}")
    for what in sorted({what for _, what, _ in gaps}):
        times = [seconds for _, w, seconds in gaps if w == what]
        print(f"{what:<24}{len(times):>7}{statistics.median(times):>9.1f}{max(times):>9.1f}")
    for order, what, seconds in gaps:
        print(json.dumps({"order": order, "what": what, "seconds": round(seconds, 1)}))
    sys.exit(0 if results and all(result == "held" for _, _, result, _ in results) else 1)


if __name__ == "__main__":
    main()
