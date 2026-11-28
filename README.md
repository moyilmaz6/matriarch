# Matriarch

Postgres on Kubernetes that never loses a write it confirmed, and maintains itself.

When I was studying cloud deployment on AWS, I quickly realized that the database is one of the most expensive parts. Running your own Postgres is fine until it breaks and you have to maintain it. So I built Matriarch.

You give it a short config and get back a write address and a read address. Behind them, Matriarch runs Postgres with high availability, durability, encrypted backups and its own maintenance: failover, replacing lost disks, minor updates and major upgrades. You bring the compute (your Kubernetes nodes, EC2 or otherwise) and an S3-compatible bucket. There is no managed-service fee: you pay for the nodes, the disks and the bucket.

The idea is that what you run in the cloud matches what you run locally. Your application sees one ordinary Postgres, with an `admin` login, plain `CREATE DATABASE` and plain `CREATE EXTENSION`. Everything else is abstracted away. The goal is to make losing a confirmed write mathematically unlikely, and to refuse a write rather than ever lose one.

Matriarch is written in Go. It is one binary and one image that runs in two roles: an agent beside every Postgres, and a controller per cluster.

## What it promises

| Instances | High availability | Durability | Maintenance |
|---|---|---|---|
| 1 | Best effort | Full | Full |
| 3 or 5 | Full | Full | Full |

- **Durability:** a commit is acknowledged only once it is somewhere safe. With 1 instance that is S3. With 3 or 5 it is a majority of members, in at least two zones, and S3 gets it about a second later.
- **Safety never depends on timing.** Timers only start or hold back work. They never confirm, allow or erase anything.
- **It refuses before it risks.** If the next step could lose a confirmed write, Matriarch stops and asks one exact question instead of guessing.
- **Loss is never silent.** If a majority of disks is truly gone, the recovery writes a loss report with the exact cut.

## Quick start

You need:

- Kubernetes 1.35 or later, with nodes labeled by zone.
- An S3-compatible store that offers conditional writes and consistent listing.
- Go 1.27 and Python 3 on your machine, to build the image and render the install.

The full steps are in [runbook.md](runbook.md). In short:

```sh
# 1. Build the image (ARM and Intel) and get it into your cluster or registry
python3 build.py OUT_DIR

# 2. S3 credentials and the encryption key. Keep a copy of the key outside the cluster.
kubectl -n NAMESPACE create secret generic orders-s3 \
  --from-literal=AWS_ACCESS_KEY_ID=... --from-literal=AWS_SECRET_ACCESS_KEY=...
(umask 077; head -c 32 /dev/urandom | base64 > key)
kubectl -n NAMESPACE create secret generic orders-key --from-file=key=key

# 3. Install
go run ./cmd/matriarch install -config config.json | kubectl apply -f -
```

A minimal config. Anything left out takes the default shown in [examples/config.json](examples/config.json).

```json
{
  "name": "orders",
  "new": true,
  "instances": 3,
  "archive": {
    "store": "https://S3_HOST/BUCKET/orders",
    "credentials": "orders-s3",
    "key": "orders-key"
  },
  "kubernetes": { "namespace": "NAMESPACE", "image": "matriarch:local" }
}
```

The controller then puts a Secret named `orders-app` in the namespace with `uri`, `read-uri`, `username`, `password`, `dbname` and `ca.crt`. Mount it at `/etc/matriarch/app` and connect:

- Writes use `uri`.
- Reads that may lag a little use `read-uri`, in a separate pool.

Check on it:

```sh
kubectl -n NAMESPACE port-forward deploy/orders-controller 9090 &
curl -s localhost:9090/status
```

`answer` is `healthy`, `needs you` with a `question`, or what it is doing right now.

Every later change is the same config, edited and installed again. Matriarch converges to it.

## How it works

### The pieces

- **Agent:** runs beside Postgres in every member. It controls every start and stop of its Postgres, votes, and reports status.
- **Controller:** one per config. It makes the pods and disks, runs the backups' housekeeping, and is never part of the vote. Safety holds even if the controller is wrong, outdated or gone.
- **Cable:** the part that carries data between the cluster and S3: it ships the write log, takes copies and fills new disks. It decides nothing for the cluster.
- **Door:** every member forwards connections, bytes untouched, to the current primary. Postgres still does the login and TLS end to end. The write name prefers a door in the caller's zone.

Kubernetes runs the pods and S3 holds the backups. Neither ever chooses the primary. The truth is the log on the members' disks.

### Single instance mode (1 instance)

Postgres sits in front of the object storage. Matriarch registers a **stand-in** as Postgres's synchronous standby: it streams the log, ships it to S3, and reports a position as written only once S3 holds it. So a commit gets its yes only after S3 confirms it.

- If Postgres or its pod goes down, it starts again on the same disk.
- If the disk is lost, it is restored from S3 automatically, once Kubernetes reports the old pod and its disk gone.
- A restore first writes a **fence** into S3 where the old instance's log would go next. An old instance that comes back can never confirm another write.
- S3 Standard is designed for 99.999999999% durability and 99.99% availability. Matriarch relies on the durability: every confirmed write is in the store before its yes. While S3 is down, commits wait.

The price is commit latency (each commit waits for a write to S3) and best-effort availability.

### High availability mode (3 or 5 instances)

A commit is acknowledged once a majority of members hold it, so it always sits in two zones. S3 is never on the commit path. The cable ships the log to S3 about a second behind the confirmed point, as a backup.

- **3 members** (spread 1-1-1 over 3 zones): any one zone can fail and writes continue.
- **5 members** (spread 2-2-1): any one zone, or any two members, can fail and writes continue.
- The standbys serve reads through `read-uri`, so more instances means more read capacity. Reads never land on the primary.

**Failover is a vote.** The agents run a Raft-style election:

1. A standby that hears no primary for `timing.primaryLost` (4 s by default) first asks whether a majority would vote for it. Nothing is saved yet.
2. If they would, it starts a new **term** and asks for votes. Each member votes once per term, saves its vote on its disk, and stops following the old primary for good.
3. A member says no to a candidate that is behind it: by term first, then position.
4. With a majority of yes votes, the candidate's Postgres is promoted.

The term is the Postgres timeline: every promotion takes a history number equal to its term. Two histories can never share a number, so Postgres itself refuses a wrong history and finds the fork point for a rewind.

Two primaries can never both commit. Each term has one winner, and a majority has stopped following the old primary, so its commits hang and are never acknowledged. An old primary that comes back rejoins as a standby, rewound if it had writes the cluster never confirmed.

Term starts and membership changes are records in Postgres's own log, confirmed by the majority like any write. There is no second log to keep in sync.

## Safety model

**What it handles by itself:**

- A primary lost, killed or cut off.
- One disk lost for good: a new member rebuilds from S3, catches up, and is admitted before the old one is removed.
- A zone down.
- S3 down (3 or 5): writes continue, and the gap is reported if the held log had to be let go.
- The Kubernetes control plane down: the endpoint keeps working as long as cluster DNS runs.

**What it will not guess about.** The only way to lose confirmed writes is to lose a majority of the disks holding them before S3 has them, which is about a second's window:

- With 3 members, the 2 disks holding the newest writes, in two different zones, destroyed within about a second.
- With 5 members, 3 disks destroyed in that window, for example one whole zone's disks plus a disk in another zone.

When a majority of disks is lost, writes stop. Matriarch asks you which members are gone, and prints the lines to put in the config:

```json
"recover": { "lost": ["MEMBER", "MEMBER"], "by": "your name" }
```

Then it recovers from the most advanced source among the surviving disks and S3, founds a new cluster under a new identity (so a returning old member can never join it), and writes a loss report naming the cut. Old disks are set aside and never erased.

A person is needed only when a majority of disks no longer holds the log, when the disks run out of space, or when a change you made did not hold. Anything else that needs a person is a bug.

## Failure matrix

Each row names the scenario that tests it in the Docker gate ([gate/gate.py](gate/gate.py)) or the Kubernetes gate ([gate/kubernetes.py](gate/kubernetes.py)). Every scenario ends by checking that no confirmed write was lost.

| What happens | What Matriarch does | Tested by |
|---|---|---|
| Primary killed while a client writes | A new primary is voted in; the old one returns as a standby | Docker `kill`, Kubernetes `primary` |
| Primary cut off from the network | It stops itself; a new one is voted in; the old one rewinds and rejoins | Docker `cutoff` |
| Primary's Postgres stopped under a running agent | A new primary is voted in | Docker `relay` |
| A standby's pod deleted, or ended by Kubernetes | It returns in its slot on its disk | Kubernetes `standby`, `ended` |
| A standby frozen | Connections still reach the primary through the other doors | Kubernetes `hung` |
| A member silent for `timing.replaceAfter` | A replacement is admitted first, then the old member is removed | Kubernetes `silent` |
| A disk lost for good | A new member rebuilds from S3 and is admitted; the old one is erased on the cluster's yes | Docker `replace`, Kubernetes `wipe` |
| Postgres exits on every start | The member is replaced by itself | Kubernetes `exits` |
| Control plane down during a failover | A new primary is voted in while the client writes | Kubernetes `outage` |
| S3 down (3 or 5) | Writes go on; a lost member is copied from a live one; shipping resumes and fills the gap | Docker `s3down` |
| One member lost and another diverged | Stops; you declare the lost one; it is retired and the other is rewound | Docker `retire`, `rewind` |
| A removed member wins a vote | It leads only to hand its log over, then steps down | Docker `outside` |
| A majority of disks lost | Stops and asks; a new cluster is founded from the best source, with a loss report | Docker `recover`, Kubernetes `badday` |
| 1 instance: crash, S3 down, disk lost | Restarts on its disk; commits wait for S3; restores from S3 with every confirmed write | Docker `single`, Kubernetes `single` |
| A stored byte flipped, or the wrong key | Refused | Docker `dayone` |
| A bad Matriarch version rolled out | One member first, proven in a real handover; the rollout stops and asks | Kubernetes `trial`, `roll` |
| Primary lost in the middle of a blue-green switch | The switch still completes, with nothing confirmed lost | Docker `switchkill`, `switchopen` |

## Testing

There are three layers.

**Unit tests and the randomized core test.**

```sh
go test ./...
```

`TestRandomizedCore` in [internal/safety/world_test.go](internal/safety/world_test.go) drives the whole safety core through crashes that lose what is not durable, lost, late, repeated and reordered messages, membership changes, lost and replaced disks, and handovers. It runs 120 seeded worlds (1, 3, 4 and 5 members, with and without the pre-vote, 15 seeds each) of 800 steps, plus seeds that once broke a promise. It checks one primary per term, no confirmed write lost, and no action taken without a record the majority confirmed.

**The Docker gate:** real members, a real S3 server ([versitygw](https://github.com/versity/versitygw)) and real Postgres, 20 scenarios.

```sh
python3 gate/gate.py dayone password kill cutoff replace s3down resize
python3 gate/gate.py dayone single
```

**The Kubernetes gate:** Matriarch installed on k3d with one server and three agents, each in its own zone, 20 scenarios.

```sh
python3 -B gate/kubernetes.py dayone standby ended primary wipe resize renew hung outage
python3 -B gate/kubernetes.py dayone upgrade
```

The header of each gate file lists every scenario and how to group the runs.

## Operations

### Upgrades

- **Minor updates** roll by themselves. With the default image, a Matriarch release moves the pin to the newest minor. With your own image, you change the tag. With 3 or 5, it rolls one member at a time: a standby first, then the primary hands over to it, with no stop. With 1 instance, it is a short restart.
- **Major upgrades** are opt-in. You change the major in `postgres.image`, and that one line is the whole upgrade. With 3 or 5, Matriarch builds a second cluster beside the first, runs `pg_upgrade`'s own checks on it, has it follow the first row by row, and switches the endpoint to it. Writes stop for about 4 to 5 seconds around the switch. With 1 instance, a new instance is built ahead and converted with `pg_upgrade`, and the stop grows with the database size.
- A failed check stops the upgrade with nothing stopped, and the report names what is missing (an extension, a database, the image).
- **The way back:** set the image back. While the old cluster's folder is kept, Matriarch moves back to it and reports exactly which commits since the switch were given up.
- Postgres 19 is the default. The upgrade from 18 to 19 is tested end to end by the Kubernetes gate's `upgrade` and `moves` scenarios. The path is not tied to a version, so it is meant to carry later majors the same way.
- Moving between 3 and 5 members is online. Moving between 1 and 3 or 5 builds a new cluster from the old one's backups, with a short stop and no lost write.

### Backups and encryption

- The cable ships the write log continuously and takes a full copy every `archive.copyEvery` (24 hours by default), keeping them for `archive.keep` (7 days). Blocks are stored by content, so a copy stores only what changed, and no copy depends on another.
- Every copy checks every page's checksum while it reads.
- Every 7 days (`timing.rebuildEvery`) one standby is rebuilt from S3, so the backups are proven on a schedule. With 1 instance, a scratch disk is filled and checked instead.
- Everything in S3 is encrypted and sealed with AES-256-GCM under your key, with each object's name sealed in, so nobody with write access to the bucket can plant or swap a piece a restore would replay. Without a key, Matriarch does not start.
- Key rotation is adding a line on top of the key file. The report tells you when an old key is no longer needed.
- Restoring, and going back to a point in time (`archive.restoreFrom`, `archive.restoreUntil`), always found a new cluster. The running one is never rewound in place.

### Reads and read replicas

- In the home region, `read-uri` spreads over the standbys (or the one instance). Each read instance serves only while it is within `reads.maxLag` (10 s by default) of the newest log it can see.
- To see your own write, read from the primary through `uri`.
- For other regions, a replica install ([examples/replica.json](examples/replica.json)) runs read replicas that replay the log from S3 and never connect to the home region. Their write name points at the home write name.

### Access

- The founding makes one login, `admin`, with a password in the application's Secret. You can bring your own password instead.
- `admin` is not the superuser. It creates databases and roles and owns what it made, in plain SQL. It cannot replicate or touch Matriarch's own roles and objects.
- The superuser only works on the local socket inside the pod. It is never reachable over the network.
- Every connection is TLS, the application's included. Members prove who they are to each other with certificates from the cluster's own authority, and only members may replicate.
- Extensions Postgres marks trusted need nothing. An untrusted one, like pgvector or PostGIS, is named once in `postgres.extensions`, and `admin` can then install it with plain `CREATE EXTENSION`.
- Server settings go in `postgres.settings`, in Postgres's own names. Memory and worker settings are sized from the CPU and memory you give each member, and any of them can be overridden. Settings Matriarch depends on (commit, replication, the log, TLS, ports and logins) are refused with a reason.

### What your application should do

- Write through `uri`, read through `read-uri` in a separate pool.
- Never turn off `synchronous_commit`, and do not send query cancels on write connections.
- A warning on commit means the write is not confirmed. A commit error means the outcome is unknown, so make important operations safe to retry.

## Trade-offs

- **It chooses safety over availability.** If going on could lose a confirmed write, it stops and waits for you. It never proceeds on a timeout.
- **1 instance pays latency for durability.** Every commit waits for a write to S3, and while S3 is down, commits wait.
- **Reads off the primary can lag** slightly, or briefly show a write that is not yet confirmed.
- **During a failover**, open connections break and the client reconnects through the same name.
- **A copy reads the primary's disk in full**, which adds read load while it runs.
- **Blue-green needs every table to have a primary key**, and refuses to switch while large objects or unlogged tables exist. It tells you which.

The full design, every decision and every accepted edge is in [docs/design.md](docs/design.md).

## Contributing and releases

- **PR titles** follow [Conventional Commits](https://www.conventionalcommits.org). `fix:` releases a patch, `feat:` a minor version, and `feat!:` or a `BREAKING CHANGE:` footer a major version (a minor one while below 1.0). `docs:`, `ci:`, `test:`, `refactor:` and `chore:` don't release anything. A check fails any PR whose title doesn't follow this.
- **Merging** is squash-only, and the PR title becomes the commit message on main.
- **Releases** run through release-please, which keeps a release PR open on main. Merging it tags `vX.Y.Z`, writes `CHANGELOG.md`, publishes the ARM and Intel image to `ghcr.io/moyilmaz6/matriarch`, and attaches the binaries to the GitHub release.
- **Versions** start at 0.1.0 and stay below 1.0 for now.
- **CI** runs `go vet`, the unit tests and the build on every PR. The Docker and Kubernetes gates are run locally, as described in [Testing](#testing).

## Glossary

- **Member:** one Postgres plus its agent and disk, in a cluster of 3 or 5.
- **Term:** an election round. A member's term is its Postgres timeline.
- **Door:** the forwarder on every member that takes a connection to the primary.
- **Cable:** the part that moves the log and copies between the cluster and S3.
- **Stand-in:** with 1 instance, Matriarch's synchronous standby that confirms a write only once S3 holds it.
- **Fence:** an empty piece written into S3 so an old instance can never add to the log again.
- **Folder:** where one cluster's backups live inside your store path, named by the cluster's identity.
- **Founding:** creating a cluster, whether new, restored, recovered or built for an upgrade. Each founding gets its own identity and folder.
- **Stopped here:** the marker a cluster leaves in its folder when it stops for good, so it is never opened again.
