# Matriarch: core design

Never lose a write. Stop, then recover alone.

*This file mirrors the design whiteboard. The whiteboard is where the design is discussed and decided; this file is updated with it.*

## What it promises

| Instances | High availability | Durability | Maintenance |
|---|---|---|---|
| 1 | Best effort | Full | Full |
| 3 or 5 | Full | Full | Full |

- It is one local Postgres: you develop against it as a single local Postgres. Everything else is abstracted away, maintenance and upgrades included.
- Upgrades are opt-in: Matriarch always works with the latest version. Your tables may not. So you choose when.

## Two modes

The number of instances chooses the mode.

- **1 instance**: every write goes to the store first, then gets its yes. When it fails: the disk is there, it restarts on it; the disk is gone, it is rebuilt from the store.
- **3 or 5**: a write gets its yes once another Postgres has it, a majority. The store gets the log right after. When it fails, another member takes over.
- A cluster never changes its mode. Changing the number of instances starts a new cluster in the new mode from the old one's store. ("Moving between the modes")

## Shape: 1 instance

**Zone A**

- Primary

**Outside the zones**

- Clients
- Object storage

**Connections**

- Clients → Primary
- Primary → Object storage

A commit is acknowledged once the store holds its log as the instance wrote it. A restore fences the store first, so an old instance never confirms again. If the disk is lost, the store holds every acknowledged commit.

## Shape: 3 members

**Zone A**

- Primary

**Zone B**

- Standby

**Zone C**

- Standby

**Outside the zones**

- Clients
- Object storage

**Connections**

- Clients → Primary
- Primary → Object storage

A commit is acknowledged when 2 of 3 members hold it, so it always sits in two zones. Any one zone can fail and writes continue.

## Shape: 5 members

**Zone A**

- Standby
- Primary

**Zone B**

- Standby
- Standby

**Zone C**

- Standby

**Outside the zones**

- Clients
- Object storage

**Connections**

- Clients → Primary
- Primary → Object storage

A commit is acknowledged when 3 of 5 members hold it, so it always sits in two zones. Any one zone or any two members can fail and writes continue.

## Decided principles

- Synchronous commit always. No async, no relaxed mode.
- Reject a write before losing one.
- Always converge on one desired state.
- With 3 or 5, members elect the primary by vote. A returning old primary joins as a standby. One instance has no vote: the store's write-once log decides, so an old writer is fenced out and of two restores only one confirms.
- Kubernetes runs the pods and S3 holds the backups. Neither ever chooses the primary.
- Safety never depends on timing.
- Timers only start or hold back work. They never confirm, allow or erase anything.
- A human is needed only when a majority of disks no longer holds the log (lost or diverged), when the disks run out of space, or when a change you made did not hold. Any other reason is a defect.
- Nothing a disk holds is taken away until the cluster holds it without that disk. Stopping, erasing and rewinding all follow from this.
- The commit rule is never looser than the latest membership on the primary's disk.
- Opinionated choices must make the model simpler, never more complex.
- Stock PostgreSQL 19, on its latest stable release.
- Matriarch lives in the cell and manages one Postgres, with the databases you create on it through one admin login.
- The number of instances is a setting: 1, or 3 or 5; 3 by default. It chooses the mode. A cluster moves between 3 and 5 online; a change to or from 1 starts a new cluster.
- A major upgrade is a new cluster on the new major that takes over: blue-green with 3 or 5, built ahead with one instance.
- Read replicas scale reads in other regions. They are plain standbys outside the cluster and never count in it.
- Object storage holds backups and the write log.
- The store holds only what the cable encrypted and sealed with your key. Without a key Matriarch does not start.
- Strict defaults, few overrides.
- Members spread over the failure domains they are given. If a majority is unreachable, writes stop.
- The config names the label the members spread over: the zone by default, or the region or the node.
- Members stay spread evenly over the zones, also when one is replaced. While a zone is down, a replacement waits for it, and the report says so.
- A member that leaves is marked as leaving, whether it is replaced, rebuilt on schedule or removed in a shrink. A leaving member does not count in the spread, so its replacement lands where the staying members leave room.
- A shrink removes a standby from the zone that holds the most members.
- Kubernetes 1.35 or later, which writes each pod's zone on the pod.
- Portable across providers and disk types.
- Few dependencies: stock tools and our own code wherever we can.

## One instance

- A commit gets its yes only once the store holds its log. Matriarch stands in as Postgres's synchronous standby and reports a write held only once the store holds it.
- No vote and no peers. The store is the fence: a restore first puts an empty piece where the old instance's log goes next, so that piece is refused and the old instance never confirms again.
- Two restores of one end both promote onto the next number. The first piece under it decides: every writer compares its history's first segment with its own disk before it goes on, so the other never confirms.
- If the container goes down, it restarts on its disk when the disk is there.
- When the disk is gone, it is restored from the store. Matriarch restores only once Kubernetes reports the old pod and its disk gone; until then it waits. Its availability is best effort. Kubernetes' report only starts the restore; no confirmed write depends on it.
- An instance that meets other bytes where its log goes, a fence or another disk's log, or whose store shows a newer history, gives no more yeses and stops its Postgres. Its disk is set aside, kept and never wiped, and the instance is restored from the store; that restore fences the other disk out. Waiting sessions get a dropped connection, never a success.
- The price is commit latency: each commit waits for a write to the store. Under a steady write load that is store requests; when idle, nothing.
- There is no cluster's yes with one instance: the controller restarts it, and restores it only on Kubernetes' report. An agent upgrade is a restart.
- The vote, membership changes, the bad day and a member's lifecycle below are for 3 or 5.

## How the vote works

- **Matriarch agent**
  Runs beside Postgres in every member. It talks to the other agents. It is what votes.
- **Postgres**
  Copies the write log and waits for confirmations. It never votes.
- **Data disk**
  The database, plus the vote memory: the term and who I voted for.

- Matriarch agent → Postgres
- Postgres → Data disk

|  | What happens | Saved on disk |
|---|---|---|
| 0 | A was primary in term 7 and is gone. B and C are standbys. |  |
| 1 | B's agent cannot reach a primary. It first asks whether a majority would vote for it. They would, so it starts term 8 and votes for itself. | B: term 8, voted B |
| 2 | B asks every member: "Term 8. Vote for me?" |  |
| 3 | C has not voted in term 8, and B is not behind C. So C saves its vote and makes its Postgres stop following the old primary for good. | C: term 8, voted B |
| 4 | C answers yes. A member that is ahead of B answers no. |  |
| 5 | B has a yes from a majority of the members, so B is the primary. Its agent tells its Postgres to take over. | B: primary of term 8 |
| 6 | Every other agent tells its Postgres to follow B. |  |

**When is it enough?**
- A majority of the current members says yes.
- A member says no to a candidate that is behind it: term of the last write first, then position.
- A member with a new disk is a new member. It votes by its log like any member; a candidate counts only the votes of the members in its own log. Campaigning goes by history too: a disk outside its latest membership, a joiner or a removed member, campaigns only when no member it hears is as advanced as it is.
- A disk outside the membership that wins leads only to hand its log over. Its own disk counts for no confirmation, it changes no membership, and it steps down once the members hold its log. Then a member is voted in.

**Can it get stuck?**
- Two members can ask at once and split the votes. Nobody wins; each retries in a new term after a short random wait.
- That costs time only. It can never give two primaries.
- Two members seldom ask at once: when the primary is lost, the one with the lowest identity asks first and the others give it a moment, and a member that said yes to a candidate holds its own campaign back.
- Ask first, vote second: before a real vote, a candidate asks whether a majority would vote for it. Nothing is saved and nobody stops following. A member that still hears a working primary says no, except to the member a handover names.
- A primary that learns of a newer term stops being primary and restarts as a standby. Like any member it may then ask for a new term, and if it wins it is promoted again. Every win is a promotion, so the history number always equals the term.
- Three timings are settings: how long the members wait for a silent primary before they ask each other; how long a member may be silent before a replacement is added, 30 minutes by default, from 30 seconds to 24 hours; and how often a standby is rebuilt from S3. Every other timer follows from the first.
- A member silent for long gets a replacement added. The old one is removed only with the cluster's yes, after the new one is admitted.
- A member is silent only when its slot does not answer the controller and the primary does not report it streaming. The controller's own blindness never gets a member replaced or removed.

**Why two primaries can never both commit**
- Each member votes once per term, so a term has one primary.
- A majority has stopped following the old primary, so its commits hang and are never acknowledged.
- Any majority holds every acknowledged commit, and a member refuses a candidate that is behind it.
- An isolated primary stops itself: waiting sessions get a dropped connection, never a success.

## One log

**Decided**
- Term starts and membership changes are records in Postgres's own log, confirmed by the majority like any write. There is no second log.
- How far a member's history goes is read from the log on its disk, never asked from the running Postgres.
- What a member reports of its log is synced to its disk first.
- Its vote memory is separate. It is never reset, and a rewind keeps it.
- Agents run the vote and each saves its own vote on its disk. Everything else that was agreed is in the log.
- The truth is the log on the members' disks. S3 holds a copy. Kubernetes holds none.

**Conditions, from the test on Postgres 19 RC2**
- The term record is repeated regularly and a fixed amount of log is kept, so one is always on the disk.
- An old primary keeps enough log to rejoin by rewinding. A rewind keeps the member. If it cannot rewind, its disk is replaced like a lost one, by a new member. This saves time only; safety never depends on it.

**History number follows the term**
- Every promotion takes a history number equal to its term, set at the moment of promotion. Two histories can never carry the same number, so Postgres itself refuses a wrong history and finds the fork point for a rewind. With one instance, two restores of one end promote onto one number; the first piece under it decides, and the other never confirms.
- A disk's history is its own log. A rewind leaves nothing of a lost term or a lost tail behind, and every start leaves nothing above the disk's own history.
- A disk moves to a newer term only by following a primary. From the store it takes no history above its own; an empty disk takes everything. With no primary heard, a standby that is behind cannot cross a term from the store alone.
- The archive is filed by the same numbers. A dead tail can never overwrite the live history.
- A restore follows the highest term, never only the furthest position.

## Membership changes

- One change at a time, enforced by the cluster. The primary writes a new change only after the previous one is confirmed. The controller cannot override this.
- A member goes by the latest membership record on its disk. It does not wait for the record to be confirmed.
- Confirmations go by the latest membership record too.
- A new primary changes nothing until its own term-start record is confirmed.
- Caught up: a new member is admitted when it holds this cluster's history up to the primary's current point and is following it live. Admission is itself a record in the log.
- A new member starts confirming as the first step of its admission, under the tightened commit rule. That can only add safety. It helps confirm its own admission record.
- The rule counts a joining member only while it streams. One lost before its admission is written leaves the rule as the membership's. Its disk holds nothing the cluster needs, so it is erased and replaced with no yes.
- Commits and votes always need a majority of the current members, also at 4 on the way from 3 to 5.

## Founding a cluster

- Every cluster gets its own identity at founding. It never changes.
- A member knows its cluster from its own log. It reads its folder's identity only at a founding or with an empty disk.
- Each founding files its archive in its own folder inside the one store path you give, named by the cluster's identity. A new cluster reads the old one's folder and writes to its own. A restore reads any folder in the same store.
- Every claim records the endpoint it serves. A replica follows its endpoint's one live chain, walking its folders from that chain's first claim. A chain whose last folder stopped with nothing after it is over; while two chains are live, the replica serves nothing and the report says so.
- A founding may read from any existing archive. That is how a restore, going back in time, blue-green and a move between the modes start.
- A restore and going back in time found a new endpoint, under their own name. A config that restores into an existing endpoint is refused.
- It writes only to its own folder. Two clusters never share one archive, and a founding interrupted halfway resumes.
- Day one is the same act with nothing to read from.
- A founding is refused when its disks, or the folder it would write to, belong to another cluster.
- The store, the issuer and the lines a cluster was founded under never change once set: a spec that changes them is refused. The only change is a new declaration of lost members on a bad day.
- The founder initializes Postgres where nobody can reach it, has the cable put the first copy and its log into S3, and stops. Every member then starts as a standby, rebuilds from S3, and they vote.
- A cluster built from another, in a move, the way back or blue-green, is built ahead first: a standby replaying its source's folder. It claims its folder only once it is caught up and every check passed. Until it claims, it is not a cluster and stops nothing.
- The first write gets its yes by the mode's own rule. With one instance, the founding's first copy is in the store before it. With 3 or 5, it waits only for a majority, and the cable takes the first copy once the cluster serves.
- A founding needs S3, and so does a member that restarted before it may lead: it first reads whether the cluster was stopped. A running cluster of 3 or 5 needs it for nothing else; one instance needs it for every commit.

## The bad day: a majority of disks lost

**Two levels**
- Short of a majority of disks lost: it recovers by itself.
- A majority of disks lost: it stops and asks one exact question, then recovers from the best source and reports the loss.

**How recovery runs**
- Recovery is a founding. The recovered cluster gets a new identity, so a returning old member can never join it. It is refused and reported.
- It starts from the most advanced source among the surviving disks and the archive, by term first, then position. The cut is that source's end.
- The human declares the lost members in the spec, the way day one and a restore are declared. The question says exactly what to put there.
- The declaration reads the old cluster's folder as a source, like a restore. The recovered cluster writes to its own folder in the same store. The question prints the lines to paste.
- The declaration stays in the spec afterwards: the recovered cluster is founded under it. Removing or changing it is refused.
- The recovered cluster writes "stopped here" in the folder it recovered from, so a returning old majority never opens it again.
- Only a recovery writes a loss report: its claim records the members declared lost. A cluster built from another gives nothing up.
- The question is asked only when every missing member is confirmed gone or has been silent past the replacement time. It says which is which.
- The recovered cluster's identity names the cluster it was recovered from.
- A recovery starts only once every member that does not serve is declared gone. It is refused while a declared member still serves and while a majority serves. A refused recovery changes nothing: nobody is cut off.
- Declared members are cut off first: their pods are removed and their disks detached and kept. Where the platform cannot confirm it, the question to the human says so.
- The controller cuts the declared members off. The surviving members then run the founding.
- The declared members' disks stay set aside. Other disks of the old cluster are set aside once the recovered cluster is whole, or before, when the recovery needs their slot. Matriarch erases none of them; the loss report lists them.

## When S3 is down

**3 or 5**
- Writes continue. S3 is never on the commit path, also in a long outage.
- A new primary is voted in among the members that have read, since they started, that the cluster was not stopped. One that restarted during the outage follows and votes but is not ready, so no node drain takes another, and leads once S3 answers. If all restarted, writes wait for S3.
- A Postgres that starts asks S3 for log before it asks the primary. When S3 is silent it waits 2 seconds for it once, then asks nothing for 10 seconds, so a takeover does not wait for S3 file after file.
- The primary holds the unshipped log up to a limit. Past it, Matriarch keeps writing, stops holding that log, and reports the backup promise as broken.
- No confirmed write is lost by this: those are held by the majority of members. What is given up is going back in time across the gap.
- When S3 returns and log was let go, the cable takes a fresh copy and the report names the exact gap.
- A member lost meanwhile is replaced once S3 answers again: the controller holds its round while it cannot read the store. Writes go on with the members left.
- Later upgrade: stopping writes instead of letting held log go, as a setting.

**1 instance**
- Commits wait. A commit gets its yes only once the store holds its log.

**Both**
- If the data itself fills the disks, that is capacity. Matriarch warns early with a number, but it needs you unless the platform grows disks.

## Certificates and passwords

- Every certificate comes from cert-manager, through the issuer the spec names. Matriarch makes no authority, key or certificate itself.
- One private root CA serves one Matriarch deployment, dedicated to it. Its key stays with cert-manager. S3 holds no key and no password in the clear, only what the database itself stores.
- Every member gets a certificate that names it, and so does the controller. They prove who they are with it, to each other and for replication. Anyone who cannot is refused.
- Every certificate also names its database: the namespace as its organization, the endpoint as its organizational unit. A member and the controller accept a peer only of their own namespace and endpoint, and Postgres lets in for replication only members of its own. Databases that share an issuer never accept each other's members.
- Only a member may replicate. The admin login and read replicas cannot.
- A read replica's certificate serves its region's clients and has no right at home. It comes from the region's issuer, which chains to the home root, since the region's applications check the home members against its `ca.crt`. Its key never leaves its region.
- A certificate only proves who is talking. Who may vote, confirm or erase is still decided by the log.
- A certificate keeps strangers out. A member is trusted to say who it is.
- There are no passwords between members.
- Certificates last long and are renewed early, without anyone asking, so they do not run out while Kubernetes is down.
- Every connection to the database and between members is encrypted, also an application's. The controller's status and metrics are served inside the cluster without a certificate and carry no secret.
- The founding creates one login for you, `admin`, and no database: you connect to the `postgres` database. ("What you touch")
- Roles `admin` creates are your data. A restore carries them over as they were.
- `admin` logs in with the password in the Secret the spec names. Matriarch never makes one; it puts yours in the application's Secret.
- The Secret holds the password that should be. The primary keeps Postgres in line with it, at a founding and at any time after.
- The superuser is never reachable over the network.
- Every founding, a restore and a recovery included, uses the issuer and the password the spec names. A recovery keeps them, so the application connects as before.
- Two clusters of one endpoint accept each other's certificates. Every message between members names the cluster's identity, and a member refuses another cluster's.
- Without a usable password the application's Secret waits and the status says why. Every other change goes on.
- Certificates and stored passwords are access, not truth. Lost certificates are issued again and no data is affected. Whoever can change the cluster's secrets in Kubernetes can get in, and so can whoever gets a certificate from the issuer naming a database's namespace and endpoint.
- Every secret reaches a member as a mounted file, read when it is used. A container's start depends only on what is already on its machine.
- The store's credentials are a mounted Secret, or the pod's own identity, its serviceAccountName.

## What you touch

**One admin login**
- One login, `admin`, like RDS's master user. No database is made for you: you connect to the `postgres` database, as with a local Postgres.
- `admin` creates databases and roles, and grants, owns and drops what it made, in plain SQL. Databases are created with plain `CREATE DATABASE`.
- It is not the superuser. It cannot replicate, and it cannot touch Matriarch's own roles, the superuser or Matriarch's `mtr` objects.

**Extensions**
- Plain `CREATE EXTENSION`. An extension Postgres marks trusted needs nothing.
- An extension Postgres does not trust, such as pgvector or PostGIS, is named once in the config's list of extensions. Matriarch then lets `admin` install it with plain `CREATE EXTENSION`, in each database.
- There is no guard: any extension the image carries may be listed. An extension you allow could change what Matriarch relies on, and that is your call.

**Settings**
- The config has one map of server-wide Postgres settings, in Postgres's own names and values, as in postgresql.conf.
- From the config's CPU and memory, Matriarch sizes the memory and worker settings: shared buffers at 25% of memory, the cache size at 75%, maintenance work memory at memory/16 up to 2 GB, connections from memory as RDS does, and worker counts from CPU. Any of them can be overridden in the map.
- Everything else stays Postgres's default.
- An unknown name, or a setting Matriarch runs on, rejects the config with a message naming why. Matriarch runs on commit and replication, the log and its shipping, TLS, ports and logins.
- A change Postgres refuses is not kept: the last accepted settings stay, and the report names Postgres's reason.
- A standby always starts with connections, workers, senders, prepared transactions and locks at least as high as its primary runs them.
- Lowering one of them cannot roll member by member: with 3 or 5 it is blue-green, with one instance a restart.
- Postgres decides how a change applies: reloaded at once when it can be, rolled one member at a time when it needs a restart. The report says it waits for a restart until it is done.
- The report lists every setting with where it came from: sized, yours, or Matriarch's.
- Per database and per user: plain SQL.

**The image**
- The default is the official Postgres image, pinned by each Matriarch release to the newest minor of its major, 19. It is built for ARM and Intel, and so is Matriarch's own image.
- The optional image line names any image built on the official one.
- Matriarch's binary is copied into the Postgres pod, for the default and for yours alike. Postgres's programs are found inside whatever image runs.
- Before any pod runs an image and settings for the first time, a short pod of that image reports its Postgres major and which of your settings and extensions it does not know. A config that does not fit is refused before anything stops, and the report names why.
- A cluster runs only images of the major its claim records. When Kubernetes no longer shows the image it ran and the image line names another major, no pod is made and it asks for an image of its major.
- A replica install runs its image line as it is, so a minor rolls by itself. A read replica runs Postgres only while its image, the live folder it follows and its disk are of one major. While it has not found the live folder, or its image is of another major than that folder, its Postgres is stopped and its disk kept, and the report asks for an image of the folder's major. Once its image is of the folder's major, a disk of another major is discarded and filled again from the folder.

## What happens when

| Situation | What happens | Human |
|---|---|---|
| Primary lost, 3 or 5 | The members vote. The winner is the primary. | None |
| One disk lost, 3 or 5 | It comes back as a new member. The majority admits it once it has caught up. | None |
| Instance lost, 1 instance | It restarts on its disk. With the disk gone, it is restored from the store once Kubernetes reports the old pod and its disk gone. | None |
| Day one | Explicit: the config says "new". Refused if any disk, or the folder it would write to, belongs to another cluster. | Creates the cluster |
| Majority of disks lost | Writes stop. A human states which members are gone. Recovery is then a new founding from the most advanced source, and reports the cut. | States which members are gone |

**Rules that go with it**
- Identity belongs to the disk, not the slot.
- Only a working majority can admit a new member.
- History is compared by term first, then position.
- The member that wins the vote is the primary.

**Deferred**
- A record in S3 on every failover, so a lone surviving primary recovers alone.
- A cloud attestation that a disk is destroyed, in place of the human.

**Tested on Postgres 19 RC2**
- Holds: a member told to stop following stays stopped, also after a crash.
- Holds: a new primary enforces the commit rule from its first commit.
- Holds: a member's term is read from its disk, also when Postgres is stopped.

## Member lifecycle: one way in

- Member starts
- What is on its disk?
- **Same history**
  Catch up from the primary.
- **Diverged**
  Rewind the unconfirmed tail, then catch up.
- **Empty disk**
  A new member. Rebuild, catch up, then the majority admits it.
- **Serving again**
  Confirms commits and votes.

**Flow**

- Member starts → What is on its disk?
- What is on its disk? → Same history
- What is on its disk? → Diverged
- What is on its disk? → Empty disk
- Same history → Serving again
- Diverged → Serving again
- Empty disk → Serving again

**Decided**
- Every start is as a standby, including a restarted primary.
- A primary exists only by winning a vote.
- An empty disk is a new member. It starts confirming as the first step of its admission.
- A member's Postgres connects only to a primary, so receiving the log is proof of one.
- A diverged disk is rewound only once the majority, without it, holds the log up to where it diverged. The primary names it; the disk that diverged earliest goes first.
- When a member is lost for good and another has diverged, the majority without the diverged one may never hold the log, so it is never rewound. The human declares the lost member; it is cut off and the primary records its retirement. A retired member is no longer waited for when a diverged disk is named, and counts for nothing else. Retiring a majority is refused: that is a recovery.
- A member whose Postgres cannot start is declared the same way.
- A disk is marked only once its source has answered and the rewind can work. A rewind marks its disk before it changes anything and clears the mark after its last step. A marked disk is never started and its log is never read.
- A marked disk holds nothing and does not campaign until its rewind finishes. It votes by the log it keeps: its own log up to where it diverged, which the mark records. It is rewound again from the primary, or replaced like a lost one when that cannot work.
- A disk whose log cannot be read says so, does not vote, and is replaced like a lost one.
- A removed member's disk is erased once the cluster is whole without it and the cluster's log holds all of its log. A diverged or unreadable disk is kept and listed. A disk that does not answer is never erased.
- A removed member's disk keeps its slot until the slot is needed for a new disk. Then it is set aside: its pod is removed and its disk is kept.
- Later upgrade: setting aside a broken disk for inspection, as a mode set by configuration.

## Client contract

- Writes: use the connection string Matriarch hands out. Reads: use the read name, in a separate pool.
- Keep pgx in its default mode; never send cancels.
- Keep statement_timeout above your commit wait, or off on write connections.
- A warning on commit means not confirmed.
- A commit error means outcome unknown.
- Important operations are safe to retry.
- Never change the durability setting (synchronous_commit).
- To see your own write, or to get a confirmed answer, read from the primary.
- A database created the default way is UTF-8 and sorts text by code point, with Postgres's built-in locale, so an upgrade of the operating system never changes an index's order.
- `admin` cannot write Matriarch's records into the log: the right is revoked in every database.

## Client endpoint

- The endpoint is the application's side of Matriarch's Postgres: its names, its password and the root its certificates chain to. It is made once and outlives every cluster.
- A cluster serves an endpoint, one at a time. The endpoint's names point at the cluster that serves it.
- Matriarch puts a ready connection string into the application's Secret, next to the password and the certificate. It logs in as `admin` to the `postgres` database.
- Each region has one write name and one read name. They never change: not in a failover, not when a member is replaced, not between 3 and 5 members, not in a switch, not in a move between the modes.
- In another region, the write name points at the home region's write name. A write travels to the primary; no Matriarch process carries it.
- Every member is a door. Its agent forwards a connection, bytes untouched, to the primary. Postgres still does the login and the encryption, end to end.
- A door that knows no primary refuses the connection.
- The write name prefers a door in the caller's zone, so a write crosses zones at most once. The home region's read name spreads over the standbys, or with one instance goes to that instance.
- When the primary changes, open connections break and the client connects again through the same name.
- The endpoint works while the Kubernetes control plane is down, as long as the cluster's DNS keeps running. Open connections are not affected.
- While the Kubernetes control plane is down, the list of serving members does not update.
- Kubernetes sends connections only to a member that serves: its agent runs and its Postgres is up. Each agent says so on a plain port that tells nothing else. A member that hangs or is copying leaves the names within seconds; until it has, a connection that reaches it fails after the two-second connect timeout.
- The client verifies the server against the issuer's root, the `ca.crt` in its Secret. The application mounts its Secret at a fixed path.
- The door is not needed for safety. A wrong route only refuses writes.
- Later upgrade: pooling, and holding a connection across a primary change.

## Accepted trade-offs

- During a failover, reads from a cut-off primary can be briefly stale. Writes never are.
- With one instance, an old instance Kubernetes wrongly reported gone, or a restore that lost to another, can serve stale reads until it meets the store's other bytes. Its writes never get a yes.
- Reads off the primary can be slightly behind, or briefly show a write that is not yet confirmed.
- If a majority of disks is lost, writes that no surviving disk and no archive holds can be lost. That is always reported, never silent.
- During a recovery, reads show the old cluster's last state until the recovered cluster has a primary.
- A copy reads the primary's disk in full, so taking one adds read load on the primary.
- A filled disk's pages are trusted on the cable's check against the copy's manifest. The cluster checks only its history and where its log ends.
- After a failover at three members, if the third member is lost before it has caught up with the new primary, writes stop until it returns.
- If the new primary's disk is lost while the old primary is being rewound, a human recovers. No confirmed write is lost.
- With one instance, each commit waits for a write to the store, and a steady write load makes steady store requests.
- With one instance, availability is best effort: while its disk is gone, it waits until Kubernetes reports the old pod and its disk gone, then restores from the store.
- Writes stop for 4 to 5 seconds around a switch, and for seconds of catch-up in every change that involves one instance. A move into one instance and a major upgrade on one instance stop writes longer, growing with the database size.
- Our own rollouts are the top correlated risk.

## Backups: the cable

**Three pieces**
- The cluster, the cable and S3. The cluster decides. The cable carries data between the cluster and S3. S3 stores.
- The cable decides nothing for the cluster. It writes no record, casts no vote and sets no status. With 3 or 5 the cluster never waits for it; with one instance a commit waits until the store holds its log.
- The cable is smart only about carrying: what to store, how to pack and compress it, when to take a copy, and what to delete.
- An https store is checked against the public CA roots Matriarch carries in its own binary, the same wherever it runs. A store behind a private certificate authority has its authority handed in, in a Secret the spec names, read again when it changes.
- The store must offer conditional writes and consistent listing.

**Encryption**
- The cable encrypts and seals all it stores, with AES-256-GCM. Every object is encrypted and tamper-checked, and each object's name is sealed in with it, so one stored object cannot pass for another.
- Everything the store holds is covered, the markers and the loss report included.
- So the store only ever holds ciphertext, and nobody with write access to the bucket can plant or alter a log piece that a restore would replay.
- It is always on: without a key Matriarch does not start.
- Your key is a file you hand in, mounted, for example from a Kubernetes Secret written by whoever derives it. Matriarch never makes or keeps the key. The controller and every replica get it too.
- Each line of the key file is one key, 32 bytes in base64. The first line encrypts; every line can decrypt. Each object records which key sealed it, by an id derived from the key itself.
- Rotating is adding a line on top. Everything new is sealed with the new key, the next copy stores every block again under it, and old objects age out with the normal keep. Markers, history files and the first segment of every history, which are never deleted, are written again under the new key, their content unchanged, once every agent reports it opens the new key. The report says when an old key is no longer needed, so you remove its line.
- A store path belongs to one key set. A claim sealed with a key the key file does not hold refuses the store, with the reason. What cannot be read is never empty.
- Without the key the backups are unreadable, by design.
- A store not founded with your key is refused.
- Disks are encrypted by the storage class.

**Where they touch**
- The cluster publishes one fact: how far the log is confirmed, and in which term. It is the commit rule's own answer, computed in one place. Nothing past it ever counts: the log ships only up to it, and a copy counts only once the confirmed log passes its end.
- The cluster calls one act: fill this disk up to a point, taking no history above a term. A filled disk is a disk like any other. It catches up from the primary, is rewound or replaced, and is admitted only once caught up.
- A cluster's folder holds its own markers beside the cable's data: the identity, the founding's claim, founded with the source it was founded from, every loss accepted, and "stopped here" when the cluster stops for good. The cluster writes each once and reads them with what the store holds. The cable never writes them and never deletes them.

**The log**
- With 3 or 5, the primary's cable ships the log about a second behind the confirmed point, and never past it. S3 is never on the commit path. A commit never waits for it.
- With one instance, a write is confirmed once the store holds its log as the disk wrote it, on the highest history. A writer passes only log that agrees with its own disk: it begins at its history's first segment while its disk still holds it, so the first piece under a number decides whose log it is. A piece goes only where its history's log ends, so a fence there refuses every later piece of the old instance.
- The log goes in write-once pieces, named by term, segment and where they start. A piece is cut only when something was written. Other bytes under a piece's name are refused, so an old primary can only repeat what the majority held. A fence is an empty piece: nothing is ever put under its name.
- A finished segment is sealed: the whole segment goes in as one piece.
- A folder is filed by history number, which follows the term. The highest term's history is the one that counts.
- The cable holds the unshipped log on the primary with its own slot, up to the limit in "When S3 is down". With one instance there is no limit, and a restore makes the slot before it promotes, so the disk holds its history's log from its first byte until the store holds it.

**Copies**
- A copy is a complete image of the database, read in full on the primary in Postgres's backup mode. Every block is stored by its content, so what the newest copy already holds is never stored again. No copy depends on another.
- Change is never tracked: not by the log, not by page positions, not by time. Only content tells what changed.
- Reading a copy checks every page's checksum. A page that fails is reported with its file and block, and that copy does not count.
- A copy counts once the shipped log passes its end along its own history and every pack it names is in its folder.
- The cable takes a copy when none counts, when the newest is older than its setting, after a gap in the log, and when a fill could not use the newest.
- Seals and packs are compressed with zstd. An unfinished piece is stored as it is, so its size gives its end.
- One listing of a folder answers where the shipped log ends, any gap in it, and which copy counts. The names and sizes carry the facts.

**Fill**
- One way, for a new member, a rebuild, a standby's log, a recovery, going back in time, blue-green, a restore of one instance and a move between the modes.
- The cable chooses the newest copy that counts, fetches its blocks in parallel straight into place, and checks each against the copy's manifest. The disk is handed over only when every block matches. Its log is then replayed from S3, never above the term the cluster named.
- A fill that stops halfway leaves an empty disk.
- A fill that cannot use the newest copy files a note beside it, and the cable takes a fresh one. The rebuild is retried on it.
- A new member rebuilds from S3, then catches up from the primary. Every rebuild proves the backups: a proof is a copy placed in full, every block matching its manifest.
- Every 7 days one standby is rebuilt from S3, as an ordinary replacement, so the backups are proven on a schedule. How often is a setting.
- With one instance there is no standby to rebuild. On the same schedule a scratch disk is filled from the store in a pod of its own, every block checked against its manifest, and then erased. The instance is not touched.
- When S3 is down, a member copies directly from a live member instead. That copy is Postgres's own, outside the cable.
- After a fill for a founding, the cluster checks that the disk's log reaches the source's end. A fill that ends short is refused and reported.

**Delete**
- The cable deletes copies past their keep, the log no kept copy needs, pieces a seal covers, and packs no kept copy names. Markers, history files, fences and the first segment of every history are never deleted.
- A stopped folder whose keep has run out loses its copies, log and packs, its copies first, so none counts once its deletion began. A folder is kept while a copy counts in it.
- The newest copy that counts and the log after it are never deleted.
- A copy that never finished is deleted only once a newer copy counts. No clock decides it.
- Before it deletes, the cable files what it deletes. A copy that needs anything filed never counts, so a copy that lands late can never count and then lose what it needs.
- One deleter at a time: only the controller deletes from the store.

**More than one store**
- Matriarch writes to one store.
- It knows a list of places it may restore from, and uses the one that is valid and furthest ahead, by term first and then position.
- A restore that cannot reach the source's end is refused and reported. It is tried again when the source has a newer copy.

**Going back in time**
- Restoring to an earlier moment always goes into a new cluster. The running cluster is never rewound in place.
- It is the same founding act as a restore after loss, with a chosen point in time.
- How often copies are taken and how long they are kept are settings.

**Later upgrades**
- Matriarch writing to two stores itself.
- The controller deletes with credentials of its own, so members' credentials cannot delete.
- None of these changes anything else in the model.

## Reads

- Standbys serve reads in the home region. With one instance, that instance serves them.
- Reads off the primary can be slightly behind or briefly unconfirmed. A client that must see its own write reads from the primary.
- A read replica is a plain standby outside the cluster, in any region. It is the same beside 1 instance or 3 or 5. It never confirms, never votes and is never in the membership.
- A replica replays the log from the store, never from the primary. It holds no connection to the home region.
- A replica serves only from the live folder of its own cluster: the first folder, followed to the cluster that took over only once it is stopped here or handed over, found by the marker naming it as the source. A replica stops serving at the hand-over or the "stopped here" it replays, fills again from the cluster that took over, and serves again; across a change of the major, only once its image is of that cluster's major.
- A replica never reaches the primary, so it can never fill the primary's disk or count toward a write.
- Three Postgres instances in one region belong in the 3 or 5 mode. Replicas are for other regions.
- Matriarch builds no network: it is handed the addresses. A replica is installed in its region with its own config, naming the endpoint it serves, the store, the key and the home write name, and its own controller rolls it like any instance.
- A replica install rolls one replica at a time: one that serves reads once every other replica's pod is ready, one whose agent says it serves none at once.
- Later: read replicas built ahead from the follower's folder before a major switch, so the region's reads have no gap.
- There is one read name in each region, separate from the write name. A door behind it forwards to an instance that serves reads. With 3 or 5, reads never land on the primary. In another region, the read name goes to its replicas.
- Every read instance judges its own freshness against the newest log it can see: a standby against what the primary streams, or, with no primary heard, what the store holds; a replica against what the store holds. It can always fetch from the store.
- It serves reads while it is within the lag limit and stops while it is not. One that can reach neither the primary nor the store cannot tell, and stops. The limit is a setting.
- So reads survive losing the primary. With one instance, a replica caught up with the store misses nothing confirmed. With 3 or 5, the store is about a second behind.
- When a member becomes primary, its read door closes the connections it forwarded.

## Planned changes

- A planned change is a failure caused on purpose, one member at a time. It uses the same machinery as a real failure.
- Every planned change starts as a change to the desired state. Matriarch converges to it.

**Small changes roll**
- A restart, a minor upgrade, patching a node, a Postgres setting that needs a restart, and a setting that changes how a member runs: its image, its CPU and memory, the timings, how often copies are taken and how long they are kept, and the holding of the log.
- One member at a time. The next is not touched until the cluster is whole again.
- One standby first. Then the primary hands over to it, and the rest follow as standbys. A primary's pod is not stopped while it leads.
- With one instance, a small change is a restart: a short stop.
- The handover is the cluster's yes: a record naming the successor, written only while the cluster is whole. Once it is confirmed, the primary finishes the writes in flight, makes sure the standbys have everything, stops leading in place and says so.
- The named member campaigns at once. The others wait for it twice `primaryLost`, counted once from the stop, then vote as usual. The handover is void once a newer term starts.
- The term start repeats the last handover. If an old member leads afterwards, the rollout stops and needs you: set the config back, or change it to try again.
- A primary that stops on purpose says so, and the standbys vote without waiting for it.
- A member is stopped only on the cluster's yes, given when the cluster is whole without it. So a member broken by a bad change is stopped too, and the fix rolls like the change did.
- A real failure pauses the rollout.

**Restart or replace**
- If the disk survives, the member restarts in place and is the same member.
- If it does not, the new member is admitted first and only then is the old one removed. The cluster is never short on purpose.
- Moving between 3 and 5 uses the same admission, one member at a time, online.

**Blue-green**
- Only for what cannot be done member by member, mainly a major Postgres upgrade with 3 or 5.
- It is one line: you change the image line's major in your one config, and Matriarch runs blue-green itself. You write no config for the second cluster.
- A second cluster is built ahead from the first one's folder, checked and upgraded, to serve the same endpoint. Only then does it claim and ask to follow. Blue-green always works this way.
- The follower, the cluster that does not yet serve the endpoint, follows the one that does, row by row, in every database.
- In every database, the schema `mtr` and every name starting with `mtr_` are Matriarch's. It touches only objects it owns, and refuses the step when you hold one of those names.
- Every transaction Matriarch writes carries its mark in the log, so a count of commits is only your application's.
- A follower is founded only from the cluster that serves.
- The follower applies rows only where its majority confirms them, so the serving cluster's slot never passes what the follower's majority holds.
- Following is refused while something exists that it cannot carry: a table without a primary key, large objects, unlogged tables. The cluster built ahead checks this before it claims, with the upgrade's checks; the serving cluster refuses too. The answer names them.
- A cluster that is followed rejects schema changes and creating a database itself. Temporary tables stay allowed. The freeze ends with the following.
- Matriarch switches as soon as the follower is ready. A cancelled switch is tried again once it is ready again.
- The switch is the serving cluster's yes, refused unless the follower is live and close behind. It is also refused, naming them, while a large object exists: one made after the founding is not carried. The primary closes the cluster to every login but Matriarch's and waits, twice `primaryLost` at most, until the follower's majority holds everything. Then it writes a record that hands the endpoint over, numbered one higher than the last.
- The yes carries what the rows do not: the sequences of every database and the roles `admin` made, with their passwords.
- The follower opens only on that yes: it applies them, writes its own record with that number, and lets the application in. A yes for an old number is refused.
- If the primary is lost before the record is confirmed, or the follower does not confirm in time, the switch is cancelled by itself and the first cluster serves again.
- Once the record is confirmed, the switch is decided: the follower opens even if the config was set back meanwhile. Setting it back then is the way back below.
- After the switch the first cluster stops, and its "stopped here" marker names the cluster it handed over to. It does not follow the second, so no freeze remains on the new cluster. Its pods and disks are removed at once: its folder already holds everything up to its "stopped here" marker.
- Writes stop for 4 to 5 seconds around a switch.
- A primary change in the serving cluster breaks the following, a planned handover too. Nothing is lost. Matriarch founds the follower again by itself and reports it.
- To Matriarch these are two clusters, each with its own vote. There is no in-between state inside one cluster.

## Upgrades

- A minor update is maintenance. Matriarch does it by itself.
- With the default image, a Matriarch release moves the pin to the newest minor, and it rolls by itself. With your own image, you change the tag and it rolls the same way.
- With 3 or 5, a minor update rolls one member at a time, with no stop. With one instance, it is a restart: a short stop.
- A major upgrade is opt-in: it happens only when you change the image line's major. Upgrading Matriarch never changes your Postgres major, and never moves the default across a major.
- With 3 or 5, a new cluster on the new major is built beside the old one and takes over. Writes stop for a few seconds. ("Blue-green")
- With one instance, it is a stop and a convert, a longer stop. ("Moving between the modes")
- Before an upgrade stops anything, every check runs on the new side: Postgres's own pg_upgrade check, on the cluster built ahead, before it claims anything. The new image must carry every extension any database uses, at a version it can upgrade to.
- A failed check stops the upgrade with nothing stopped, claimed or frozen. The report names what is missing: the extension, the database, the image. You fix the image line and it tries again.
- The way back from a major upgrade is a move back: you change the line back. A cluster is built ahead from the old folder at its stop and checked, the newer cluster stops, and the one built ahead takes the endpoint. Writes since the switch are given up. The report says how many commits and from when, counted from the newer cluster's folder by a short pod of its image once the way back serves. The same holds for one instance: its old disk is removed too. Same as RDS.
- The way back is open while the old folder is kept: a stopped cluster's folder follows the keep setting from its stop, then its data is deleted. Its markers stay, so the chain of claims and markers stays whole.
- Read replicas follow a major upgrade, and the way back, once their install's image line names the major of the cluster that took over. Until then they serve nothing and the report asks for it. Set before the switch, the first replica to roll serves nothing until the switch.

## Moving between the modes

- A cluster never changes its mode. Changing the number of instances between 1 and 3 or 5 starts a new cluster in the new mode from the old one's store. There is a stop. No write is lost.
- Moving between 3 and 5 stays in one mode and is online. ("Restart or replace")
- Every change that involves one instance goes one way: 1 to 3 or 5, 3 or 5 to 1, and a major upgrade on one instance.
- A change of the mode and the major together runs as two changes, the major upgrade on the side with 3 or 5: 1 to 3 or 5 moves first, then upgrades blue-green; 3 or 5 to 1 upgrades blue-green first, then moves.
- The new cluster is built ahead from the old one's folder and keeps replaying its log from the store while the old one serves.
- Once the new cluster claims, the old one stops taking writes, waits until the store holds its log up to its last write, and leaves a "stopped here" marker in its folder naming where that last record starts.
- The new cluster replays exactly through that last record and takes the endpoint. With 3 or 5, every member is built ahead the same way, and the others follow the founder.
- The old cluster hands nothing over through the vote. It simply stops.
- Downtime is accepted whenever one instance is involved. It is seconds of catch-up, not a full restore, except into one instance: its first copy is in the store before its first yes, so that stop grows with the database size.
- For a major upgrade on one instance, the new instance is built ahead on the old version, catches up, and is converted on its own disk with Postgres's pg_upgrade. Its first full copy is in the store before the first write gets its yes, so the stop grows with the database size.

## Matriarch's own shape

**The pieces**
- Agent: one beside every Postgres. It controls every start and stop of its Postgres and reports status. With 3 or 5 it votes and fences.
- Operator: one per Kubernetes cluster, installed with a Helm chart. It watches every `Postgres` object and runs one controller for each.
- Controller: one per database. It runs the database's clusters, the serving one and, during a change, the one built ahead and the stopped one. It does the Kubernetes housekeeping, writes the object's status and is never in the vote.
- Kubernetes runs the pods. S3 holds the backups and the log. The cable carries them between the cluster and S3.
- You: one `Postgres` object for each database's desired state, the Secrets it names and an issuer.
- Members and the controller read the cluster's wishes from the config every round: the number of instances, the reads, the endpoint, a founding. A setting that changes how a member runs takes effect by a roll.
- Every member gets exactly the CPU and memory the config names, so Kubernetes evicts it last.
- Kubernetes may take away one member at a time, never two: a node drain waits for the cluster.
- The controller keeps nothing in its own memory that it needs after a restart: what it times is written beside the disks, and it knows the cluster from the members when S3 cannot be read.
- Across an upgrade or a mode change, every step leaves its mark where the data lives: the new cluster's claim names its source and the cluster it takes over, the old one leaves its "stopped here" marker, and the endpoint's names say where they point. A restarted controller reads those and carries on. If Kubernetes has lost the endpoint's names, the claims and the markers alone say which cluster serves; they are never deleted.
- Agents remember each other's addresses on disk and talk directly. Names only refresh them: a convenience, never a dependency.
- Matriarch is one binary and one image in two roles: the agent and the operator. Like Kubernetes itself, with a small agent on every machine and controllers in the middle.
- Nothing is shared between databases but the operator, which keeps no data. The chart installs it, its permissions and the `Postgres` resource definition. Told which namespaces to watch, its permissions stay in those.
- Everything the operator makes for a database is owned by its `Postgres` object, except the member disks, which outlive it. An object deleted and made again under the same name takes over what the earlier one owned.
- You hand a database over as a `Postgres` object, which any deploy tool can apply. Code can build it with the Go types in `api/v1alpha1`.
- Four packages are public: the `Postgres` types, the config, the endpoint's names and the status. Everything else is Matriarch's own.
- The image, the chart and the Go types share one version, released together.
- The controller asks Kubernetes for each pod and disk itself. Kubernetes' own controller for numbered pods is not used, because it takes away without asking.
- The controller notes on each disk which member it last heard there. The note names a member that no longer answers. It is never proof, and nothing is erased on it.

**What the controller may do**
- Adding is free, taking away needs a yes. Stopping, removing or erasing a member or its disk needs the cluster's yes at that moment.
- The cluster's yes is a record in the log, confirmed by the majority. The primary's own word never counts.
- The controller knows what should exist. The cluster knows what is safe.
- Safety holds even if the controller is wrong, outdated or absent.
- One change at a time.
- The controller runs the cable's deletes. Only the controller deletes from the store.

**Upgrading Matriarch itself**
- The operator can be upgraded freely.
- The agents are the safety system. They roll by the same rules as Postgres: one member at a time, whole again first, with a handover to the first upgraded member.
- An agent and its Postgres are one unit: an agent upgrade restarts its member, and every change to a member rolls the same way. Old and new agents work together during a rollout.
- Upgrading Matriarch never changes your Postgres major.

**Rollout policy, to catch a faulty agent version early**
- One member first, proven in a real handover while the old version still holds the majority. Then the rest.
- Any surprise stops the rollout, and it rolls back the same way. Neighbouring versions understand each other.
- One cluster first, then the others.
- The safety core (vote, fence, commit rule) stays small and changes rarely.

## What Matriarch reports

**The answer at the top**
- Three answers only: healthy, recovering by itself, or needs you.
- It always says what it is doing or waiting for, and why.
- Unknown is reported as unknown. It never says healthy about something it has not checked recently.
- Healthy: everything was checked recently and every promise holds. Needs you: nothing gets better until a human acts. Recovering: everything else, with what it waits for.
- Healthy also requires the backups written and whole: the cable's last shipping worked, and no gap lies after the newest copy that counts. The controller reads this from S3.
- A Postgres that exits at every start is replaced like a disk that cannot be read, when other members run on the same version and settings. When its disk is full, or when no member starts, it needs you, with Postgres's own reason.
- A disk set aside, or a removed member's disk still in its slot, is listed and does not change the answer.
- When the controller hears no member, it reports unknown, never a loss.

**Promises are measured**
- Every promise has a number that shows whether it is being kept: time spent not whole, how far S3 is behind, age of the last proven restore, lag of each instance, time left before a disk limit is reached.

**The bad day**
- Loss is never silent. After a majority of disks is lost, it writes a loss report: the exact cut, the window that may be lost, which members were declared gone and by whom, and where set-aside disks are. The report is kept in S3 with the archive.
- When it needs you, it asks one exact question. It never proceeds on a timeout.

**The config it runs**
- The status names the config the controller runs by its fingerprint: the SHA-256 of the config file as handed over.
- It says when the controller has settled on that config: one cluster serves it, on its image and number of instances, whole, with nothing to change, check or restart and nothing to ask.
- A repair, a renewal or a scheduled rebuild unsettles it for its time too. A change and a failure converge the same way.
- Settling is decided by the rounds alone. A status not made lately is never settled, as it is never healthy.

**Who delivers**
- Matriarch exposes status, events and metrics in the standard Kubernetes ways. Paging and alerting belong to the deployment.

## How many members

| Layout over 3 zones | Copies | Lose 1 zone | Lose 1 zone + 1 node | Data loss needs |
|---|---|---|---|---|
| 3 members, 1-1-1 | 2 | Keeps writing | Stops, waits | 2 members destroyed |
| 5 members, 2-2-1 | 3 | Keeps writing | Stops, waits | 3 members destroyed |
| 6 members, 2-2-2 | 4 | Keeps writing | Stops, data provably safe | 4 members destroyed |

## Failure cases

| Event | What Matriarch does | Outcome |
|---|---|---|
| One member lost | Vote if needed. Admit a new member in its place | Keeps writing |
| One member lost and another diverged | Stop. A human declares the lost one. It is retired and the other is rewound | Stops, needs you, then repairs itself |
| One zone down | Vote if needed, wait for it | Keeps writing |
| Old primary cut off | Standbys refuse it. It stops itself | Keeps writing |
| Majority unreachable | Reject writes until they return | Stops, recovers alone |
| Majority of disks lost | Stop. A human states which are gone. Then recover and report the cut | May lose the newest writes |
| One instance lost | Restart on its disk, or restore from the store once Kubernetes reports the old pod and its disk gone | Stops, recovers alone |
| Store down, one instance | Commits wait for the store | Stops, recovers alone |
| Bad Matriarch rollout | One member first, proven in a real handover | Caught early, not guaranteed |

## Durability math, typical inputs

| Shape and disk | Writes down | Loss event, upper bound | Loss event, tighter | Below full copies |
|---|---|---|---|---|
| 3, network disk | 55 min/yr | 1 in 1,300 yr | 1 in 1,300 yr | 0.13 h/yr |
| 5, network disk | 55 min/yr | 1 in 7.7 million yr | 1 in 22 billion yr | 0.17 h/yr |
| 3, local disk | 210 min/yr | 1 in 2 yr | 1 in 2 yr | 48 h/yr |
| 5, local disk | 63 min/yr | 1 in 90 yr | 1 in 420,000 yr | 80 h/yr |

Inputs are rough estimates, so read the ratios, not the absolute numbers. Local-disk rows are probably too pessimistic. 6 members came out no better than 5.

One instance is not in the table. Every confirmed write is in the store before its yes, so losing the disk loses no confirmed write; a loss needs the store to lose it. Its writes are down while it restarts, while it waits for a lost disk to be reported gone, while it is restored from the store, and while the store is down.

## Known edges, for building

None of these changes the model. They are things to get right when building.
- The controller's yes is for one specific act and is checked again at the moment of acting. Any failure in between cancels it.
- A member serves reads only after its disk check, once it is serving again.
- At 4 members on the way from 3 to 5, losing the zone that holds two of them stops writes until it returns. Brief and accepted.
- After a switch, a client that still resolves an old name gets an error for a few seconds, until Kubernetes' DNS has moved.
- A table made through `EXPLAIN ANALYZE` slips past the schema freeze. The follower then stops applying, which is reported, and the switch is refused. Founding the follower again carries it.
- A database created the default way may leave a standby without the hint of which pages are all-visible until a vacuum, so some reads there are slower, not wrong.
- A cluster that does not serve, or is closed for a switch, keeps every login but Matriarch's out. Postgres words the refusal as too many connections; the report says the true reason.
- A write made with synchronous_commit off is not confirmed. Matriarch reports it when it is set for a database or a role; it does not undo it.
- A commit cancelled while it waits, by a client cancel or a statement_timeout, is committed locally with only a warning, so it is not confirmed.
- A slow but not dead primary: no rule yet. Lasting slowness may later become a reason for a handover.
- A new version that becomes primary and then confirms nothing is the slow primary above: nobody votes it out. A human deletes its pod and the old majority takes over.
- A disk that was cloned or rolled back is outside what the model protects against.
- A read replica that followed a dead history rebuilds from S3.
- A voter saves its vote and its stop of following before it answers yes, also across a crash between the two.
- Two foundings aiming at the same empty folder: only one may take it.
- After an S3 gap, the fresh copy counts only once it and its log are complete.
- A bad page on the primary keeps every copy from counting until another member leads. The report names the page.
- The rollout's trial handover passes only when the upgraded member has become primary and confirmed writes with the old-version majority.
- While a lost member is being replaced, the cluster has 4 members for a moment. Losing another member in that moment stops writes until one returns. If none can, it is handled like the bad day. Rare and accepted.

## Later

What is not built, in one place. Each is recorded in the section named after it; none has a design yet.
- Pooling, and holding a connection across a primary change. ("Client endpoint")
- Matriarch writing to two stores itself. ("Backups: the cable")
- Stopping writes instead of letting held log go, as a setting. ("When S3 is down")
- The controller deletes with credentials of its own, so members' credentials cannot delete. ("Backups: the cable")
- A rule for a slow but not dead primary. ("Known edges")
- The set-aside mode and its settings. ("Member lifecycle: one way in")
- Read replicas built ahead from the follower's folder before a major switch, so the region's reads have no gap. ("Reads")

## Not to forget

- Redo the math with better inputs
- Turn on the Postgres cancel switch when it exists
- From the experiments: one unique name per disk, rank by term and never by position alone, no automatic crash restart
