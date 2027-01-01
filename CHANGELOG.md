# Changelog

## v0.3.0 (2027-01-01)

### Features

- a declared rebuild waits for a countdown and can be cancelled (#63) (a50f817)

## v0.2.6 (2026-12-31)

### Fixes

- an instance the operator has not heard from is not called gone (#61) (31bd5d8)

## v0.2.5 (2026-12-30)

### Fixes

- going back from a major upgrade with 3 or 5 instances serves again (#57) (c97b860)

## v0.2.4 (2026-12-29)

### Fixes

- a healthy read replica is no longer erased while Postgres restores its only log file (2fd0eb1)

## v0.2.3 (2026-12-28)

### Fixes

- a restore from a cluster that is still writing is no longer refused (12c7bf6)

## v0.2.2 (2026-12-24)

### Fixes

- a standby no longer gets a segment that ends before its history number begins (1f82ded)
- a node drain evicts one member at a time instead of none (e545da0)
- a new primary is voted in sooner when the primary is lost (f0d45b7)
- cluster rounds start only after every cluster is rendered (b9893da)
- the round is held when a cluster's ConfigMap does not parse (baa7f4e)
- status reports a cluster as serving only while its primary is open (36704a4)
- admin's password is reset when its verifier uses another iteration count (f53a97d)
- the upgrade's renames are synced to disk (a07069d)
- every client of a store shares one S3 connection pool (718df42)
- a range past an object's end is not found, and a reseal that already landed is accepted (e10ba7e)
- a storage connection that goes silent is given up instead of holding up writes (1df8775)
- a member that came back starts its silence anew, so a second short silence does not replace it (2eb26f6)
- a member leads only once it has read that its cluster was not stopped (7e60f00)
- a takeover does not wait for a silent store file after file (9f8edf4)
- closing for a stop never holds up an agent's rounds, and one instance says it is not serving while it closes (7b7960c)

## v0.2.1 (2026-12-13)

### Fixes

- a one-instance cluster reports healthy; the lag of the instances is known once every configured standby has a reading (#27) (34a8715)

## v0.2.0 (2026-12-13)

### Features

- reach the store with the AWS SDK's credentials, so EKS Pod Identity works (#25) (c71d016)

## v0.1.0 (2026-12-08)

### Features

- run Matriarch as a Kubernetes operator (ed16886)
