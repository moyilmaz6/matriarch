# Postgres spec reference

Every field of a `Postgres` object (`matriarch.moyilmaz.com/v1alpha1`). Only `password`, `issuer` and `backup` (its `store` and `key`) are required; everything else takes the default shown. The object's name is at most 37 characters.

## Database

| Field | Default | Meaning |
|---|---|---|
| `image` | `postgres:19.0` | The official Postgres image the members run. A newer minor restarts members one at a time; a newer major builds a new cluster and switches over. |
| `instances` | `3` | 1, 3 or 5. |
| `storage` | `10Gi` | Disk per member. |
| `storageClass` | cluster default | Storage class of the member disks. |
| `cpu` | `"1"` | Request and limit per member, like `2` or `500m`. |
| `memory` | `2Gi` | Request and limit per member, at least `256Mi`. |
| `settings` | `{}` | Postgres settings by name, as in `postgresql.conf`. |
| `extensions` | `[]` | Extensions Postgres does not trust, such as `vector`, that `admin` may install with `CREATE EXTENSION`. |
| `password` | required | Secret whose key `password` is the admin password. |
| `issuer.name` | required | cert-manager issuer every certificate comes from. Cannot change. |
| `issuer.kind` | `Issuer` | `Issuer` or `ClusterIssuer`. |
| `endpoint` | the object's name | Name of the endpoint applications connect to. |
| `spreadOver` | `topology.kubernetes.io/zone` | Node label members spread over: also `topology.kubernetes.io/region` or `kubernetes.io/hostname`. |
| `serviceAccountName` | none | ServiceAccount of the pods that reach the store. Matriarch does not create it. |

## Backup

| Field | Default | Meaning |
|---|---|---|
| `backup.store` | required | S3 location, `http(s)://host[:port]/bucket[/prefix]`. Cannot change. |
| `backup.key` | required | Secret whose key `key` holds the encryption keys, one 32-byte base64 key per line. The first line encrypts. |
| `backup.credentials` | none | Secret with `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and optionally `AWS_SESSION_TOKEN`. Left out, the pods and the operator use their own identity, such as EKS Pod Identity or IRSA. |
| `backup.authority` | none | Secret whose `ca.crt` a store behind a private certificate authority is checked against. |
| `backup.copyEvery` | `24h` | How often a full copy is taken. |
| `backup.keep` | `168h` | How long copies are kept. |
| `backup.hold` | `3Gi` | How much log not yet in S3 the primary keeps on disk. Under half of `storage`. |

## Reads and timing

| Field | Default | Meaning |
|---|---|---|
| `reads.maxLag` | `10s` | How far behind an instance may be and still serve reads. |
| `timing.primaryLost` | `4s` | How long the primary may go unheard before the members vote. 2s to 30s. |
| `timing.replaceAfter` | `30m` | How long a member may be silent before a replacement is added. 30s to 24h. |
| `timing.rebuildEvery` | `168h` | How often one member is rebuilt from S3 to prove the backups restore. 30s to 2160h. |

## Restore and recovery

| Field | Default | Meaning |
|---|---|---|
| `restore.from` | none | Folders to found the database from, each `<store>/<cluster id>`. |
| `restore.until` | none | RFC 3339 time to restore to. Needs `restore.from`. |
| `recover.lost` | none | Members declared gone for good after a majority of disks is lost. Not with `instances: 1`. |
| `recover.by` | none | Who declares them. Required with `recover.lost`. |

`restore` cannot change once set, except together with a new `recover.lost`. The status question gives the exact lines to add; see [When most disks are lost](../runbook.md#when-most-disks-are-lost).

## Read replicas

| Field | Default | Meaning |
|---|---|---|
| `replica.instances` | `0` | 1 to 5 makes this object read replicas of another region's database. |
| `replica.endpoint` | none | The home database's endpoint name. |
| `replica.writeName` | none | The home region's write address, as this region reaches it. |

See [Read replicas in another region](../runbook.md#read-replicas-in-another-region).

## Status

| Field | Meaning |
|---|---|
| `status.answer` | `healthy`, `recovering` or `needs you`. Shown as `STATUS`. |
| `status.settled` | Whether the latest spec has fully landed. Shown as `SETTLED`. |
| `status.doing`, `status.why` | What Matriarch is fixing and why. |
| `status.question` | What a person needs to do, when the answer is `needs you`. |
| `status.refusal` | Why the spec cannot be run, when it cannot. |
| `status.observedGeneration` | The spec generation the status was decided from. |

The full report, with lag, backup age, settings in force and old keys, is served by the operator. See [Checking on a database](../runbook.md#checking-on-a-database).
