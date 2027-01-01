# Runbook

Something is wrong? Start here. The examples use the database `orders` in the namespace `shop`, described in `orders.yaml`. Type your own names instead.

## 1. Look

```
kubectl get pods -n matriarch
kubectl get postgres -A
```

The first must say `Running`. If it doesn't, go to [Matriarch isn't running](#matriarch-isnt-running), because the second then shows old news.

| STATUS | What it means |
|---|---|
| `healthy` | The database is fine. Look at your application. |
| `recovering` | Matriarch is fixing it. Give it ten minutes. |
| `needs you` | It waits for a person. |

To read what it's doing or asking:

```
kubectl describe postgres orders -n shop
```

Read `Why`, `Question` and `Refusal` under `Status`. During a change a question can appear for a few seconds and go away. Act on one that's still there after two minutes.

To see if the database answers:

```
kubectl run psql -n shop --rm -i --restart=Never --image=postgres:19.0 \
  --env PGPASSWORD="$(kubectl get secret orders-app -n shop -o jsonpath='{.data.password}' | base64 -d)" \
  -- psql -h orders -U admin postgres -c 'select now()'
```

It prints the time.

## 2. Fix

| What it says | What to do |
|---|---|
| `The spec cannot be run` | Fix the line it names in `orders.yaml`, and apply it |
| `refuses postgres.settings` | The same |
| `exits at every start` | [A setting stopped Postgres](#a-setting-stopped-postgres) |
| `% full` or `will be full` | [A disk is full](#a-disk-is-full) |
| `If they are gone for good` | [Most disks are lost](#most-disks-are-lost) |
| `the store` | [S3 doesn't answer](#s3-doesnt-answer) |
| `cannot be placed` | Add a machine with room, in the zone that lost one |

To apply means:

```
kubectl apply -f orders.yaml
```

It worked when `kubectl get postgres -n shop` says `healthy` and `true`.

One lost machine or disk needs nothing from you. With 3 or 5 instances the database keeps working, and Matriarch replaces what's lost after 30 minutes.

## A setting stopped Postgres

Put the old value back in `orders.yaml` and apply it. With 3 or 5 instances that's all.

With 1 instance, also remove the setting from its disk:

```
kubectl exec -n shop orders-slot-0 -c postgres -- sh -c 'rm /var/lib/matriarch/pgdata/matriarch-settings.*'
```

## A pod keeps restarting

```
kubectl describe pods -n shop -l matriarch.io/config=orders | grep -E '^Name:|Reason:'
```

`OOMKilled` means it needs more memory. Raise `memory` in `orders.yaml`, apply it, and delete the pod that restarts, so it comes back with more:

```
kubectl delete pod orders-slot-0 -n shop
```

## A disk is full

Changing `storage` only sizes new disks, so make the ones you have larger too:

1. Raise `storage` in `orders.yaml` and apply it.
2. Give every disk the same size:

```
for disk in $(kubectl get pvc -n shop -l matriarch.io/config=orders -o name); do
  kubectl patch $disk -n shop -p '{"spec":{"resources":{"requests":{"storage":"20Gi"}}}}'
done
```

It worked when `kubectl get pvc -n shop` shows the new size under `CAPACITY`.

If your storage can't grow a disk, replace the disks instead. This needs 3 or 5 instances. Do one at a time:

```
kubectl get pods -n shop -l matriarch.io/config=orders \
  -o custom-columns='POD:.metadata.name,DISK:.spec.volumes[*].persistentVolumeClaim.claimName'
kubectl delete pvc DISK -n shop --wait=false
kubectl delete pod POD -n shop
```

**Never start on the next one too early.** Wait until the database is `healthy`, or until it only asks about the disks you haven't replaced and `Why` is empty.

## S3 doesn't answer

With 3 or 5 instances the database keeps working. With 1 instance, writes wait until S3 is back. Nothing is lost.

```
kubectl logs -n shop -l matriarch.io/config=orders -c postgres --tail 20 | grep s3
```

If S3 refuses the key, make a new one and put it in. It's picked up within two minutes:

```
kubectl create secret generic orders-s3 -n shop \
  --from-literal=AWS_ACCESS_KEY_ID=... \
  --from-literal=AWS_SECRET_ACCESS_KEY=... \
  --dry-run=client -o yaml | kubectl apply -f -
```

If you only corrected a typo in the same key, also delete the pods, one at a time.

## Most disks are lost

The question names every machine that doesn't answer. If one of them can still come back, bring it back instead, and the database recovers by itself.

If they're gone for good:

1. Switch those machines off. One that still runs can go on confirming writes, and those are lost.
2. The question holds one line to add to `orders.yaml`, under `spec`. Copy it, put your name in `by`, and apply:

```yaml
  recover: {question: "k7f2", lost: ["...", "..."], by: "your name"}
```

The status then says when the answer counts, one minute later unless you changed `timing.recoverAfter`. To cancel before that, remove the line and apply. Once the rebuild has started it can't be cancelled.

The code belongs to this one question. Afterwards the line does nothing, and you can remove it. If more machines are lost during the rebuild, there's a new question with a new code. Answer that one the same way.

Nothing is asked and no answer counts while the storage can't be read. Fix that first.

## Someone deleted the database

If `kubectl delete postgres` was a mistake, its disks are still there. Apply `orders.yaml` again and it comes back with its data.

## Someone deleted or broke the data

Make a second database from the backups, as it was just before. The first one keeps running.

1. Find the newest folder in the bucket. It's the long name after `orders/`:

```
aws s3 ls --recursive s3://MY_BUCKET/orders/ | sort | tail -1
```

2. Copy `orders.yaml` to `orders-back.yaml`. Change `name` to `orders-back`, and add this under `spec`, with the time in UTC:

```yaml
  restore:
    from: ["https://s3.amazonaws.com/MY_BUCKET/orders/FOLDER"]
    until: "2026-12-01T10:00:00Z"
```

3. Apply `orders-back.yaml` and wait until it's `healthy`.
4. Point your application at the Secret `orders-back-app`, or copy out what you need:

```
kubectl exec -n shop orders-back-slot-0 -c postgres -- \
  pg_dump -h /var/lib/matriarch -U postgres -t TABLE DATABASE > table.sql
```

You can go back as far as `backup.keep`, a week unless you changed it. If the database was recovered or got a new major version since then, use the older folder.

## The whole Kubernetes cluster is gone

You need `orders.yaml`, the S3 keys and `orders.key`. Without `orders.key` nobody can read the backups.

1. Follow the [README](README.md) on the new cluster, but use your saved `orders.key` instead of making one.
2. Apply `orders.yaml`. It says `needs you`, because the machines in the backups are gone.
3. Do what [Most disks are lost](#most-disks-are-lost) says.

Not sure you saved the key? While the cluster runs, this writes it to a file:

```
kubectl get secret orders-key -n shop -o jsonpath='{.data.key}' | base64 -d > orders.key
```

## Update Matriarch

```
helm show crds oci://ghcr.io/moyilmaz6/charts/matriarch | kubectl apply --server-side --force-conflicts -f -
helm upgrade matriarch oci://ghcr.io/moyilmaz6/charts/matriarch -n matriarch
```

Don't skip the first line. Helm leaves the resource definition as it was, and an old one refuses the line that answers a question: `unknown field "spec.recover.question"`. The pods of each database are then replaced, one at a time.

## An upgrade went wrong

**Matriarch:** if the file has a `recover` line with a `question`, remove that line and apply first. An older version reads it as a new answer. Leave `recover` and `restore` lines without a `question` as they are.

```
helm rollback matriarch -n matriarch
```

**Don't go back to v0.2.6 or older after a rebuild**, that is after someone answered a question and the database was rebuilt. The older version looks for the database from before the rebuild, so every pod it restarts stays out. If you went back already, [update again](#update-matriarch), and the pods return.

**Postgres, a newer minor version:** put the old `image` back and apply.

**Postgres, a newer major version:** put the old `image` back and apply. The database returns to how it was just before the upgrade took over, and everything written since is lost. This works while the backup from before the upgrade is kept (`backup.keep`).

## The password leaked

```
kubectl create secret generic orders-password -n shop \
  --from-literal=password="$(openssl rand -base64 24)" \
  --dry-run=client -o yaml | kubectl apply -f -
```

Then restart your application, so it reads the new one from `orders-app`.

## Matriarch isn't running

Your databases keep working without it. They only stop being repaired and changed.

```
kubectl describe pods -n matriarch
kubectl logs deploy/matriarch -n matriarch --tail 20
```

The end of the first says why it can't start. If it began with an upgrade, go back: `helm rollback matriarch -n matriarch`.
