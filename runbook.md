# Runbook

How to run Matriarch day to day. The [README](README.md) covers the first setup.

## Checking on a database

```bash
kubectl get postgres -A
kubectl describe postgres orders -n shop
```

`STATUS` is one of three answers:

- **healthy**: everything was checked recently and every promise holds.
- **recovering**: Matriarch is fixing something on its own. `status.doing` and `status.why` say what.
- **needs you**: nothing improves until a person acts. `status.question` says exactly what to do.

A change has landed when `SETTLED` is `true`. Events on the object say what changed and when.

The object's status is the short form. The operator serves the full report, with lag, backup age, the settings in force and keys no longer needed, on port 9090 of the Service `matriarch` in its namespace:

```bash
kubectl -n matriarch port-forward svc/matriarch 9090 &
curl -s localhost:9090/status/shop/orders | jq
```

For dashboards, Prometheus metrics for every database are on the same port at `/metrics`.

## Changing a database

Edit the YAML and apply it again. Matriarch changes one thing at a time and keeps the database available where it can.

- **Size, CPU, memory, settings:** reloaded at once where Postgres allows it, otherwise rolled member by member.
- **Instances:** 3 and 5 move between each other with no stop. Moving between 1 and 3 or 5 builds a new cluster beside the old one, with a short stop at the switch.
- **A newer Postgres minor version** (`postgres:19.0` to `postgres:19.1`): members restart one at a time.
- **A newer major version** (`postgres:19` to `postgres:20`): Matriarch builds the new cluster beside the old one and switches over. Writes pause for a few seconds. Until the old copy is removed, setting the old image back returns to it, giving up the writes made since the switch.

A few fields can never change once set: `backup.store` and `issuer`. Kubernetes refuses the edit.

## Upgrading Matriarch

Apply the new release's resource definition first, since Helm never upgrades it, then the chart:

```bash
kubectl apply -f https://raw.githubusercontent.com/moyilmaz6/matriarch/vX.Y.Z/charts/matriarch/crds/postgres.yaml
helm upgrade matriarch oci://ghcr.io/moyilmaz6/charts/matriarch -n matriarch --version X.Y.Z
```

Upgrading Matriarch never changes your Postgres version. Members pick up the new version one at a time.

## Backups

Matriarch writes every confirmed change to S3 and takes a full copy every day (`backup.copyEvery`), keeping a week (`backup.keep`). Once a week it rebuilds one member from S3, which proves the backups restore.

**The key.** Everything in S3 is encrypted with your key. Keep a copy outside the cluster.

To rotate it, put a new key on the first line of the key Secret and keep the old one below it:

```bash
head -c 32 /dev/urandom | base64 > new.key
cat new.key orders.key > both.key
kubectl -n shop create secret generic orders-key --from-file=key=both.key --dry-run=client -o yaml | kubectl apply -f -
```

New data is encrypted with the new key. Once nothing needs the old key, the full report lists it under `oldKeys`, and you can remove its line.

**S3 access without keys.** Leave `backup.credentials` out and set `serviceAccountName` to a ServiceAccount with EKS Pod Identity (or IRSA). Give the operator's ServiceAccount `matriarch` the same access to the store. Without either, the store is reported unreachable.

## Restoring

To restore into a new database, create a new `Postgres` object with `restore.from` set to the folder to restore, and optionally `restore.until` for a point in time:

```yaml
spec:
  restore:
    from: ["https://s3.amazonaws.com/MY_BUCKET/orders/CLUSTER_ID"]
    until: "2026-12-01T10:00:00Z"
```

The folder's cluster ID appears in the bucket under the database's store path.

## When most disks are lost

If a majority of members lose their disks, writes stop and the status says **needs you**. Its question lists the lost members and ends with the exact lines to add to the spec under `recover` and `restore`. Add them, apply, and Matriarch recovers from the most advanced copy it has. It reports exactly what, if anything, was lost.

Keep those lines in the spec afterwards. Removing them is refused.

Rarely, the status asks a person to approve a single step, such as retiring a member that is gone for good. That approval is the `take` command, run in a member pod.

## Read replicas in another region

Replicas in another region serve reads there. They replay the database's log from S3 and never connect to the home region; writes go to the home region.

In the region's namespace (here `shop-eu`):

1. **S3 credentials** as `orders-eu-s3`, with read access to the store's path.
2. **The same key and password** as the home database:

   ```bash
   for s in orders-key orders-password; do
     kubectl -n shop get secret $s -o json \
       | jq '{apiVersion, kind, type, data, metadata: {name: .metadata.name}}' \
       | kubectl -n shop-eu apply -f -
   done
   ```

3. **An issuer on the same root CA**, so applications there trust the home database too. Copy the CA Secret and create the issuer:

   ```bash
   kubectl -n shop get secret matriarch-ca -o json \
     | jq '{apiVersion, kind, type, data, metadata: {name: .metadata.name}}' \
     | kubectl -n shop-eu apply -f -
   kubectl apply -f - <<EOF
   apiVersion: cert-manager.io/v1
   kind: Issuer
   metadata: { name: matriarch-ca, namespace: shop-eu }
   spec: { ca: { secretName: matriarch-ca } }
   EOF
   ```

4. **Apply** [`examples/replica.yaml`](examples/replica.yaml).

Applications in the region mount `orders-app` from their own namespace, as at home.

After a major upgrade at home, set the same new `image` on the replicas.

## Removing a database

```bash
kubectl delete postgres orders -n shop
```

The pods and Services go away. The disks (PersistentVolumeClaims) and everything in S3 are kept. Delete those yourself when you are sure.
