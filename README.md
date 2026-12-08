# Matriarch

Matriarch runs Postgres in Kubernetes. Install it once, then describe each database in a short YAML file.

It uses what you give it and generates nothing: no keys, no passwords, no certificate authority.

## Install

You need cert-manager in the cluster, and an issuer for Matriarch to use. Use one private root CA per Matriarch deployment, dedicated to it. Each database's certificates name its namespace and endpoint, and its members accept only those, so a certificate of one database never joins another. Anyone who can get a certificate from the issuer that names a database's namespace and endpoint can join that database as a member. A read replica region's issuer must chain to the home root: its applications check the home members against the `ca.crt` the region's issuer gives.

```bash
helm install matriarch oci://ghcr.io/moyilmaz6/charts/matriarch -n matriarch --create-namespace
```

Helm installs the `Postgres` resource definition but never upgrades it. On every upgrade, apply the release's definition first, then upgrade the chart:

```bash
kubectl apply -f https://raw.githubusercontent.com/moyilmaz6/matriarch/vX.Y.Z/charts/matriarch/crds/postgres.yaml
helm upgrade matriarch oci://ghcr.io/moyilmaz6/charts/matriarch -n matriarch --version X.Y.Z
```

## A database

Give it S3 credentials, the key its backups are encrypted with, and the admin password. Keep a copy of the key outside the cluster: without it the backups cannot be read.

```bash
kubectl -n shop create secret generic orders-s3 \
  --from-literal=AWS_ACCESS_KEY_ID=... \
  --from-literal=AWS_SECRET_ACCESS_KEY=...
kubectl -n shop create secret generic orders-key --from-file=key=orders.key
kubectl -n shop create secret generic orders-password --from-literal=password=...
```

Describe it and apply it:

```yaml
apiVersion: matriarch.moyilmaz.com/v1alpha1
kind: Postgres
metadata:
  name: orders
  namespace: shop
spec:
  image: postgres:19.0
  instances: 3
  storage: 10Gi
  backup:
    store: https://s3.example.com/my-bucket/orders
    credentials: orders-s3
    key: orders-key
  password: orders-password
  issuer:
    name: matriarch-ca
    kind: Issuer
```

```bash
kubectl apply -f orders.yaml
kubectl get postgres -n shop
```

```
NAME     INSTANCES   STATUS    SETTLED   AGE
orders   3           healthy   true      2d
```

`examples/postgres.yaml` lists every field with its default.

## Connect an application

Matriarch puts a Secret named `orders-app` beside the database, with `uri`, `read-uri` and `ca.crt`. Mount it at `/etc/matriarch/app` and read `uri` for writes and `read-uri` for reads that may lag.

```yaml
env:
  - name: DATABASE_URL
    valueFrom: { secretKeyRef: { name: orders-app, key: uri } }
volumes:
  - name: db
    secret: { secretName: orders-app }
```

A repository that needs a database commits one file, `deploy/postgres.yaml`, and mounts that Secret.

## Change it

Edit the YAML and apply it again. A newer `image` upgrades Postgres. A different `instances` resizes the cluster. Deleting the object stops the database and keeps its disks and its backups. Matriarch never deletes data on its own.

When it needs a person, `kubectl describe postgres orders` and the status say so.

## More

`runbook.md` covers day to day use and read replicas. `docs/design.md` explains how it keeps your data safe.

Go code can build a `Postgres` object with `github.com/moyilmaz6/matriarch/api/v1alpha1`.
