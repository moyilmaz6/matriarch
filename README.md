# Matriarch

[![check](https://github.com/moyilmaz6/matriarch/actions/workflows/check.yml/badge.svg)](https://github.com/moyilmaz6/matriarch/actions/workflows/check.yml) [![release](https://img.shields.io/github/v/release/moyilmaz6/matriarch)](https://github.com/moyilmaz6/matriarch/releases)

Postgres on Kubernetes that never loses a confirmed write.

You install it once per cluster. Each database is then a short YAML file you apply with `kubectl`. Matriarch runs 1, 3 or 5 Postgres instances across zones, fails over on its own, backs everything up to S3, and asks you when it truly needs a person.

It only uses what you give it. Your S3 bucket, your encryption key, your password and your certificate issuer stay yours.

## Before you start

- A Kubernetes cluster with a storage class, ideally with nodes in three zones.
- [cert-manager](https://cert-manager.io) installed.
- An S3 bucket (AWS, or anything S3 compatible that supports conditional writes) and credentials for it.

## Set up a database

The files in [`examples/`](examples) are a complete setup for a database named `orders` in the namespace `shop`.

**1. Install Matriarch** (once per cluster):

```bash
helm install matriarch oci://ghcr.io/moyilmaz6/charts/matriarch -n matriarch --create-namespace
```

**2. Create a certificate issuer** in the database's namespace:

```bash
kubectl create namespace shop
kubectl apply -f examples/issuer.yaml
```

**3. Create the three Secrets:**

```bash
head -c 32 /dev/urandom | base64 > orders.key

kubectl -n shop create secret generic orders-s3 \
  --from-literal=AWS_ACCESS_KEY_ID=... \
  --from-literal=AWS_SECRET_ACCESS_KEY=...
kubectl -n shop create secret generic orders-key --from-file=key=orders.key
kubectl -n shop create secret generic orders-password --from-literal=password="$(openssl rand -base64 24)"
```

Store `orders.key` somewhere safe outside the cluster, such as your password manager. Without it the backups cannot be read.

On EKS you can skip `orders-s3` and use Pod Identity or IRSA instead: leave out `backup.credentials`, set `serviceAccountName` to a ServiceAccount with access to the bucket, and give the operator's ServiceAccount `matriarch` the same access.

**4. Create the database.** Set your bucket in `examples/postgres.yaml`, then:

```bash
kubectl apply -f examples/postgres.yaml
kubectl get postgres -n shop
```

```
NAME     INSTANCES   STATUS    SETTLED   AGE
orders   3           healthy   true      2m
```

**5. Connect your application.** Matriarch writes a Secret named `orders-app` with ready connection strings. [`examples/app.yaml`](examples/app.yaml) shows how to mount it. Use `uri` for writes and `read-uri` for reads that may lag slightly.

## Day to day

| To | Do |
|---|---|
| Change size, settings or instances | Edit the YAML and apply it again |
| Upgrade Postgres | Set a newer `image` and apply |
| Check on it | `kubectl get postgres -n shop` and `kubectl describe postgres orders -n shop` |
| Choose how long you can cancel after saying machines are gone | Set `timing.recoverAfter`. It is `1m` unless you change it, and with `0s` the answer counts right away. |
| Remove it | `kubectl delete postgres orders -n shop`. Disks and backups are kept. |

The [resource definition](charts/matriarch/crds/postgres.yaml) lists every spec field.

## From Go

Repositories that build their deployment in Go can import the `Postgres` type from `github.com/moyilmaz6/matriarch/api/v1alpha1`.

## License

[MIT](LICENSE)
