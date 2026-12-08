# Matriarch as a Kubernetes operator

Matriarch manages Postgres in Kubernetes. This plan makes it work the way Kubernetes expects such a tool to work: install it once, then describe each database in a short YAML file.

Matriarch takes your configuration and manages the infrastructure. It never generates keys, passwords or certificate authorities. Everything secret is yours, and Matriarch only uses it.

## The end picture

Install Matriarch once per Kubernetes cluster:

```bash
helm install matriarch oci://ghcr.io/moyilmaz6/charts/matriarch -n matriarch --create-namespace
```

Give a database its S3 credentials, the key its backups are encrypted with, and the admin password:

```bash
kubectl -n shop create secret generic orders-s3 \
  --from-literal=AWS_ACCESS_KEY_ID=... \
  --from-literal=AWS_SECRET_ACCESS_KEY=...
kubectl -n shop create secret generic orders-key --from-file=key=orders.key
kubectl -n shop create secret generic orders-password --from-literal=password=...
```

Certificates come from cert-manager, through an issuer you already run.

Describe the database and apply it:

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
    name: my-issuer
```

```bash
kubectl apply -f orders.yaml
```

See how it is doing:

```
$ kubectl get postgres -n shop
NAME     INSTANCES   STATUS    AGE
orders   3           Healthy   2d
```

Connect the application. Matriarch puts a Secret named `orders-app` beside the database, holding `uri`, `read-uri` and `ca.crt`, built from what you gave it. The application mounts it and reads `uri`.

A change is an edit to the YAML, applied again. A newer `image` upgrades Postgres. A different `instances` resizes the cluster. Deleting the object stops the database and keeps both its disks and its backups. Matriarch never deletes data on its own.

That is the whole experience. No CLI, no rendering step, no manual image import.

## What we ship

| Piece | Where | What it is |
|---|---|---|
| Image | `ghcr.io/moyilmaz6/matriarch` | One image for ARM and Intel. It runs as the operator and as the agent beside each Postgres. |
| Helm chart | `oci://ghcr.io/moyilmaz6/charts/matriarch` | The operator, its permissions and the `Postgres` resource type. |
| Go types | `github.com/moyilmaz6/matriarch/api/v1alpha1` | For repositories that build a `Postgres` object in Go code. Optional. |

All three share one version number, `vX.Y.Z`, cut from the same commit.

## How it works inside

The operator is today's controller, changed in one way: instead of reading a single config file, it watches every `Postgres` object in every namespace and runs one database for each. It writes what it sees into the object's status, so `kubectl` shows it.

The agents beside each Postgres do not change. The vote, the commit rule, the backups and the recovery rules stay exactly as `docs/design.md` describes them. The design already says safety holds even when the controller is wrong or absent, which is why one shared operator is safe.

When Matriarch needs a person, it says so in the status. A recovery after losing most disks is declared in the spec, as in the config today. The rare approval, such as retiring a member that is gone for good, stays the `take` command run in a pod.

## How other repositories use it

A repository that needs a database commits one file, `deploy/postgres.yaml`, and mounts the `<name>-app` Secret in its Deployment. That is all it needs to know.

The README of this repository holds those steps in a few lines, so a person or an agent can follow them without reading the code.

## Releasing

Commits on `main` follow Conventional Commits: `fix:` is a patch, `feat:` is a minor version, a `!` is a major version.

A small Python script of our own, using only the standard library and the GitHub API, does the release work:

1. On every push to `main`, it opens or updates one pull request named `release: vX.Y.Z`, which updates `CHANGELOG.md`.
2. When that pull request is merged, it tags `vX.Y.Z` and, in the same run, builds and pushes the image, pushes the chart, and creates the GitHub release.

The repository becomes public, so anyone can pull the image and the chart without credentials.

## The work, in order

1. **The `Postgres` resource.** Go types in `api/v1alpha1` and the matching resource definition in the chart. The API group is `matriarch.moyilmaz.com`. The spec covers what today's config covers, with the same defaults.
2. **The operator.** The controller watches `Postgres` objects across namespaces, turns each spec into the desired state it already understands, and writes status. Its permissions become cluster wide.
3. **The image.** A minimal Dockerfile that holds the static binary, built for ARM and Intel. It replaces `build.py`.
4. **Nothing generated.** Certificates for members, the operator and the application come from cert-manager through the issuer in the spec. Matriarch's own certificate authority, its password generation and the `issue` command go away. The admin password always comes from your Secret.
5. **The chart.** `charts/matriarch` with the resource definition, the operator Deployment and its permissions.
6. **Cleanup.** The `install` command, the `install` package and the manual steps in `runbook.md` go away.
7. **The gates.** The Kubernetes gate installs the chart and applies `Postgres` objects instead of piping a rendered install.
8. **The release.** The script and one workflow. The repository goes public. The first release is `v0.1.0`.
9. **The README.** The end picture above, as the first thing anyone reads.
10. **First real use.** One of your repositories adopts it.

## How we know it works

Build, vet and the unit tests run on every change. The Kubernetes gate runs once on k3d when steps 1 to 7 are done, installing the chart exactly as a user would. Its failures are fixed in one pass before it runs again.

## Later

Read replicas in another region, as their own resource. A small CLI for what kubectl does not do well. A Homebrew formula for that CLI.
