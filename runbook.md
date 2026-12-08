# Runbook

## Install

cert-manager must be running, with an issuer of one private root CA dedicated to this Matriarch deployment. Each database's certificates name its namespace and endpoint, and its members accept no other database's.

    helm install matriarch oci://ghcr.io/moyilmaz6/charts/matriarch -n matriarch --create-namespace

To watch only some namespaces: `--set 'watchNamespaces={shop,blog}'`; the operator then gets permissions in those namespaces alone.

Upgrade the operator with `helm upgrade` and a newer chart. Helm never upgrades the resource definition in the chart's `crds/`, so apply the release's first:

    kubectl apply -f https://raw.githubusercontent.com/moyilmaz6/matriarch/vX.Y.Z/charts/matriarch/crds/postgres.yaml

## A database

In the database's namespace, create three Secrets:

    kubectl -n shop create secret generic orders-s3 \
      --from-literal=AWS_ACCESS_KEY_ID=... \
      --from-literal=AWS_SECRET_ACCESS_KEY=...
    kubectl -n shop create secret generic orders-key --from-file=key=orders.key
    kubectl -n shop create secret generic orders-password --from-literal=password=...

The key seals everything in the store. Keep a copy outside the cluster. A store behind a private authority needs a Secret with `ca.crt`, named in `backup.authority`.

Then apply a `Postgres` object, as in `examples/postgres.yaml`. `instances` is 1, 3 or 5. `settings` takes Postgres's own names and values. `extensions` lists the untrusted extensions that `admin` may install; the image must carry them.

## Connect

The Secret `orders-app` holds `uri`, `read-uri`, `username`, `password`, `dbname` and `ca.crt`. Mount it at `/etc/matriarch/app`, since both strings point at the authority there. Writes use `uri`. Reads that may lag use `read-uri`, in a separate pool. Create your databases and roles as `admin` in plain SQL. `docs/design.md` says what a commit warning and a commit error mean.

## Status

    kubectl get postgres -n shop
    kubectl describe postgres orders -n shop

`status.answer` is `healthy`, `recovering` or `needs you`, with a `question` when it needs you. Events on the object say what changed. A change has landed when `status.observedGeneration` is the object's generation and `status.settled` is true.

The operator serves `/metrics` and `/status/NAMESPACE/NAME` on port 9090 of the Service `matriarch`.

## Changes and upgrades

Edit the object and apply it. `backup.store` and `issuer` never change once set, and `restore.from` and `restore.until` change only together with a new `recover.lost`; Kubernetes refuses the edit, and the operator refuses a spec that changes them anyway, with the reason in `status.refusal`. With 3 or 5 instances, a newer major in `image` builds the new cluster beside the old one, moves the endpoint and removes the old one. Going between 1 and 3 or 5, or a newer major with one instance, does the same with a short stop. Setting `image` back to the older major goes back to the old folder while it is kept; the writes since the switch are given up. A minor update rolls the members one at a time.

## Recovery

Losing most disks is declared in the spec: the status asks which members are gone and ends with the lines to put in the spec, `recover.lost` naming the lost members, `recover.by` who declares it, and `restore.from` the folder of the cluster to recover. The recovered cluster is founded under those lines, so keep them in the spec as they are afterwards. Removing or changing `recover` is refused, and the status says so; put it back as it was. Only a new declaration on a later bad day, naming other lost members, changes it.

To restore into a new database, set `restore.from` and `restore.until` in a new object. The status asks when it needs an approval, such as retiring a member that is gone for good; that approval is the `take` command run in a pod.

## Read replicas in another region

In the replica's namespace, create `orders-eu-s3` with read-only access to the store's path. Copy the key from the home namespace:

    kubectl -n shop get secret orders-key -o json | jq '{apiVersion, kind, type, data, metadata: {name: .metadata.name}}' | kubectl -n eu apply -f -

Create the region's own password Secret, holding the home admin password, since the region's `uri` reaches the home members. Then apply `examples/replica.yaml`; the region's controller writes `orders-app` there from it. Its `replica` block names the home endpoint, the home write name as the region reaches it (for example `orders.shop.svc.cluster.local`) and how many replicas. The replicas replay the log from the store and never reach the home region. Their certificates come from the issuer named in the replica's own spec, which must chain to the home root: the region's `orders-app` takes its `ca.crt` from it, and its `uri` reaches the home members.

A minor update changes `image` in the replica's object. After a major upgrade at home, set `image` to the new major; the replicas serve nothing until they run it and are filled again.
