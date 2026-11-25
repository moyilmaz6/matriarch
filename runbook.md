# Runbook

## 1. Build the image

    python3 build.py OUT_DIR

This writes `OUT_DIR/matriarch.tar`, an OCI image archive of the image `matriarch:local` for both ARM and Intel. `--tag` names it otherwise.

## 2. Get the image into the cluster

Import `OUT_DIR/matriarch.tar` into the cluster's nodes with `k3d image import` or `ctr images import`, or push it with an OCI tool of your choice to a registry the cluster pulls from.

## 3. S3 credentials and the key

    kubectl -n NAMESPACE create secret generic orders-s3 \
      --from-literal=AWS_ACCESS_KEY_ID=... \
      --from-literal=AWS_SECRET_ACCESS_KEY=...

The key seals all the store holds; without it the backups are unreadable, so keep a copy of it outside the cluster:

    (umask 077; head -c 32 /dev/urandom | base64 > key)
    kubectl -n NAMESPACE create secret generic orders-key --from-file=key=key

A store behind a private certificate authority: put its certificate in a Secret as `ca.crt` and name that Secret in `archive.authority`.

## 4. Config

`examples/config.json` is a whole config, every field at its default. Copy it and set:

- `name`: the cluster's name, which is also its endpoint's name.
- `new: true`: day one. It founds a new cluster, and is refused if a disk or the folder it would write belongs to another cluster.
- `archive.store`: the S3 folder, `credentials` and `key`: the two Secrets above.
- `kubernetes.namespace` and `kubernetes.image`: where it runs and the image from step 2.

Everything else may be left out; what is left out takes the default the example shows. `instances` is 1, 3 or 5. `postgres.settings` takes Postgres's own names and values. `postgres.extensions` names the extensions Postgres does not trust that `admin` may install; the image must carry them.

## 5. Install

    go run ./cmd/matriarch install -config config.json | kubectl apply -f -

A change is the config edited and installed again the same way. With 3 or 5 instances, a `postgres.image` of a newer major is the whole upgrade: Matriarch builds the new cluster beside the old one, moves the endpoint to it and removes the old one. Changing `instances` between 1 and 3 or 5, or a newer major with one instance, moves to a new cluster the same way, with a short stop. Setting `postgres.image` back to the older major goes back to the old folder at the switch while that folder is kept; the writes since the switch are given up.

Go code hands the config over without the binary: `install.Render` from `github.com/moyilmaz6/matriarch/install`, at a commit of main, returns what `matriarch install` prints for the same file. The package `config` reads and checks a config; `endpoint` names what the install makes: the application's Secret, its keys and mount path, the Services, the controller and where it serves its status.

## 6. Connect the application

The controller puts the application's Secret, `orders-app`, in the namespace: `uri` and `read-uri`, `username` (`admin`), `password`, `dbname` (`postgres`) and `ca.crt`. Mount it at `/etc/matriarch/app`, since both strings name the authority there:

    volumes:
      - name: db
        secret: { secretName: orders-app }
    containers:
      - volumeMounts:
          - { name: db, mountPath: /etc/matriarch/app, readOnly: true }
        env:
          - name: DATABASE_URL
            valueFrom: { secretKeyRef: { name: orders-app, key: uri } }
          - name: DATABASE_READ_URL
            valueFrom: { secretKeyRef: { name: orders-app, key: read-uri } }

Writes use `uri`; reads that may lag use `read-uri`, in a separate pool. Create your databases and roles as `admin` in plain SQL. The client contract in `docs/design.md` says what a commit warning and a commit error mean.

## 7. Check it

    kubectl -n NAMESPACE port-forward deploy/orders-controller 9090 &
    curl -s localhost:9090/status

`answer` is `healthy`, `needs you` with a `question`, or what it is doing. Events on the ConfigMap `orders-config` say what changed.

`config` is the SHA-256 of the config file the controller runs, in hex, and `settled` is true once it has nothing left to do for it. A change has landed when `config` is your file's and `settled` is true. From Go, `config.Fingerprint` gives your file's, and `status.Status` reads the JSON.

## 8. A read replica in another region

The replica's namespace, `REGION_NAMESPACE`, gets its own S3 credentials, as `orders-eu-s3`: read-only on the store's path, and allowed to write one object, `certificates/orders/orders-eu/request.json` under it, where the replica install asks for its certificate:

    kubectl -n REGION_NAMESPACE create secret generic orders-eu-s3 \
      --from-literal=AWS_ACCESS_KEY_ID=... \
      --from-literal=AWS_SECRET_ACCESS_KEY=...

It gets copies of two Secrets of the home namespace: the key and the application's Secret. The application's Secret keeps its labels when it is copied, so the replica's controller keeps it as its own. The key is copied as plain data:

    kubectl -n NAMESPACE get secret orders-key -o json | jq '{apiVersion, kind, type, data, metadata: {name: .metadata.name}}' | kubectl -n REGION_NAMESPACE apply -f -
    kubectl -n NAMESPACE get secret orders-app -o json | jq '{apiVersion, kind, type, data, metadata: {name: .metadata.name, labels: .metadata.labels}}' | kubectl -n REGION_NAMESPACE apply -f -

No certificate is copied. The replica's controller makes the replicas' key in its own namespace and asks for their certificate through the store, sealed with the key; the home controller signs it and puts it back, and renews it the same way. The certificate only serves the region's reads and has no right at home, and neither the replicas' key nor the home authority's key leaves its namespace. The replica install makes an authority of its own for its controller and its replicas, which the home cluster never trusts.

If the application brings its own password, copy its Secret instead and name it in `app.passwordSecret`.

`examples/replica.json` is its config: the store and key of the home endpoint, its own credentials and namespace, and `replica`: the endpoint it serves, the home write name and how many replicas.

`replica.writeName` is the home region's write name as the replica's region reaches it, for example `orders.NAMESPACE.svc.cluster.local`. The replicas replay the endpoint's log from the store and never reach the home region. The application in the region connects with the copied Secret's `uri` and `read-uri`. Their short names, `orders` and `orders-read`, resolve in its own namespace: reads go to the region's replicas and writes go to the home write name.

    go run ./cmd/matriarch install -config examples/replica.json | kubectl apply -f -

A minor update: change the tag of `postgres.image` in the replica's config; the replicas roll one at a time. A major upgrade or the way back at home: once the home endpoint has switched, set `postgres.image` in the replica's config to an image of the new major. The replicas serve nothing from the switch until they run it and are filled again, and the replica's report asks for it meanwhile.
