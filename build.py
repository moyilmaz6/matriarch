"""Builds Matriarch's image for ARM and Intel as one OCI archive: python3 build.py OUT_DIR [--tag TAG]"""

import argparse
import gzip
import hashlib
import io
import json
import os
import subprocess
import tarfile
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent
ARCHITECTURES = ["amd64", "arm64"]
USER = "65532:65532"
MANIFEST = "application/vnd.oci.image.manifest.v1+json"
INDEX = "application/vnd.oci.image.index.v1+json"
CONFIG = "application/vnd.oci.image.config.v1+json"
LAYER = "application/vnd.oci.image.layer.v1.tar+gzip"


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def blob_json(blobs, media_type, document):
    data = json.dumps(document, sort_keys=True, separators=(",", ":")).encode()
    blobs[digest(data)] = data
    return {"mediaType": media_type, "digest": digest(data), "size": len(data)}


def layer(binary):
    plain = io.BytesIO()
    with tarfile.open(fileobj=plain, mode="w", format=tarfile.PAX_FORMAT) as tar:
        info = tarfile.TarInfo("matriarch")
        info.size, info.mode, info.uid, info.gid, info.mtime = binary.stat().st_size, 0o755, 0, 0, 0
        with open(binary, "rb") as f:
            tar.addfile(info, f)
    packed = io.BytesIO()
    with gzip.GzipFile(fileobj=packed, mode="wb", mtime=0) as z:
        z.write(plain.getvalue())
    return packed.getvalue(), digest(plain.getvalue())


def image(blobs, binary, architecture):
    packed, diff_id = layer(binary)
    blobs[digest(packed)] = packed
    config = blob_json(blobs, CONFIG, {
        "architecture": architecture, "os": "linux", "config": {"User": USER},
        "rootfs": {"type": "layers", "diff_ids": [diff_id]},
    })
    manifest = blob_json(blobs, MANIFEST, {
        "schemaVersion": 2, "mediaType": MANIFEST, "config": config,
        "layers": [{"mediaType": LAYER, "digest": digest(packed), "size": len(packed)}],
    })
    return {**manifest, "platform": {"architecture": architecture, "os": "linux"}}


def qualified(tag):
    first, _, rest = tag.partition("/")
    if not rest:
        return "docker.io/library/" + tag
    if "." in first or ":" in first or first == "localhost":
        return tag
    return "docker.io/" + tag


def archive(binaries, tag, out):
    """Writes the OCI image layout at out: one image index holding an image for each architecture in binaries, each with the binary as /matriarch."""
    blobs = {}
    manifests = [image(blobs, Path(binaries[a]), a) for a in sorted(binaries)]
    index = blob_json(blobs, INDEX, {"schemaVersion": 2, "mediaType": INDEX, "manifests": manifests})
    name = qualified(tag)
    annotations = {"io.containerd.image.name": name, "org.opencontainers.image.ref.name": name}
    top = {"schemaVersion": 2, "mediaType": INDEX, "manifests": [{**index, "annotations": annotations}]}
    files = {"oci-layout": b'{"imageLayoutVersion":"1.0.0"}', "index.json": json.dumps(top).encode()}
    files.update({"blobs/sha256/" + d.removeprefix("sha256:"): data for d, data in blobs.items()})
    out = Path(out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(out, "w", format=tarfile.PAX_FORMAT) as tar:
        for name, data in sorted(files.items()):
            info = tarfile.TarInfo(name)
            info.size, info.mode, info.mtime = len(data), 0o644, 0
            tar.addfile(info, io.BytesIO(data))


def compile(architecture, into):
    binary = Path(into) / architecture
    env = {**os.environ, "GOOS": "linux", "GOARCH": architecture, "CGO_ENABLED": "0"}
    subprocess.run(["go", "build", "-o", str(binary), "./cmd/matriarch"], cwd=ROOT, check=True, env=env)
    return binary


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("out_dir")
    parser.add_argument("--tag", default="matriarch:local")
    args = parser.parse_args()
    out = Path(args.out_dir).resolve() / "matriarch.tar"
    with tempfile.TemporaryDirectory() as work:
        archive({a: compile(a, work) for a in ARCHITECTURES}, args.tag, out)
    print(f"{args.tag} for {', '.join(ARCHITECTURES)} saved to {out}")


if __name__ == "__main__":
    main()
