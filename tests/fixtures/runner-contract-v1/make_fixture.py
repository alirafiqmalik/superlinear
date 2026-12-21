#!/usr/bin/env python3
"""Build unity-task2-fixture-v1, a synthetic fixture for the controller Runner contract, schema 1.

    python3 -B make_fixture.py --out NEW_DIRECTORY

NEW_DIRECTORY must not exist. The script writes every file deterministically, runs the synthetic
bundle task for "prepare" and then for "search" to produce the expected outputs, and writes
MANIFEST.sha256 last. It uses only the standard library, starts only the bundle task with this
Python, and needs no network. All data is synthetic.
"""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

NAME = "unity-task2-fixture-v1"
PROJECT_ID = "synthetic-study"
ASSET = "SYNTHETIC_IMAGE"
ASSET_FILE = "assets/synthetic-image.img"
ASSET_BYTES = 4096
STORAGE_BYTES = 1048576
RESULT_BYTES = 262144
MAX_ATTEMPTS = 2
RESOURCES = {"gpu_count": 0, "cpus": 1, "memory_mb": 1024, "walltime_seconds": 600}
TASK_ENV = {"PYTHONDONTWRITEBYTECODE": "1", "PYTHONHASHSEED": "0"}

DOCUMENTS = [
    {"id": "doc-1", "release": 1,
     "text": "The sender retries the request after the timer expires and records each retry."},
    {"id": "doc-2", "release": 1,
     "text": "A receiver accepts a message only when the checksum matches the stored value."},
    {"id": "doc-3", "release": 2,
     "text": "Release two adds a limit: the sender stops retrying after three failures."},
]
QUERIES = [
    {"id": "q-1", "text": "When does the sender stop retrying?"},
    {"id": "q-2", "text": "When does a receiver accept a message?"},
]

TASK_PY = r'''"""Synthetic bundle task of unity-task2-fixture-v1. Standard library only.

python3 task.py prepare OUTPUT_DIR
    Reads inputs/documents.jsonl. Writes prepared/chunks.jsonl and receipt.json.
python3 task.py search OUTPUT_DIR
    Checks prepared/ against prepared/receipt.json, reads queries.jsonl.
    Writes search/rankings.jsonl and receipt.json.

Exit 2: usage error, or OUTPUT_DIR differs from HPC_OUTPUT_DIR.
Exit 3: a bundle file or a prepared file does not match its recorded SHA-256 or size.
"""

import hashlib
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
WINDOW = 4


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def fail(code, message):
    print(message, file=sys.stderr)
    sys.exit(code)


def check_bundle():
    for line in (ROOT / "files.sha256").read_text().splitlines():
        digest, name = line.split("  ", 1)
        if not (ROOT / name).is_file() or sha256(ROOT / name) != digest:
            fail(3, "bundle file does not match files.sha256: " + name)


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def words(text):
    return {word.strip(".,;:?").lower() for word in text.split()} - {""}


def pack(records):
    return "".join(json.dumps(record, sort_keys=True) + "\n" for record in records).encode()


def publish(out, relative, data):
    target = out / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_name(target.name + ".partial")
    partial.write_bytes(data)
    os.replace(partial, target)
    return relative


def prepare(out):
    chunks = []
    for document in rows(ROOT / "inputs/documents.jsonl"):
        parts = document["text"].split()
        for index, start in enumerate(range(0, len(parts), WINDOW)):
            chunks.append({"id": "%s:%03d" % (document["id"], index), "document": document["id"],
                           "release": document["release"], "text": " ".join(parts[start:start + WINDOW])})
    return ["inputs/documents.jsonl"], [publish(out, "prepared/chunks.jsonl", pack(chunks))]


def search(out):
    receipt = json.loads((ROOT / "prepared/receipt.json").read_text())
    for name, entry in sorted(receipt["outputs"].items()):
        path = ROOT / name
        if not path.is_file() or path.stat().st_size != entry["size_bytes"] or sha256(path) != entry["sha256"]:
            fail(3, "prepared file does not match its receipt: " + name)
    chunks = rows(ROOT / "prepared/chunks.jsonl")
    rankings = []
    for query in rows(ROOT / "queries.jsonl"):
        terms = words(query["text"])
        scored = sorted((-len(terms & words(chunk["text"])), chunk["id"]) for chunk in chunks)
        rankings.append({"query": query["id"], "chunks": [ident for score, ident in scored[:2] if score < 0]})
    inputs = ["prepared/chunks.jsonl", "prepared/receipt.json", "queries.jsonl"]
    return inputs, [publish(out, "search/rankings.jsonl", pack(rankings))]


def main():
    if len(sys.argv) != 3 or sys.argv[1] not in ("prepare", "search"):
        fail(2, "usage: task.py prepare|search OUTPUT_DIR")
    out = Path(sys.argv[2]).resolve()
    declared = os.environ.get("HPC_OUTPUT_DIR")
    if declared and Path(declared).resolve() != out:
        fail(2, "OUTPUT_DIR differs from HPC_OUTPUT_DIR")
    check_bundle()
    inputs, outputs = (prepare if sys.argv[1] == "prepare" else search)(out)
    receipt = {
        "schema_version": 1,
        "mode": sys.argv[1],
        "inputs": {name: sha256(ROOT / name) for name in ["task.py", *inputs]},
        "outputs": {name: {"sha256": sha256(out / name), "size_bytes": (out / name).stat().st_size}
                    for name in outputs},
    }
    publish(out, "receipt.json", (json.dumps(receipt, indent=2, sort_keys=True) + "\n").encode())


if __name__ == "__main__":
    main()
'''

README = """# unity-task2-fixture-v1

Synthetic, portable fixture for the controller Runner contract, schema 1 (Unity Task 2). It holds no
real data, no credentials, no personal or site paths and no account names. Every file is a regular file
with one link and mode 0644. Directories have mode 0755. The controller includes file modes in the bundle
digest, so keep the modes when you copy the fixture.

## Contents

| Path | Role |
|---|---|
| `prepare.campaign.json` | Campaign 1: CPU preparation, managed container mode |
| `search.campaign.json` | Campaign 2: CPU search. Its bundle holds the verified outputs of campaign 1 |
| `bundles/prepare/` | Bundle 1: `task.py`, `inputs/documents.jsonl`, `files.sha256` |
| `bundles/search/` | Bundle 2: `task.py`, `queries.jsonl`, `prepared/` (= `expected/prepare/`), `files.sha256` |
| `assets/synthetic-image.img` | Bytes of the image asset `SYNTHETIC_IMAGE`. It is not a runnable container |
| `catalog.json` | Pin for each asset name: kind, path relative to this directory, size, SHA-256 |
| `expected/prepare/`, `expected/search/` | Output directories that each task writes, with its `receipt.json` |
| `make_fixture.py` | Generator. It writes every other file |
| `MANIFEST.sha256` | SHA-256 of every other file, sorted by relative path |

## Rules for a test

- Paths in `bundle.path` and in `catalog.json` are relative to this directory. A test builds the absolute
  paths at run time, in a copy of the declaration and of the catalog. Do not write them into this directory.
- `asset_sha256` gives the digest that the project expects for each asset that the declaration names.
  It must equal the catalog digest.
- `storage_bytes` covers the bundle and the peak writes of all attempts. `result_bytes` covers the retained
  outputs of all attempts. The generator checks both bounds.
- Each task runs `python3 task.py MODE {output_dir}` with the bundle as its working directory. It reads
  only its bundle, and it writes only below `{output_dir}`, which must equal `HPC_OUTPUT_DIR` when that is set.
  `python3` must be on the default `PATH` of the image. No other program is necessary.
- Exit status 3 means that a bundle file or a prepared input does not match its recorded SHA-256.

## Working directory and commands

Run these commands in this directory (`experiments/tools/tests/fixtures/unity-task2-fixture-v1` in the
research project, or the copy of it).

Verify:

```sh
sha256sum --check --strict --quiet MANIFEST.sha256
test "$(find . -type f ! -name MANIFEST.sha256 | sed 's#^[.]/##' | LC_ALL=C sort)" = "$(cut -c67- MANIFEST.sha256)"
test -z "$(find . -type l -o -type f -links +1 -o -type f ! -perm 0644)"
(cd bundles/prepare && sha256sum --check --strict --quiet files.sha256)
(cd bundles/search && sha256sum --check --strict --quiet files.sha256)
```

Reproduce (the new directory must not exist):

```sh
out="$(mktemp -d)/unity-task2-fixture-v1"
python3 -B make_fixture.py --out "$out"
diff -r . "$out" && cmp MANIFEST.sha256 "$out/MANIFEST.sha256"
```

Run a task offline (example):

```sh
work="$(mktemp -d)"
(cd bundles/prepare && HPC_OUTPUT_DIR="$work/out" python3 -B task.py prepare "$work/out")
diff -r expected/prepare "$work/out"
```
"""


def digest(data):
    return hashlib.sha256(data).hexdigest()


def put(root, relative, data):
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(data, str):
        data = data.encode()
    path.write_bytes(data)
    return path


def jsonl(records):
    return "".join(json.dumps(record, sort_keys=True) + "\n" for record in records)


def files_sha256(bundle):
    names = sorted(p.relative_to(bundle).as_posix() for p in bundle.rglob("*") if p.is_file())
    names = [name for name in names if name != "files.sha256"]
    put(bundle, "files.sha256", "".join(f"{digest((bundle / n).read_bytes())}  {n}\n" for n in names))


def tree_bytes(root):
    return sum(p.stat().st_size for p in root.rglob("*") if p.is_file())


def run_task(bundle, mode, out):
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HPC_OUTPUT_DIR": str(out), **TASK_ENV}
    subprocess.run([sys.executable, "-B", "task.py", mode, str(out)], cwd=bundle, env=env, check=True)
    return out


def copy_tree(source, destination):
    for path in sorted(source.rglob("*")):
        if path.is_file():
            put(destination, path.relative_to(source).as_posix(), path.read_bytes())


def asset_bytes():
    data = bytearray(f"SYNTHETIC IMAGE {NAME}\nnot a runnable container\n".encode())
    block = hashlib.sha256(NAME.encode()).digest()
    while len(data) < ASSET_BYTES:
        block = hashlib.sha256(block).digest()
        data += block
    return bytes(data[:ASSET_BYTES])


def declaration(mode, outputs, asset_sha256):
    return {
        "schema_version": 1,
        "campaign_id": f"synthetic-{mode}-v1",
        "project_id": PROJECT_ID,
        "bundle": {"path": f"bundles/{mode}"},
        "storage_bytes": STORAGE_BYTES,
        "result_bytes": RESULT_BYTES,
        "assets": [ASSET],
        "asset_sha256": {ASSET: asset_sha256},
        "max_concurrent": 1,
        "max_attempts": MAX_ATTEMPTS,
        "tasks": [{
            "task_id": mode,
            "argv": ["python3", "task.py", mode, "{output_dir}"],
            "env": dict(TASK_ENV),
            "container": ASSET,
            "outputs": outputs,
            "resources": dict(RESOURCES),
            "depends_on": [],
        }],
    }


def check_budget(root, mode, output_dir):
    bundle, written = tree_bytes(root / "bundles" / mode), tree_bytes(output_dir)
    if STORAGE_BYTES < bundle + MAX_ATTEMPTS * written or RESULT_BYTES < MAX_ATTEMPTS * written:
        raise SystemExit(f"{mode}: storage_bytes or result_bytes is too small")


def build(root, scratch):
    put(root, "make_fixture.py", Path(__file__).read_bytes())
    put(root, "README.md", README)
    image = put(root, ASSET_FILE, asset_bytes()).read_bytes()
    asset_sha256 = digest(image)
    catalog = {"schema_version": 1, "assets": {ASSET: {
        "kind": "image", "path": ASSET_FILE, "size_bytes": len(image), "sha256": asset_sha256}}}
    put(root, "catalog.json", json.dumps(catalog, indent=2, sort_keys=True) + "\n")

    prepare = root / "bundles/prepare"
    put(prepare, "task.py", TASK_PY)
    put(prepare, "inputs/documents.jsonl", jsonl(DOCUMENTS))
    files_sha256(prepare)
    prepared = run_task(prepare, "prepare", scratch / "prepare")
    copy_tree(prepared, root / "expected/prepare")

    search = root / "bundles/search"
    put(search, "task.py", TASK_PY)
    put(search, "queries.jsonl", jsonl(QUERIES))
    put(search, "prepared/chunks.jsonl", (prepared / "prepared/chunks.jsonl").read_bytes())
    put(search, "prepared/receipt.json", (prepared / "receipt.json").read_bytes())
    files_sha256(search)
    searched = run_task(search, "search", scratch / "search")
    copy_tree(searched, root / "expected/search")

    check_budget(root, "prepare", prepared)
    check_budget(root, "search", searched)
    for mode, outputs in (("prepare", ["prepared/chunks.jsonl", "receipt.json"]),
                          ("search", ["search/rankings.jsonl", "receipt.json"])):
        put(root, f"{mode}.campaign.json", json.dumps(declaration(mode, outputs, asset_sha256), indent=2) + "\n")

    for path in root.rglob("*"):
        if path.is_symlink() or "__pycache__" in path.parts or path.name.endswith(".partial"):
            raise SystemExit(f"unexpected path: {path.relative_to(root)}")
        path.chmod(0o755 if path.is_dir() else 0o644)
        if path.is_file() and path.stat().st_nlink != 1:
            raise SystemExit(f"file has more than one link: {path.relative_to(root)}")
    names = sorted(p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file())
    manifest = "".join(f"{digest((root / n).read_bytes())}  {n}\n" for n in names)
    put(root, "MANIFEST.sha256", manifest).chmod(0o644)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, required=True, help="new directory to create")
    out = parser.parse_args().out.absolute()
    if out.exists() or out.is_symlink():
        raise SystemExit(f"refusing to overwrite {out}")
    out.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=f".{out.name}.", dir=out.parent))
    try:
        with tempfile.TemporaryDirectory() as scratch:
            build(staging, Path(scratch))
        staging.chmod(0o755)
        staging.rename(out)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    print(digest((out / "MANIFEST.sha256").read_bytes()))


if __name__ == "__main__":
    main()
