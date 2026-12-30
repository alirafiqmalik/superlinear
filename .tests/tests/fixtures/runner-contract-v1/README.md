# unity-task2-fixture-v1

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
