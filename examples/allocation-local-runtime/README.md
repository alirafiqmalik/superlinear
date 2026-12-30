# Stage a Lean runtime on a compute node

Use this example when the Lean toolchain and source tree exceed the [bundle limit](../../docs/reference/backend-campaigns.md#declare-a-campaign).
The project calls the helper inside each allocation. The controller does not install the runtime.

## Prepare the inputs

1. Archive the contents of the toolchain as `lean.tar.gz` and the project as `source.tar.gz`.
   Include the project and Mathlib Git metadata that the helper needs to verify revisions.
   Exclude credentials. Store both archives under a separate owned root that compute nodes can read.
2. Copy [node_runtime.py](node_runtime.py) and [runtime_integrity.py](runtime_integrity.py) into the bundle under `execution/`.
   Supply your own `lean-launcher.py` there. It must accept `--prepare SOURCE --cache FILE --lake LAKE` and write the relocated environment.
3. Freeze the following files beside the helper. Keep the previous runtime until the replacement passes verification.

| File | Required content |
|---|---|
| `archive-lock.json` | Objects `lean` and `source`, each with `size_bytes` and `sha256` |
| `files.jsonl` | One entry per file under `lean/` and `source/`. Give its relative `path` and either `size_bytes` and `sha256`, or a relative `symlink` target inside the runtime. |
| `runtime-lock.json` | `files_manifest_sha256`, `file_count`, `total_bytes`, `source_archive_sha256`, `source_archive_size_bytes`, `lean_version`, `source_commit`, `mathlib_revision`, `lean_toolchain`, and `lake_manifest_sha256` |

## Verify inside an allocation

Start with a CPU task. Set `RUNTIME_ROOT` to the directory with both archives.
Declare `runtime-lock.json`, `runtime-staging.json`, `runtime-verification.json`, `lean-environment.json`, and the canary results as required outputs.

```sh
python3 execution/node_runtime.py --runtime-root "$RUNTIME_ROOT" \
	--lock execution/runtime-lock.json --files execution/files.jsonl \
	--output "$HPC_OUTPUT_DIR"
```

Stop on a nonzero exit. The helper requires a writable disk with at least 1.2 times the declared file bytes free.
It checks each archive's size and digest before extraction into a fresh private directory.
It verifies the manifest digest, each file and symlink, the byte and entry counts, the compiler, and the revisions.
Only then does the launcher prepare paths for this allocation.
The verifier uses one worker by default. Measure inside the allocation before increasing `--workers` to at most 8.

Run a small representative proof as a canary. Require its success through `depends_on` before evaluation.
Use the same pinned helper for every task. Regenerate the launcher paths in each allocation.
If the accepted canary changes, freeze a new bundle and use a new campaign ID.

## Remove the temporary copy

Save the results and verification evidence first.
Read `runtime_root` from this attempt's `runtime-staging.json` and set `LOCAL_RUNTIME` to that exact directory.
Run cleanup in the same allocation.

```sh
python3 execution/node_runtime.py --cleanup-root "${LOCAL_RUNTIME:?missing runtime_root}"
```

Cleanup checks the owner, job ID, and path against the allocation marker.
An interruption can leave files behind. Keep the staging record for diagnosis.
Never reuse a partial extraction as a verified runtime. The helper starts with a fresh directory on retry.
