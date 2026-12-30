---
name: verify-campaign-storage
description: Model-check campaign bundle publication, legacy archive retirement, and orphan cleanup when their locking, durability, or journal references change.
---

> Mirror of [`.claude/skills/verify-campaign-storage/SKILL.md`](../../../.claude/skills/verify-campaign-storage/SKILL.md) — edit the canonical source outside this mirror.

# Verify campaign storage

A committed bundle keeps every verified file it names. A campaign also keeps a recoverable source through import, a crash, and retirement. A broken rule can remove the only reproducible input to accepted work.

From the repository root, run both checks.

```sh
python3 tests/formal/check_campaign_storage.py --traces
python3 -m pytest -q tests/test_campaign_storage.py
```

The harness uses the Worker harness's pinned TLC 1.7.4 and Java. The model explores two campaigns sharing one of three files, two publish attempts per campaign, two crashes, two readers, and two cleanup runs. The healthy model must pass. Both completion witnesses must be reachable and all six broken variants must fail at their expected invariant.

## Coverage

| Model action | Code |
| --- | --- |
| `PubBegin`, `PubWrite`, and `PubSync` | `controller/campaigns.py:_accept` (with `_still_fits`) and `controller/storage_cli.py:import_campaign` hold `controller/bundle_storage.py:lock`, which all clusters share (`asset_store._placed` and `managed_storage.reserve_asset_replacement` also acquire it for local-only reservation rechecks after their `campaigns.lock()` quota probes). `controller/bundle_storage.py:_publish` verifies, publishes and syncs each object before returning. |
| `PubCommit` | `controller/campaign_store.py:accept` or `import_bundle` commits the SQLite bundle reference. |
| `ReadBegin`, `ReadOne`, and `ReadEnd` | A Stager (`controller/staging.py:stage_next`) claims an open campaign with `controller/campaign_store.py:claim_staging` (claims persist in SQLite across crashes and `LoginClosed`, though `rdC` in the model is volatile on `Crash`) and runs `controller/campaign_slurm.py:SlurmAdapter.stage` and `controller/bundle_storage.py:staging_archive` without holding this lock for bundle reads. On an asset-cache miss, `SlurmAdapter.stage` calls `managed_storage.reserve_asset_replacement`, which acquires `campaigns.lock()` across its remote scratch quota probe and then `bundle_storage.lock()` for the local-only reservation recheck (a known gap tracked for refactoring outside `campaigns.lock()`). `record_staged` ends the claim. Transfer children read a private archive. |
| `CleanBegin`, `CleanSelect`, and `CleanUnlink` | `controller/storage_cli.py:sweep_orphans` reads reachability and unlinks under the same lock. |
| `RetireVerify` and `RetireUnlink` | `controller/storage_cli.py:retire_campaign` rechecks terminal state, no active staging claim, registered identity, replacement bytes, and the legacy files under the lock. |

The model assumes SHA-256 identities, one local authority for the bundle lock, and storage that honors file and directory sync and SQLite commits. It does not model Slurm, artifact retention, filesystem corruption, or the transfer subprocess. The Worker model and the local CLI and HTTP tests exercise those separate interfaces.

## Read a failure

Use `/statechart` to read the TLC result in campaign terms. A stale cleanup scan can mark a newly published file as unused, then unlink it after the journal commits the reference. Replay each step against the code. If a step can occur, keep the finding and fix the code. If the code rules out a step, update the corresponding model action and keep a variant that demonstrates the risk.

To verify that the real-code check can fail, use a disposable checkout and remove the replacement verification call in `retire_campaign`. Run `python3 -m pytest -q tests/test_campaign_storage.py -k cleanup_preserves_archive`. The test must fail. Restore the call and confirm it passes.

The model matches the code of version 0.40.5 within the documented bounds above (notably `rdC` is volatile on `Crash` while SQLite staging claims persist, and `reserve_asset_replacement` currently probes scratch quota under `campaigns.lock()`). Update this table and rerun both checks whenever a listed operation changes.
