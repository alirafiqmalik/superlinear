# AGENTS.md

Guidance for coding agents working in this repository.

## Read first

- `CONTEXT.md`: the glossary. Use its terms; the "Retired terms" list names words to avoid.
- `ARCHITECTURE.md`: ownership, execution flow, data stores, and limits.
- `docs/adr/0009-headless-campaign-controller.md`: the current contract. ADRs 0001, 0002, 0006, and 0008 are superseded; read them only for history.
- `docs/backend-campaigns.md`: the HTTP routes, the campaign JSON, and operator procedure.
- `docs/research/unity-backend-capabilities.md`: what the cluster exposes, with its measurement limits. Do not claim data this file marks unknown.

## Shape of the repository

- `controller/campaign_*.py`, `controller/campaigns.py`: the headless campaign service.
- `controller/cluster_access.py`: how the controller reaches the cluster (SSH alias, identity, remote command, transfer); campaigns and telemetry share it.
- `controller/telemetry.py`, `controller/cluster_session.py`, `cluster-intel/`: bounded telemetry collection and the local archive.
- `controller/mcp_tools.py`, `skills/`: agent clients. The controller serves every MCP tool at `/mcp`; each tool is a call to its own HTTP routes. Do not add a per-session server or a second `.mcp.json` (ADR 0015).
- `controller/storage_index.py`, `controller/storage_scan.py`, `controller/storage_index_cli.py`, `scripts/hpc-storage`: the Storage index (ADR 0014). Do not confuse it with `controller/bundle_storage.py` and `controller/storage_cli.py`, which keep campaign bundles on the controller host (ADR 0013).
- `scripts/hpc-controller`, `scripts/hpc-campaign`: service and command clients.

There is no dashboard, no project registration, no scaffold template, and no agent persona.
Do not add project-side dispatchers; projects talk to the controller through their runner and campaign JSON.

## Rules

- GPU allocation counts and step high-water marks are not time-weighted utilization. Name them as allocation or peaks.
- The [Unity storage page](https://docs.unity.rc.umass.edu/documentation/cluster_specs/storage/) is only for reference, it does not decide what to do.
- On the cluster, read, write, back up, or delete only under the operator's owned roots. A shared group allocation also holds other users' folders: do not scan, change, or delete them. The operator keeps the owned roots in local, unshipped settings.
- Never put the maintainer's account, remote path, email, or home directory into shipped files. `tests/test_shipping_safety.py` enforces placeholders.
- Bump the version in both plugin manifests when shipped code changes. `scripts/release-check` enforces this.
- Never delete a branch whose name matches `bkup/*`. Create a `bkup/*` branch only when the user explicitly asks.

| Rule | Enforcement |
| --- | --- |
| Never upload or query Slurm in a loop under `campaigns.lock`. | Stagers upload (ADR 0021), and one query before the lock covers every campaign. `tests/test_staging.py` accepts and cancels during an upload and during a query. |
| Discard each temporary source upload before publishing the snapshot. | `SlurmAdapter.stage` removes the archive before publication. `tests/test_campaign_source_cache.py` checks successful staging, failed extraction, and retry after a lost reply. |
| Every agent client uses the one MCP endpoint; no second server definition ships. | `tests/test_mcp_endpoint.py` checks both plugin manifests and the absence of a root `.mcp.json`. |
| Answer storage questions from the Storage index, not a walk of the allocation. | `unity_storage` and `hpc-storage` read `storage-index.db`; reclamation removes only snapshots no unfinished campaign uses, after the grace period, under the staging lock (`tests/test_storage_index.py`). |
| Count one reservation per unfinished campaign against its shared quota pool. | Acceptance selects storage under `campaigns.lock` and records the reservation with the campaign. A staging claim keeps the storage of an upload counted until every writer stopped (`tests/test_staging.py`). `tests/test_storage_placement.py` checks aliases, concurrent acceptance, retries, and terminal release. |

## Agent skills

Issues live in this repo's GitHub Issues, driven via the `gh` CLI. See `docs/agents/issue-tracker.md`.
Triage label strings are in `docs/agents/triage-labels.md`.
Domain docs conventions are in `docs/agents/domain.md`.
Before you change the campaign Worker pass, the Stagers, admission capacity, submission intent, reconciliation, or cancel, read `.claude/skills/verify-campaign-worker/SKILL.md` and run its checks.
Before changing campaign bundle publication, migration, or cleanup, run [the storage verification checks](.claude/skills/verify-campaign-storage/SKILL.md).
