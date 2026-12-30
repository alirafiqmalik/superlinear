# AGENTS.md

## Read first

- Use the [glossary](.superlinear/agents/CONTEXT.md). Avoid the retired terms.
- Read [architecture](.superlinear/architecture/ARCHITECTURE.md), the [internal index](.superlinear/INDEX.md), and the [controller module map](controller/README.md).
- Follow [ADR 0009](.superlinear/architecture/adr/0009-headless-campaign-controller.md). The missing ADR numbers belong to deleted records of retired designs; Git history has them.
- Check the [campaign reference](docs/reference/backend-campaigns.md) for declarations, routes, and recovery.
- Respect the [Unity measurement limits](docs/research/unity-backend-capabilities.md). Leave unknowns unknown.
- Report GPU allocations and step peaks separately. Neither measures time-weighted utilization.

## Protect operator data

- Read, write, back up, or delete only under the owned roots in local, unshipped settings.
- Never scan, change, or delete another user's folders in a shared allocation.
- Home and PI are one storage layer for users and jobs. The controller fills home first and then uses PI. This is normal operation. Do not report it as a problem.
- Use `unity_storage` or `scripts/hpc-storage` for storage questions. Both read the Storage index.
- Never run `du`, `find`, or `ncdu` over the allocation. The [Unity storage page](https://docs.unity.rc.umass.edu/documentation/cluster_specs/storage/) is for reference only.
- For Storage index reclamation, hold the staging lock and wait for the grace period. Keep snapshots that unfinished campaigns or staging claims use.
- Show the reclamation plan and get approval before you apply it. Campaign completion alone never authorizes cleanup.
- Never ship the maintainer's account, remote path, email, or home directory. Use placeholders.

## Preserve controller rules

- Keep the controller headless. Do not add project registration, dispatchers, templates, or agent personas.
- Projects use a runner and campaign JSON. All agent clients share the controller's `/mcp` endpoint.
- Route each tool through controller HTTP handlers. Never add a per-session server or a second `.mcp.json`.
- Never upload or loop over Slurm queries under `campaigns.lock`. Batch observations before the lock.
- Start each thread that serves a cluster inside `clusters.lane`. Never run a remote command under `bundle_storage.lock`: all clusters share it.
- Discard each temporary source upload before you publish the snapshot.
- Reserve space once per unfinished campaign per shared quota pool under `campaigns.lock`.
- A Stager reads without `campaigns.lock`. Its staging claim retains storage until all writers stop, even after cancellation.

## Before a change

- For Worker passes, Stagers, admission capacity, submission intent, reconciliation, or cancellation, read and run the [Worker checks](.claude/skills/verify-campaign-worker/SKILL.md).
- For bundle publication, migration, or cleanup, read and run the [storage checks](.claude/skills/verify-campaign-storage/SKILL.md).
- Never delete a broken variant from either verification suite.
- Bump both plugin manifest versions for shipped code changes. Run `scripts/release-check`.
- Generate figures with `python3 docs/assets/figures.py`. `tests/test_docs.py` checks figures and links.
- Never delete a `bkup/*` branch. Create one only on explicit user request.
- Use `gh` for [GitHub Issues](.superlinear/agents/issue-tracker.md) and the [triage labels](.superlinear/agents/triage-labels.md).
- Follow the [domain conventions](.superlinear/agents/domain.md). Record decisions in `.superlinear/architecture/adr/` and flag conflicts with existing decisions.
