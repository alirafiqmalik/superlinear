# Legacy import and retirement

> Mirror of [`.claude/skills/verify-campaign-storage-operations/features/legacy-retirement.md`](../../../../.claude/skills/verify-campaign-storage-operations/features/legacy-retirement.md) — edit the canonical source outside this mirror.

## Sub-features

Register a legacy archive, preview retirement, remove verified redundant files, and read the original Result events and artifacts.

## How to get to it (user POV)

Use `scripts/hpc-campaign-storage --data-dir` with `plan`, `import`, `retire`, and `sweep-orphans`. Read the result through the campaign artifact route.

## Driving it with the journey

Record the detail and Result cursor of a completed legacy campaign. Import it, preview retirement, apply it to the fixture, and compare the HTTP responses and artifact bytes to the originals.

## Gotchas

The journey applies retirement to its temporary data directory and does not yet drive `sweep-orphans` or refusal paths. Import accepts active campaigns and retirement holds their archives. A preview candidate still requires successful byte checks at apply time. Note: `retire_preview` currently does not filter active `staging_claims`, whereas `retire --apply` refuses them (tracked as a product gap).
