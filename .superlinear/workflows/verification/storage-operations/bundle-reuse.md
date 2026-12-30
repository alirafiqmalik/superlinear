# Bundle reuse

> Mirror of [`.claude/skills/verify-campaign-storage-operations/features/bundle-reuse.md`](../../../../.claude/skills/verify-campaign-storage-operations/features/bundle-reuse.md) — edit the canonical source outside this mirror.

## Sub-features

Cold staging materializes a verified transport archive. A warm cache reuses the accepted bundle.

## How to get to it (user POV)

Submit two campaigns from the same prepared bundle. The staging adapter returns the assigned source path and the cache result.

## Driving it with the journey

Use the local-shell adapter to stage the submitted campaigns. Check that the receipts point to the same cache, the second reports a hit, and the staged file contains the accepted bytes.

## Gotchas

The adapter exercises the deployed staging protocol with local files. Slurm submission is outside this journey.
