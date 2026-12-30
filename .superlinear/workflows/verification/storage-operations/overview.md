---
name: verify-campaign-storage-operations
description: Drive Unity HPC campaign listings, bundle reuse, and legacy import and retirement through an isolated local HTTP and CLI session.
---

> Mirror of [`.claude/skills/verify-campaign-storage-operations/SKILL.md`](../../../../.claude/skills/verify-campaign-storage-operations/SKILL.md) — edit the canonical source outside this mirror.

# Verify campaign storage operations

## Launch

Run from the repository root with Python and pytest available (staging uses `tar`, `cat`, and `sha256sum` over the local-shell adapter, not `rsync`).

```sh
.claude/skills/verify-campaign-storage-operations/scripts/drive /absolute/evidence-directory
```

The driver runs one production HTTP handler on a kernel-assigned loopback port with a new data directory. It uses the existing local-shell adapter for staging. The fixture does not start the production Worker or use a live SSH identity.

## Doctor

The journey checks `GET /api/v1/health` before the first command and after retirement. The port belongs to the fixture's server. A failed journey tears it down. Rerun in a new evidence directory after diagnosing a failure.

## Drive

Use the [feature map](README.md) to trace each observable operation. One run drives all three features in order.

## Evidence

The supplied evidence directory gets `drive.txt` and `journey.json`. The latter records both status pages, the warm staging result, the Result cursor, the artifact digest, and the retirement outcome. The assertions compare the original and migrated HTTP details and Result events.

## Cleanup

The fixture shuts down its listener and joins its thread. The driver removes only its temporary data directory. Read `journey.json` after the driver returns to confirm the evidence survived.
