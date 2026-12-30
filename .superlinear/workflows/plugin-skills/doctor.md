---
name: doctor
description: Check headless controller health, backend configuration, catalog freshness, campaign failure, or cluster storage and quota. Use for unavailable controllers, rejected experiment placement, or a question about why cluster space is full or what uses it.
---

> Mirror of [`skills/doctor/SKILL.md`](../../../skills/doctor/SKILL.md) — edit the canonical source outside `.superlinear/`.

# Check the controller

1. Call `mcp__unity-hpc__unity_doctor` for controller health, version, and storage warnings.
   If the `unity-hpc` tools are missing or cannot connect, the controller is down: every agent shares its one MCP endpoint.
   Start the installed `scripts/hpc-controller`, then repeat the health check.
2. Call `mcp__unity-hpc__unity_backend` with `action: status`.
   Check the SSH host, account, remote storage, permitted partitions, and hardware catalog age. `clusters` lists the configured clusters. Pass `cluster` to read or probe one that is not the default.
   If the doctor reports a closed login, ask the operator to run the command that it gives. The campaigns of that cluster wait and lose no attempt.
3. For stale catalog errors, call `mcp__unity-hpc__unity_backend` with `action: probe`, then repeat campaign planning.
4. For an accepted campaign, read `mcp__unity-hpc__unity_campaign_status` with its `campaign_id`.
   Report recorded errors and uncertain attempts before making another submission.
5. For storage or quota, call `mcp__unity-hpc__unity_storage` with `action: status`, and report its `summary`.
   Each quota pool lists its clusters, measurement time, and total, used, reserved, and free space. Include any closed-login note and preserve unknown values.
   Home and PI are one storage layer. New results and assets that go to PI because home is full are normal operation, not a warning.
   Pass `path` to see what is inside an indexed folder. Do not run `du`, `find`, or `ncdu` over the allocation: millions of small files make them run for tens of minutes, and other users' folders are off limits.
   When the default cluster's Storage index is older than a day, call `action: scan` and read the status again when it finishes.
   To free controller space, call `action: reclaim` and show the plan. Call it with `apply: true` only after the operator agrees.

The controller needs no project registration and no project-owned dispatcher.
Read [backend operations](../../../docs/reference/backend-campaigns.md) for configuration and recovery commands.
