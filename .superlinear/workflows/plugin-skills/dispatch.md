---
name: dispatch
description: Plan or submit an experiment campaign through the headless Unity controller, then read incremental results. Use for experiment runs, dataset/model matrices, or continuation.
---

> Mirror of [`skills/dispatch/SKILL.md`](../../../skills/dispatch/SKILL.md) — edit the canonical source outside `.superlinear/`.

# Dispatch an experiment campaign

Announce the use of unity-hpc:dispatch to submit through the controller.

1. Use the project's runner to build campaign JSON from its experiment YAML.
   Set a stable `project_id` and choose `result_storage` before planning. The default uses configured Drive. Use `local` for controller storage.
   With [managed storage](../../../docs/reference/managed-campaign-storage.md), declare peak scratch `storage_bytes`, retained `result_bytes` across attempts and any named assets with their `asset_sha256` pins. Keep credentials out of declarations and bundles.
   The [runner contract](../../../docs/reference/runner-contract.md) gives the rules for assets, bindings, errors and receipts.
   For a new adapter, read [the campaign contract](../../../docs/reference/backend-campaigns.md).
   If any GPU with enough memory gives a valid result, declare `gpu_count` and `min_gpu_memory_mb` and no hardware names. The controller chooses the models.
   To use a cluster other than the default one, set `cluster` to its name. `mcp__unity-hpc__unity_backend` lists the names in `clusters`. Give the task a new `model_class` there. Each cluster has its own list of assets, and a container for one CPU type does not run on a cluster with another type.
   If the queue wait is long, let the task accept several GPU models (`gpu_options`). For many independent units of work, use a work pool (`work_pool`) and not fixed shards. The campaign contract describes both.
2. Call `mcp__unity-hpc__unity_campaign_plan` with the absolute `specification_path`.
   Resolve errors before submission. A plan never submits jobs. In managed mode, check that each `assets[]` digest in the plan equals its pin.
3. If the user authorized the experiment, call `mcp__unity-hpc__unity_campaign_submit` with that same file.
   Preserve its `campaign_id`. Resending the same declaration is idempotent.
   Read `status` in an error reply. For 409, stop and do not retry. For 503, report the reason; the operator decides when to resend the same file.
4. Read `mcp__unity-hpc__unity_campaign_status` with the accepted `campaign_id`. With no ID, the tool returns a page of summaries.
   Consume `mcp__unity-hpc__unity_campaign_results` pages, saving each `next_cursor` for the next read.
   Use `mcp__unity-hpc__unity_project_results` to discover managed attempts by project. Verify selected downloads against their receipts.
5. Use the project runner's collection command to retrieve and assemble declared results.
   Keep scheduler completion, artifact retrieval, and scientific evaluation outcomes separate.
   For managed campaigns report `result_archives` separately. Check scratch expiry and alert the operator if staging or verification is blocked. Never infer cleanup authority from a completed campaign.
6. Use [`get-feedback`](../../../skills/get-feedback/SKILL.md) to review resource use and tune the project's next campaign.

The controller owns remote submissions, reconciliation, retries, and artifact retrieval.
The controller resolves an uncertain submission by itself. Do not create a fresh campaign for it: that can duplicate expensive work.
Report completion only after you retrieve every required result and the project validates its expected sample count.
Report failures and unresolved evaluations as recorded outcomes.
