---
name: get-feedback
description: Use Unity Slurm measurements to find underused resources by campaign task and tune the project configuration for future submissions.
---

> Mirror of [`skills/get-feedback/SKILL.md`](../../../skills/get-feedback/SKILL.md) — edit the canonical source outside `.superlinear/`.

# Tune campaign resource requests

Use this skill to review a project's submitted campaigns and apply resource changes supported by the measurements. For a feedback-only request, report proposed edits without applying them.

## Find the attempts

1. Find the project's exact absolute `bundle.path` in a submitted declaration. For a named campaign, read `campaign.spec.bundle.path` from `mcp__unity-hpc__unity_campaign_status` or `hpc-campaign status`. A current checkout path can differ from the recorded path.
2. Call `mcp__unity-hpc__unity_project_usage` with that `project_path`. Use the requested time window or the default 14 days. Pass each `next_offset` as `offset` until you cover the campaigns in scope. If the tool cannot reach the report, use the plugin's CLI with the configured controller URL.

   ```bash
   hpc-campaign usage "/absolute/recorded/bundle/path" --days 14
   ```

   Pass the returned offset with `--offset` when you need another page.

3. Identify each finding by campaign, task, attempt, and Slurm job ID. Use `resources`, `argv`, `model_class`, and `source_sha256` to trace the workload to the runner's inputs. Compare attempts with similar inputs, workload size, and hardware. Use `mcp__unity-hpc__unity_campaign_status` to confirm that the controller collected the task's required outputs. Check the project's results before treating a completed Slurm job as a successful workload.

## Decide what to change

- **Walltime.** Compare `metrics.runtime_seconds` across representative successful attempts. For a consistent gap, size `walltime_seconds` above the longest relevant elapsed time. Allow for variability, startup, and checkpoint or shutdown time. Check timeouts and larger inputs before reducing the limit.
- **RAM.** Compare `metrics.ram_step_peak_mib` with requested RAM. A step peak can describe one task within a step. For concurrent processes, confirm job-wide memory demand before reducing `memory_mb`. Check out-of-memory attempts, retain headroom, and round up in the runner's units.
- **GPU.** Read VRAM peaks and per-device compute samples separately. Use sample counts and workload duration to judge coverage. Low sampled compute can point to uneven device use or input bottlenecks. Investigate before changing GPU count or workload settings. Keep the campaign's locked hardware class. A deliberate hardware change requires a new model class and validation.
- **Missing evidence.** Treat absent values and samples as unknown. Pending, interrupted, and failed jobs can explain a limit or measurement gap. Use representative completed workloads to justify a reduction. The usage report records requested CPUs and lacks CPU use measurements. Use independent CPU accounting before changing CPU requests. Unity's emailed report covers the account and has no job IDs for task-level attribution.

Aim to reduce consistently unused requests while preserving completion and room for workload variation. Derive each proposed limit from observed demand and state the headroom. For a shared default, check every affected task family or use a task-specific override. When coverage is sparse or the input has changed, report the candidate change and the evidence needed to validate it.

## Edit and check the next declaration

1. Edit the project-owned YAML, settings, or runner default that produces the affected request. Use the narrowest existing setting. Keep workload inputs, dependencies, and outputs intact during resource-only tuning.
2. Regenerate a candidate declaration with the project's runner in plan-only mode or with its declaration-generation command. Check the emitted task resources against the intended values. Run the project's relevant local checks and use `mcp__unity-hpc__unity_campaign_plan` or `hpc-campaign plan` for the controller's read-only fit check. A changed declaration uses a fresh campaign ID for any future submission.
3. Report the jobs that support each change, requested versus measured resources, and the configuration path and old and new values. Include checks run and any measurement gaps. Submit a follow-up campaign only when separately authorized. Compare its completed attempts on a similar workload to check whether the changes improved usage.

See [backend operations](../../../docs/reference/backend-campaigns.md) for the accounting fields and campaign declaration.
