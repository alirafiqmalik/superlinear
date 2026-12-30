---
name: allocations
description: Check how many GPU hours remain on each cluster and what a campaign can cost. Use before you choose a cluster, before a large campaign on a cluster with an allocation, or for a question about used, reserved, or remaining hours.
---

> Mirror of [`skills/allocations/SKILL.md`](../../../skills/allocations/SKILL.md) — edit the canonical source outside `.superlinear/`.

# Check the allocation

1. Call `mcp__unity-hpc__hpc_allocations`. It returns one row for each limit of each cluster.
   An empty list means that no configured cluster has a limit. With `all: true`, a cluster without a limit has `remaining_hours: -1`.
   `remaining_hours: null` means unknown. Report it as unknown, and call the tool again with `refresh: true`.
2. Look at `observed_at`. The controller reads the limits every 15 minutes while campaigns run. Use `refresh: true` when the value is older and the decision depends on it.
3. To compare partitions, use `hours_for_each_gpu_hour`. A value of 0.5 means that one hour on one GPU costs half an hour.
   A job with many CPUs or much memory for each GPU can cost more than its GPUs.
4. For the cost of a campaign, plan it with `mcp__unity-hpc__unity_campaign_plan`. `allocation.maximum_charge_hours` is the cost if each task uses its whole time limit once.
   Each partition has its own `maximum_charge_hours`. A shorter `walltime_seconds` decreases it.

5. Submit a campaign also when it does not fit. The controller starts each task when enough hours are free. The `error` of a waiting task gives the missing hours and the time limits that fit now.
   Give these options to the user. Do not split or cancel the campaign without a request.

Slurm charges the time that a job runs, not its time limit. Running jobs reserve the rest of their time limit until they end.
Do not cancel or change jobs of other users of the account. Their use is in the same numbers.
