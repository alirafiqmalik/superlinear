# Accept several GPU models in one job and let interchangeable jobs share one work list

Accepted on 2026-12-23. Amends [ADR 0009](0009-headless-campaign-controller.md).

## Context

A task named one GPU model, so it waited for that model while others were idle. A long study was cut into fixed shards. Each shard needed its own queue wait, and the slowest shard set the finish time. To ask for several models, a project had to submit copies of the same work and cancel the extra ones.

## Decision

**GPU options.** `resources.gpu_options` lists 1 to 32 accepted devices, each with `gpu_type`, `expected_gpu_name`, `expected_gpu_memory_mb` and an optional `feature`. Slurm gets one untyped GPU count and one constraint that joins the features with OR. All devices of one job must be the same model, and the job checks this before the scientific command. The Hardware class covers the complete list. The planner refuses a partition where one node has a listed model and a model that is not listed, because an untyped request could get the wrong one.

**Work pool.** With `work_pool: true`, the tasks of a campaign are interchangeable workers for one list of work. They get one shared directory in `HPC_POOL_DIR`. The project owns the list format and must make each unit of work safe to run twice.

- The first task that ends `completed` with its declared outputs ends the campaign as `completed`. The controller cancels the other tasks.
- A task that reaches its time limit, is preempted, or ends with exit code 75 continues in a new attempt, up to `max_attempts` (at most 100 for a pool).
- Any other exit code is a defect. The controller does not start that task again.

The end of a pool uses the same transition as a cancel request, so the Worker sends no new submission intent after it. `tests/formal/campaign_worker` keeps its rules.

## Consequences

One request can start on whichever listed model is free first. Several small jobs and one large job can work on the same list at the same time, and a slow queue for one of them does not stop the others.

Answers in one campaign can come from different GPU models. The project must record the model for each unit of work and must keep paired comparisons on one device. A project that needs one model for all answers keeps `gpu_type`.

The controller knows nothing about the work list. It cannot report progress inside a pool. The project reads that from its own outputs.
