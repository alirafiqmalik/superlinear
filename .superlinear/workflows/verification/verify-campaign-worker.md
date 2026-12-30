---
name: verify-campaign-worker
description: "Check a change to the campaign Worker pass, the Stagers, admission capacity, submission intent, reconciliation, or HTTP cancel against the TLA+ model in tests/formal/campaign_worker and the generated walks of the real code. Use when a change touches controller/campaigns.py tick, _look, _intent, _reconcile, _accept, cancel, close_uncertain, or lock; controller/clusters.py; bundle_storage.py lock; controller/staging.py; the capacity checks in admission; campaign_lifecycle.py IN_SLURM, observed, submitted, withdrawn, salvaged, admission, or cancel_request; campaign_slurm.py submit, withdraw, or start_guard; or campaign_store.py record_intent, record_submission, record_uncertain_close, tasks_in_states, roll_up, claim_staging, record_staged, or release_staging."
---

> Mirror of [`.claude/skills/verify-campaign-worker/SKILL.md`](../../../.claude/skills/verify-campaign-worker/SKILL.md) — edit the canonical source outside this mirror.

# Verify the campaign Worker

## The rule and the harm

**Rule.** Slurm never holds campaign work that the journal does not count, a withdrawn attempt never does any work, and admission never counts past the controller ceilings, a campaign's `max_concurrent`, or the known QOS and account job limits. After a cancel request is recorded, that campaign records no new submission intent and is not marked staged. An upload that can still write on Unity always has a staging claim. A cluster that does not answer delays no other cluster, a campaign name is accepted once, and a model class runs on one cluster.

**Harm when it breaks.** A task runs twice and wastes allocation, a job runs that no campaign tracks or cancels, an upload fills storage that acceptance gave to another campaign, or the controller submits past a Slurm limit and `sbatch` refuses the task, which delays it.

## The two checks

1. **TLA+ model** (`tests/formal/campaign_worker/CampaignWorker.tla`). TLC explores every order of the Worker pass, one upload, HTTP cancel, Slurm job ends, lost `sbatch` replies, journal write failures, and controller crashes for two campaigns and three tasks. It also runs broken variants of the model and the findings recorded below, and each of them must fail. This model is one lane. A second small model (`ClusterLanes.tla`) covers what the lanes of two clusters share: the journal and the bundle lock.
2. **Generated walks** (`tests/formal/test_campaign_worker_walks.py`). Random walks drive the real `staging.stage_next`, `campaigns.tick`, and `campaigns.cancel` through a fake Slurm with the same faults, and check the same rules on the real journal after every step. The walks tie the model to the code. A pass or a cancel also runs in the middle of an upload, and a cancel in the middle of a Slurm query. Half of the walks run in the lane of a second cluster, and a campaign of the other lane must not change. They do not cover other concurrency.

Run both:

```sh
python3 tests/formal/check_campaign_worker.py
python -m pytest -q tests/formal/test_campaign_worker_walks.py
```

The first command needs Java 11 or later. It downloads the pinned TLC (tla2tools.jar v1.7.4, SHA-256 checked) once to `$XDG_CACHE_HOME/unity-hpc`, or uses `$TLA2TOOLS_JAR`. It takes about one minute on 8 cores: the model has 2,725,619 distinct states. The walks take about 10 seconds, or half a minute on a disk with slow sync. For a longer walk run, set `CAMPAIGN_WORKER_WALKS=300`.

Read every TLC result with the `/statechart` skill: it gives each rule that breaks as its shortest path in plain words, and a chart of the states when the check passes. `python3 tests/formal/check_campaign_worker.py --keep DIR` keeps each spec and its `tlc.out` for that, and `CAMPAIGN_WORKER_TRACES=1` prints the numbered steps of every counterexample.

## Does my change touch the verified code?

The model covers these code paths. If your diff changes one of them, or changes what it reads or writes, run both checks and compare the code with the action that stands for it.

| Model action | Code |
| --- | --- |
| `PassStart` | `campaigns.tick`: `lock()`, `store.identities_excluding(lifecycle.CAMPAIGN_TERMINAL)` (oldest first) |
| `Look` | `campaigns._look`: `store.tasks_in_states(lifecycle.ACTIVE)` and `adapter.observe`, before `lock()` |
| `UploadStart`, `UploadDone`, `UploadFails`, `Recover` | `staging.stage_next`: `store.claim_staging`; `store.record_staged`; an exception from `slurm.stage`; `staging._recover` (`store.abandon_staging`, `writers_stopped`, `store.release_staging`), also after a failure |
| `ReconcileBegin`, `ReconcileEnd`, `ReconcileFails` | `campaigns.tick` reconcile loop: `store.worker_read(campaign_id, attempt_identities=True)`, `campaigns._reconcile` end (`lifecycle.cancel_request`, then the first failure of a task or of `adapter.cancel` is raised), `store.roll_up`, `campaigns._campaign_failed` |
| `Observe` | `campaigns._reconcile`: the comparison of `_Look.task` with the task, `lifecycle.observed` (also sets `seen_at` and adds `bool(task.get("shortened"))` to `max_attempts`), one `adapter.cancel` for all `CANCEL_JOB` decisions |
| `Withdraw` | `campaigns._reconcile` WITHDRAW: `SlurmAdapter.withdraw` (the receipt lock, the receipt, and the start marker), `lifecycle.withdrawn`; the job side is `campaign_slurm.start_guard`, the first command of each job script. Only an attempt whose job script has the guard can be withdrawn |
| `CloseUncertain` | `campaigns.close_uncertain` and `store.record_uncertain_close`. In code, remote `slurm.withdraw` runs outside `campaigns.lock()`, then `record_uncertain_close` and `roll_up` run under `campaigns.lock()`; the model currently treats this as one atomic step while `lock = "free"` and `pc = "idle"` |
| `Resolve` | `campaigns._reconcile` SALVAGE and RETRIEVE: `lifecycle.salvaged`, `campaigns._collect`, `lifecycle.delivered`, `lifecycle.undelivered` |
| `AdmitStart` | `campaigns.tick`: `campaigns._active_totals()` over `store.tasks_in_states(lifecycle.IN_SLURM)`: a task whose job ended holds no slot |
| `AdmitBegin`, `AdmitCancelWaiting` | `campaigns.tick` admission: `store.worker_read(campaign_id)`, `running`, `lifecycle.admission`; the skip of a finished campaign is the reconcile loop's check of `store.roll_up(campaign_id) or campaign["state"]`, which leaves it out of `reconciled` |
| `Admissible`, `EffectiveQos`, `SameQos`, `AccountCount` | the capacity checks in `campaigns.tick` admission: `max_concurrent`, `max_active_tasks`, `max_active_gpus`, `exceeds` with `active[placement["qos"]]` for QOS job and TRES limits, `exceeds` with `overall` for account job and TRES limits; `planner.qos_for` |
| `Intent` | `campaigns._intent`, `store.record_intent` (also persists `granted` in `attempts.receipt` and debits `free_hours` in-pass) |
| `SendScript`, `Submit` | `SlurmAdapter.submit` writes the script from stdin and runs `sbatch` under one receipt lock and one SSH call. An explicit script-write failure or confirmed pre-login SSH error gives `"waiting"`. A lost connection can leave a complete script and a remote shell that still runs. |
| `RecordSubmission`, `RecordSubmissionFails` | `lifecycle.submitted`, `store.record_submission` (preserves `$.granted`; a waiting step takes the attempt number back and refunds `free_hours`, and `store.record_intent` replaces the refused attempt row), `active[placement["qos"]].update(requested)`, and `active = _active_totals()` after an admission exception in `campaigns.tick` |
| `AdmitEnd`, `PassEnd` | `store.roll_up` after a campaign's admission; the end of `tick` |
| `CancelBegin`, `CancelEnd` | `campaigns.cancel`: `lifecycle.cancel_campaign`, `store.record_cancel_request`, `adapter.cancel` for the tasks in `lifecycle.IN_SLURM` (a failure is recorded, not raised), `lifecycle.cancel_request` (note: in code `store.roll_up` runs just after exiting `lock()`). A finished work pool takes the same path: `store.roll_up` sets the campaign to `cancelling` when `lifecycle.pool_finished` holds |
| `Start`, `Remote` (`ClusterLanes.tla`) | `campaigns.lock` of the lane, `campaigns._already_accepted`, then the remote commands of an acceptance, a Worker pass, or a cancel |
| `Publish`, `Commit` (`ClusterLanes.tla`) | `campaigns._accept`: `bundle_storage.lock`, the second `campaigns._already_accepted`, `_still_fits(measured)`, `bundle_storage.publish`, `store.accept`. `asset_store._placed` and `managed_storage.reserve_asset_replacement` also acquire `campaigns.lock()` (holding it across remote cache/quota probes) and then `bundle_storage.lock()` for the local-only reservation recheck; `campaigns._configure` uses `settings_lock()` |
| `Crash` | the controller process ends; `campaigns.db` and Slurm stay |
| `QosRule`, `AccountRule` (`MCCampaignWorker.cfg`) | `"own-default"` and `"all-active"`: which tasks admission counts against a QOS job limit and against the account job limits |

One model step is one journal transaction, one Slurm call, or a failure boundary within a remote command. If your change splits a transaction in two, or moves a Slurm call before a journal write, the model must split or move the step too.

The models, the walks, and the code agree at version 0.40.5 (with documented gaps in Bounds below), and both checks end as expected. To see whether covered code changed since then, find the commit that set this version in `.claude-plugin/plugin.json`:

```sh
since=$(git log --format=%H -S'"version": "0.40.5"' -- .claude-plugin/plugin.json | tail -1)
git log --oneline "$since"..HEAD -- controller/campaigns.py controller/campaign_lifecycle.py controller/campaign_store.py controller/campaign_slurm.py controller/staging.py controller/clusters.py controller/bundle_storage.py
```

Change the version here only after you read the covered code, confirm that each row above still describes it, and both checks end as expected.

## Reading a result

- `ok model: holds over N distinct states`, every other line `ok ... breaks X as expected`, and the walks pass: the change keeps the rule within the bounds below.
- `FAIL model: BROKEN: <rule>`: get the path with `/statechart` or `CAMPAIGN_WORKER_TRACES=1`. Replay it on the real code as a test, one step per action, with the fake Slurm in `tests/formal/test_campaign_worker_walks.py`. If the real code does it, it is a bug in the code: report it with the path in the code's words, and do not weaken the rule or the model. If the real code cannot take one of the steps, the model is wrong: fix the action so that it matches the code, and say which step the code cannot take.
- `FAIL <variant>: PASSED, so the model no longer sees this bug`: the model lost the power to catch that bug. Find the edit that hid it before you trust a pass.
- `<variant>: spec edit target occurs 0 times`: you edited the model text that a broken variant rewrites. Update that variant's edit in `CHECKS` in `tests/formal/check_campaign_worker.py` so that it still breaks the same step.
- A walk fails: the message gives the seed, the broken rule, and the steps. Rerun it with `CAMPAIGN_WORKER_SEED=<seed> python -m pytest -q tests/formal/test_campaign_worker_walks.py`. The walk runs the real code, so a failing walk is a code bug unless the fake Slurm in the test does something real Slurm cannot.

## When the change is intended

If you change the design on purpose, for example a new task state, a new capacity limit, or a shorter lock, change the model in the same commit:

1. Edit the action in `CampaignWorker.tla` that stands for the changed code, and the table above.
2. If the change adds a rule, add it as an invariant and add a broken variant to `CHECKS` that shows it can fail.
3. Run both checks. Every broken variant must still fail.
4. Update the walks if the change adds a fault or a Slurm behavior that the fake Slurm does not have.
5. Change the version in this file only after both checks end as expected on the new code.

Never delete a broken variant to get a green run.

## Bounds and assumptions

- Two campaigns (oldest first, as `ORDER BY created_at,id`), three tasks, two attempts, two QOS names, one GPU per GPU task. The controller ceilings stay fixed during a run; lowering a ceiling can leave more task slots in use than the new ceiling, by design.
- Slurm observation by job name is exact when it succeeds. A failed observation keeps the state of its task, and its campaign is not admitted in that pass. A lost `sbatch` reply can still create the job later.
- Only the upload of `c1` is modeled; `c2` starts staged. Two uploads share no state but the storage totals. The queue order, slots, and backoff are left out: `tests/test_staging.py` checks them.
- One pass runs at a time in each lane. The comparison of a Slurm answer with its task record matters only when a second controller process shares the journal, which the model leaves out.
- Campaign acceptance, catalog refresh, staging details, dependencies (`depends_on`, `BLOCKED`), work pools (`pool_finished`), budgets (`max_new_tasks_per_pass`, `admission_budget_seconds`), TRES ceilings, the free hours of an allocation (`_fit_allocation`), async `result_archives`, `LoginClosed` / laneless skips, and result delivery details are left out. Known gaps not yet modeled: unlocked remote `withdraw` interleaving in `CloseUncertain`, `campaigns.cancel` calling `roll_up` outside `lock()`, `managed_storage.reserve_asset_replacement` taking `campaigns.lock()` from a Stager for a remote quota check, cross-cluster shared quota pools and `settings_lock()` in `ClusterLanes.tla`. Placement failures act like the end of a campaign's admission. The free hours only hold a waiting task or change its time limit and partitions before the intent. A TIMEOUT at a shorter limit gives one more attempt (`tests/test_fit_allocation.py`).
- The rule counts only this controller's tasks. Jobs that the same account runs outside the controller also use the Slurm limits, and the controller cannot see them.
- `sbatch` can report a broken connection after Slurm created the job. The submission shell then asks `squeue` for the unique job name. An empty queue keeps a communication failure `uncertain`. Other errors may be rejected only after the shell creates the withdrawal marker. The job may have ended, or it may still appear later. The model allows accounting to lag for an ended job whose ID is unknown.
- A job of a withdrawn attempt ends at its start guard, so the model leaves it out. If the controller loses the journal write after the withdrawal and Slurm then shows that job, the attempt ends as `failed`, and nothing runs twice.
- The model caps the number of intents. Automatic withdrawal also stops at that bound unless the campaign is cancelling. The operator can withdraw at the bound. In the code a withdrawn attempt uses nothing of `max_attempts`. Until the late job of a withdrawn attempt starts, it uses one place under the Slurm submit limits, and `sbatch` can refuse other tasks for that time. An uncertain attempt whose job script has no start guard, from a version before 0.33.0, stays uncertain.
- An ended job leaves the model when its task is resolved, because no step reads it again.

## Findings

Both findings were found by the model and replayed on the real code by the walks at `ad4db80`. Commit `4ba6333` fixes both:

1. **QOS job limit counted under the wrong QOS.** Admission counted an active task without `resources.qos` under the candidate campaign's frozen `qos`, not the QOS the task runs under. Path: campaign `c2` (frozen qos `long`) submits task `c`; campaign `c1` (frozen qos `normal`) then admits task `b`, which declares `long`; admission counts `c` as `normal`, sees no `long` job, and submits `b` past the `long` limit of one.
2. **Account job limits counted only same-QOS tasks.** The association limits (`max_jobs`, `max_submit_jobs`, `grp_jobs`, `grp_submit_jobs`) cover every QOS, but admission compared them with the same-QOS count. Path: `c2` submits `c` (`long`); `c1` submits `a` (`normal`) and `b` (`long`); each check sees at most one job of its QOS, and the account ends with three jobs against a limit of two.

The broken variants `ad4db80-qos-rule` and `ad4db80-account-rule` in `tests/formal/check_campaign_worker.py` keep these paths as checks.
