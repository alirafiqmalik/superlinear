"""Task, attempt, and campaign lifecycle.

Pure rules with no IO and no clock: callers pass the time in. A decision takes
plain records and one input (a submission receipt, a scheduler observation, a
retrieval outcome, dependency states, or a cancel request) and returns the next
task state and the task fields to record. The worker performs remote effects;
the journal records the fields and publishes the Result event.
"""

from __future__ import annotations

from typing import NamedTuple

WAITING = "waiting"
SUBMITTING = "submitting"
UNCERTAIN = "uncertain"
ACCEPTED = "accepted"
RUNNING = "running"
FETCHING = "fetching"
CANCELLING = "cancelling"
COMPLETED = "completed"
FAILED = "failed"
REJECTED = "rejected"
CANCELLED = "cancelled"
BLOCKED = "blocked"

ACTIVE = frozenset({SUBMITTING, UNCERTAIN, ACCEPTED, RUNNING, FETCHING, CANCELLING})
IN_SLURM = ACTIVE - {FETCHING}
TERMINAL = frozenset({COMPLETED, FAILED, REJECTED, CANCELLED, BLOCKED})
TASK_STATES = ACTIVE | TERMINAL | {WAITING}
CAMPAIGN_TERMINAL = frozenset({COMPLETED, FAILED, CANCELLED})
CAMPAIGN_STATES = CAMPAIGN_TERMINAL | {ACCEPTED, RUNNING, CANCELLING}

SLURM_TERMINAL = frozenset({"COMPLETED", "FAILED", "CANCELLED", "TIMEOUT", "NODE_FAIL", "PREEMPTED",
                            "BOOT_FAIL", "OUT_OF_MEMORY", "DEADLINE", "REVOKED"})
SLURM_RETRYABLE = frozenset({"NODE_FAIL", "PREEMPTED", "BOOT_FAIL"})
SLURM_RUNNING = frozenset({"RUNNING", "COMPLETING"})
POOL_CONTINUE = "75:0"

CANCEL_JOB = "cancel_job"
SALVAGE = "salvage"
RETRIEVE = "retrieve"
WITHDRAW = "withdraw"
HOLD = "hold"
ADMIT = "admit"

WITHDRAWN = "withdrawn"
WITHDRAW_SECONDS = 600

INTERRUPTED = "interrupted submission; reconcile by unique job name before any retry"
INCOMPLETE = "scheduler failed or required outputs missing"
NEVER_STARTED = "the submission gave no job; the controller withdrew the attempt"
DEPENDENCY_FAILED = "a required task did not complete"
WAITS_FOR_HOURS = "waits for hours of the allocation"


class Step(NamedTuple):
    """A task transition: the next state and the task fields to record."""
    state: str
    fields: dict


class Decision(NamedTuple):
    step: Step | None
    effect: str | None


def _ends_in_cancellation(observation, cancelling):
    return observation["state"] == "CANCELLED" or cancelling


def _retry_delay(retry_backoff_seconds, attempt):
    return retry_backoff_seconds * 2 ** (attempt - 1)


def intent(attempt, job_name):
    """A waiting task records its submission intent before any Slurm call."""
    return Step(SUBMITTING, {"attempt": attempt, "job_name": job_name, "job_id": None, "error": None,
                             "observation": None, "eligible_at": 0})


def uncertain_receipt(error):
    """The receipt recorded when the submit call itself raised."""
    return {"outcome": UNCERTAIN, "error": error}


def submitted(receipt, *, now, retry_backoff_seconds):
    """Only a numeric job id proves acceptance; only an explicit refusal proves rejection.
    A waiting outcome proves that no job exists and that a later try can succeed.
    An uncertain task becomes eligible for withdrawal. Receipt outcomes use the task state names."""
    outcome = receipt.get("outcome", UNCERTAIN)
    if outcome == ACCEPTED and str(receipt.get("job_id", "")).isdigit():
        state = ACCEPTED
    elif outcome == REJECTED:
        state = REJECTED
    elif outcome == WAITING:
        return Step(WAITING, {"job_id": None, "error": receipt["error"], "eligible_at": now + retry_backoff_seconds})
    else:
        return Step(UNCERTAIN, {"job_id": receipt.get("job_id"), "error": receipt.get("error"), "eligible_at": now + WITHDRAW_SECONDS})
    return Step(state, {"job_id": receipt.get("job_id"), "error": receipt.get("error")})


def _retryable(observation, pool):
    """Infrastructure ended the job. A work pool task also continues after its time limit, or when it asks to."""
    state = observation["state"]
    return state in SLURM_RETRYABLE or pool and (
        state == "TIMEOUT" or state == "FAILED" and observation.get("exit_code") == POOL_CONTINUE)


def ran_out_of_shorter_limit(task, observation):
    """The job reached a time limit that the controller made shorter than the declared one to fit the allocation.
    "granted" is the time limit that the submission intent recorded. A lower limit of Slurm uses up attempts.
    After it, the task gets only its declared limit, so this occurs only once for each task.
    An attempt from before version 0.38.1 has no record, so a TIMEOUT before the declared limit counts."""
    if observation["state"] != "TIMEOUT":
        return False
    declared = task["spec"]["resources"]["walltime_seconds"]
    if task.get("granted"):
        granted = task["granted"]["walltime_seconds"]
        # Slurm ends a job at a time limit of whole minutes only at or after the limit.
        return granted < declared and observation.get("elapsed_seconds", 0) >= granted
    return 0 < observation.get("elapsed_seconds", 0) < declared


def observed(task, observation, *, cancelling, max_attempts, now, pool=False):
    """One scheduler observation, or None, for an active task that has a job name.
    task is the record from before this pass. pool marks a task of a work pool."""
    if not observation:
        if task["state"] == SUBMITTING:
            return Decision(Step(UNCERTAIN, {"error": INTERRUPTED, "eligible_at": now + WITHDRAW_SECONDS}), None)
        return Decision(None, WITHDRAW if task["state"] == UNCERTAIN and task["eligible_at"] <= now else None)
    before = task.get("observation") or {}
    observation = {**observation, "fetch_attempts": before.get("fetch_attempts", 0)}
    state = observation["state"]
    seen_at = state in SLURM_RUNNING | SLURM_TERMINAL and (before.get("seen_at") or observation.get("observed_at"))
    if seen_at:
        # The first time that the job ran or ended, in controller UTC. A job that is pending again has none.
        observation["seen_at"] = seen_at
    job = {"job_id": observation["job_id"], "observation": observation}
    if task["state"] == UNCERTAIN:
        job["eligible_at"] = 0
    if cancelling and state not in SLURM_TERMINAL:
        return Decision(Step(CANCELLING, job), CANCEL_JOB)
    if state not in SLURM_TERMINAL:
        return Decision(Step(RUNNING if state in SLURM_RUNNING else ACCEPTED, {**job, "error": None}), None)
    fetching = Step(FETCHING, job)
    # The attempt with the shorter limit does not use up an attempt.
    max_attempts += bool(task.get("shortened"))
    if (_ends_in_cancellation(observation, cancelling) or (_retryable(observation, pool) and task["attempt"] < max_attempts)
            or ran_out_of_shorter_limit(task, observation)):
        return Decision(fetching, SALVAGE)
    if task["state"] == FETCHING and task["eligible_at"] > now:
        return Decision(fetching, HOLD)
    return Decision(fetching, RETRIEVE)


def withdrawn(receipt, *, cancelling, now):
    """The answer about an uncertain attempt that Slurm does not show. Only the withdrawal marker on Unity
    proves that the attempt never does any work, so only then can the task start a new attempt."""
    if receipt["outcome"] == WITHDRAWN:
        return Step(CANCELLED if cancelling else WAITING, {"error": NEVER_STARTED, "eligible_at": now})
    if receipt["outcome"] == ACCEPTED:
        return Step(ACCEPTED, {"job_id": receipt["job_id"], "error": None, "eligible_at": 0})
    return Step(UNCERTAIN, {"error": receipt["error"], "eligible_at": now + WITHDRAW_SECONDS})


def salvaged(task, observation, *, cancelling, retry_backoff_seconds, now, failure_reason=None, pool=False):
    """After best-effort evidence collection: cancellation, idle failure, or a bounded retry."""
    if failure_reason and not cancelling:
        return Step(FAILED, {"observation": observation, "error": failure_reason})
    if _ends_in_cancellation(observation, cancelling):
        return Step(CANCELLED, {"observation": observation})
    if pool:
        return Step(WAITING, {"eligible_at": now + retry_backoff_seconds, "observation": observation,
                              "error": f"work pool task stopped: {observation['state']}; it continues in a new attempt"})
    if ran_out_of_shorter_limit(task, observation):
        return Step(WAITING, {"eligible_at": now, "observation": observation,
                              "error": "the job reached the shorter time limit from earlier runs; the next attempt has the declared limit"})
    return Step(WAITING, {"eligible_at": now + _retry_delay(retry_backoff_seconds, task["attempt"]),
                          "observation": observation,
                          "error": f"infrastructure failure: {observation['state']}; bounded retry scheduled"})


def scheduler_succeeded(observation):
    return observation["state"] == "COMPLETED" and observation.get("exit_code", "0:0") == "0:0"


def delivered(metadata, *, successful):
    """Retrieved outputs. Completion needs scheduler success and every declared output."""
    complete = successful and not metadata["missing"]
    return Step(COMPLETED if complete else FAILED,
                {"artifacts": {**metadata, "complete": complete}, "error": None if complete else INCOMPLETE})


def undelivered(observation, error, *, conflict, max_fetch_attempts, retry_backoff_seconds, now):
    """Retrieval raised. Invalid evidence fails the task; a transfer failure retries the transfer, never compute."""
    if conflict:
        return Step(FAILED, {"error": error})
    observation = {**observation, "fetch_attempts": observation["fetch_attempts"] + 1}
    return Step(FAILED if observation["fetch_attempts"] >= max_fetch_attempts else FETCHING,
                {"error": error, "observation": observation, "eligible_at": now + retry_backoff_seconds})


def _cancelled(task):
    """A cancelled task that waited for hours does not say that it starts later."""
    return Step(CANCELLED, {"error": "cancelled while it waited for hours of the allocation"}
                if (task.get("error") or "").startswith(WAITS_FOR_HOURS) else {})


def admission(task, dependency_states, *, cancelling, now):
    """A task considered for submission. dependency_states maps task_id to state."""
    if task["state"] != WAITING or task["eligible_at"] > now:
        return Decision(None, HOLD)
    if cancelling:
        return Decision(_cancelled(task), None)
    dependencies = task["spec"]["depends_on"]
    if any(dependency_states[d] in TERMINAL - {COMPLETED} for d in dependencies):
        return Decision(Step(BLOCKED, {"error": DEPENDENCY_FAILED}), None)
    if any(dependency_states[d] != COMPLETED for d in dependencies):
        return Decision(None, HOLD)
    return Decision(None, ADMIT)


def cancel_request(task):
    """Cancellation fences a task that is not submitted."""
    return _cancelled(task) if task["state"] == WAITING else None


def pool_finished(task_states):
    """The first completed task of a work pool proves that no work remains, while others are not finished."""
    states = set(task_states)
    return COMPLETED in states and not states <= TERMINAL


def campaign_state(current, task_states, *, pool=False):
    """The campaign state its task states imply, or None when it does not change.
    A work pool is complete when one of its tasks is."""
    states = set(task_states)
    if states <= TERMINAL:
        state = COMPLETED if states == {COMPLETED} or pool and COMPLETED in states else CANCELLED if states <= {COMPLETED, CANCELLED} else FAILED
    else:
        state = CANCELLING if current == CANCELLING else RUNNING
    return None if state == current else state


def cancel_campaign(current):
    """A cancel request sets cancelling on an unfinished campaign, again if it is already cancelling."""
    return None if current in CAMPAIGN_TERMINAL else CANCELLING


def attempt_outcome(task_state, observation):
    """An attempt records its task's state. The infrastructure failure that sent the task back
    to waiting stays on the finished attempt, also when the task is then cancelled or blocked.
    A task that went back without a job withdrew its attempt."""
    scheduler_state = (observation or {}).get("state")
    if task_state == WAITING:
        return scheduler_state if scheduler_state in SLURM_TERMINAL else CANCELLED
    if task_state in (CANCELLED, BLOCKED) and scheduler_state in SLURM_RETRYABLE:
        return scheduler_state
    return task_state
