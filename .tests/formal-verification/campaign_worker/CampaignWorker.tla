--------------------------- MODULE CampaignWorker ---------------------------
(***************************************************************************)
(* The campaign Worker pass, HTTP cancel, Slurm, and process crashes.      *)
(*                                                                         *)
(* Rule: Slurm never holds campaign work that the journal does not count,  *)
(* and admission never counts past the controller ceilings, a campaign's   *)
(* max_concurrent, or the known QOS and account job limits.                *)
(*                                                                         *)
(* Each action names the code it stands for.  The journal (campaigns.db)   *)
(* and Slurm survive a crash; every other variable is process memory.      *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Tasks,            \* task ids of all accepted campaigns
    Order,            \* campaign ids, oldest first (store.identities_excluding: ORDER BY created_at,id)
    CampaignOf,       \* task -> campaign
    Gpus,             \* task -> spec.resources.gpu_count
    NoQos,            \* spec.resources.qos is missing or ""
    DeclaredQos,      \* task -> spec.resources.qos, or NoQos
    DefaultQos,       \* campaign -> spec.backend.qos (frozen at acceptance)
    QosNames,
    QosJobLimit,      \* QOS -> MaxJobs/MaxSubmitJobs per user (placement qos_limits)
    AccountJobLimit,  \* MaxJobs/MaxSubmitJobs/GrpJobs/GrpSubmitJobs (placement account_limits)
    MaxActive,        \* backend setting max_active_tasks
    MaxGpus,          \* backend setting max_active_gpus
    MaxConcurrent,    \* campaign -> declaration max_concurrent
    MaxAttempts,      \* declaration max_attempts
    StagedAtStart,    \* campaigns whose upload already ended when the model starts
    QosRule,          \* how admission picks the QOS of an active task that declares none
    AccountRule       \* which active tasks admission counts against the account job limits

None == "none"
Campaigns == {Order[i] : i \in 1..Len(Order)}

(* Task states (controller/campaign_lifecycle.py).  "live" stands for     *)
(* accepted and running; "done" for every terminal state.                 *)
Active == {"submitting", "uncertain", "live", "fetching", "cancelling"}

(* lifecycle.IN_SLURM: a job that ended frees its slot, although the      *)
(* controller still copies its results ("fetching").                      *)
InSlurm == Active \ {"fetching"}
TaskStates == Active \cup {"waiting", "done"}

VARIABLES
    task,        \* journal tasks row: [state, attempt, jobKnown (job_id recorded)]
    campaign,    \* journal campaigns.state: "open" | "cancelling" | "done"
    jobs,        \* Slurm jobs: [task, attempt, status: "live" | "ended" | "infra"], until their task is resolved
    inflight,    \* <<task, attempt>> of sbatch calls whose reply was lost and that can still create a job
    lock,        \* campaigns.lock(): "free" | "worker" | "cancel"
    pc,          \* Worker: "idle" | "reconcile" | "admit" | "intent" | "script_ready" | "submitted"
    todo,        \* campaigns left in this pass step, in order
    reconciled,  \* campaigns whose reconcile succeeded in this pass, in order
    cur,         \* campaign under reconcile or admission, or None
    snap,        \* campaign state from the admission re-read of cur
    cand,        \* task between its intent and its recorded outcome, or None
    counted,     \* pass-local totals: the tasks they count
    running,     \* pass-local slot count of cur
    reply,       \* the submit reply: None | "accepted" | "lost" | "rejected" | "waiting"
    cancelOf,    \* campaign whose HTTP cancel holds the lock, or None
    looks,       \* the Slurm answers of this pass: task -> [row, job], each an empty or one-element set
    staged,      \* journal campaigns.staged
    claims,      \* journal staging_claims: campaigns whose upload can still write
    stagers,     \* campaigns whose upload a living Stager runs
    writers      \* campaigns whose upload still writes on Unity

vars == <<task, campaign, jobs, inflight, lock, pc, todo, reconciled, cur, snap, cand, counted, running, reply, cancelOf, looks, staged, claims, stagers, writers>>
staging == <<staged, claims, stagers, writers>>
memory == <<lock, pc, todo, reconciled, cur, snap, cand, counted, running, reply, cancelOf, looks, staging>>

-----------------------------------------------------------------------------
RECURSIVE SumOf(_, _)
SumOf(f, S) == IF S = {} THEN 0 ELSE LET x == CHOOSE x \in S : TRUE IN f[x] + SumOf(f, S \ {x})

ActiveTasks == {t \in Tasks : task[t].state \in Active}
SlotTasks == {t \in Tasks : task[t].state \in InSlurm}
TasksOf(c) == {t \in Tasks : CampaignOf[t] = c}

(* The QOS a job runs under: planner.select uses resources.qos, else the  *)
(* frozen backend qos of the task's own campaign.                         *)
EffectiveQos(t) == IF DeclaredQos[t] = NoQos THEN DefaultQos[CampaignOf[t]] ELSE DeclaredQos[t]

(* campaigns.tick admission: the QOS under which task t, which holds a    *)
(* slot, counts while a task of candidate campaign c is admitted.         *)
(*   "candidate-default": resources.qos, else the CANDIDATE campaign's    *)
(*                        backend qos (the code at ad4db80)               *)
(*   "own-default":       EffectiveQos(t), the QOS the job runs under     *)
CountedQos(t, c) ==
    IF QosRule = "candidate-default" /\ DeclaredQos[t] = NoQos THEN DefaultQos[c] ELSE EffectiveQos(t)
SameQos(c, q) == {t \in counted : CountedQos(t, c) = q}

(* The slots counted against the account job limits:                      *)
(*   "same-qos":   the same-QOS tasks only (the code at ad4db80)          *)
(*   "all-active": every task that holds a slot                           *)
AccountCount(c, q) == IF AccountRule = "same-qos" THEN Cardinality(SameQos(c, q)) ELSE Cardinality(counted)

CurrentJob(t) == {j \in jobs : j.task = t /\ j.attempt = task[t].attempt}
HasJob(t) == CurrentJob(t) # {}
TheJob(t) == CHOOSE j \in CurrentJob(t) : TRUE

(* store.roll_up with lifecycle.campaign_state: terminal when every task  *)
(* is terminal, else unchanged.                                           *)
RolledUp(c, tasks) ==
    IF \A t \in TasksOf(c) : tasks[t].state = "done" THEN "done" ELSE campaign[c]

(* lifecycle.cancel_request: a waiting task of c is recorded cancelled.   *)
Fenced(c) == [t \in Tasks |-> IF CampaignOf[t] = c /\ task[t].state = "waiting"
                                 THEN [task[t] EXCEPT !.state = "done"] ELSE task[t]]

NoLook == [row |-> {}, job |-> {}]

(* The answers for a campaign have no reader after its reconcile.         *)
Used(c) == [t \in Tasks |-> IF CampaignOf[t] = c THEN NoLook ELSE looks[t]]

Unfinished == SelectSeq(Order, LAMBDA c : campaign[c] # "done")

Init ==
    /\ task = [t \in Tasks |-> [state |-> "waiting", attempt |-> 0, jobKnown |-> FALSE]]
    /\ campaign = [c \in Campaigns |-> "open"]
    /\ jobs = {}
    /\ inflight = {}
    /\ lock = "free"
    /\ pc = "idle"
    /\ todo = <<>>
    /\ reconciled = <<>>
    /\ cur = None
    /\ snap = None
    /\ cand = None
    /\ counted = {}
    /\ running = 0
    /\ reply = None
    /\ cancelOf = None
    /\ looks = [t \in Tasks |-> NoLook]
    /\ staged = [c \in Campaigns |-> c \in StagedAtStart]
    /\ claims = {}
    /\ stagers = {}
    /\ writers = {}

-----------------------------------------------------------------------------
(* campaigns._look: one Slurm query for every active attempt, before the   *)
(* lock is taken.  The answer keeps the task record that it is for.       *)
Look ==
    /\ pc = "idle" /\ Unfinished # <<>>
    /\ \E lag \in {None} \cup {t \in ActiveTasks : ~task[t].jobKnown
                                /\ \E j \in CurrentJob(t) : j.status # "live"} :
        looks' = [t \in Tasks |-> IF t \in ActiveTasks
                                      THEN [row |-> {task[t]}, job |-> IF t = lag THEN {} ELSE CurrentJob(t)]
                                      ELSE NoLook]
    /\ pc' = "looked"
    /\ UNCHANGED <<task, campaign, jobs, inflight, lock, todo, reconciled, cur, snap, cand, counted, running, reply, cancelOf, staging>>

(* tick: take campaigns.lock(), select the unfinished campaigns.          *)
PassStart ==
    /\ pc = "looked" /\ lock = "free"
    /\ lock' = "worker"
    /\ pc' = "reconcile"
    /\ todo' = Unfinished
    /\ reconciled' = <<>>
    /\ UNCHANGED <<task, campaign, jobs, inflight, cur, snap, cand, counted, running, reply, cancelOf, looks, staging>>

(* tick: store.read the next campaign, then _reconcile it.                *)
ReconcileBegin ==
    /\ pc = "reconcile" /\ cur = None /\ todo # <<>>
    /\ cur' = Head(todo)
    /\ UNCHANGED <<task, campaign, jobs, inflight, lock, pc, todo, reconciled, snap, cand, counted, running, reply, cancelOf, looks, staging>>

(* _reconcile: lifecycle.observed for one active task whose record is     *)
(* still the one that the query was for.  A live job of a cancelling      *)
(* campaign is scancelled (CANCEL_JOB) and the task records cancelling.   *)
(* The job can live on for a while after scancel.                         *)
(* The job can have moved on since the query.                             *)
Observe(t) ==
    /\ pc = "reconcile" /\ cur = CampaignOf[t]
    /\ task[t].state \in Active
    /\ task[t] \in looks[t].row
    /\ looks' = [looks EXCEPT ![t] = NoLook]
    /\ IF looks[t].job = {}
         THEN /\ task[t].state = "submitting"
              /\ task' = [task EXCEPT ![t].state = "uncertain"]
              /\ UNCHANGED jobs
         ELSE LET j == CHOOSE j \in looks[t].job : TRUE
                  live == j.status = "live"
                  seen == IF ~live THEN "fetching"
                          ELSE IF campaign[cur] = "cancelling" THEN "cancelling" ELSE "live"
              IN /\ task' = [task EXCEPT ![t].state = seen, ![t].jobKnown = TRUE]
                 /\ \/ UNCHANGED jobs
                    \/ /\ live /\ campaign[cur] = "cancelling" /\ j \in jobs
                       /\ jobs' = (jobs \ {j}) \cup {[j EXCEPT !.status = "ended"]}
    /\ UNCHANGED <<campaign, inflight, lock, pc, todo, reconciled, cur, snap, cand, counted, running, reply, cancelOf, staging>>

(* _reconcile, WITHDRAW: SlurmAdapter.withdraw for an uncertain attempt   *)
(* that Slurm does not show.  Under the receipt lock, one new symbolic    *)
(* link on Unity decides between the attempt's job ("started") and the    *)
(* controller ("withdrawn").  A job that did not start before the link    *)
(* then does no work, also a job that sbatch creates later, so it leaves  *)
(* jobs and inflight here.  A receipt gives the job id.  Any other answer *)
(* changes nothing.  The journal write after the link can fail.           *)
Withdraw(t) ==
    /\ pc = "reconcile" /\ cur = CampaignOf[t]
    /\ task[t].state = "uncertain" /\ task[t] \in looks[t].row /\ looks[t].job = {}
    /\ task[t].attempt < MaxAttempts \/ campaign[cur] = "cancelling"
    /\ looks' = [looks EXCEPT ![t] = NoLook]
    /\ LET mine == CurrentJob(t)
           given == [task EXCEPT ![t].state = IF campaign[cur] = "cancelling" THEN "done" ELSE "waiting"]
       IN \/ /\ \A j \in mine : j.status = "live"
             /\ jobs' = jobs \ mine
             /\ inflight' = inflight \ {<<t, task[t].attempt>>}
             /\ task' \in {given, task}
          \/ /\ mine # {}
             /\ task' = [task EXCEPT ![t].state = "live", ![t].jobKnown = TRUE]
             /\ UNCHANGED <<jobs, inflight>>
    /\ UNCHANGED <<campaign, lock, pc, todo, reconciled, cur, snap, cand, counted, running, reply, cancelOf, staging>>

(* The operator checks Slurm under the receipt lock. This action groups  *)
(* the successful withdrawal and journal write. A start marker keeps    *)
(* an ended job safe while accounting catches up.                       *)
CloseUncertain(t) ==
    /\ lock = "free" /\ pc = "idle"
    /\ task[t].state = "uncertain" /\ CurrentJob(t) = {}
    /\ task' = [task EXCEPT ![t].state = IF campaign[CampaignOf[t]] = "cancelling" THEN "done" ELSE "waiting"]
    /\ inflight' = inflight \ {<<t, task[t].attempt>>}
    /\ UNCHANGED <<campaign, jobs, memory>>

(* _reconcile after a terminal observation: SALVAGE records cancelled or  *)
(* a bounded infrastructure retry (lifecycle.salvaged); RETRIEVE records  *)
(* delivered() or undelivered().  A transfer retry keeps fetching.  No     *)
(* step reads the ended job again, so it leaves jobs here.                *)
Resolve(t) ==
    /\ pc = "reconcile" /\ cur = CampaignOf[t]
    /\ task[t].state = "fetching"
    /\ LET j == TheJob(t) IN
       task' = [task EXCEPT ![t].state =
                  IF j.status = "infra" /\ campaign[cur] # "cancelling" THEN "waiting" ELSE "done"]
    /\ jobs' = jobs \ {TheJob(t)}
    /\ UNCHANGED <<campaign, inflight, memory>>

(* _reconcile end (cancel_request for a cancelling campaign), roll_up,    *)
(* _resolved: the campaign joins the admission list.                      *)
ReconcileEnd ==
    /\ pc = "reconcile" /\ cur # None
    /\ LET next == IF campaign[cur] = "cancelling" THEN Fenced(cur) ELSE task
       IN /\ task' = next
          /\ campaign' = [campaign EXCEPT ![cur] = RolledUp(cur, next)]
    /\ todo' = Tail(todo)
    /\ reconciled' = Append(reconciled, cur)
    /\ cur' = None
    /\ looks' = Used(cur)
    /\ UNCHANGED <<jobs, inflight, lock, pc, snap, cand, counted, running, reply, cancelOf, staging>>

(* An exception in _reconcile: _campaign_failed, and the campaign is left *)
(* out of admission.  Writes made before it stay.  A failure for one task *)
(* or a failed scancel ends here too, after its siblings advanced and a   *)
(* cancelling campaign fenced its waiting tasks.                          *)
ReconcileFails ==
    /\ pc = "reconcile" /\ cur # None
    /\ task' \in {task, IF campaign[cur] = "cancelling" THEN Fenced(cur) ELSE task}
    /\ todo' = Tail(todo)
    /\ cur' = None
    /\ looks' = Used(cur)
    /\ UNCHANGED <<campaign, jobs, inflight, lock, pc, reconciled, snap, cand, counted, running, reply, cancelOf, staging>>

(* Admission starts after every reconcile: store.tasks_in_states(IN_SLURM) *)
(* gives the pass-local totals once.                                      *)
AdmitStart ==
    /\ pc = "reconcile" /\ cur = None /\ todo = <<>>
    /\ pc' = "admit"
    /\ todo' = reconciled
    /\ counted' = SlotTasks
    /\ UNCHANGED <<task, campaign, jobs, inflight, lock, reconciled, cur, snap, cand, running, reply, cancelOf, looks, staging>>

(* Admission re-reads the next campaign: it skips a terminal one, else it *)
(* counts the campaign's slots (running) and reads its state.             *)
AdmitBegin ==
    /\ pc = "admit" /\ cur = None /\ todo # <<>>
    /\ LET c == Head(todo) IN
       IF campaign[c] = "done"
         THEN /\ todo' = Tail(todo)
              /\ UNCHANGED <<cur, snap, running>>
         ELSE /\ cur' = c
              /\ snap' = campaign[c]
              /\ running' = Cardinality(SlotTasks \cap TasksOf(c))
              /\ UNCHANGED todo
    /\ UNCHANGED <<task, campaign, jobs, inflight, lock, pc, reconciled, cand, counted, reply, cancelOf, looks, staging>>

(* lifecycle.admission in a cancelling campaign: a waiting task is        *)
(* recorded cancelled.                                                    *)
AdmitCancelWaiting(t) ==
    /\ pc = "admit" /\ cur = CampaignOf[t] /\ snap = "cancelling"
    /\ task[t].state = "waiting"
    /\ task' = [task EXCEPT ![t].state = "done"]
    /\ UNCHANGED <<campaign, jobs, inflight, memory>>

(* The capacity checks in tick, in code order, for candidate t.           *)
Admissible(t) ==
    LET q == EffectiveQos(t) IN
    /\ running < MaxConcurrent[cur]
    /\ Cardinality(counted) < MaxActive
    /\ SumOf(Gpus, counted) + Gpus[t] <= MaxGpus
    /\ Cardinality(SameQos(cur, q)) < QosJobLimit[q]
    /\ AccountCount(cur, q) < AccountJobLimit

(* _intent / store.record_intent: one transaction writes the attempt row, *)
(* the task's submitting state, and the submitting event.                 *)
Intent(t) ==
    /\ pc = "admit" /\ cur = CampaignOf[t] /\ snap = "open"
    /\ task[t].state = "waiting"
    /\ task[t].attempt < MaxAttempts
    /\ staged[cur]
    /\ Admissible(t)
    /\ task' = [task EXCEPT ![t] = [state |-> "submitting", attempt |-> @.attempt + 1, jobKnown |-> FALSE]]
    /\ cand' = t
    /\ pc' = "intent"
    /\ UNCHANGED <<campaign, jobs, inflight, lock, todo, reconciled, cur, snap, counted, running, reply, cancelOf, looks, staging>>

NewJob(t) == [task |-> t, attempt |-> task[t].attempt, status |-> "live"]

(* The same remote shell holds the receipt lock across SendScript and  *)
(* Submit. An explicit script-write failure or a failed SSH connect    *)
(* proves sbatch did not run. Other lost replies leave it uncertain.   *)
SendScript ==
    /\ pc = "intent"
    /\ \/ /\ pc' = "script_ready" /\ UNCHANGED <<inflight, reply>>
       \/ /\ pc' = "submitted" /\ reply' = "waiting" /\ UNCHANGED inflight
       \/ /\ pc' = "submitted" /\ reply' = "lost"
          /\ inflight' \in {inflight, inflight \cup {<<cand, task[cand].attempt>>}}
    /\ UNCHANGED <<task, campaign, jobs, lock, todo, reconciled, cur, snap, cand, counted, running, cancelOf, looks, staging>>

(* SlurmAdapter.submit: sbatch can still create the job after a lost    *)
(* reply. A refusal is final only after the withdrawal marker is set    *)
(* ("rejected"). A full submit limit proves that no job exists and a    *)
(* later try can succeed ("waiting").                                   *)
Submit ==
    /\ pc = "script_ready"
    /\ \/ /\ jobs' = jobs \cup {NewJob(cand)} /\ reply' = "accepted" /\ UNCHANGED inflight
       \/ /\ jobs' = jobs \cup {NewJob(cand)} /\ reply' = "lost" /\ UNCHANGED inflight
       \/ /\ inflight' = inflight \cup {<<cand, task[cand].attempt>>} /\ reply' = "lost" /\ UNCHANGED jobs
       \/ /\ reply' = "waiting" /\ UNCHANGED <<jobs, inflight>>
       \/ /\ reply' = "rejected" /\ UNCHANGED jobs
          /\ inflight' = inflight \ {<<cand, task[cand].attempt>>}
    /\ pc' = "submitted"
    /\ UNCHANGED <<task, campaign, lock, todo, reconciled, cur, snap, cand, counted, running, cancelOf, looks, staging>>

(* lifecycle.submitted + store.record_submission; an active outcome joins *)
(* the pass-local totals and the campaign's running count.  A waiting     *)
(* outcome takes the attempt number back.                                 *)
RecordSubmission ==
    /\ pc = "submitted"
    /\ LET next == CASE reply = "accepted" -> "live"
                     [] reply = "lost" -> "uncertain"
                     [] reply = "rejected" -> "done"
                     [] reply = "waiting" -> "waiting"
       IN /\ task' = [task EXCEPT ![cand].state = next, ![cand].jobKnown = (reply = "accepted"),
                                  ![cand].attempt = IF next = "waiting" THEN @ - 1 ELSE @]
          /\ counted' = IF next \in Active THEN counted \cup {cand} ELSE counted
          /\ running' = IF next \in Active THEN running + 1 ELSE running
    /\ pc' = "admit"
    /\ cand' = None
    /\ reply' = None
    /\ UNCHANGED <<campaign, jobs, inflight, lock, todo, reconciled, cur, snap, cancelOf, looks, staging>>

(* store.record_submission raises after the intent committed: the task    *)
(* stays submitting, _campaign_failed, and the totals are rebuilt from    *)
(* the journal.                                                           *)
RecordSubmissionFails ==
    /\ pc = "submitted"
    /\ counted' = SlotTasks
    /\ todo' = Tail(todo)
    /\ cur' = None
    /\ cand' = None
    /\ reply' = None
    /\ pc' = "admit"
    /\ UNCHANGED <<task, campaign, jobs, inflight, lock, reconciled, snap, running, cancelOf, looks, staging>>

(* End of one campaign's admission, also after a capacity break or a      *)
(* placement or staging failure: store.roll_up.                           *)
AdmitEnd ==
    /\ pc = "admit" /\ cur # None
    /\ campaign' = [campaign EXCEPT ![cur] = RolledUp(cur, task)]
    /\ todo' = Tail(todo)
    /\ cur' = None
    /\ UNCHANGED <<task, jobs, inflight, lock, pc, reconciled, snap, cand, counted, running, reply, cancelOf, looks, staging>>

PassEnd ==
    /\ pc = "admit" /\ cur = None /\ todo = <<>>
    /\ pc' = "idle"
    /\ lock' = "free"
    /\ reconciled' = <<>>
    /\ counted' = {}
    /\ snap' = None
    /\ running' = 0
    /\ UNCHANGED <<task, campaign, jobs, inflight, todo, cur, cand, reply, cancelOf, looks, staging>>

-----------------------------------------------------------------------------
(* campaigns.cancel holds campaigns.lock(): record cancelling, scancel    *)
(* the recorded job ids of the active tasks whose job has not ended,      *)
(* record waiting tasks cancelled, then store.roll_up.  A scancel that    *)
(* fails is recorded, and Observe sends it again.                         *)
CancelBegin(c) ==
    /\ lock = "free"
    /\ campaign[c] # "done"
    /\ lock' = "cancel"
    /\ campaign' = [campaign EXCEPT ![c] = "cancelling"]
    /\ cancelOf' = c
    /\ UNCHANGED <<task, jobs, inflight, pc, todo, reconciled, cur, snap, cand, counted, running, reply, looks, staging>>

CancelEnd ==
    /\ lock = "cancel"
    /\ LET known == {t \in TasksOf(cancelOf) : task[t].state \in Active \ {"fetching"} /\ task[t].jobKnown}
           hit == {j \in jobs : j.status = "live" /\ j.task \in known /\ j.attempt = task[j.task].attempt}
           next == Fenced(cancelOf)
       IN /\ \E sent \in {hit, {}} :
                jobs' = (jobs \ sent) \cup {[j EXCEPT !.status = "ended"] : j \in sent}
          /\ task' = next
          /\ campaign' = [campaign EXCEPT ![cancelOf] = RolledUp(cancelOf, next)]
    /\ lock' = "free"
    /\ cancelOf' = None
    /\ UNCHANGED <<inflight, pc, todo, reconciled, cur, snap, cand, counted, running, reply, looks, staging>>

(* The controller process dies: the journal and Slurm stay; memory and    *)
(* the flock go.                                                          *)
Crash ==
    /\ lock # "free" \/ pc # "idle" \/ stagers # {}
    /\ lock' = "free"
    /\ pc' = "idle"
    /\ todo' = <<>>
    /\ reconciled' = <<>>
    /\ cur' = None
    /\ snap' = None
    /\ cand' = None
    /\ counted' = {}
    /\ running' = 0
    /\ reply' = None
    /\ cancelOf' = None
    /\ looks' = [t \in Tasks |-> NoLook]
    /\ stagers' = {}
    /\ inflight' \in IF pc = "script_ready" THEN {inflight, inflight \cup {<<cand, task[cand].attempt>>}} ELSE {inflight}
    /\ UNCHANGED <<task, campaign, jobs, staged, claims, writers>>

-----------------------------------------------------------------------------
(* A Stager (controller/staging.py).  It never takes campaigns.lock(): each *)
(* step is one journal transaction, or an effect on Unity.                *)
OutsideStaging == <<task, campaign, jobs, inflight, lock, pc, todo, reconciled, cur, snap, cand, counted, running, reply, cancelOf, looks>>

(* store.claim_staging, then slurm.stage starts to write.                 *)
UploadStart(c) ==
    /\ campaign[c] = "open" /\ ~staged[c] /\ c \notin claims
    /\ claims' = claims \cup {c}
    /\ stagers' = stagers \cup {c}
    /\ writers' = writers \cup {c}
    /\ UNCHANGED <<OutsideStaging, staged>>

(* A writer that outlived its Stager ends.                                *)
WriterEnds(c) ==
    /\ c \in writers /\ c \notin stagers
    /\ writers' = writers \ {c}
    /\ UNCHANGED <<OutsideStaging, staged, claims, stagers>>

(* slurm.stage returned, so its writers ended: store.record_staged records *)
(* the staging only for an open campaign, and releases the claim.         *)
UploadDone(c) ==
    /\ c \in stagers
    /\ staged' = [staged EXCEPT ![c] = campaign[c] = "open"]
    /\ claims' = claims \ {c}
    /\ stagers' = stagers \ {c}
    /\ writers' = writers \ {c}
    /\ UNCHANGED OutsideStaging

(* slurm.stage raised.  A remote writer can go on, and the claim stays.   *)
UploadFails(c) ==
    /\ c \in stagers
    /\ stagers' = stagers \ {c}
    /\ UNCHANGED <<OutsideStaging, staged, claims, writers>>

(* staging._recover, and the check after a failure: writers_stopped.      *)
Recover(c) ==
    /\ c \in claims /\ c \notin stagers
    /\ c \notin writers
    /\ claims' = claims \ {c}
    /\ UNCHANGED <<OutsideStaging, staged, stagers, writers>>

-----------------------------------------------------------------------------
(* Slurm: a job ends by itself; a lost sbatch reply can still create the  *)
(* job later, or never.  "infra" is an end that lets the task retry, so   *)
(* the last attempt has only "ended", which also stands for cancelled.    *)
JobEnds(j) ==
    /\ j.status = "live"
    /\ \E end \in {"ended"} \cup (IF j.attempt < MaxAttempts THEN {"infra"} ELSE {}) : jobs' = (jobs \ {j}) \cup {[j EXCEPT !.status = end]}
    /\ UNCHANGED <<task, campaign, inflight, memory>>

LateSbatch(p) ==
    /\ inflight' = inflight \ {p}
    /\ \/ jobs' = jobs \cup {[task |-> p[1], attempt |-> p[2], status |-> "live"]}
       \/ UNCHANGED jobs
    /\ UNCHANGED <<task, campaign, memory>>

Next ==
    \/ Look
    \/ PassStart
    \/ ReconcileBegin
    \/ \E t \in Tasks : Observe(t)
    \/ \E t \in Tasks : Withdraw(t)
    \/ \E t \in Tasks : CloseUncertain(t)
    \/ \E t \in Tasks : Resolve(t)
    \/ ReconcileEnd
    \/ ReconcileFails
    \/ AdmitStart
    \/ AdmitBegin
    \/ \E t \in Tasks : AdmitCancelWaiting(t)
    \/ \E t \in Tasks : Intent(t)
    \/ SendScript
    \/ Submit
    \/ RecordSubmission
    \/ RecordSubmissionFails
    \/ AdmitEnd
    \/ PassEnd
    \/ \E c \in Campaigns : CancelBegin(c)
    \/ CancelEnd
    \/ Crash
    \/ \E c \in Campaigns : UploadStart(c) \/ WriterEnds(c) \/ UploadDone(c) \/ UploadFails(c) \/ Recover(c)
    \/ \E j \in jobs : JobEnds(j)
    \/ \E p \in inflight : LateSbatch(p)

(* Every campaign finished and Slurm idle: nothing more happens.          *)
Finished ==
    /\ Unfinished = <<>> /\ lock = "free" /\ inflight = {} /\ claims = {} /\ writers = {}
    /\ \A j \in jobs : j.status # "live"
    /\ UNCHANGED vars

Spec == Init /\ [][Next \/ Finished]_vars

-----------------------------------------------------------------------------
TypeOK ==
    /\ \A t \in Tasks : task[t].state \in TaskStates /\ task[t].attempt \in 0..MaxAttempts
    /\ \A c \in Campaigns : campaign[c] \in {"open", "cancelling", "done"}
    /\ pc \in {"idle", "looked", "reconcile", "admit", "intent", "script_ready", "submitted"}
    /\ lock \in {"free", "worker", "cancel"}

(* Every Slurm job, and every sbatch that can still create one, belongs   *)
(* to an attempt whose intent the journal recorded first.                 *)
IntentBeforeSlurm ==
    /\ \A j \in jobs : j.attempt <= task[j.task].attempt
    /\ \A p \in inflight : p[2] <= task[p[1]].attempt

(* A live Slurm job, or an sbatch that can still create one that works,   *)
(* is the current attempt of a task that holds a slot: no task runs       *)
(* twice, and no Slurm work escapes the totals.                           *)
SlurmWorkCounted ==
    /\ \A j \in jobs : j.status = "live" => task[j.task].state \in InSlurm /\ task[j.task].attempt = j.attempt
    /\ \A p \in inflight : task[p[1]].state \in InSlurm /\ task[p[1]].attempt = p[2]

(* An ended job remains current until its result or failure is recorded. *)
SlurmResultCounted ==
    \A j \in jobs : j.status # "live" => task[j.task].state \in Active /\ task[j.task].attempt = j.attempt

(* The slots stay within the controller ceilings and each campaign's      *)
(* max_concurrent.                                                        *)
CapacityHeld ==
    /\ Cardinality(SlotTasks) <= MaxActive
    /\ SumOf(Gpus, SlotTasks) <= MaxGpus
    /\ \A c \in Campaigns : Cardinality(SlotTasks \cap TasksOf(c)) <= MaxConcurrent[c]

(* ... within each QOS job limit, counted by the QOS each job runs under, *)
QosLimitHeld ==
    \A q \in QosNames : Cardinality({t \in SlotTasks : EffectiveQos(t) = q}) <= QosJobLimit[q]

(* ... and within the account job limit, which covers every QOS.          *)
AccountLimitHeld ==
    Cardinality(SlotTasks) <= AccountJobLimit

(* After a cancel request is recorded, no task of that campaign records a *)
(* new submission intent.                                                 *)
CancelFence ==
    [][\A t \in Tasks : task'[t].attempt > task[t].attempt => campaign[CampaignOf[t]] = "open"]_vars

(* Whatever can still write on Unity stays counted and pinned.            *)
UploadCounted == writers \subseteq claims

(* No task is submitted before its source is on Unity, and no upload       *)
(* marks a campaign staged after its cancel.                              *)
StagedBeforeIntent == \A t \in Tasks : task[t].attempt > 0 => staged[CampaignOf[t]]
StagedWhileOpen ==
    [][\A c \in Campaigns : staged'[c] /\ ~staged[c] => campaign[c] = "open"]_vars
=============================================================================
