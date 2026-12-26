---------------------------- MODULE ClusterLanes ----------------------------
(***************************************************************************)
(* The lanes of several clusters (controller/clusters.py).  CampaignWorker *)
(* is the model of one lane.  This model holds what the lanes share: the   *)
(* journal, the bundle lock, and nothing else.                             *)
(*                                                                         *)
(* Rule: one campaign name is accepted once, one Model class runs on one   *)
(* cluster, and a cluster that does not answer delays no other cluster.    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Requests,   \* acceptances, and other work under campaigns.lock (a Worker pass, a cancel)
    Accepts,    \* the requests that accept a campaign
    LaneOf,     \* request -> cluster
    NameOf,     \* acceptance -> campaign_id
    ClassOf,    \* acceptance -> model_class
    LockOf,     \* cluster -> its campaigns.lock file
    Answers     \* the clusters whose remote commands end

None == "none"

VARIABLES
    lock,       \* campaigns.lock file -> the request that holds it, or None
    bundles,    \* bundle_storage.lock: the acceptance that holds it, or None
    pc,         \* request -> "new" | "remote" | "ready" | "commit" | "done" | "refused"
    accepted    \* journal: the accepted requests, with their hardware locks

vars == <<lock, bundles, pc, accepted>>
Mine(r) == LockOf[LaneOf[r]]

(* campaigns._already_accepted: the name exists, or the lock text of the   *)
(* class names a different cluster.                                       *)
Conflict(r) ==
    \E a \in accepted : NameOf[a] = NameOf[r] \/ (ClassOf[a] = ClassOf[r] /\ LaneOf[a] # LaneOf[r])

Init ==
    /\ lock = [l \in {LockOf[c] : c \in {LaneOf[r] : r \in Requests}} |-> None]
    /\ bundles = None
    /\ pc = [r \in Requests |-> "new"]
    /\ accepted = {}

(* campaigns.lock(), then the first check of an acceptance.                *)
Start(r) ==
    /\ pc[r] = "new" /\ lock[Mine(r)] = None
    /\ IF r \in Accepts /\ Conflict(r)
         THEN pc' = [pc EXCEPT ![r] = "refused"] /\ UNCHANGED lock
         ELSE pc' = [pc EXCEPT ![r] = "remote"] /\ lock' = [lock EXCEPT ![Mine(r)] = r]
    /\ UNCHANGED <<bundles, accepted>>

(* The quota, lease, asset, or Slurm commands end.                         *)
Remote(r) ==
    /\ pc[r] = "remote"
    /\ IF r \in Accepts
         THEN pc' = [pc EXCEPT ![r] = "ready"] /\ UNCHANGED lock
         ELSE pc' = [pc EXCEPT ![r] = "done"] /\ lock' = [lock EXCEPT ![Mine(r)] = None]
    /\ UNCHANGED <<bundles, accepted>>

(* bundle_storage.lock().                                                  *)
Publish(r) ==
    /\ pc[r] = "ready" /\ bundles = None
    /\ bundles' = r
    /\ pc' = [pc EXCEPT ![r] = "commit"]
    /\ UNCHANGED <<lock, accepted>>

(* The second check, bundle_storage.publish, and store.accept.             *)
Commit(r) ==
    /\ pc[r] = "commit"
    /\ IF Conflict(r)
         THEN pc' = [pc EXCEPT ![r] = "refused"] /\ UNCHANGED accepted
         ELSE pc' = [pc EXCEPT ![r] = "done"] /\ accepted' = accepted \cup {r}
    /\ bundles' = None
    /\ lock' = [lock EXCEPT ![Mine(r)] = None]

Ended == \A r \in Requests : pc[r] \in {"done", "refused"}
Next == (\E r \in Requests : Start(r) \/ Remote(r) \/ Publish(r) \/ Commit(r)) \/ (Ended /\ UNCHANGED vars)

(* Local steps end.  Remote commands end only for a cluster that answers.  *)
Fairness ==
    /\ \A r \in Requests : WF_vars(Start(r)) /\ WF_vars(Publish(r)) /\ WF_vars(Commit(r))
    /\ \A r \in Requests : LaneOf[r] \in Answers => WF_vars(Remote(r))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
NameAcceptedOnce == \A a, b \in accepted : NameOf[a] = NameOf[b] => a = b
ClassOnOneCluster == \A a, b \in accepted : ClassOf[a] = ClassOf[b] => LaneOf[a] = LaneOf[b]

(* Each request for a cluster that answers ends, whatever the others do.   *)
OthersDoNotWait == \A r \in Requests : LaneOf[r] \in Answers => <>(pc[r] \in {"done", "refused"})
=============================================================================
