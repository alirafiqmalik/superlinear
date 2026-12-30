--------------------------- MODULE MCClusterLanes ---------------------------
(* Unity answers and Delta does not have to.  Each has two acceptances and *)
(* one Worker pass.  "same" is one campaign name for both clusters, and    *)
(* "shared" is one Model class for both.                                   *)
EXTENDS ClusterLanes

MCRequests == {"u1", "u2", "uPass", "d1", "d2", "dPass"}
MCAccepts == {"u1", "u2", "d1", "d2"}
MCLaneOf == [r \in MCRequests |-> IF r \in {"u1", "u2", "uPass"} THEN "unity" ELSE "delta"]
MCNameOf == [r \in MCAccepts |-> CASE r = "u2" -> "unity-only" [] r = "d2" -> "delta-only" [] OTHER -> "same"]
MCClassOf == [r \in MCAccepts |-> CASE r = "u1" -> "class-u" [] r = "d1" -> "class-d" [] OTHER -> "shared"]
MCLockOf == [c \in {"unity", "delta"} |-> c]
MCOneLock == [c \in {"unity", "delta"} |-> "one"]
MCAnswers == {"unity"}
=============================================================================
