-------------------------- MODULE CampaignStorage ---------------------------
(***************************************************************************)
(* Campaign storage: publication of digest-addressed objects, the          *)
(* materializing reader, orphan cleanup, and legacy archive retirement,    *)
(* with process crashes.                                                   *)
(*                                                                         *)
(* Rule: a committed bundle reference never points at bytes that a crash   *)
(* can lose or that cleanup removed, and every campaign keeps a readable   *)
(* source: its legacy archive, or a committed bundle whose objects exist.  *)
(*                                                                         *)
(* One local lock (bundle_storage.lock) serializes import/publish/accept,  *)
(* cleanup, and retirement.  The reader is a Stager: it works without the  *)
(* lock and holds a staging claim (rdC), which only an open campaign can   *)
(* get and which retirement respects.  A crash releases the lock and the   *)
(* claim, and loses process memory and unsynced file bytes.  Durable       *)
(* state: files, bundle, legacy, terminal.  History (never reset, never    *)
(* read by actions' guards): readFailed, served, unlinked.                 *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Campaigns,
    Objects,
    Need,          \* campaign -> object digests its bundle references
    MaxPublish,    \* publish attempts per campaign
    MaxCrashes,
    MaxCleans,
    MaxReads

None == "none"
LegacySrc == "legacy"

VARIABLES
    files,       \* durable, verified object bytes (fsynced digest-addressed files)
    cached,      \* object bytes written but not fsynced: visible, lost on crash
    bundle,      \* journal (SQLite): campaign -> committed bundle reference
    legacy,      \* campaign -> "present" | "retired"
    terminal,    \* journal: campaign -> terminal state recorded
    lock,        \* bundle_storage.lock: "free" | "pub" | "clean" | "retire"
    pubC,        \* campaign under publication, or None
    pending,     \* objects the publisher still has to write
    rdC,         \* campaign that holds the staging claim of the reader, or None
    rdTodo,      \* sources the reader still has to copy into its scratch archive
    clPc,        \* cleanup: "idle" | "locked" | "scanned" | "selected"
    doomed,      \* objects cleanup chose to unlink
    rtC,         \* campaign under retirement, or None
    rtPc,        \* retirement: "idle" | "locked" | "verified"
    pubs, crashes, cleans, reads,   \* bounds
    readFailed,  \* history: a reader opened a source that was gone
    served,      \* history: campaigns a reader materialized from objects
    unlinked     \* history: objects cleanup removed

durable == <<files, bundle, legacy, terminal>>
memory  == <<lock, pubC, pending, rdC, rdTodo, clPc, doomed, rtC, rtPc>>
budget  == <<pubs, crashes, cleans, reads>>
history == <<readFailed, served, unlinked>>
vars == <<durable, cached, memory, budget, history>>

Visible == files \cup cached
Reachable == UNION {Need[c] : c \in {c \in Campaigns : bundle[c]}}

-----------------------------------------------------------------------------
Init ==
    /\ files = {} /\ cached = {}
    /\ bundle = [c \in Campaigns |-> FALSE]
    /\ legacy = [c \in Campaigns |-> "present"]
    /\ terminal = [c \in Campaigns |-> FALSE]
    /\ lock = "free" /\ pubC = None /\ pending = {}
    /\ rdC = None /\ rdTodo = {}
    /\ clPc = "idle" /\ doomed = {}
    /\ rtC = None /\ rtPc = "idle"
    /\ pubs = [c \in Campaigns |-> 0] /\ crashes = 0 /\ cleans = 0 /\ reads = 0
    /\ readFailed = FALSE /\ served = {} /\ unlinked = {}

(* Import/publish: under the lock, write each missing object, fsync, then *)
(* one SQLite commit adds the bundle reference.  Objects already durable   *)
(* and verified are reused (digest addressing), so campaigns share them.   *)
PubBegin(c) ==
    /\ lock = "free" /\ ~bundle[c] /\ legacy[c] = "present" /\ pubs[c] < MaxPublish
    /\ lock' = "pub" /\ pubC' = c /\ pending' = Need[c] \ files
    /\ pubs' = [pubs EXCEPT ![c] = @ + 1]
    /\ UNCHANGED <<durable, cached, rdC, rdTodo, clPc, doomed, rtC, rtPc, crashes, cleans, reads, history>>

PubWrite(o) ==
    /\ lock = "pub" /\ o \in pending
    /\ cached' = cached \cup {o} /\ pending' = pending \ {o}
    /\ UNCHANGED <<durable, lock, pubC, rdC, rdTodo, clPc, doomed, rtC, rtPc, budget, history>>

PubSync(o) ==
    /\ lock = "pub" /\ o \in cached
    /\ files' = files \cup {o} /\ cached' = cached \ {o}
    /\ UNCHANGED <<bundle, legacy, terminal, memory, budget, history>>

PubCommit ==
    /\ lock = "pub"
    /\ pending = {} /\ cached = {}
    /\ bundle' = [bundle EXCEPT ![pubC] = TRUE]
    /\ lock' = "free" /\ pubC' = None /\ pending' = {}
    /\ UNCHANGED <<files, legacy, terminal, cached, rdC, rdTodo, clPc, doomed, rtC, rtPc, budget, history>>

(* The campaign reaches a terminal state; the journal records it.         *)
Finish(c) ==
    /\ lock = "free" /\ ~terminal[c]
    /\ terminal' = [terminal EXCEPT ![c] = TRUE]
    /\ UNCHANGED <<files, bundle, legacy, cached, memory, budget, history>>

(* Materializing reader: claim an open campaign, then copy the committed  *)
(* bundle's canonical objects (or the legacy archive when no bundle is    *)
(* committed) into a private scratch archive.  ReadOne opens one source.  *)
(* A cancel can finish the campaign while the reader still works.         *)
ReadBegin(c) ==
    /\ rdC = None /\ ~terminal[c] /\ reads < MaxReads
    /\ rdC' = c /\ rdTodo' = IF bundle[c] THEN Need[c] ELSE {LegacySrc}
    /\ reads' = reads + 1
    /\ UNCHANGED <<durable, cached, lock, pubC, pending, clPc, doomed, rtC, rtPc, pubs, crashes, cleans, history>>

Opens(x) == IF x = LegacySrc THEN legacy[rdC] = "present" ELSE x \in Visible

ReadOne(x) ==
    /\ rdC # None /\ x \in rdTodo
    /\ readFailed' = (readFailed \/ ~Opens(x))
    /\ rdTodo' = rdTodo \ {x}
    /\ UNCHANGED <<durable, cached, lock, pubC, pending, rdC, clPc, doomed, rtC, rtPc, budget, served, unlinked>>

ReadEnd ==
    /\ rdC # None /\ rdTodo = {}
    /\ served' = IF bundle[rdC] /\ ~readFailed THEN served \cup {rdC} ELSE served
    /\ rdC' = None
    /\ UNCHANGED <<durable, cached, lock, pubC, pending, rdTodo, clPc, doomed, rtC, rtPc, budget, readFailed, unlinked>>

(* Orphan cleanup: take the lock, select reachability from committed      *)
(* bundles, then unlink what nothing references.                          *)
CleanBegin ==
    /\ lock = "free" /\ clPc = "idle" /\ cleans < MaxCleans
    /\ lock' = "clean" /\ clPc' = "locked" /\ cleans' = cleans + 1
    /\ UNCHANGED <<durable, cached, pubC, pending, rdC, rdTodo, doomed, rtC, rtPc, pubs, crashes, reads, history>>

CleanSelect ==
    /\ clPc = "locked"
    /\ doomed' = Visible \ Reachable /\ clPc' = "selected"
    /\ UNCHANGED <<durable, cached, lock, pubC, pending, rdC, rdTodo, rtC, rtPc, budget, history>>

CleanUnlink(o) ==
    /\ clPc = "selected" /\ lock = "clean" /\ o \in doomed
    /\ files' = files \ {o} /\ cached' = cached \ {o} /\ doomed' = doomed \ {o}
    /\ unlinked' = unlinked \cup {o}
    /\ UNCHANGED <<bundle, legacy, terminal, lock, pubC, pending, rdC, rdTodo, clPc, rtC, rtPc, budget, readFailed, served>>

CleanEnd ==
    /\ clPc = "selected" /\ lock = "clean" /\ doomed = {}
    /\ lock' = "free" /\ clPc' = "idle"
    /\ UNCHANGED <<durable, cached, pubC, pending, rdC, rdTodo, doomed, rtC, rtPc, budget, history>>

(* Legacy retirement: under the lock, re-read the journal and the staging *)
(* claims and freshly verify the bundle's objects; only then unlink the   *)
(* legacy archive.                                                        *)
RetireReady(c) == terminal[c] /\ rdC # c /\ bundle[c] /\ Need[c] \subseteq files

RetireBegin(c) ==
    /\ lock = "free" /\ rtC = None /\ legacy[c] = "present"
    /\ lock' = "retire" /\ rtC' = c /\ rtPc' = "locked"
    /\ UNCHANGED <<durable, cached, pubC, pending, rdC, rdTodo, clPc, doomed, budget, history>>

RetireVerify ==
    /\ rtPc = "locked" /\ RetireReady(rtC)
    /\ rtPc' = "verified"
    /\ UNCHANGED <<durable, cached, lock, pubC, pending, rdC, rdTodo, clPc, doomed, rtC, budget, history>>

RetireKeep ==
    /\ rtPc = "locked" /\ ~RetireReady(rtC)
    /\ lock' = "free" /\ rtC' = None /\ rtPc' = "idle"
    /\ UNCHANGED <<durable, cached, pubC, pending, rdC, rdTodo, clPc, doomed, budget, history>>

RetireUnlink ==
    /\ rtPc = "verified"
    /\ legacy' = [legacy EXCEPT ![rtC] = "retired"]
    /\ lock' = "free" /\ rtC' = None /\ rtPc' = "idle"
    /\ UNCHANGED <<files, bundle, terminal, cached, pubC, pending, rdC, rdTodo, clPc, doomed, budget, history>>

(* Process crash: the kernel drops the flock; memory and unsynced bytes   *)
(* are lost; files, the committed journal, and legacy archives remain.    *)
Crash ==
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ cached' = {}
    /\ lock' = "free" /\ pubC' = None /\ pending' = {}
    /\ rdC' = None /\ rdTodo' = {}
    /\ clPc' = "idle" /\ doomed' = {}
    /\ rtC' = None /\ rtPc' = "idle"
    /\ UNCHANGED <<durable, pubs, cleans, reads, history>>

Next ==
    \/ \E c \in Campaigns : PubBegin(c) \/ Finish(c) \/ ReadBegin(c) \/ RetireBegin(c)
    \/ \E o \in Objects : PubWrite(o) \/ PubSync(o) \/ CleanUnlink(o)
    \/ \E x \in Objects \cup {LegacySrc} : ReadOne(x)
    \/ PubCommit \/ ReadEnd
    \/ CleanBegin \/ CleanSelect \/ CleanEnd
    \/ RetireVerify \/ RetireKeep \/ RetireUnlink
    \/ Crash

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
    /\ files \subseteq Objects /\ cached \subseteq Objects /\ pending \subseteq Objects
    /\ bundle \in [Campaigns -> BOOLEAN] /\ terminal \in [Campaigns -> BOOLEAN]
    /\ legacy \in [Campaigns -> {"present", "retired"}]
    /\ lock \in {"free", "pub", "clean", "retire"}
    /\ clPc \in {"idle", "locked", "scanned", "selected"} /\ rtPc \in {"idle", "locked", "verified"}

(* A durable bundle reference protects the durable bytes it names.        *)
ReferenceProtected == \A c \in Campaigns : bundle[c] => Need[c] \subseteq files

(* Every campaign keeps a readable source that survives a crash.          *)
SourceKept == \A c \in Campaigns :
    legacy[c] = "present" \/ (bundle[c] /\ Need[c] \subseteq files)

(* Active or uncertain campaigns keep their legacy archive.               *)
LegacyKeptWhileActive == \A c \in Campaigns : legacy[c] = "retired" => terminal[c]

(* No reader opened a source that was gone (observed by ReadOne).         *)
ReadsComplete == ~readFailed

(* Reachability witnesses: checked as invariants that must FAIL, so TLC   *)
(* prints the shortest path to the good end state.                        *)
Finished == \A c \in Campaigns : bundle[c] /\ legacy[c] = "retired"
NotGood == ~(Finished /\ served # {} /\ files = Reachable /\ lock = "free")
NotGoodAfterCrash == ~(Finished /\ served # {} /\ unlinked # {} /\ crashes > 0
                       /\ files = Reachable /\ lock = "free")
=============================================================================
