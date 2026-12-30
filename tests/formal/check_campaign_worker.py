#!/usr/bin/env python3
"""Model-check the campaign Worker pass (tests/formal/campaign_worker) with TLC.

Usage:
  python3 tests/formal/check_campaign_worker.py            # model, findings, and broken variants
  python3 tests/formal/check_campaign_worker.py --model    # the model only
  python3 tests/formal/check_campaign_worker.py --keep DIR # keep TLC output and specs in the new directory DIR

Every check must end as expected: the model passes, and each broken variant
or recorded finding breaks the rule named next to it. A broken variant that
passes means the model can no longer see that bug.

TLC comes from $TLA2TOOLS_JAR, else a pinned tla2tools.jar (v1.7.4, checked by
SHA-256) cached under $XDG_CACHE_HOME/unity-hpc. Java 11 or later comes from
$JAVA, else `java` on PATH. The first run downloads the jar.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import re
import shutil
import subprocess
import sys
import tempfile
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent / "campaign_worker"
TLC_VERSION = "1.7.4"
TLC_URL = f"https://github.com/tlaplus/tlaplus/releases/download/v{TLC_VERSION}/tla2tools.jar"
TLC_SHA256 = "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"
CAPACITY = ("CapacityHeld", "QosLimitHeld", "AccountLimitHeld")

# A run that ends within a few thousand states spends its time in the JVM, not in TLC:
# the first compiler alone and one GC thread cut its CPU time by about two thirds.
# A run over hundreds of thousands of states needs the full compiler.
LARGE = ("-XX:+UseParallelGC",)
SMALL = ("-XX:+UseSerialGC", "-XX:TieredStopAtLevel=1")

CHECKS = [
    ("model", "the code's design", {}, [], ()),
    ("ad4db80-qos-rule",
     "finding at ad4db80: a task without qos counts under the candidate campaign's default QOS",
     {"QosRule": '"candidate-default"', "MaxActive": "3", "AccountJobLimit": "3"}, [], ("QosLimitHeld",)),
    ("ad4db80-account-rule",
     "finding at ad4db80: account job limits count only same-QOS tasks",
     {"AccountRule": '"same-qos"', "MaxActive": "3", "MaxGpus": "2", "QosJobLimit": "MCWideQosJobLimit"}, [],
     ("AccountLimitHeld",)),
    ("no-rebuild-after-error",
     "admission keeps its totals after record_submission raised",
     {}, [("    /\\ counted' = SlotTasks\n    /\\ todo' = Tail(todo)", "    /\\ UNCHANGED counted\n    /\\ todo' = Tail(todo)")],
     CAPACITY),
    ("count-accepted-only",
     "an uncertain submission does not join the totals",
     {}, [("counted' = IF next \\in Active THEN", "counted' = IF next = \"live\" THEN")], CAPACITY),
    ("retry-uncertain-blindly",
     "reconcile sends an uncertain task without a visible job back to waiting",
     {}, [("THEN /\\ task[t].state = \"submitting\"\n              /\\ task' = [task EXCEPT ![t].state = \"uncertain\"]",
           "THEN /\\ task[t].state \\in {\"submitting\", \"uncertain\"}\n"
           "              /\\ task' = [task EXCEPT ![t].state = IF task[t].state = \"uncertain\" THEN \"waiting\" ELSE \"uncertain\"]")],
     ("SlurmWorkCounted",)),
    ("retry-lost-reply",
     "a submission whose reply was lost goes back to waiting, as a full submit limit does",
     {}, [('[] reply = "lost" -> "uncertain"', '[] reply = "lost" -> "waiting"')], ("SlurmWorkCounted", "IntentBeforeSlurm")),
    ("reject-ended-job-without-receipt",
     "sbatch returns an error after the job ended and the controller records a refusal",
     {}, [("/\\ jobs' = jobs \\cup {NewJob(cand)} /\\ reply' = \"lost\" /\\ UNCHANGED inflight",
           "/\\ jobs' = jobs \\cup {[NewJob(cand) EXCEPT !.status = \"ended\"]} /\\ reply' = \"rejected\" /\\ UNCHANGED inflight")],
     ("SlurmResultCounted",)),
    ("retry-after-unconfirmed-script-send",
     "a connection lost while sending the script is treated as proof that sbatch did not run",
     {}, [('/\\ pc\' = "submitted" /\\ reply\' = "lost"\n', '/\\ pc\' = "submitted" /\\ reply\' = "waiting"\n')],
     ("SlurmWorkCounted", "IntentBeforeSlurm")),
    ("reject-without-start-marker",
     "a rejected attempt leaves a late job able to do work",
     {}, [("/\\ inflight' = inflight \\ {<<cand, task[cand].attempt>>}",
           "/\\ inflight' = inflight \\cup {<<cand, task[cand].attempt>>}")],
     ("SlurmWorkCounted",)),
    ("withdraw-without-start-marker",
     "the controller gives an uncertain attempt up, and a job that starts later still does its work",
     {}, [("             /\\ jobs' = jobs \\ mine\n             /\\ inflight' = inflight \\ {<<t, task[t].attempt>>}\n",
           "             /\\ UNCHANGED <<jobs, inflight>>\n")],
     ("SlurmWorkCounted",)),
    ("free-the-slot-of-a-cancelling-job",
     "a task whose job got scancel frees its slot before Slurm reports that the job ended",
     {}, [('InSlurm == Active \\ {"fetching"}', 'InSlurm == Active \\ {"fetching", "cancelling"}')],
     ("SlurmWorkCounted",)),
    ("submit-before-intent",
     "sbatch runs before the journal records the attempt",
     {}, [("    /\\ task' = [task EXCEPT ![t] = [state |-> \"submitting\", attempt |-> @.attempt + 1, jobKnown |-> FALSE]]\n",
           "    /\\ UNCHANGED task\n"),
          ("NewJob(t) == [task |-> t, attempt |-> task[t].attempt, status", "NewJob(t) == [task |-> t, attempt |-> task[t].attempt + 1, status"),
          ("/\\ inflight' = inflight \\cup {<<cand, task[cand].attempt>>}", "/\\ inflight' = inflight \\cup {<<cand, task[cand].attempt + 1>>}"),
          ('IF next = "waiting" THEN @ - 1 ELSE @]', 'IF next = "waiting" THEN @ ELSE @ + 1]')],
     ("IntentBeforeSlurm", "SlurmWorkCounted")),
    ("cancel-without-lock",
     "an HTTP cancel runs while the Worker pass holds campaigns.lock()",
     {}, [("CancelBegin(c) ==\n    /\\ lock = \"free\"", "CancelBegin(c) ==\n    /\\ cancelOf = None"),
          ("    /\\ lock' = \"cancel\"\n", "    /\\ UNCHANGED lock\n"),
          ("CancelEnd ==\n    /\\ lock = \"cancel\"", "CancelEnd ==\n    /\\ cancelOf # None"),
          ("    /\\ lock' = \"free\"\n    /\\ cancelOf' = None\n    /\\ UNCHANGED <<inflight,", "    /\\ cancelOf' = None\n    /\\ UNCHANGED <<lock, inflight,"),
          ("Crash ==\n    /\\ lock # \"free\"", "Crash ==\n    /\\ (lock # \"free\" \\/ cancelOf # None)")],
     ("CancelFence",)),
    ("cancel-marks-active-done",
     "a cancel request records an active task cancelled before Slurm ends its job",
     {}, [("IF CampaignOf[t] = c /\\ task[t].state = \"waiting\"", "IF CampaignOf[t] = c /\\ task[t].state # \"done\"")],
     ("SlurmWorkCounted",)),
    ("submit-before-staged",
     "admission submits a task of a campaign whose upload has not ended",
     {}, [("    /\\ staged[cur]\n", "")], ("StagedBeforeIntent",)),
    ("staged-after-cancel",
     "an upload that ends after a cancel still marks its campaign staged",
     {}, [('![c] = campaign[c] = "open"]', "![c] = TRUE]")], ("StagedWhileOpen",)),
    ("release-failed-upload",
     "a failed upload releases its claim while a remote writer can go on",
     {}, [("    /\\ UNCHANGED <<OutsideStaging, staged, claims, writers>>", "    /\\ claims' = claims \\ {c}\n    /\\ UNCHANGED <<OutsideStaging, staged, writers>>")],
     ("UploadCounted",)),
    ("recover-while-writing",
     "recovery releases a claim without a check of its writers",
     {}, [("    /\\ c \\notin writers\n    /\\ claims'", "    /\\ claims'")], ("UploadCounted",)),
]

# What the lanes of two clusters share (ClusterLanes.tla). Each lane by itself is the model above.
LANE_CHECKS = [
    ("lanes", "one lock for each cluster, one journal", {}, [], ()),
    ("one-lock-for-all-clusters",
     "work for a cluster that does not answer holds the lock of every cluster",
     {"LockOf": "MCOneLock"}, [], ("OthersDoNotWait",)),
    ("accept-without-second-check",
     "an acceptance commits with only the check from before its remote commands",
     {}, [("    /\\ IF Conflict(r)\n", "    /\\ IF FALSE\n")], ("NameAcceptedOnce", "ClassOnOneCluster")),
    ("remote-under-bundle-lock",
     "an acceptance runs its remote commands while it holds the bundle lock",
     {}, [("ELSE pc' = [pc EXCEPT ![r] = \"remote\"] /\\ lock'", "ELSE pc' = [pc EXCEPT ![r] = IF r \\in Accepts THEN \"ready\" ELSE \"remote\"] /\\ lock'"),
          ("THEN pc' = [pc EXCEPT ![r] = \"ready\"] /\\ UNCHANGED lock", "THEN pc' = [pc EXCEPT ![r] = \"commit\"] /\\ UNCHANGED lock"),
          ("    /\\ bundles' = r\n    /\\ pc' = [pc EXCEPT ![r] = \"commit\"]", "    /\\ bundles' = r\n    /\\ pc' = [pc EXCEPT ![r] = \"remote\"]")],
     ("OthersDoNotWait",)),
]


def tlc_jar():
    if os.environ.get("TLA2TOOLS_JAR"):
        return Path(os.environ["TLA2TOOLS_JAR"])
    cache = Path(os.environ.get("XDG_CACHE_HOME", Path.home() / ".cache")) / "unity-hpc"
    jar = cache / f"tla2tools-{TLC_VERSION}.jar"
    if not jar.exists() or hashlib.sha256(jar.read_bytes()).hexdigest() != TLC_SHA256:
        cache.mkdir(parents=True, exist_ok=True)
        print(f"downloading TLC {TLC_VERSION} ...", flush=True)
        data = urllib.request.urlopen(TLC_URL, timeout=120).read()
        if hashlib.sha256(data).hexdigest() != TLC_SHA256:
            sys.exit("tla2tools.jar checksum mismatch; refusing to run it")
        # Both runners can download at the same time, so each writes its own partial file.
        partial = jar.with_suffix(f".{os.getpid()}.part")
        partial.write_bytes(data)
        partial.replace(jar)
    return jar


def work_directory(parser, keep, prefix):
    """The directory for specs and TLC output: a temporary one, or a new one that the caller keeps."""
    if not keep:
        return Path(tempfile.mkdtemp(prefix=prefix))
    try:
        keep.mkdir(parents=True)
    except FileExistsError:
        parser.error("--keep must be a new directory")
    return keep.resolve()


def edited(text, edits, name):
    for old, new in edits:
        if text.count(old) != 1:
            sys.exit(f"{name}: spec edit target occurs {text.count(old)} times, expected once:\n{old}")
        text = text.replace(old, new)
    return text


def configured(text, changes, name):
    for key, value in changes.items():
        pattern = re.compile(rf"^(\s+{key}\s*(?:=|<-)\s*).*$", re.M)
        if len(pattern.findall(text)) != 1:
            sys.exit(f"{name}: config has no single {key} line")
        text = pattern.sub(lambda m: m.group(1) + value, text)
    return text


def trace(output):
    """The counterexample as numbered steps: the action, then the variables that changed."""
    steps, previous = [], {}
    for number, action, body in re.findall(r"^State (\d+): <(.*?)>\n(.*?)(?=^\s*$)", output, re.M | re.S):
        values = dict(re.findall(r"^/\\ (\w+) = (.*?)(?=^/\\ |\Z)", body, re.M | re.S))
        values = {key: " ".join(value.split()) for key, value in values.items()}
        changed = {key: value for key, value in values.items() if previous.get(key) != value} if previous else {}
        name = action.split(" line ")[0]
        steps.append(f"  {number}. {name}" + "".join(f"\n       {key} = {value}" for key, value in changed.items()
                                                       if key in ("task", "campaign", "jobs", "inflight", "counted")))
        previous = values
    return "\n".join(steps)


def violated(output, config):
    """The names of the rules that TLC reports as broken.

    TLC names a broken invariant or action property. For a broken liveness property, TLC 1.7.4
    prints only "Temporal properties were violated.", so the name comes from the config. With more
    than one declared property the result names all of them, which no check expects.
    """
    broken = re.findall(r"(?:Invariant|[Pp]roperty) (\w+) is violated", output)
    if "Temporal properties were violated" in output:
        sections = re.findall(r"^PROPERT(?:Y|IES)\b(.*?)(?=^\S|\Z)", re.sub(r"\\\*.*", "", config), re.M | re.S)
        broken.append(" or ".join(" ".join(sections).split()))
    return broken


def run(java, jar, work, name, changes, edits, workers=1, module="CampaignWorker", jvm=SMALL):
    """One TLC run. TLC unpacks its standard modules into java.io.tmpdir, so parallel runs need separate ones."""
    directory = work / name
    directory.mkdir(parents=True)
    spec = edited((HERE / f"{module}.tla").read_text(), edits, name)
    (directory / f"{module}.tla").write_text(spec)
    shutil.copy(HERE / f"MC{module}.tla", directory)
    config = configured((HERE / f"MC{module}.cfg").read_text(), changes, name)
    (directory / "MC.cfg").write_text(config)
    command = [java, *jvm, f"-Djava.io.tmpdir={directory}", "-cp", str(jar), "tlc2.TLC", "-workers", str(workers),
               "-cleanup", "-metadir", str(directory / "states"), "-config", "MC.cfg", f"MC{module}.tla"]
    result = subprocess.run(command, cwd=directory, capture_output=True, text=True)
    output = result.stdout + result.stderr
    (directory / "tlc.out").write_text(output)
    broken = violated(output, config)
    states = re.findall(r"([\d,]+) distinct states found", output)
    passed = "Model checking completed. No error has been found." in output
    if not passed and not broken:
        sys.exit(f"{name}: TLC did not finish:\n{output[-3000:]}")
    return passed, broken, states[-1] if states else "?", output


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--model", action="store_true", help="check the model only")
    parser.add_argument("--keep", type=Path, help="keep specs and TLC output in this new directory")
    args = parser.parse_args()
    java = os.environ.get("JAVA") or shutil.which("java")
    if not java:
        sys.exit("Java 11 or later is required (set $JAVA or put java on PATH)")
    jar = tlc_jar()
    work = work_directory(parser, args.keep, "campaign-worker-tlc-")
    failures = 0
    cores = os.cpu_count() or 1
    variants, lanes = ([], LANE_CHECKS[:1]) if args.model else (CHECKS[1:], LANE_CHECKS)
    model = run(java, jar, work, *CHECKS[0][:1], *CHECKS[0][2:4], cores, jvm=LARGE)
    with ThreadPoolExecutor(cores) as pool:
        # One TLC worker each: the shortest counterexample, and a core for every other check.
        results = [model, *pool.map(lambda check: run(java, jar, work, check[0], *check[2:4]), variants),
                   *pool.map(lambda check: run(java, jar, work, check[0], *check[2:4], module="ClusterLanes"), lanes)]
    for (name, why, _, _, expected), (passed, broken, states, output) in zip([CHECKS[0], *variants, *lanes], results):
        if not expected:
            ok = passed
            verdict = f"holds over {states} distinct states" if passed else f"BROKEN: {', '.join(broken)}"
        else:
            ok = bool(broken) and set(broken) <= set(expected)
            verdict = f"breaks {', '.join(broken)} as expected" if ok else (
                "PASSED, so the model no longer sees this bug" if passed else f"breaks {', '.join(broken)}, expected {', '.join(expected)}")
        failures += not ok
        print(f"{'ok  ' if ok else 'FAIL'} {name}: {verdict}  [{why}]", flush=True)
        if broken and (not ok or os.environ.get("CAMPAIGN_WORKER_TRACES")):
            print(trace(output))
    if not args.keep:
        shutil.rmtree(work, ignore_errors=True)
    else:
        print(f"specs and TLC output: {work}")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
