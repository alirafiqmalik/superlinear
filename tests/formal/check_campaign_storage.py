#!/usr/bin/env python3
"""Model-check campaign storage publication and cleanup (tests/formal/campaign_storage) with TLC.

Usage:
  python3 tests/formal/check_campaign_storage.py            # model, good cases, broken variants
  python3 tests/formal/check_campaign_storage.py --model    # the model only
  python3 tests/formal/check_campaign_storage.py --traces   # print every shortest trace
  python3 tests/formal/check_campaign_storage.py --keep DIR # keep TLC output and specs in DIR

Every check must end as expected: the model passes; each good case reaches its
end state (TLC reports its NotGood* witness invariant as broken, with the
shortest path); each broken variant breaks the rule named next to it. TLC runs
breadth-first on one worker, so each printed trace is a shortest one.

Bounds (MCCampaignStorage): campaigns c1 = {o1, o2} and c2 = {o2, o3} share
o2; 2 publish attempts per campaign, 2 crashes, 2 cleanup runs, 2 reader runs.

TLC and Java come from the same place as check_campaign_worker.py: the pinned
tla2tools.jar v1.7.4 (SHA-256 checked) or $TLA2TOOLS_JAR, and $JAVA or `java`.
"""

from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))
from check_campaign_worker import edited, tlc_jar  # noqa: E402

HERE = Path(__file__).resolve().parent / "campaign_storage"
RULES = ("ReferenceProtected", "SourceKept", "LegacyKeptWhileActive", "ReadsComplete")
SHOWN = ("files", "cached", "bundle", "legacy", "terminal", "lock", "doomed", "rdTodo", "readFailed")

# name, why, extra invariants, spec edits (old, new), invariants it must break
CHECKS = [
    ("model", "the chosen protocol", (), [], ()),
    ("good", "both campaigns publish, a reader materializes from objects, both legacy archives retire",
     ("NotGood",), [], ("NotGood",)),
    ("good-after-crash", "as good, after a crash mid-publish and cleanup of the orphan it left",
     ("NotGoodAfterCrash",), [], ("NotGoodAfterCrash",)),
    ("early-commit", "the bundle reference commits before its objects are written",
     (), [("    /\\ pending = {} /\\ cached = {}\n", "")], RULES),
    ("commit-before-fsync", "the bundle reference commits before the written objects are fsynced",
     (), [("pending = {} /\\ cached = {}", "pending = {}")], RULES),
    ("stale-cleanup-scan", "cleanup selects orphans before it takes the lock, then unlinks under it",
     (), [("    /\\ clPc = \"locked\"\n    /\\ doomed' = Visible \\ Reachable /\\ clPc' = \"selected\"",
           "    /\\ clPc = \"idle\" /\\ cleans < MaxCleans\n    /\\ doomed' = Visible \\ Reachable /\\ clPc' = \"scanned\""),
          ("lock = \"free\" /\\ clPc = \"idle\" /\\ cleans < MaxCleans\n    /\\ lock' = \"clean\" /\\ clPc' = \"locked\"",
           "lock = \"free\" /\\ clPc = \"scanned\" /\\ cleans < MaxCleans\n    /\\ lock' = \"clean\" /\\ clPc' = \"selected\"")],
     RULES),
    ("retire-without-replacement", "legacy retires with no committed, verified bundle",
     (), [("RetireReady(c) == terminal[c] /\\ bundle[c] /\\ Need[c] \\subseteq files", "RetireReady(c) == terminal[c]")],
     ("SourceKept",)),
    ("retire-active", "legacy retires before the journal records a terminal state",
     (), [("RetireReady(c) == terminal[c] /\\ bundle[c]", "RetireReady(c) == bundle[c]")],
     ("LegacyKeptWhileActive",)),
    ("reader-without-lock", "the materializing reader runs without campaigns.lock",
     (), [("    /\\ lock' = \"read\"\n", "    /\\ UNCHANGED lock\n"),
          ("    /\\ lock' = \"free\"\n    /\\ rdC' = None", "    /\\ UNCHANGED lock\n    /\\ rdC' = None")],
     ("ReadsComplete",)),
]


def trace(output):
    """The counterexample: numbered actions, then the shown variables that changed."""
    steps, previous = [], {}
    for number, action, body in re.findall(r"^State (\d+): <(.*?)>\n(.*?)(?=^\s*$)", output, re.M | re.S):
        values = dict(re.findall(r"^/\\ (\w+) = (.*?)(?=^/\\ |\Z)", body, re.M | re.S))
        values = {key: " ".join(value.split()) for key, value in values.items()}
        changed = {key: value for key, value in values.items() if previous.get(key) != value} if previous else {}
        steps.append(f"  {number}. {action.split(' line ')[0]}" + "".join(
            f"\n       {key} = {value}" for key, value in changed.items() if key in SHOWN))
        previous = values
    return "\n".join(steps)


def path(output):
    """The trace as one line of action names, without Init."""
    names = [action.split(" line ")[0] for action in re.findall(r"^State \d+: <(.*?)>", output, re.M)]
    return " > ".join(names[1:])


def run(java, jar, work, name, invariants, edits):
    directory = work / name
    directory.mkdir(parents=True)
    (directory / "CampaignStorage.tla").write_text(edited((HERE / "CampaignStorage.tla").read_text(), edits, name))
    shutil.copy(HERE / "MCCampaignStorage.tla", directory)
    config = (HERE / "MCCampaignStorage.cfg").read_text()
    if invariants:
        config += "INVARIANTS\n" + "".join(f"    {item}\n" for item in invariants)
    (directory / "MC.cfg").write_text(config)
    command = [java, "-XX:+UseParallelGC", "-cp", str(jar), "tlc2.TLC", "-workers", "1", "-deadlock", "-cleanup",
               "-metadir", str(directory / "states"), "-config", "MC.cfg", "MCCampaignStorage.tla"]
    result = subprocess.run(command, cwd=directory, capture_output=True, text=True)
    output = result.stdout + result.stderr
    (directory / "tlc.out").write_text(output)
    broken = re.findall(r"Invariant (\w+) is violated", output)
    states = re.findall(r"([\d,]+) distinct states found", output)
    passed = "Model checking completed. No error has been found." in output
    if not passed and not broken:
        sys.exit(f"{name}: TLC did not finish:\n{output[-3000:]}")
    return passed, broken, states[-1] if states else "?", output


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--model", action="store_true", help="check the model only")
    parser.add_argument("--traces", action="store_true", help="print every shortest trace with its changed variables")
    parser.add_argument("--keep", type=Path, help="keep specs and TLC output in this directory")
    args = parser.parse_args()
    java = os.environ.get("JAVA") or shutil.which("java")
    if not java:
        sys.exit("Java 11 or later is required (set $JAVA or put java on PATH)")
    jar = tlc_jar()
    work = args.keep or Path(tempfile.mkdtemp(prefix="campaign-storage-tlc-"))
    if args.keep:
        try:
            work.mkdir(parents=True)
        except FileExistsError:
            parser.error("--keep must be a new directory")
    failures = 0
    for name, why, invariants, edits, expected in CHECKS[:1] if args.model else CHECKS:
        passed, broken, states, output = run(java, jar, work, name, invariants, edits)
        if not expected:
            ok = passed
            verdict = f"holds over {states} distinct states" if passed else f"BROKEN: {', '.join(broken)}"
        else:
            ok = bool(broken) and set(broken) <= set(expected)
            steps = len(re.findall(r"^State \d+:", output, re.M)) - 1
            verdict = (f"{'reached' if name.startswith('good') else 'breaks ' + ', '.join(broken)} "
                       f"in {steps} steps") if ok else (
                "PASSED, so the model no longer sees this" if passed else f"breaks {', '.join(broken)}, expected {', '.join(expected)}")
        failures += not ok
        print(f"{'ok  ' if ok else 'FAIL'} {name}: {verdict}  [{why}]", flush=True)
        if broken:
            print(f"     shortest: {path(output)}")
            if args.traces or not ok:
                print(trace(output))
    if not args.keep:
        shutil.rmtree(work, ignore_errors=True)
    else:
        print(f"specs and TLC output: {work}")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
