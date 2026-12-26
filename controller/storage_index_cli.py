"""HTTP-only command line client for the Storage index (ADR 0014).

hpc-storage                       status from the index, one section for each quota pool
hpc-storage --pool NAME status    status of one pool only
hpc-storage ls PATH               what is inside an indexed folder (the path names its pool)
hpc-storage policy                show or edit managed storage limits and cleanup delays
hpc-storage scan                  start a fresh scan of the approved roots of every pool
hpc-storage reclaim               list unused controller source snapshots, for every pool
hpc-storage reclaim --apply       remove them on the cluster
hpc-storage --pool NAME reclaim   plan or apply for one pool; a controller that cannot scope to one pool is refused

A reclaim removes source snapshots only, never a result, and never without --apply.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.parse
from pathlib import Path

from controller.campaign_cli import request


def _one_pool(result, pool):
    """The report of one pool, taken from a status answer. None when the controller names no such pool."""
    indexed = (result.get("pools") or {}).get(pool)
    quota = result.get("quota_pools", {}).get(pool)
    if indexed and quota:
        return {**indexed, "quota_overview": quota, "summary": indexed["summary"] + quota["summary"]}
    return indexed or quota


def main(argv=None):
    parser = argparse.ArgumentParser(description="Storage index of the approved Unity roots, through the controller")
    parser.add_argument("--url", default=os.environ.get("UNITY_CONTROLLER", "http://127.0.0.1:8300"))
    parser.add_argument("--json", action="store_true", help="print the full JSON answer")
    parser.add_argument("--pool", help="limit status, ls, or reclaim to one quota pool")
    sub = parser.add_subparsers(dest="command")
    sub.add_parser("status")
    listing = sub.add_parser("ls")
    listing.add_argument("path")
    sub.add_parser("scan")
    policy = sub.add_parser("policy", help="show current limits or apply selected changes")
    policy.add_argument("--file", type=Path, help="apply an edited JSON policy or partial update")
    home = policy.add_mutually_exclusive_group()
    home.add_argument("--home-buffer-gb", type=int, help="reserve decimal GB instead of a percentage")
    home.add_argument("--home-buffer-percent", type=int, help="reserve a percentage instead of fixed bytes")
    policy.add_argument("--cache-grace-hours", type=int, dest="reclaim_grace_hours")
    policy.add_argument("--idle-seconds", type=int, dest="scratch_idle_seconds")
    policy.add_argument("--asset-idle-days", type=int,
                        help="move models, runtimes, images and datasets to Drive after this time without use")
    policy.add_argument("--retention-seconds", type=int, dest="result_retention_seconds")
    reclaim = sub.add_parser("reclaim")
    reclaim.add_argument("--apply", action="store_true", help="remove the listed snapshots")
    args = parser.parse_args(argv)
    try:
        if args.command in (None, "status"):
            result = request(args.url, "/api/v1/storage" + ("?" + urllib.parse.urlencode({"pool": args.pool}) if args.pool else ""))
            if args.pool:
                result = _one_pool(result, args.pool)
                if result is None:
                    print(f"the controller reports no storage pool named {args.pool}", file=sys.stderr)
                    return 1
        elif args.command == "ls":
            query = {"path": args.path, **({"pool": args.pool} if args.pool else {})}
            result = request(args.url, "/api/v1/storage?" + urllib.parse.urlencode(query))
            if args.pool and result.get("pool") != args.pool:
                print(f"{args.path} is not in storage pool {args.pool}", file=sys.stderr)
                return 1
        elif args.command == "policy":
            if args.pool:
                parser.error("policy applies to managed storage across pools")
            changes = {k: getattr(args, k) for k in ("reclaim_grace_hours", "scratch_idle_seconds",
                                                     "result_retention_seconds") if getattr(args, k) is not None}
            if args.asset_idle_days is not None:
                changes["asset_idle_seconds"] = args.asset_idle_days * 86400
            if args.home_buffer_gb is not None:
                changes.update(home_headroom_bytes=args.home_buffer_gb * 10**9, home_buffer_percent=0)
            if args.home_buffer_percent is not None:
                changes.update(home_headroom_bytes=0, home_buffer_percent=args.home_buffer_percent)
            if args.file:
                if changes:
                    parser.error("use a policy file or individual options")
                try:
                    changes = json.loads(args.file.read_text())
                except (OSError, ValueError) as exc:
                    parser.error(str(exc))
                if not isinstance(changes, dict) or not changes:
                    parser.error("expected a nonempty JSON policy object")
            route = "/api/v1/storage/policy"
            result = request(args.url, route, "PATCH", changes) if changes else request(args.url, route)
        elif args.command == "scan":
            result = request(args.url, "/api/v1/storage/scan", "POST", {})
        else:
            scope = {"pool": args.pool} if args.pool else {}
            if args.pool and args.apply:
                plan = request(args.url, "/api/v1/storage/reclaim", "POST", {"apply": False, **scope})
                if plan.get("pool") != args.pool:
                    print("this controller cannot limit a reclaim to one pool; nothing was removed", file=sys.stderr)
                    return 1
            result = request(args.url, "/api/v1/storage/reclaim", "POST", {"apply": args.apply, **scope})
            if args.pool and result.get("pool") != args.pool:
                print("this controller cannot limit a reclaim to one pool", file=sys.stderr)
                return 1
    except urllib.error.HTTPError as exc:
        print(exc.read().decode(errors="replace"), file=sys.stderr)
        return 1
    except OSError as exc:
        print(f"controller unavailable at {args.url}: {exc}", file=sys.stderr)
        return 1
    if args.json or "summary" not in result:
        print(json.dumps(result, indent=2, default=str))
    else:
        print("\n".join(result["summary"]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
