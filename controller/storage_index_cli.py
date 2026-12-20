"""HTTP-only command line client for the Storage index (ADR 0014).

hpc-storage                       status from the index, one section for each quota pool
hpc-storage --pool NAME status    status of one pool only
hpc-storage ls PATH               what is inside an indexed folder (the path names its pool)
hpc-storage scan                  start a fresh scan of the approved roots of every pool
hpc-storage reclaim               list unused controller source snapshots, for every pool
hpc-storage reclaim --apply       remove them on the cluster
hpc-storage reclaim --pool NAME   plan or apply for one pool; a controller that cannot scope to one pool is refused

A reclaim removes source snapshots only, never a result, and never without --apply.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.parse

from controller.campaign_cli import request


def _one_pool(result, pool):
    """The report of one pool, taken from a status answer. None when the controller names no such pool."""
    pools = result.get("pools")
    return pools.get(pool) if isinstance(pools, dict) else None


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
        elif args.command == "scan":
            result = request(args.url, "/api/v1/storage/scan", "POST", {})
        else:
            scope = {"pool": args.pool} if args.pool else {}
            if args.pool and args.apply:
                # An older controller ignores the scope and would remove for every pool: plan first, and refuse unless it echoes the pool.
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
