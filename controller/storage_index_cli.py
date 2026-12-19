"""HTTP-only command line client for the Storage index (ADR 0014).

hpc-storage                 status from the index: quota, owned versus other users, classes, largest items
hpc-storage ls PATH         what is inside an indexed folder
hpc-storage scan            start a fresh scan of the owned roots
hpc-storage reclaim         list unused controller source snapshots
hpc-storage reclaim --apply remove them on the cluster
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.parse

from controller.campaign_cli import request


def main(argv=None):
    parser = argparse.ArgumentParser(description="Storage index of the owned Unity roots, through the controller")
    parser.add_argument("--url", default=os.environ.get("UNITY_CONTROLLER", "http://127.0.0.1:8300"))
    parser.add_argument("--json", action="store_true", help="print the full JSON answer")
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
            result = request(args.url, "/api/v1/storage")
        elif args.command == "ls":
            result = request(args.url, "/api/v1/storage?" + urllib.parse.urlencode({"path": args.path}))
        elif args.command == "scan":
            result = request(args.url, "/api/v1/storage/scan", "POST", {})
        else:
            result = request(args.url, "/api/v1/storage/reclaim", "POST", {"apply": args.apply})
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
