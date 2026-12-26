"""HTTP-only command line client for the portable campaign interface."""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path


def request(base, route, method="GET", payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(base.rstrip("/") + route, data=data, method=method, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=180) as response:
        return json.loads(response.read())


def main(argv=None):
    parser = argparse.ArgumentParser(description="Portable HPC campaigns through the controller HTTP interface")
    parser.add_argument("--url", default=os.environ.get("UNITY_CONTROLLER", os.environ.get("UNITY_CONTROLLER_URL", "http://127.0.0.1:8300")))
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("configure", "plan", "submit"):
        sub.add_parser(name).add_argument("file", type=Path, help="JSON declaration file")
    sub.add_parser("probe")
    listing = sub.add_parser("list")
    listing.add_argument("--limit", type=int)
    listing.add_argument("--after")
    listing.add_argument("--state")
    listing.add_argument("--task-state")
    results = sub.add_parser("project-results", help="list recorded managed attempts for one project")
    results.add_argument("project_id")
    results.add_argument("--limit", type=int, default=50)
    results.add_argument("--after", type=int, default=0)
    usage = sub.add_parser("usage", help="report job usage for a recorded bundle path")
    usage.add_argument("project_path")
    usage.add_argument("--days", type=int, default=14)
    usage.add_argument("--limit", type=int, default=50)
    usage.add_argument("--offset", type=int, default=0)
    sub.add_parser("unity-usage-report", help="fetch Unity's emailed GPU Usage Report")
    close = sub.add_parser("close-uncertain", help="close one uncertain attempt after checking Slurm")
    close.add_argument("campaign_id")
    close.add_argument("task_id")
    close.add_argument("attempt", type=int)
    close.add_argument("--operator", required=True)
    close.add_argument("--reason", required=True)
    for name in ("status", "queue", "cancel", "watch", "results"):
        command = sub.add_parser(name)
        command.add_argument("campaign_id")
        if name in ("watch", "results"):
            command.add_argument("--after", type=int, default=0)
        if name == "watch":
            command.add_argument("--interval", type=int, default=30)
    args = parser.parse_args(argv)
    routes = {"configure": ("/api/v1/backend", "PATCH"), "probe": ("/api/v1/backend/probe", "POST"), "plan": ("/api/v1/campaigns/plan", "POST"), "submit": ("/api/v1/campaigns", "POST"), "list": ("/api/v1/campaigns", "GET"),
              "unity-usage-report": ("/api/v1/usage/unity-report", "GET")}
    try:
        if args.command in routes:
            route, method = routes[args.command]
            if args.command == "list":
                query = {key: getattr(args, key) for key in ("limit", "after", "state", "task_state")
                         if getattr(args, key) is not None}
                if query:
                    route += "?" + urllib.parse.urlencode(query)
            payload = json.loads(args.file.read_text()) if hasattr(args, "file") else None
            result = request(args.url, route, method, payload)
        elif args.command == "project-results":
            query = urllib.parse.urlencode({key: getattr(args, key) for key in ("project_id", "after", "limit")})
            result = request(args.url, "/api/v1/results?" + query)
        elif args.command == "usage":
            query = urllib.parse.urlencode({key: getattr(args, key) for key in ("project_path", "days", "limit", "offset")})
            result = request(args.url, "/api/v1/usage/projects?" + query)
        else:
            base = "/api/v1/campaigns/" + urllib.parse.quote(args.campaign_id, safe="")
            if args.command == "watch":
                cursor = args.after
                while True:
                    campaign = request(args.url, base + "/state")["campaign"]
                    events = request(args.url, base + "/results?after=" + str(cursor))
                    for event in events["events"]:
                        print(json.dumps(event, sort_keys=True), flush=True)
                    cursor = events["next_cursor"]
                    if events["events"]:
                        continue
                    if campaign["state"] in ("completed", "failed", "cancelled"):
                        return 0 if campaign["state"] == "completed" else 1
                    time.sleep(max(15, args.interval))
            if args.command == "close-uncertain":
                payload = {key: getattr(args, key) for key in ("task_id", "attempt", "operator", "reason")}
                result = request(args.url, base + "/close-uncertain", "POST", payload)
            else:
                route = base
                if args.command in ("cancel", "queue"):
                    route += "/" + args.command
                elif args.command == "results":
                    route += "/results?after=" + str(args.after)
                result = request(args.url, route, "POST" if args.command == "cancel" else "GET")
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0
    except urllib.error.HTTPError as exc:
        print(exc.read().decode(), file=sys.stderr)
    except (OSError, ValueError, urllib.error.URLError) as exc:
        print(str(exc), file=sys.stderr)
    except KeyboardInterrupt:
        return 130
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
