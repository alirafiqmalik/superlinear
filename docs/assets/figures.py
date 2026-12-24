#!/usr/bin/env python3
"""Draw every documentation figure as one SVG file that follows the light or dark theme.

Usage:
  python3 docs/assets/figures.py           # write the SVG files
  python3 docs/assets/figures.py --check   # exit 1 when a file differs from this script and figures.json

Measured numbers live in figures.json with their date and source. The script
refuses a figure with clipped text, overlapping text, or text contrast below 4.5.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from datetime import datetime
from html import escape
from pathlib import Path

HERE = Path(__file__).resolve().parent
WIDTH, MARGIN = 760, 24
FONT = "ui-sans-serif,system-ui,-apple-system,'Segoe UI','Noto Sans',Helvetica,Arial,sans-serif"

LIGHT = {"surface": "#ffffff", "panel": "#f6f6f6", "track": "#ececec", "edge": "#d9d9d9", "grid": "#ebebeb",
         "ink": "#191919", "muted": "#626262", "line": "#8a8a8a", "blue": "#2370cd", "orange": "#f47230",
         "aqua": "#00b894", "gray": "#a3a3a3", "red": "#cf3031", "good": "#e8f8f4", "bad": "#fdeeee", "onblue": "#ffffff", "onfill": "#191919"}
DARK = {"surface": "#0d0d0d", "panel": "#181818", "track": "#1c1c1c", "edge": "#303030", "grid": "#242424",
        "ink": "#f2f2f2", "muted": "#a0a0a0", "line": "#7c7c7c", "blue": "#338ced", "orange": "#e76624",
        "aqua": "#00a888", "gray": "#8c8c8c", "red": "#f0595a", "good": "#0a201c", "bad": "#291314", "onblue": "#0d0d0d", "onfill": "#0d0d0d"}

TEXT = {"title": (15, 600, "ink"), "head": (13, 600, "ink"), "body": (12, 400, "ink"), "note": (12, 400, "muted"),
        "value": (12.5, 600, "ink"), "onblue": (12, 600, "onblue"), "onfill": (12, 600, "onfill")}
PANELS = {"plain": ("panel", "edge", 1), "good": ("good", "aqua", 1.5), "bad": ("bad", "red", 1.5), "open": ("surface", "edge", 1)}
FILLS = ("blue", "orange", "aqua", "gray", "track", "red")


def _rules(theme):
    rules = [f".bg{{fill:{theme['surface']};stroke:{theme['edge']}}}", f".grid{{stroke:{theme['grid']}}}",
             f".line{{stroke:{theme['line']}}}", f".line-red{{stroke:{theme['red']}}}", f".mark{{stroke:{theme['ink']}}}",
             f".tip{{fill:{theme['line']}}}", f".tip-red{{fill:{theme['red']}}}", f".buffer{{stroke:{theme['line']}}}"]
    rules += [f".t-{name}{{fill:{theme[ink]}}}" for name, (_, _, ink) in TEXT.items()]
    rules += [f".p-{name}{{fill:{theme[fill]};stroke:{theme[edge]}}}" for name, (fill, edge, _) in PANELS.items()]
    return "".join(rules + [f".f-{name}{{fill:{theme[name]}}}" for name in FILLS])


SHAPES = (f"text{{font-family:{FONT}}}.grid{{stroke-width:1}}.line,.line-red{{fill:none;stroke-width:1.5}}.line-red{{stroke-width:2}}"
          ".mark{stroke-width:2.5}.buffer{fill:none;stroke-dasharray:4 3}"
          + "".join(f".t-{name}{{font-size:{size}px;font-weight:{weight}}}" for name, (size, weight, _) in TEXT.items())
          + "".join(f".p-{name}{{stroke-width:{width}}}" for name, (_, _, width) in PANELS.items()))


def text_width(value, kind="body"):
    """An upper estimate for the common system fonts."""
    size, weight, _ = TEXT[kind]
    units = sum(.32 if c in "iljI.,:;'|!()[] ft·" else .92 if c in "mwMW%@" else .7 if c.isupper() else .6 for c in value)
    return units * size * (1.05 if weight > 400 else 1)


def contrast(one, two):
    def luminance(color):
        channels = [int(color[i:i + 2], 16) / 255 for i in (1, 3, 5)]
        linear = [c / 12.92 if c <= .04045 else ((c + .055) / 1.055) ** 2.4 for c in channels]
        return .2126 * linear[0] + .7152 * linear[1] + .0722 * linear[2]
    high, low = sorted((luminance(one), luminance(two)), reverse=True)
    return (high + .05) / (low + .05)


class Figure:
    def __init__(self, title, source, description):
        self.title, self.description, self.parts, self.texts = title, description, [], []
        self.text(MARGIN, 32, title, "title")
        if source:
            self.text(WIDTH - MARGIN, 32, source, "note", "end")

    def add(self, markup):
        self.parts.append(markup)

    def text(self, x, y, value, kind="body", anchor="start", on="surface"):
        width, size = text_width(value, kind), TEXT[kind][0]
        left = x - {"start": 0, "middle": width / 2, "end": width}[anchor]
        self.texts.append((left, y - size * .8, left + width, y + size * .25, value))
        for theme in (LIGHT, DARK):
            ratio = contrast(theme[TEXT[kind][2]], theme[on])
            if ratio < 4.5:
                raise ValueError(f"{self.title}: {value!r} has contrast {ratio:.2f} on {on}")
        place = "" if anchor == "start" else f' text-anchor="{anchor}"'
        self.add(f'<text class="t-{kind}" x="{x:g}" y="{y:g}"{place}>{escape(value)}</text>')

    def box(self, x, y, width, height, title, *notes, panel="plain"):
        for value, kind in ((title, "head"), *((note, "note") for note in notes)):
            if text_width(value, kind) > width - 8:
                raise ValueError(f"{self.title}: {value!r} is wider than its box")
        self.add(f'<rect class="p-{panel}" x="{x:g}" y="{y:g}" width="{width:g}" height="{height:g}" rx="7"/>')
        top = y + height / 2 - len(notes) * 8 + 4.5
        self.text(x + width / 2, top, title, "head", "middle", PANELS[panel][0])
        for index, note in enumerate(notes, 1):
            self.text(x + width / 2, top + index * 16, note, "note", "middle", PANELS[panel][0])

    def arrow(self, path, red=False):
        kind = "-red" if red else ""
        self.add(f'<path class="line{kind}" d="{path}" marker-end="url(#tip{kind})"/>')

    def bar(self, x, y, width, height, fill, label=""):
        self.add(f'<rect class="f-{fill}" x="{x:.1f}" y="{y:g}" width="{max(width, 2):.1f}" height="{height:g}" rx="3"/>')
        if label and text_width(label, "onfill") <= width - 8:
            self.text(round(x + width / 2, 1), y + height / 2 + 4.3, label, "onblue" if fill == "blue" else "onfill", "middle", fill)

    def legend(self, y, entries, x=MARGIN):
        for fill, label in entries:
            self.add(f'<rect class="f-{fill}" x="{x:g}" y="{y - 10:g}" width="11" height="11" rx="2.5"/>')
            self.text(x + 18, y, label, "note")
            x += 18 + text_width(label, "note") + 20

    def axis(self, x_of, ticks, top, bottom):
        for value, label in ticks:
            self.add(f'<line class="grid" x1="{x_of(value):.1f}" x2="{x_of(value):.1f}" y1="{top:g}" y2="{bottom:g}"/>')
            self.text(round(x_of(value), 1), bottom + 17, label, "note", "middle")

    def svg(self, height):
        for index, (left, top, right, bottom, value) in enumerate(self.texts):
            if left < 6 or right > WIDTH - 6 or top < 6 or bottom > height - 6:
                raise ValueError(f"{self.title}: {value!r} is outside the figure")
            for other in self.texts[index + 1:]:
                if left < other[2] and other[0] < right and top < other[3] and other[1] < bottom:
                    raise ValueError(f"{self.title}: {value!r} overlaps {other[4]!r}")
        tips = "".join(f'<marker id="tip{kind}" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" '
                       f'markerUnits="userSpaceOnUse" orient="auto"><path class="tip{kind}" d="M0 0L10 5L0 10z"/></marker>' for kind in ("", "-red"))
        return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {height}" width="{WIDTH}" height="{height}" role="img" '
                f'aria-labelledby="title desc"><title id="title">{escape(self.title)}</title><desc id="desc">{escape(self.description)}</desc>'
                f"<style>{SHAPES}{_rules(LIGHT)}@media(prefers-color-scheme:dark){{{_rules(DARK)}}}</style><defs>{tips}</defs>"
                f'<rect class="bg" x=".5" y=".5" width="{WIDTH - 1}" height="{height - 1}" rx="10"/>\n' + "\n".join(self.parts) + "\n</svg>\n")


def _seconds(start, end):
    return (datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds()


def _duration(seconds):
    minutes = round(seconds / 60)
    if seconds < 90:
        return f"{seconds:.0f} s"
    return f"{minutes} min" if minutes < 60 else f"{minutes // 60} h {minutes % 60} min"


def upload_timing(data):
    left, right = 132, WIDTH - MARGIN
    span = 75 * 60
    figure = Figure(data["title"], data["source"],
                    "Before: three campaigns take 71 minutes and staging takes most of it. After: three campaigns take 10 minutes.")
    figure.legend(58, [("blue", "stage source and assets"), ("orange", "Slurm queue"), ("aqua", "job runs"), ("gray", "collect results")])
    top = 84
    for part in (data["before"], data["after"]):
        runs = part["campaigns"]
        x_of = lambda at: left + (right - left) * _seconds(part["from"], at) / span
        total = _seconds(runs[0]["accepted"], runs[-1]["finished"])
        figure.text(MARGIN, top + 6, f"{part['label']}: {_duration(total)}", "head")
        for minute in range(0, 75, 10):
            x = left + (right - left) * minute * 60 / span
            figure.add(f'<line class="grid" x1="{x:.1f}" x2="{x:.1f}" y1="{top + 16}" y2="{top + 110}"/>')
        for index, run in enumerate(runs):
            y = top + 24 + index * 28
            figure.text(left - 12, y + 14, f"Campaign {index + 1}", "body", "end")
            marks = [run[key] for key in ("accepted", "staged", "start", "end", "finished")]
            for fill, start, end in zip(("blue", "orange", "aqua", "gray"), marks, marks[1:]):
                x = x_of(start)
                figure.bar(x, y, x_of(end) - x - 1, 20, fill, _duration(_seconds(start, end)) if fill == "blue" else "")
        top += 128
    for minute in range(0, 75, 10):
        figure.text(round(left + (right - left) * minute * 60 / span, 1), top + 2, f"{minute} min" if minute else "0", "note", "middle")
    return figure.svg(top + 22)


def phase_times(data):
    left, right, span = 150, WIDTH - MARGIN, data["minutes"] * 60
    x_of = lambda seconds: left + (right - left) * min(seconds, span) / span
    figure = Figure(data["title"], data["source"], "On 18 December a job completed in 33 minutes. On 22 December staging alone took 38 minutes.")
    figure.legend(58, [("blue", "stage source and assets"), ("orange", "Slurm queue"), ("aqua", "job runs"), ("gray", "collect results")])
    figure.axis(lambda minute: x_of(minute * 60), [(m, f"{m} min" if m else "0") for m in range(0, data["minutes"], 10)], 74, 160)
    for index, job in enumerate(data["jobs"]):
        y = 82 + index * 40
        figure.text(left - 12, y + 9, job["label"], "head", "end")
        figure.text(left - 12, y + 24, job["note"], "note", "end")
        marks = [job[key] for key in ("accepted", "staged", "start", "end", "finished", "cancelled") if key in job]
        for fill, start, end in zip(("blue", "orange", "aqua", "gray"), marks, marks[1:]):
            x, stop = x_of(_seconds(marks[0], start)), x_of(_seconds(marks[0], end))
            figure.bar(x, y, stop - x - 1, 24, fill, _duration(_seconds(start, end)))
        if "finished" in job:
            figure.text(round(x_of(_seconds(marks[0], marks[-1])) + 8, 1), y + 16, "completed", "value")
    return figure.svg(192)


def start_estimates(data):
    left, right = 196, WIDTH - 130
    longest = max(row["minutes"] for group in data["groups"] for row in group["rows"])
    x_of = lambda minutes: left + (right - left) * math.log10(1 + minutes) / math.log10(1 + longest)
    figure = Figure(data["title"], data["source"], "A request that accepts any 24 GB GPU starts much sooner than a request for one GPU model.")
    figure.legend(58, [("blue", "normal QOS"), ("aqua", "short QOS: 4 hours at most, one job at a time")])
    y, bottom = 82, 92 + sum(24 + 26 * len(group["rows"]) for group in data["groups"])
    figure.axis(x_of, [(0, "now"), (10, "10 min"), (60, "1 h"), (360, "6 h"), (1440, "1 day")], 74, bottom)
    for group in data["groups"]:
        figure.text(MARGIN, y + 8, group["label"], "head")
        y += 24
        for row in group["rows"]:
            x = x_of(row["minutes"])
            figure.text(left - 14, y + 9, f"{row['label']}, {row['qos']}", "body", "end")
            figure.add(f'<line class="line" x1="{left}" x2="{x:.1f}" y1="{y + 5}" y2="{y + 5}"/>')
            figure.add(f'<circle class="f-{"blue" if row["qos"] == "normal" else "aqua"}" cx="{x:.1f}" cy="{y + 5}" r="6.5"/>')
            figure.text(round(x + 14, 1), y + 9, _duration(row["minutes"] * 60) if row["minutes"] else "immediately", "value")
            y += 26
    return figure.svg(bottom + 34)


def home_quota(data):
    total, inner = data["total_bytes"], WIDTH - 2 * MARGIN
    gib = lambda size: f"{size / 2 ** 30:.1f} GiB"
    used = sum(part["bytes"] for part in data["parts"])
    room = total - used - data["buffer_bytes"]
    figure = Figure(data["title"], data["source"], f"Assets use {gib(data['parts'][0]['bytes'])}. {gib(data['buffer_bytes'])} stays free. {gib(room)} is available for new files.")
    x, y = MARGIN, 50
    figure.add(f'<rect class="f-track" x="{MARGIN}" y="{y}" width="{inner}" height="28" rx="5"/>')
    for part in data["parts"]:
        width = inner * part["bytes"] / total
        figure.bar(x, y, width - 2, 28, part["fill"])
        x += width
    start = WIDTH - MARGIN - inner * data["buffer_bytes"] / total
    figure.add(f'<rect class="buffer" x="{start:.1f}" y="{y + .5}" width="{WIDTH - MARGIN - start - .5:.1f}" height="27" rx="5"/>')
    rows = [*((part["fill"], part["label"], part["bytes"]) for part in data["parts"]),
            ("track", "Buffer that must stay free", data["buffer_bytes"]), ("track", "Available for the next asset or result", room)]
    for index, (fill, label, size) in enumerate(rows):
        line = 108 + index * 24
        figure.add(f'<rect class="f-{fill}" x="{MARGIN}" y="{line - 10}" width="11" height="11" rx="2.5"/>')
        if "Buffer" in label:
            figure.add(f'<rect class="buffer" x="{MARGIN + .5}" y="{line - 9.5}" width="10" height="10" rx="2.5"/>')
        figure.text(MARGIN + 20, line, label, "body")
        figure.text(WIDTH - MARGIN, line, gib(size), "value", "end")
    return figure.svg(108 + 24 * len(rows))


def asset_lifetime(_):
    figure = Figure("Where files stay on Unity, and for how long", "",
                    "Assets stay in the home root, or in the PI root when home is full, and move to Drive after the idle time. Results leave after each attempt.")
    figure.text(MARGIN, 64, "Assets: read many times", "head")
    figure.box(24, 118, 132, 56, "Asset", "model, runtime,", "image, dataset")
    figure.box(204, 118, 132, 56, "Room in home?", "buffer stays free")
    figure.box(400, 80, 150, 50, "Home root", "jobs read it directly", panel="good")
    figure.box(400, 162, 150, 50, "PI root", "jobs read it directly", panel="good")
    figure.box(628, 118, 108, 56, "Private Drive", "verified copy")
    figure.arrow("M156 146H202")
    figure.arrow("M336 138L398 107")
    figure.arrow("M336 154L398 185")
    figure.text(360, 112, "yes", "note", "end")
    figure.text(360, 190, "no", "note", "end")
    figure.arrow("M550 105L626 136")
    figure.arrow("M550 187L626 156")
    figure.text(556, 150, "idle time", "note")
    figure.arrow("M682 174V238H270V176")
    figure.text(476, 232, "a campaign pins it: restore one time", "note", "middle")
    figure.text(MARGIN, 284, "Results: written one time", "head")
    figure.box(24, 300, 170, 50, "Attempt output", "home or PI root")
    figure.box(290, 300, 180, 50, "Drive or local", "SHA-256 verified", panel="good")
    figure.box(566, 300, 170, 50, "Removed from Unity", "if you turn it on")
    figure.arrow("M194 325H288")
    figure.arrow("M470 325H564")
    figure.text(241, 317, "job ends", "note", "middle")
    figure.text(517, 317, "delivered", "note", "middle")
    return figure.svg(372)


def work_pool(_):
    figure = Figure("Work pool: one list of work, many tasks, any listed GPU", "",
                    "Interchangeable tasks wait in different queues. Each task that starts takes units from one shared list until the list is empty.")
    figure.box(24, 122, 144, 60, "List of work", "in HPC_POOL_DIR,", "owned by the project")
    for y, title, note in ((60, "Task A waits", "4 GPUs, short QOS"), (129, "Task B waits", "1 GPU, preemptible"), (198, "Task C waits", "1 GPU, normal QOS")):
        figure.box(228, y, 158, 46, title, note)
    figure.box(462, 122, 134, 60, "Task runs", "on the first free", "GPU in the list", panel="good")
    figure.box(652, 122, 84, 60, "Outputs", "Drive or", "local")
    figure.arrow("M168 138L226 84")
    figure.arrow("M168 152H226")
    figure.arrow("M168 166L226 220")
    figure.arrow("M386 84L460 138")
    figure.arrow("M386 152H460")
    figure.arrow("M386 220L460 166")
    figure.arrow("M596 152H650")
    figure.arrow("M506 122C494 82 564 82 552 120")
    figure.text(529, 82, "takes the next unit", "note", "middle")
    figure.arrow("M529 182V274H96V184")
    figure.text(312, 268, "time limit, preemption, or exit code 75: a new attempt continues", "note", "middle")
    return figure.svg(296)


def system_map(_):
    figure = Figure("How a campaign runs", "",
                    "A client sends a campaign to the HTTP API. Stagers upload its files, the Worker submits and observes jobs, and the archive verifies outputs. The journal records each step.")
    for x, width, label in ((16, 142, "Your project"), (172, 376, "Controller, on your workstation"), (562, 182, "Unity")):
        figure.add(f'<rect class="p-open" x="{x}" y="50" width="{width}" height="296" rx="9"/>')
        figure.text(x + 12, 72, label, "head")
    figure.box(26, 120, 122, 52, "Project runner", "campaign JSON")
    figure.box(26, 218, 122, 52, "Coding agent", "MCP tools")
    figure.box(182, 164, 108, 62, "HTTP API", "plan, accept,", "cancel, read")
    figure.box(318, 92, 90, 218, "Journal", "each state", "and attempt")
    figure.box(436, 92, 102, 54, "Stagers", "upload files")
    figure.box(436, 174, 102, 54, "Worker", "submit, retry")
    figure.box(436, 256, 102, 54, "Archive", "check SHA-256")
    figure.box(606, 92, 116, 54, "Storage", "source, assets")
    figure.box(606, 174, 116, 54, "Slurm", "one job, one try")
    figure.box(606, 256, 116, 54, "Job", "check GPU, run", panel="good")
    figure.arrow("M148 146L180 180")
    figure.arrow("M148 244L180 210")
    figure.arrow("M290 195H316")
    for y in (119, 201, 283):
        figure.add(f'<path class="line" d="M408 {y}H436"/>')
    figure.arrow("M538 119H604")
    figure.arrow("M538 201H604")
    figure.arrow("M606 283H540")
    figure.text(572, 112, "rsync", "note", "middle", "surface")
    figure.text(572, 194, "SSH", "note", "middle", "surface")
    figure.text(572, 276, "outputs", "note", "middle", "surface")
    figure.arrow("M664 228V254")
    figure.arrow("M722 119H734V283H724")
    figure.text(184, 332, "Also here: Catalog, Storage index, asset idle timer", "note")
    figure.box(406, 370, 162, 50, "Drive or local", "delivered results", panel="good")
    figure.arrow("M487 310V368")
    figure.arrow("M406 395H87V272")
    figure.text(246, 388, "results, read after a cursor", "note", "middle")
    return figure.svg(438)


def task_states(_):
    figure = Figure("Task states", "",
                    "A task waits, is submitted, accepted, runs, and is fetched. It returns to waiting when a submit limit is full, when the controller withdraws an uncertain attempt, or when a node fails. It ends as completed, failed, rejected, cancelled, or blocked.")
    for x, state, note in ((24, "waiting", "ready or held"), (172, "submitting", "intent recorded"), (320, "accepted", "in the queue"),
                           (468, "running", "job runs"), (616, "fetching", "job has ended")):
        figure.box(x, 162, 120, 50, state, note)
    figure.box(246, 78, 120, 42, "uncertain", "no clear reply")
    figure.box(394, 252, 120, 42, "cancelling", "scancel sent")
    for x, state, note, panel in ((24, "blocked", "dependency failed", "bad"), (172, "rejected", "Slurm refused", "bad"), (320, "cancelled", "on request", "plain"),
                                  (468, "failed", "error, no output", "bad"), (616, "completed", "outputs verified", "good")):
        figure.box(x, 340, 120, 50, state, note, panel=panel)
    for x in (144, 292, 440, 588):
        figure.arrow(f"M{x} 187H{x + 26}")
    figure.arrow("M240 162L272 122")
    figure.arrow("M340 120L372 160")
    figure.arrow("M246 99H118V160")
    figure.text(182, 92, "withdrawn, no job", "note", "middle")
    figure.text(364, 138, "found by job name", "note")
    figure.arrow("M676 162V60H84V160")
    figure.text(668, 78, "node failure or work pool stop: new attempt", "note", "end")
    figure.arrow("M196 212V234H118V214")
    figure.text(157, 250, "submit limit full", "note", "middle")
    figure.arrow("M84 212V338")
    figure.arrow("M232 212V338")
    figure.arrow("M676 212V338")
    figure.arrow("M400 212L432 250")
    figure.arrow("M508 212L476 250")
    figure.arrow("M424 294L392 338")
    figure.arrow("M640 212L560 338")
    return figure.svg(412)


FIGURES = {"system-map": system_map, "task-states": task_states, "upload-timing": upload_timing, "phase-times": phase_times, "start-estimates": start_estimates,
           "home-quota": home_quota, "asset-lifetime": asset_lifetime, "work-pool": work_pool}


def render():
    data = json.loads((HERE / "figures.json").read_text())
    return {HERE / f"{name}.svg": draw(data.get(name)) for name, draw in FIGURES.items()}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--check", action="store_true", help="compare the files and write nothing")
    check = parser.parse_args().check
    stale = [(path, svg) for path, svg in render().items() if not path.exists() or path.read_text() != svg]
    for path, svg in stale:
        print(("out of date: " if check else "wrote ") + path.name)
        if not check:
            path.write_text(svg)
    return 1 if check and stale else 0


if __name__ == "__main__":
    sys.exit(main())
