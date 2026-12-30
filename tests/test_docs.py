"""The figures agree with their data, and every link between the documents resolves."""

import importlib.util
import re
import subprocess
from pathlib import Path

import pytest

from controller import campaign_lifecycle as lifecycle, campaigns

ROOT = Path(__file__).resolve().parent.parent
ASSETS = ROOT / "docs" / "assets"
LINK = re.compile(r'\]\(([^)\s]+)\)|(?:src|href)="([^"]+)"')


def _figures():
    spec = importlib.util.spec_from_file_location("figures", ASSETS / "figures.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _documents():
    listed = subprocess.run(["git", "-C", str(ROOT), "ls-files", "-co", "--exclude-standard", "*.md"],
                            capture_output=True, text=True, check=True).stdout.splitlines()
    return [ROOT / name for name in listed if (ROOT / name).exists()]


def _prose(path):
    return re.sub(r"^```.*?^```", "", path.read_text(), flags=re.M | re.S)


def _anchors(path):
    headings = re.findall(r"^#+ +(.+?) *$", _prose(path), re.M)
    return {re.sub(r"[^\w\- ]", "", heading.replace("`", "").lower()).replace(" ", "-") for heading in headings}


def test_every_figure_file_matches_its_script_and_data():
    stale = [path.name for path, svg in _figures().render().items() if not path.exists() or path.read_text() != svg]
    assert stale == [], "run python3 docs/assets/figures.py"


def test_a_figure_refuses_overlapping_clipped_and_faint_text():
    figures = _figures()
    figure = figures.Figure("Title", "", "")
    figure.text(100, 100, "one")
    figure.text(102, 100, "two")
    with pytest.raises(ValueError, match="overlaps"):
        figure.svg(200)
    with pytest.raises(ValueError, match="wider than its box"):
        figure.box(10, 60, 40, 30, "a long title")
    with pytest.raises(ValueError, match="contrast"):
        figure.text(300, 100, "white on green", "onblue", on="aqua")


def test_every_figure_is_used_by_a_document():
    used = " ".join(path.read_text() for path in _documents())
    assert [path.name for path in sorted(ASSETS.glob("*.svg")) if path.name not in used] == []


def test_every_relative_link_resolves():
    broken = []
    for document in _documents():
        for match in LINK.finditer(_prose(document)):
            target, _, anchor = (match[1] or match[2]).partition("#")
            if re.match(r"[a-z]+:", target):
                continue
            path = (document.parent / target).resolve() if target else document
            if not path.exists() or anchor and path.suffix == ".md" and anchor not in _anchors(path):
                broken.append(f"{document.relative_to(ROOT)}: {match[0]}")
    assert broken == []


def test_every_task_state_is_in_the_figure_and_in_the_reference():
    figure = (ASSETS / "task-states.svg").read_text()
    section = _section("docs/reference/backend-campaigns.md", "Task and campaign states")
    for state in lifecycle.TASK_STATES:
        assert f">{state}</text>" in figure and f"| `{state}` |" in section, state


def test_every_backend_setting_is_in_the_reference():
    section = _section("docs/reference/backend-campaigns.md", "Backend settings")
    assert set(re.findall(r"^\| `(\w+)` \|", section, re.M)) == set(campaigns.DEFAULTS)


def test_every_controller_module_is_in_the_map():
    modules = {path.name for path in (ROOT / "controller").glob("*.py")} - {"__init__.py"}
    assert modules == set(re.findall(r"\]\((\w+\.py)\)", (ROOT / "controller" / "README.md").read_text()))


def _section(page, heading):
    return (ROOT / page).read_text().split(f"\n## {heading}\n", 1)[1].split("\n## ", 1)[0]
