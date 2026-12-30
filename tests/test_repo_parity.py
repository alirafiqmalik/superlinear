"""Every copy in .superlinear/ and .tests/ agrees with its source, so an edit to only one of the two fails here.

The sources are the root guides, controller/README.md, skills/, .claude/skills/, and tests/.
"""

import os
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
TESTS, FORMAL = ROOT / ".tests" / "tests", ROOT / ".tests" / "formal-verification"
LINK = re.compile(r"(?<=\]\()([^)\s#]+)")
STORAGE_OPERATIONS = ".claude/skills/verify-campaign-storage-operations"


def _mirrors():
    """Each mirror document in .superlinear/ and its source, as paths from the repository root."""
    verification = ".superlinear/workflows/verification"
    return {
        ".superlinear/agents/AGENTS.md": "AGENTS.md",
        ".superlinear/agents/CONTEXT.md": "CONTEXT.md",
        ".superlinear/architecture/ARCHITECTURE.md": "ARCHITECTURE.md",
        ".superlinear/architecture/controller-modules.md": "controller/README.md",
        **{f".superlinear/workflows/plugin-skills/{skill.parent.name}.md": f"skills/{skill.parent.name}/SKILL.md"
           for skill in ROOT.glob("skills/*/SKILL.md")},
        f"{verification}/verify-campaign-worker.md": ".claude/skills/verify-campaign-worker/SKILL.md",
        f"{verification}/verify-campaign-storage.md": ".claude/skills/verify-campaign-storage/SKILL.md",
        f"{verification}/storage-operations/overview.md": f"{STORAGE_OPERATIONS}/SKILL.md",
        **{f"{verification}/storage-operations/{page.name}": f"{STORAGE_OPERATIONS}/features/{page.name}"
           for page in (ROOT / STORAGE_OPERATIONS / "features").glob("*.md")},
    }


# The other copies in .tests/ that carry the mirror header.
GUIDES = {
    ".tests/formal-verification/docs/verify-campaign-worker.md": ".claude/skills/verify-campaign-worker/SKILL.md",
    ".tests/formal-verification/docs/verify-campaign-storage.md": ".claude/skills/verify-campaign-storage/SKILL.md",
    ".tests/verification/storage-operations/SKILL.md": f"{STORAGE_OPERATIONS}/SKILL.md",
}

# Text that a copy in .tests/ changes on purpose: copy -> [(text of the source, text of the copy)].
CHANGES = {
    ".tests/tests/archive_golden.py": [
        ('REPO_ROOT / "tests" / "fixtures"', 'Path(__file__).resolve().parent / "fixtures"')],
    ".tests/tests/test_collector_parse.py": [
        ('REPO_ROOT / "tests" / "fixtures"', 'Path(__file__).resolve().parent / "fixtures"')],
    ".tests/tests/test_verify_campaign_round_trip.py": [
        ('REPO / "tests" / "verify_campaign_round_trip.py"', 'Path(__file__).resolve().parent / "verify_campaign_round_trip.py"')],
    ".tests/tests/test_tlc_runners.py": [
        ('ROOT / "tests" / "formal"', 'ROOT / ".tests" / "formal-verification"')],
    ".tests/verification/storage-operations/SKILL.md": [
        (f"\n{STORAGE_OPERATIONS}/scripts/drive ", "\n.tests/verification/storage-operations/scripts/drive ")],
    ".tests/verification/storage-operations/scripts/drive": [
        (" tests/test_campaign_storage.py ", " .tests/tests/test_campaign_storage.py ")],
}


def _changed(text, copy):
    for old, new in CHANGES.get(copy, ()):
        assert text.count(old) == 1, f"{copy}: its source has {text.count(old)} times, expected once: {old}"
        text = text.replace(old, new)
    return text


def _linked(text, document):
    """The text with each relative link as a path from the root, and a link to a copy as one to its source."""
    def target(match):
        if re.match(r"[a-z]+:", match[1]):
            return match[1]
        path = os.path.relpath((ROOT / document).parent / match[1], ROOT)
        return _mirrors().get(path, path.replace(".tests/verification/storage-operations", STORAGE_OPERATIONS))
    return LINK.sub(target, text)


def _unmirrored(copy, source):
    """The text of a mirror without its header, which must name the source."""
    text = (ROOT / copy).read_text()
    link = os.path.relpath(ROOT / source, (ROOT / copy).parent)
    header = re.compile(rf"^> Mirror of \[`{re.escape(source)}`\]\({re.escape(link)}\) — edit the canonical source outside [^\n]+\.\n\n", re.M)
    body, count = header.subn("", text)
    assert count == 1, f"{copy}: expected one mirror header that links to {source}"
    return body


def _files(top, *without):
    return {path.relative_to(top).as_posix() for path in top.rglob("*")
            if path.is_file() and not {"__pycache__", ".pytest_cache"} & set(path.parts)
            and path.relative_to(top).parts[0] not in without}


def _assert_same_tree(source, copy, extra=(), without=()):
    names = _files(source, *without)
    assert names == _files(copy, *extra), f"{copy.relative_to(ROOT)} and {source.relative_to(ROOT)} hold different files"
    different = []
    for name in sorted(names):
        content = (source / name).read_bytes()
        if name.endswith(".py"):
            # The copy is one directory deeper.
            text = re.sub(r"(Path\(__file__\)\.resolve\(\))\.(?:parent\.parent|parents\[1\])", r"\1.parents[2]", content.decode())
            content = _changed(text, (copy / name).relative_to(ROOT).as_posix()).encode()
        if content != (copy / name).read_bytes():
            different.append(name)
    assert different == [], f"apply the same edit in {source.relative_to(ROOT)} and {copy.relative_to(ROOT)}"


@pytest.mark.parametrize("copy, source", sorted({**_mirrors(), **GUIDES}.items()))
def test_a_mirror_matches_its_source(copy, source):
    assert _linked(_unmirrored(copy, source), copy) == _linked(_changed((ROOT / source).read_text(), copy), source)


def test_every_mirror_has_a_known_source():
    marked = {path.relative_to(ROOT).as_posix() for path in (ROOT / ".superlinear").rglob("*.md")
              if "\n> Mirror of [" in path.read_text()}
    workflows = {path.relative_to(ROOT).as_posix() for path in (ROOT / ".superlinear" / "workflows").rglob("*") if path.is_file()}
    assert marked == set(_mirrors())
    assert workflows <= marked


def test_the_test_suite_matches_its_copy():
    _assert_same_tree(ROOT / "tests", TESTS, without=("formal",))


def test_the_formal_checks_match_their_copy():
    _assert_same_tree(ROOT / "tests" / "formal", FORMAL, extra=("conftest.py", "docs"))


def test_the_verification_harnesses_match_their_sources():
    copies = ROOT / ".tests" / "verification"
    assert (copies / "round-trip" / "verify_campaign_round_trip.py").read_bytes() == (ROOT / "tests" / "verify_campaign_round_trip.py").read_bytes()
    source, copy = ROOT / STORAGE_OPERATIONS, copies / "storage-operations"
    assert _files(source) == _files(copy)
    for name in sorted(_files(source) - {"SKILL.md"}):
        assert (copy / name).read_text() == _changed((source / name).read_text(), f".tests/verification/storage-operations/{name}"), name
