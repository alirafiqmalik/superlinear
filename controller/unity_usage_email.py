"""Fetch Unity's aggregate GPU report from an operator-configured mailbox."""

from __future__ import annotations

import imaplib
import os
import re
import ssl
from email import policy
from email.parser import BytesParser
from html.parser import HTMLParser
from pathlib import Path

SENDER = "hpc@it.umass.edu"
SUBJECT = "Unity GPU Usage Report"
_MAX_BYTES = 256 * 1024
_WINDOW = re.compile(r"Over the last ([0-9]+) days, you had ([0-9]+) jobs? which used Unity GPUs", re.I)
_AMOUNT = r"([0-9]+(?:\.[0-9]+)?)"


class _HtmlText(HTMLParser):
    def __init__(self):
        super().__init__()
        self.parts = []

    def handle_data(self, data):
        self.parts.append(data)


def parse(raw):
    """Return normalized figures, preserving Unity's reported percentages."""
    message = BytesParser(policy=policy.default).parsebytes(raw)
    header = message["From"]
    if (header is None or len(header.addresses) != 1 or header.addresses[0].addr_spec.lower() != SENDER
            or SUBJECT.lower() not in (message["Subject"] or "").lower()):
        return None
    body = message.get_body(preferencelist=("plain", "html"))
    if body is None:
        return None
    text = body.get_content()
    if body.get_content_subtype() == "html":
        parser = _HtmlText()
        parser.feed(text)
        text = " ".join(parser.parts)
    text = " ".join(text.split())
    window = _WINDOW.search(text)
    if window is None:
        return None
    metrics = {}
    for label, key in ((r"GPU VRAM \(GiB\)", "gpu_vram_gib"), (r"\bRAM \(GiB\)", "ram_gib"),
                       (r"Time \(hrs\)", "runtime_hours")):
        match = re.search(rf"{label}\s+{_AMOUNT}\s+{_AMOUNT}\s*\(\s*{_AMOUNT}%\s*\)", text, re.I)
        if match is None:
            return None
        requested, used, pct = map(float, match.groups())
        metrics[key] = {"requested": requested, "used": used, "used_pct": pct}
    date = message["Date"]
    stamp = getattr(date, "datetime", None)
    return {"source": SUBJECT, "message_date": stamp.isoformat() if stamp else None,
            "window_days": int(window[1]), "gpu_jobs": int(window[2]), "metrics": metrics}


def latest():
    """Read the newest matching email without changing mailbox flags."""
    host = os.environ.get("UNITY_USAGE_IMAP_HOST")
    user = os.environ.get("UNITY_USAGE_IMAP_USER")
    credential = os.environ.get("UNITY_USAGE_IMAP_PASSWORD_FILE")
    if not (host and user and credential):
        return {"status": "mailbox_not_configured", "report": None}

    try:
        with Path(credential).open() as file:
            password = file.read(4096).rstrip("\r\n")
        with imaplib.IMAP4_SSL(host, ssl_context=ssl.create_default_context(), timeout=5) as mailbox:
            mailbox.login(user, password)
            if mailbox.select(os.environ.get("UNITY_USAGE_IMAP_MAILBOX", "INBOX"), readonly=True)[0] != "OK":
                return {"status": "mailbox_unavailable", "report": None}
            status, matches = mailbox.uid("SEARCH", None, "FROM", SENDER, "SUBJECT", f'"{SUBJECT}"')
            if status != "OK":
                return {"status": "mailbox_unavailable", "report": None}
            if not matches or not matches[0]:
                return {"status": "no_matching_email", "report": None}
            uid = max(matches[0].split(), key=int)
            status, message = mailbox.uid("FETCH", uid, f"(BODY.PEEK[]<0.{_MAX_BYTES + 1}>)")
            if status != "OK":
                return {"status": "mailbox_unavailable", "report": None}
            raw = next((part[1] for part in message if isinstance(part, tuple)), b"")
        report = parse(raw) if 0 < len(raw) <= _MAX_BYTES else None
    except (OSError, imaplib.IMAP4.error, ValueError):
        return {"status": "mailbox_unavailable", "report": None}
    return {"status": "available" if report else "unrecognized_email", "report": report}
