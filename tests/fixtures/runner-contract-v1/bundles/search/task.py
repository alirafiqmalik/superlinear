"""Synthetic bundle task of unity-task2-fixture-v1. Standard library only.

python3 task.py prepare OUTPUT_DIR
    Reads inputs/documents.jsonl. Writes prepared/chunks.jsonl and receipt.json.
python3 task.py search OUTPUT_DIR
    Checks prepared/ against prepared/receipt.json, reads queries.jsonl.
    Writes search/rankings.jsonl and receipt.json.

Exit 2: usage error, or OUTPUT_DIR differs from HPC_OUTPUT_DIR.
Exit 3: a bundle file or a prepared file does not match its recorded SHA-256 or size.
"""

import hashlib
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
WINDOW = 4


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def fail(code, message):
    print(message, file=sys.stderr)
    sys.exit(code)


def check_bundle():
    for line in (ROOT / "files.sha256").read_text().splitlines():
        digest, name = line.split("  ", 1)
        if not (ROOT / name).is_file() or sha256(ROOT / name) != digest:
            fail(3, "bundle file does not match files.sha256: " + name)


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def words(text):
    return {word.strip(".,;:?").lower() for word in text.split()} - {""}


def pack(records):
    return "".join(json.dumps(record, sort_keys=True) + "\n" for record in records).encode()


def publish(out, relative, data):
    target = out / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_name(target.name + ".partial")
    partial.write_bytes(data)
    os.replace(partial, target)
    return relative


def prepare(out):
    chunks = []
    for document in rows(ROOT / "inputs/documents.jsonl"):
        parts = document["text"].split()
        for index, start in enumerate(range(0, len(parts), WINDOW)):
            chunks.append({"id": "%s:%03d" % (document["id"], index), "document": document["id"],
                           "release": document["release"], "text": " ".join(parts[start:start + WINDOW])})
    return ["inputs/documents.jsonl"], [publish(out, "prepared/chunks.jsonl", pack(chunks))]


def search(out):
    receipt = json.loads((ROOT / "prepared/receipt.json").read_text())
    for name, entry in sorted(receipt["outputs"].items()):
        path = ROOT / name
        if not path.is_file() or path.stat().st_size != entry["size_bytes"] or sha256(path) != entry["sha256"]:
            fail(3, "prepared file does not match its receipt: " + name)
    chunks = rows(ROOT / "prepared/chunks.jsonl")
    rankings = []
    for query in rows(ROOT / "queries.jsonl"):
        terms = words(query["text"])
        scored = sorted((-len(terms & words(chunk["text"])), chunk["id"]) for chunk in chunks)
        rankings.append({"query": query["id"], "chunks": [ident for score, ident in scored[:2] if score < 0]})
    inputs = ["prepared/chunks.jsonl", "prepared/receipt.json", "queries.jsonl"]
    return inputs, [publish(out, "search/rankings.jsonl", pack(rankings))]


def main():
    if len(sys.argv) != 3 or sys.argv[1] not in ("prepare", "search"):
        fail(2, "usage: task.py prepare|search OUTPUT_DIR")
    out = Path(sys.argv[2]).resolve()
    declared = os.environ.get("HPC_OUTPUT_DIR")
    if declared and Path(declared).resolve() != out:
        fail(2, "OUTPUT_DIR differs from HPC_OUTPUT_DIR")
    check_bundle()
    inputs, outputs = (prepare if sys.argv[1] == "prepare" else search)(out)
    receipt = {
        "schema_version": 1,
        "mode": sys.argv[1],
        "inputs": {name: sha256(ROOT / name) for name in ["task.py", *inputs]},
        "outputs": {name: {"sha256": sha256(out / name), "size_bytes": (out / name).stat().st_size}
                    for name in outputs},
    }
    publish(out, "receipt.json", (json.dumps(receipt, indent=2, sort_keys=True) + "\n").encode())


if __name__ == "__main__":
    main()
