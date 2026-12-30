# superlinear test and verification index

Unified, tracked control center for unit tests, verification journeys, and TLC formal verification.

```text
.tests/
├── INDEX.md                        # This index
├── run.sh                          # Control center: all | tests | verification | formal | list
├── tests/                          # Complete unit and integration pytest suite + fixtures/
├── verification/                   # Operational verification harnesses
│   ├── README.md
│   ├── round-trip/                 # Standalone round-trip contract verifier
│   └── storage-operations/         # HTTP/CLI storage journey driver + feature map
└── formal-verification/            # TLA+ models, TLC runners, random walks, and maintained guides
    ├── conftest.py                 # Reuses .tests/tests/conftest.py (sys.path + ssh_tools fixture)
    ├── check_campaign_storage.py
    ├── check_campaign_worker.py
    ├── test_campaign_worker_walks.py
    ├── campaign_storage/
    ├── campaign_worker/
    └── docs/
```

## Quick commands

```sh
.tests/run.sh all                    # Run tests, verification, and formal suites
.tests/run.sh tests                  # Run .tests/tests/ via pytest
.tests/run.sh tests -k campaign      # Forward extra pytest arguments
.tests/run.sh verification           # Manifests, figures, mirror parity, docs, safety, contract, storage-ops drive
.tests/run.sh formal                 # TLC storage + worker + lanes models and random walks
.tests/run.sh formal --model         # Check base TLA+ models only (skip broken variants)
.tests/run.sh formal --traces        # Print shortest traces on counterexamples
```

## Mirrors and originals

- Canonical unit/formal test files remain in [`../tests/`](../tests/).
- `test_repo_parity.py` fails when a copy here or a mirror in `.superlinear/` differs from its source. Make the same edit in both. If a copy must differ, add the text to `CHANGES` in that test.
- CI runs `tests/`, then `.tests/run.sh verification`, `tests`, and `formal` in separate jobs. The two suites share module names, so each needs its own pytest process.
- Canonical Claude Code verification skills remain in `.claude/skills/verify-*/`.
- Internal documentation and diagrams live in [`../.superlinear/INDEX.md`](../.superlinear/INDEX.md); human-facing docs live in [`../docs/README.md`](../docs/README.md).
- Running `.tests/run.sh` sets `PYTHONDONTWRITEBYTECODE=1` and `-p no:cacheprovider` so checksummed fixtures under `.tests/tests/fixtures/runner-contract-v1/` stay untouched.
