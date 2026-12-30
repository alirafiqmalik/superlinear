# Verification suites

| Suite | Entry point | Purpose |
|---|---|---|
| Storage operations journey | [`storage-operations/scripts/drive`](storage-operations/scripts/drive) | Exercises campaign listing/cursors, bundle reuse, and legacy archive import/retire through local HTTP and CLI ([overview](storage-operations/SKILL.md), [features](storage-operations/features/README.md)) |
| Round-trip contract check | [`round-trip/verify_campaign_round_trip.py`](round-trip/verify_campaign_round_trip.py) | Standalone offline/live round-trip comparator for controller contract receipts |

Run all verification checks together with [`../run.sh verification`](../run.sh).
