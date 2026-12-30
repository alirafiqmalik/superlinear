# Contributing

Read the [glossary](.superlinear/agents/CONTEXT.md), [ownership table](.superlinear/architecture/ARCHITECTURE.md#ownership), and [campaign contract](.superlinear/architecture/adr/0009-headless-campaign-controller.md).
Use the [module map](controller/README.md) to locate the code.
Check the [verification requirements](AGENTS.md#before-a-change) before you edit it.

## Run the tests

Use Python 3.12 to match CI. Run these commands at the repository root.

```bash
python3 -m venv .venv
. .venv/bin/activate
python -m pip install pytest
python -m pytest -q
scripts/release-check
```

## Check the runner contract offline

Keep the [fixture](tests/fixtures/runner-contract-v1/README.md) modes at `0644` for files and `0755` for directories.
The bundle digest includes them. Run the focused tests with an unused loopback address.

```bash
UNITY_CONTROLLER=http://127.0.0.1:9 python3 -B -m pytest -q -p no:cacheprovider --basetemp "$(mktemp -d)/pytest" \
	tests/test_runner_contract.py tests/test_managed_assets.py tests/test_managed_storage.py tests/test_campaigns.py \
	tests/test_campaign_contract.py tests/test_storage_placement.py tests/test_result_archive.py \
	tests/test_mcp_endpoint.py tests/test_shipping_safety.py
```

## Propose a change

Report bugs in [GitHub Issues](https://github.com/alirafiqmalik/superlinear/issues) using the [issue conventions](.superlinear/agents/issue-tracker.md).
Include a reproducible command, versions, expected behavior, and the actual result.
Remove private details. Keep local settings and raw cluster records out of the repository.

Record new ownership or execution decisions in [an ADR](.superlinear/architecture/adr/).
Bump both plugin manifest versions when shipped code changes.
Include test results in the pull request. Report any live Slurm checks separately.
Local fixtures cannot establish access to Unity.
