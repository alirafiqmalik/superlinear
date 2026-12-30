<h1><img src="docs/assets/icon.svg" alt="" width="48" height="48" align="absmiddle">&nbsp;&nbsp;superlinear</h1>

superlinear is a headless Python controller for experiment campaigns on Unity Slurm.
Declare the commands, resources, dependencies, and output files in your project.
The controller saves the source, submits jobs, checks the assigned hardware, and retrieves results.
You can close the client after the controller accepts a campaign.

![A project runner or coding agent uses one local controller to run jobs on Unity and optionally archive results on Google Drive.](docs/assets/system-map.svg)

## Quickstart

Use Python 3.12, OpenSSH, and rsync on the controller host.
Set up [noninteractive SSH access to Unity](docs/guides/ssh-access.md).

### Start the controller

```bash
git clone https://github.com/alirafiqmalik/superlinear.git
cd superlinear
scripts/hpc-controller --fg
```

Keep the terminal open. Leave the API on loopback. Never use `tailscale funnel`.
For unattended campaigns, [install the user service](docs/guides/operate.md#keep-the-service-running).

### Configure access

In a second terminal, open the repository root.
Create `backend.json` there with your Slurm account, SSH alias, identity file, and an absolute directory you own on Unity.
Compute nodes must be able to read and write that directory.
Git ignores this file.

```json
{
	"account": "your_slurm_account",
	"ssh_host": "unity",
	"ssh_identity": "/absolute/path/to/identity",
	"remote_root": "/absolute/owned/controller"
}
```

Save the settings and request a fresh Catalog of nodes and Slurm policy.

```bash
scripts/hpc-campaign configure backend.json
scripts/hpc-campaign probe
```

### Run the first CPU campaign

The [example declaration](examples/cpu-result/campaign.json) uses a path relative to the controller's working directory.
Review the read-only plan for an eligible CPU partition.

```bash
scripts/hpc-campaign plan examples/cpu-result/campaign.json
```

Submit when you are ready to run a job on Unity.
Look for `result.json` in the result events.

```bash
scripts/hpc-campaign submit examples/cpu-result/campaign.json
scripts/hpc-campaign watch cpu-result-example
scripts/hpc-campaign results cpu-result-example
```

See [Submit and retrieve](docs/reference/backend-campaigns.md#submit-and-retrieve) to read files or resume from a saved cursor.

## Connect a coding agent

The controller serves every agent at `http://127.0.0.1:8300/mcp`.
Register the [PhD Agentic Tools marketplace](https://github.com/alirafiqmalik/phd-agentic-tool).
Install the `unity-hpc` plugin in your client.

| Client | Install command |
|---|---|
| Claude Code | `/plugin install unity-hpc@phd-agentic-tools` |
| Codex | `codex plugin add unity-hpc@phd-agentic-tools` |

The plugin includes [connect](skills/connect/SKILL.md), [dispatch](skills/dispatch/SKILL.md),
[doctor](skills/doctor/SKILL.md), [allocations](skills/allocations/SKILL.md), and [get-feedback](skills/get-feedback/SKILL.md).
Without the plugin, register the same endpoint directly in your client.

```bash
codex mcp add unity-hpc --url http://127.0.0.1:8300/mcp
```

```bash
claude mcp add --scope user --transport http unity-hpc http://127.0.0.1:8300/mcp
```

If your host already supplies `unity-hpc`, use the same name in Claude's user configuration to avoid duplicate tools.

## Further reading

- [Documentation index](docs/README.md) and [controller module map](controller/README.md)
- [Campaign settings and HTTP routes](docs/reference/backend-campaigns.md) and [runner contract](docs/reference/runner-contract.md)
- [Controller data](.superlinear/architecture/ARCHITECTURE.md#data) and [managed campaign storage](docs/reference/managed-campaign-storage.md)
- [Unity measurements and their limits](docs/research/unity-backend-capabilities.md)
- [Contributing](CONTRIBUTING.md) and [MIT license](LICENSE)
