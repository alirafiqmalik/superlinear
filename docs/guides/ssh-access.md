# Set up unattended SSH access

Enroll the public key with Unity. Keep the private key on the controller host.
Use mode 0700 for the private directory and 0600 for the key.
Keep passphrases out of configuration files, arguments, environment variables, and logs.

## Select the key and agent

Use the same alias and identity in the [backend settings](../reference/backend-campaigns.md#backend-settings) and [telemetry settings](operate.md#collect-telemetry).
Replace `unity` with your alias. Check the host, user, `IdentityFile`, and `IdentityAgent`.

```sh
ssh -G unity
python3 scripts/hpc-ssh-auth-setup --host unity --dry-run
```

The optional Linux helper needs one exact `Host` block. Review its changes before you run it without `--dry-run`.
It sets a stable user agent socket, disables forwarding, and sets connection limits.
Make sure the controller and your shell use the same `SSH_AUTH_SOCK`. Check that `IdentityAgent` selects that socket.
Use `ssh-add` to load the private key there. Check the fingerprint with `ssh-add -l`.

## Test access

```sh
timeout 20 ssh -o BatchMode=yes -o ConnectTimeout=10 unity true
scripts/hpc-campaign probe
```

The first command tests unattended access. The second refreshes the catalog through the controller.
For SSH and rsync, the controller sets `BatchMode=yes`, `ConnectTimeout=10`, `ServerAliveInterval=15`, and `ServerAliveCountMax=3`.
These override the corresponding alias settings.
`POST /api/v1/telemetry/ssh-test` adds only the first two options.

## Share one connection

The commands and transfers of campaigns share one SSH connection to the cluster. The first command opens it. It closes after 10 minutes without use, or when the service stops.
The socket is in `$XDG_RUNTIME_DIR`. If this directory is not set, cannot be written, or has a path of more than 39 characters, each command opens its own connection.
If the cluster refuses one more session on the shared connection, `ssh` opens a separate connection for that command. Telemetry and the SSH test always use separate connections.
The connection keeps the group membership of its login. Restart the controller after your groups on the cluster change.

## Use a cluster with a manual login

Some clusters ask for a password and a second factor at each login. Set `manual_login` to `true` in the [settings](../reference/backend-campaigns.md#backend-settings) of such a cluster.
The controller then uses only a login that you opened. It never starts one. Give the alias a shared connection in your SSH configuration:

```text
Host example-cluster
  ControlMaster auto
  ControlPath ~/.ssh/control-%C
  ControlPersist yes
```

Log in one time with `ssh example-cluster`. The login stays open after you close the terminal.
When the login is closed, the campaigns of this cluster wait, and the other clusters continue. `GET /api/v1/health` shows the login as `closed`.
A command that you request, such as a probe, fails immediately with `The SSH login to example-cluster is closed` and the command that opens it again.

## Diagnose a failure

Read `ssh.unlocked` and `ssh.needs_passphrase` in `GET /api/v1/health`.
This local check can reload a missing key from an unlocked desktop keyring at most once every 30 seconds.
It makes no request to Unity. An agent restart or a locked keyring can leave the key unavailable.
If Unity accepts the offered public key but signing fails, check the agent socket and loaded identity.
If the local key works, check the network route, account, and enrolled key. Unity can remove a key at any time.
