# Install cx with a managing AI

## Build and install the controller

Confirm the controller and execution platforms with the user. Get approval before installing system tools or changing services. Keep connection details and credentials in user configuration outside the checkout.

```sh
git clone https://github.com/djylb/cx
cd cx
go build ./cmd/cx
```

This writes `cx` (`cx.exe` on Windows) to the current directory. Move the binary to a user-owned directory on PATH and run `cx version` to print its SHA-256. Alternatively, `go install github.com/djylb/cx/cmd/cx@latest` installs into `GOBIN` or the Go binary directory. Keep the checkout for cross-platform setup.

## Register and set up execution hosts

Use the built-in `local` target for execution under the controller account. For a remote target, reuse an alias from the user's OpenSSH configuration. Verify the host key and confirm batch-mode SSH and SFTP work under the intended execution account. Add the alias to `~/.config/cx/hosts.toml`; replace both uppercase placeholders.

```toml
[hosts.TARGET]
ssh = "SSH_ALIAS"
```

For a target reachable by two installed cx relays, set `via = "PRIMARY"` and `observation_via = "BACKUP"` under its existing host entry. Add both relays as host entries. On each relay, verify that the target's SSH alias reaches the same account and passes its existing host-key checks. Use the same `HostKeyAlias` on both relays when it names the pinned target key. `cx show` and the job polls in `cx wait --any` can use the backup after a transport failure.

Set `target=local` as below, or assign the configured target key to `target`.

```sh
target=local
cx setup "$target"
cx doctor "$target" --json
cx host "$target"
```

Run `cx setup TARGET` when you want to upgrade an installed node. Submission can install a missing node and uses an existing node at its installed build. Setup verifies the artifact's SHA-256 and preserves an existing `host.json`. A Linux center with Go can compile the artifact. Setup bootstraps the center if its node binary is missing and reports errors from an installed compiler.

If doctor reports `state_format_error`, set `hosts.TARGET.state` to a separate root on a local volume before submitting jobs. A new root can hold host settings, configured credential files, and cx's snapshot, cache, and chat stores before the first job marks it.

Check Git for Git jobs, free space, a writable local state volume, and the selected engine's CLI and login. For Windows, enable OpenSSH Server with SFTP and PowerShell, and keep the execution account signed into the desktop. Start psmux from that session if needed.

```sh
psmux -L cx new-session -d -s cx-bootstrap
psmux -L cx list-sessions
```

Then set `cx host TARGET --set mux_session=cx-bootstrap` so jobs open as windows of that desktop session. Jobs started from an SSH session otherwise run without a desktop, where sandboxed GUI-linked programs (Git, Node, PowerShell) fail to start. Check `psmux_session` and `mux_session_present` in `cx doctor` and verify the engine CLI is on the session's PATH. For binary and state paths, cross-platform setup, and host policy, see the [reference](reference.md#host-configuration).

### List hosts with a command

When another tool knows the machines, such as a cloud inventory or a private network with changing containers, let it supply the host entries. Set `hosts_cmd` above the first table in the controller's `hosts.toml`:

```toml
hosts_cmd = ["/home/me/bin/cx-hosts"]
```

cx runs the program directly, without a shell. It prints entries in the `hosts.toml` format and may use every `hosts.TARGET` setting:

```toml
[hosts.worker-12]
ssh = "worker-12"
```

- Print only machines meant for jobs, including those that are offline for a while. A host missing from a successful answer is unknown to cx, as if its entry had been removed from the file.
- cx runs the command at most once a minute while it is in use, for up to 10 seconds. If the command fails or prints something invalid, cx reports it and keeps the previous hosts.
- An entry in `hosts.toml` wins over a printed one with the same name.
- Setup and the first submission install the node and remember the platform as usual. Print `platform` to skip its detection.
- cx takes only the alias from the command. Authentication, `ProxyCommand` and host keys stay in the OpenSSH configuration, where one `Host worker-*` block can cover all of them. Keep host-key checks on, and use a new name for a machine that was recreated with new keys.

### Use an SSH server that runs jobs inside its own service

OpenSSH normally gives each login its own session, which outlives the server process. An SSH server built into another program may keep its connections inside that program's systemd service, where stopping or restarting the service would also end the jobs. cx detects this on Linux and moves each job into a systemd scope of its own.

`cx doctor TARGET --json` reports `hosting_service` for such a connection. If it also reports `hosting_service_error`, jobs still run but end with the service. An account other than root needs a lingering user manager when a system service hosts the connection. With the user's approval, run `loginctl enable-linger ACCOUNT` as an administrator.

On Windows, such a server may end every process of a connection when it drops. A job being submitted at that moment is then lost and shows as `orphaned`. Set `mux_session` to a psmux session started from the signed-in desktop, as described for Windows hosts above, so jobs start outside the connection.

In a container without systemd, run an init as process 1 (for example `docker run --init`) and keep the state root on a volume. Jobs end when the container stops.

### Register WSL as a host

A WSL 2 distribution can be a Linux host of its own next to the Windows host. Jobs then use its Linux paths, tools and shell directly, without `wsl -e` or nested quoting. Changing the distribution and `.wslconfig` needs the user's approval.

1. In the distribution, install `openssh-server`, disable its service with `systemctl disable --now ssh.service ssh.socket`, and add the controller's public key to `authorized_keys`. Create the executable script `/usr/local/sbin/sshd-stdio`, which serves one connection without opening a network port:

   ```sh
   #!/bin/sh
   mkdir -p /run/sshd
   exec /usr/sbin/sshd -i
   ```

2. On the controller, add an SSH alias that goes through the Windows host's alias:

   ```text
   Host cx-wsl
       HostName wsl
       User root
       IdentityFile ~/.ssh/KEY
       ProxyCommand ssh -T WINDOWS_ALIAS "wsl -u root -e /usr/local/sbin/sshd-stdio"
   ```

3. WSL stops an idle distribution, and with it any cx job that no terminal is attached to. Keep it running in `%UserProfile%\.wslconfig`, then apply it with `wsl --shutdown` when nothing is running in WSL:

   ```ini
   [general]
   instanceIdleTimeout=-1
   ```

4. Add the alias to `hosts.toml` with a state directory on the distribution's own disk, such as `/root/cx/jobs`. Paths under `/mnt` are slow and do not count as a local volume. Then run `cx setup` and `cx doctor` as above.

Both hosts share one computer. `cx hosts` points this out in `NOTES`.

### Configure an elevated Windows session

Use a separate administrator node state and endpoint for submissions with `--require windows-elevated`. The psmux registry contains the connection key. Keep it, node state, launch scripts, binaries, and configured engine credentials under an administrator-controlled directory. Use an administrator account with trusted engine configuration and PATH entries. Anyone who can submit to this endpoint can run commands as that administrator.

From an elevated PowerShell for the account that will sign in, set `$cxSource` and `$psmuxSource` to trusted binaries, then run this once. The example creates a fresh state root under Program Files and registers a task for that account's desktop logon.

```powershell
$root = Join-Path $env:ProgramFiles 'cx-elevated'
$task = 'cx-elevated-psmux'
$socket = 'cx-admin'
$session = 'cx-admin'
if ((Test-Path -LiteralPath $root) -or (Get-ScheduledTask -TaskName $task -ErrorAction SilentlyContinue)) {
    throw 'Choose a fresh state directory and task name.'
}
$account = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$admins = [Security.Principal.SecurityIdentifier]::new('S-1-5-32-544')
$system = [Security.Principal.SecurityIdentifier]::new('S-1-5-18')
$acl = [Security.AccessControl.DirectorySecurity]::new()
$acl.SetOwner($admins)
$acl.SetAccessRuleProtection($true, $false)
foreach ($sid in @($admins, $system)) {
    $acl.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new(
        $sid, 'FullControl', 'ContainerInherit,ObjectInherit', 'None', 'Allow'))
}
New-Item -ItemType Directory -Path $root | Out-Null
Set-Acl -LiteralPath $root -AclObject $acl
$registry = Join-Path $root '.elevated-psmux'
$state = Join-Path $root 'state'
New-Item -ItemType Directory -Path $registry, $state | Out-Null
$cx = Join-Path $root 'cx.exe'
$psmux = Join-Path $root 'psmux.exe'
Copy-Item -LiteralPath $cxSource -Destination $cx
Copy-Item -LiteralPath $psmuxSource -Destination $psmux
foreach ($path in @($registry, $state, $cx, $psmux)) {
    $entry = Get-Acl -LiteralPath $path
    $entry.SetOwner($admins)
    Set-Acl -LiteralPath $path -AclObject $entry
}
```

Write the node settings to the new state root and create the task. Run these commands in the same elevated session.

```powershell
$env:CXRUN_STATE = $state
& $cx node host-config "psmux=$psmux" "elevated_mux_socket=$socket" "elevated_mux_session=$session"
if ($LASTEXITCODE -ne 0) { throw 'Failed to configure the elevated node.' }
$script = Join-Path $root 'Start-Psmux.ps1'
$stay = Join-Path $root 'Keep-Pane.ps1'
$powerShell = Join-Path $env:SystemRoot 'System32/WindowsPowerShell/v1.0/powershell.exe'
'while ($true) { Start-Sleep -Seconds 60 }' | Set-Content -LiteralPath $stay -Encoding UTF8
@"
`$ErrorActionPreference = 'Continue'
`$env:PSMUX_DATA_DIR = '$registry'
`$env:PSMUX_NO_WARM = '1'
`$env:USERPROFILE = '$root'
function Test-CxSession {
    `$names = & '$psmux' -L '$socket' list-sessions -F '#{session_name}' 2>`$null
    `$LASTEXITCODE -eq 0 -and @(`$names) -contains '$session'
}
if (-not (Test-CxSession)) {
    & '$psmux' -L '$socket' new-session -d -s '$session' -n bootstrap -- '$powerShell' -NoProfile -NonInteractive -ExecutionPolicy Bypass -File '$stay'
    if (`$LASTEXITCODE -ne 0) { exit `$LASTEXITCODE }
    `$deadline = [DateTime]::UtcNow.AddSeconds(15)
    while (-not (Test-CxSession)) {
        if ([DateTime]::UtcNow -ge `$deadline) { exit 1 }
        Start-Sleep -Milliseconds 250
    }
}
`$serverFile = Join-Path '$registry' '${socket}__${session}.pid'
`$serverPid = [int]((Get-Content -Raw -LiteralPath `$serverFile -ErrorAction Stop).Trim().Split(':')[0])
`$server = Get-Process -Id `$serverPid -ErrorAction Stop
if (`$server.Path -ne '$psmux' -or `$server.SessionId -ne [Diagnostics.Process]::GetCurrentProcess().SessionId) { exit 1 }
`$server.WaitForExit()
exit 1
"@ | Set-Content -LiteralPath $script -Encoding UTF8
$action = New-ScheduledTaskAction -Execute $powerShell `
    -Argument ('-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File "' + $script + '"') `
    -WorkingDirectory $root
$principal = New-ScheduledTaskPrincipal -UserId $account -LogonType Interactive -RunLevel Highest
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $account
$settings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) -MultipleInstances IgnoreNew
Register-ScheduledTask -TaskName $task -Action $action -Principal $principal -Trigger $trigger -Settings $settings
Start-ScheduledTask -TaskName $task
```

Configure an administrator controller endpoint with `cx` pointing to this copy of `cx.exe` and `state` pointing to `$state`. Its Windows dispatcher must already have an administrator token. Wait for the interactive session to be ready, then verify with `cx exec HOST --require windows-elevated --wait -- whoami /groups`. The task stays running while its psmux server is alive. Ordinary jobs use their regular node state and psmux. To revoke the administrator session, close its jobs, set `PSMUX_DATA_DIR` to `$registry`, run `& $psmux -L $socket kill-session -t $session`, then unregister the task with `Unregister-ScheduledTask -TaskName $task`. Remove the administrator endpoint from the controller configuration.

### Share snapshots between execution nodes

In the controller's `~/.config/cx/hosts.toml`, list preferred source host names on the destination. Configure the destination under the same logical name in each source account's own hosts file. The SSH alias, cx executable and state directory on that route can differ from the controller's settings. A source sends only snapshots that it already holds.

Add `snapshot_relay = "HOST"` to a destination to send new snapshots through another host as well. The controller uploads once to `HOST`, which sends them on. Use it when the controller's own link to the destination is the slow part and `HOST` reaches the destination faster, for example when both are on a LAN that the controller joins from outside. `HOST` needs the same configuration as a source and need not be listed in `snapshot_sources`. Without this option, cx uploads new snapshots directly.

```toml
# Controller
[hosts.builder]
ssh = "builder-ssh"

[hosts.worker]
ssh = "worker-from-controller"
snapshot_sources = ["builder"]
```

```toml
# Builder account
[hosts.worker]
ssh = "worker-on-lan"
```

Use a direct SSH route from the source to the destination and set `platform`, `cx` and `state` as needed on each account. Both routes must reach the same destination snapshot store. Updated source and destination nodes support peer publication. The controller can still publish with the original snapshot protocol when a node lacks peer support.

## Configure execution credentials

Sign in under the account that runs the node. For a command-only host, skip agent login. Prepare Codex with `CODEX_HOME` or Claude Code with `CLAUDE_CONFIG_DIR` set to the intended account directory. For OpenCode, connect each provider with `opencode auth login`; `OPENCODE_DB` selects another OpenCode database. [Codex authentication](https://developers.openai.com/codex/cli/reference#codex-login) · [Claude Code authentication](https://code.claude.com/docs/en/authentication)

To select separate engine accounts or supply credentials from a private environment file, merge a profile into `host.json` on the execution host. The paths below are relative to the state root.

```json
{
  "default_profile": "review",
  "profiles": {
    "review": {
      "engine_homes": {"codex": "accounts/codex", "claude": "accounts/claude"},
      "env_file": "credentials/review.env"
    }
  }
}
```

Create the file with access restricted to the execution account (`0600` on Unix). Use one UTF-8 `KEY=VALUE` per line. Leave values unquoted unless the quotes are part of the value. After setup, check `cx doctor "$target" --json` for engine login and profile configuration. For API keys or tokens supplied by the environment file, verify access with the agent smoke check.

To share an explicit toolchain across jobs on the execution host, set `env_file` at the top level of `host.json` and add a PATH assignment to that file. A profile with its own `env_file` uses that file in place of the host file. Include the same assignment in any such profile that needs this toolchain. For rustup's usual Unix install location, use this literal line in the file:

```dotenv
PATH=${HOME}/.cargo/bin:${PATH}
```

On Windows use the execution host's toolchain directory, with semicolons between entries, for example `PATH=${USERPROFILE}\.cargo\bin;${PATH}`. `${PATH}` expands on the execution host after cx adds its version-manager shims. `cx doctor "$target" --lookup cargo --json` shows which configuration supplies PATH and where `cargo` matches in its search order. Confirm the actual job environment with `cx exec "$target" --wait -- cargo --version`, adding `--profile NAME` before `--` when using a named profile.

## Run the smoke checks

Use the same `target` as above. These examples use a POSIX shell on the controller. From PowerShell, set the equivalent environment variable and use a fresh directory for the agent check.

```sh
cx exec "$target" --project smoke --wait --queue-timeout 10s --timeout 5s -- git --version
```

The command prints its job ID to stderr. For an agent host, run a short read-only turn using the configured engine. For Claude Code, replace `codex` with `claude` and select a low-cost available model with `--model`.

```sh
demo=$(mktemp -d)
CXRUN_MONITOR_TIMEOUT=20s cx agent --host "$target" --dir "$demo" --engine codex \
  --sandbox read-only --queue-timeout 10s --turn-timeout 10s \
  'Reply with exactly one line: STATUS: DONE'
```

Use the job IDs to inspect results. Close the agent and clean both jobs after they reach a terminal state. See the [manager guide](agent-guide.md#collect-review-and-clean-up).

## Give the manager its instructions

For Claude Code, copy [SKILL.md](../skills/cx/SKILL.md) to `~/.claude/skills/cx/SKILL.md` or the project's `.claude/skills/cx/SKILL.md`. Tell the manager where the cx checkout is. For Codex, give the session the [manager guide](agent-guide.md) or reference it from the project's `AGENTS.md`. Report the installed version, selected targets and engines, and smoke results.
