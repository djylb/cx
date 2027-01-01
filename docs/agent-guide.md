# Manage cx jobs

Start with the [installation guide](agent-install.md). Use `cx --help` and `cx COMMAND --help` for syntax, and the [reference](reference.md) for defaults, host policy, engine capabilities, and exit codes.

## Quick reference

These commands cover most work. The rest of this guide explains the details; read a section when you need it.

| Step | Command |
| --- | --- |
| Compare the hosts before choosing one | `cx hosts` |
| Submit an agent job | `cx run HOST DIR TAG PROMPTFILE` |
| Submit a command | `cx run HOST DIR TAG --cmd -- ARGV…` (source snapshot) or `cx exec HOST -- ARGV…` (empty directory) |
| Submit a script, the same way for every system | `cx run HOST DIR TAG --script FILE --shell bash` |
| Wait for one job | `cx wait --job HOST:PROJECT/TAG --timeout 55m` |
| Wait for the next event of several jobs | `cx wait --any --cursor NAME --job HOST:P/A --job HOST:P/B --timeout 55m`, then run it again |
| Read a finished turn | `cx result JOB --turn N --full` |
| Wait for a turn and read it | `cx result JOB --wait --timeout 55m` |
| Look at a running job | `cx tail JOB`, `cx ls JOB --brief` |
| Continue an agent job | `cx say JOB TEXT` or `cx say JOB @FILE` |
| Review and take the changes | `cx patch JOB`, then `cx apply JOB` |
| Stop the current turn or command | `cx interrupt JOB` |
| End a job and release its checkout | `cx close JOB` |
| Remove an ended job's state | `cx clean JOB` |

- `JOB` is `HOST:PROJECT/TAG`. `HOST` is a name from `cx hosts`, not an SSH alias.
- Never loop over `cx status`, `cx result`, `cx ls` or `cx tail` with `sleep`. One `cx wait` in the background replaces the loop: it returns when something happens and exits 124 at its time limit.
- `cx result` without `--wait` answers `turn N not sealed yet` while the turn runs. That is not a failure.
- `cx help COMMAND` prints the options of a command.

## Choose a host

`cx hosts` prints one row per host: load per core, CPU use, free memory and disk, running, queued and idle jobs, and the shells that scripts can use. cx does not choose a host for you. Compare the rows, then name the host in `cx run` or `cx exec`.

- `LOAD/CORE` near or above 1 means the CPUs are busy. Windows has no load average, so read its `CPU` column. macOS shows only the load.
- `IDLE` jobs wait for a message and use no CPU.
- A Windows host and a WSL distribution in it share one computer. `NOTES` names the other one. Each shows only its own load, so read both rows.
- `cx hosts --json` prints every fact as one object per host, including installed engines and their login status.

## Choose inputs and dispatch

Write a prompt with the goal, allowed changes, and validation. For work you plan to apply as a patch, ask the agent to leave changes uncommitted. Ask for a short report starting with `STATUS: DONE`, `STATUS: PARTIAL`, or `STATUS: BLOCKED`, with unresolved choices under `Pending decisions`.

Before dispatching, set `CX_SESSION` or use a supported session environment. cx recognizes Claude Code, Codex, and OpenCode from their session variables. You can override the detected value with `--session NAME` or explicitly create an ungrouped job with `--no-session`. Submissions exit 2 when no session is available and neither flag is set. Inside a job, cx sets `CX_SESSION` to that job's own `HOST:PROJECT/JOB` so its child jobs belong to its session.

- `cx run HOST DIR TAG PROMPTFILE` snapshots the source and prints `project/tag`. Add `--sync` to wait for registration. If an SSH interruption leaves registration unconfirmed, the controller retries the same task packet within its transfer budget. The node returns the original run ID when it already registered that packet. `cx agent --host HOST --dir DIR TEXT` submits, waits, and prints the report. It also takes `@FILE` or `-` for stdin and prints the job ID to stderr.
- Choose `--engine`, `--sandbox`, `--queue-timeout`, and `--turn-timeout` for the task. Work that needs host privileges, such as network namespaces, TUN devices, the host process table or local sockets, needs `--sandbox danger-full-access`; command jobs (`cx exec`, `run --cmd`) run without the agent sandbox. Use `--profile NAME` to select a [configured execution account](agent-install.md#configure-execution-credentials). Keep secrets in that account's login or environment file.
- Use `--sandbox danger-full-access` when a Codex job needs to commit in its checkout. Codex protects `.git` in the default `workspace-write` sandbox.
- Snapshots can include uncommitted work. Pass `--clean-base` to `cx run`, `cx submit`, or `cx agent` when submitting a snapshot job that requires a clean Git baseline. Use `cx snapshot DIR --json` to inspect the frozen input. Pass `--with-history` when you need commit history. Pass `--committed` to freeze each Git member's committed HEAD and ignore uncommitted edits, for example while other work is in progress in the same checkout. For a multi-worktree project, add `--project NAME` to the snapshot command, then pass the returned ID to the job with `--snapshot ID`. Check each repository’s `source`, `source_head`, `source_dirty`, `frozen_dirty`, and `history` before assigning work that depends on a particular branch or ancestor. Git-clean CRLF files keep their worktree bytes in the snapshot. Non-Git directories work too.
- When multiple nodes share snapshots over a LAN, configure preferred sources on the destination. Inspect the upload source, cache hit and compressed payload bytes with `cx show HOST:PROJECT/JOB --submission` on the controller that submitted the job. [Peer setup](agent-install.md#share-snapshots-between-execution-nodes)
- For source verification inside a snapshot agent job, read the `input/<snapshot-id>/snapshot-provenance.json` path in the first turn. It records each member's source HEAD, frozen commit and tree, and history mode. The checkout HEAD can be synthetic. When a refresh installs a new baseline, the next turn receives its path. Earlier paths still identify their original snapshots.
- For a new snapshot-backed agent, repeat `--own PATH` with `cx run` or `cx agent` to limit workspace writes to existing files or directories. Linux Codex currently requires directories for `--own`. Choose a directory only if the job may write everything inside it. Paths are relative to the main repository root. Use `../MEMBER/PATH` for a sibling snapshot repository. Managed caches and job temporary space remain writable.
- Include needed files in the snapshot, attach them, or inline their contents in the prompt. Review inputs before sending work to an execution host or model service. Write deliverable files to `artifacts/` in the job checkout. Command jobs get its absolute path in `CX_ARTIFACTS` (create it with `mkdir -p "$CX_ARTIFACTS"`); files there come back with the result, under `artifacts/` in the downloaded result directory. `--inplace` uses the original directory on `local`; use snapshots for the patch workflow.
- For another controller, or to disambiguate a job, use `HOST:project/tag`. A job ID without a host resolves through this controller's routes, then through cached listings and a short query of every configured host. One match is used and remembered. Several matches are an error that lists the qualified IDs.
- A snapshot of a repository with local changes uses a frozen worktree: committed content, uncommitted changes to tracked files, and untracked files that `.gitignore` does not exclude. Submission names the untracked files it includes. Ignore or move drafts the job should not see. Ignored files enter only through `--include` or the project's `include`. Job patches leave out Python bytecode caches (`__pycache__/`, `*.pyc`, `*.pyo`) that tests create, even in repositories that do not ignore them.
- Jobs cannot dispatch to other hosts: execution hosts have no controller host configuration, so `cx exec OTHER` inside a job reports an unknown host. The manager dispatches cross-host steps. Do not ask a job to run something on another host.

For commands, use `exec` for a private working directory or pass `--cwd` for an existing directory on the execution host. Use `run HOST DIR TAG --cmd -- ARGV…` to run against a source snapshot. With `exec --wait`, stdout carries merged command output, stderr carries the job ID, and normal process exit codes pass through.

`cx run` and `cx submit` print the registered `PROJECT/TAG` on stdout and explain the project choice on stderr. With `--json`, read `project` and `project_source` from stdout. cx uses an explicit `--project` or a qualified `PROJECT/TAG`, then `CX_PROJECT`, then a project definition containing that exact worktree. If no definition matches, cx derives the name from the Git worktree root, or from `DIR` outside Git. Use the registered project in `HOST:PROJECT/TAG`. If a wait filter names the wrong project and the same host has that tag, cx prints the registered addresses.

```sh
cx exec local --wait --queue-timeout 10s --timeout 5s -- git --version
script=$(mktemp)
printf '%s\n' 'git --version' > "$script"
cx exec local --wait --queue-timeout 10s --timeout 5s --script "$script" --shell sh
```

Use `--script FILE` for anything longer than one plain command. `cx run HOST DIR TAG --script FILE` and `cx exec HOST --script FILE` send the file with the job, so it needs no quoting or encoding, has no length limit, and does not have to be in the source or on the host. With `cx run` it starts in the job's checkout. With `cx exec` it starts in the working directory.

`--shell` takes `sh`, `bash`, `zsh`, `pwsh`, `powershell` or `cmd`. Without it, cx uses the shell in the script's `#!` line, then `sh` on Unix and `powershell` on Windows. Options in the `#!` line have no effect; write `set -eu` in the script. On Windows, `sh` and `bash` are those of Git for Windows, so one Bash script can run on all systems. A plain `-- bash …` on Windows usually starts WSL instead. To use WSL, [register it as its own host](agent-install.md#register-wsl-as-a-host).

`cx run` checks a command before it packs the source. It fails at once when the host lacks the program or shell, or when `bash FILE` names a file outside the source. It also prints a notice, without stopping, for two common mistakes:

- **A path of this machine**, such as a file in a local temporary directory. Send the file with `--script` or put it in the source.
- **Hidden output**: `| tail`, or output redirected to a file. Then `cx tail` shows nothing until the end, and a stuck command looks like a slow one. cx keeps the full log, so print everything and read its end with `cx result`.

Direct commands resolve executables using the execution node's job PATH, including the selected profile and job environment overrides. The job PATH puts installed version-manager directories first: mise, asdf, pyenv and rbenv shims, and rustup's `~/.cargo/bin` (or `$CARGO_HOME/bin`). An agent that starts a login shell can pick up a different PATH from the account's startup files. When the same Rust snapshot behaves differently, run `command -v cargo` and `cargo -V` in both environments. On a host with rustup and its stable toolchain installed, this command loads the account's Bash login environment, prints the Cargo versions, and checks the snapshot with the chosen toolchain.

```sh
cx run HOST DIR rust-check --cmd -- bash -lc \
  'command -v cargo && cargo -V && rustup run stable cargo -V && rustup run stable cargo check --offline'
```

For a versioned project toolchain, replace `stable` in both invocations with its installed version. The offline check uses dependencies already available on the node.

### Check engines and models

```sh
cx hosts local --json
cx models local
cx models local --engine opencode --json
cx models local --profile NAME --sandbox danger-full-access --json
```

Use `cx models HOST --engine ENGINE` to see which models and effort levels the execution account offers. Set `--model` and `--effort` for each child agent. Routine edits and bounded checks usually need a smaller model or lower effort. Reserve deeper reasoning for uncertain design decisions, concurrency and cross-module review. Continue the same job when it already has the context for a follow-up. Use a command job for a deterministic test run.

Before the first Codex job, `cx limits HOST --profile NAME` queries the account directly. Omit `--profile` for the host default. For an existing job, use `cx limits JOB`. If its tag matches a configured host name, use `PROJECT/TAG`. Use `cx ls --usage --active --host HOST` to inspect active job usage.

`models` takes a configured **host**, without a job. It uses the node's default execution profile unless `--profile NAME` selects another one. Codex supplies `model/list`, including hidden models. OpenCode supplies model IDs and variants from one private server: its own `models` command waits for discovery, then the API reads the same server's catalogue. Claude Code reports installation/login with `status: unsupported` and `models: null`. Unknown values stay `null`; cx does not maintain its own model or effort list.

`--sandbox` defaults to `workspace-write`, matching new jobs. Queries use the OpenCode configuration a job of that sandbox uses: read-only queries an isolated configuration, workspace-write and danger-full-access use the account's configuration and plugins. JSON identifies the actual `profile`, the `config_mode` (`isolated` or `global`), and `engines`. A catalogue is only used for submissions with the matching account and configuration mode.

After local argument validation, cx checks the destination's engine facts alongside snapshot preparation and joins the check before upload. A missing engine or confirmed required login stops submission and lists ready alternatives from cached observations of configured hosts. A cached denial is rechecked on the target before refusal. Unavailable facts produce a notice and allow submission. Active agents receiving input keep using their running engine; refused restarts preserve collected-result references.

`hosts --json`, `doctor` and submission probes share a **5-minute** positive facts cache. Unknown or failed probes have a **60-second** backoff. `models` always queries the node and refreshes a **15-minute** catalogue for the selected profile, configuration mode and engine. A mismatch for an explicit `--model` or `--effort` in a fresh catalogue produces a notice before registration. For a model short name such as `sol`, the notice lists matching full IDs when the catalogue offers them. A native batch checks the model once for the batch. The engine receives the requested value and validates it when it runs. Missing or expired catalogues and unknown efforts skip the comparison. Submissions use cached catalogues. Run `cx models HOST --engine ENGINE` with the matching profile and sandbox after changing model configuration.

Facts honor `engine_homes`, `env_file` and version-manager paths. `cx hosts --json` returns base-account `engines`, `default_profile`, and the default profile's facts under `profiles`; `cx doctor` additionally probes all profiles and reports environment-file diagnostics. Submission probes only the selected account and engine. Preinstall doctor diagnostics do not populate the submission cache.

Use `cx doctor HOST --lookup cargo --json` to inspect direct command lookup on an installed host. `job_path` reports the PATH used by default for new jobs. `job_path.default_profile` names that profile, `job_path.base` covers the host-level configuration, and `job_path.profiles` covers each named profile. `source` identifies the inherited executor PATH, version-manager shim additions, or the selected environment file. `lookup.path_entry` is the first matching entry, counted from 1, or 0 for a miss. The report uses the node's diagnostic process environment and omits PATH values. A mux session can inherit a different PATH, and an agent's shell can change PATH again through its startup files.

For `cx run HOST DIR TAG --cmd -- ARGV...` and `cx exec HOST -- ARGV...`, a bare executable name uses the same PATH passed to the command. Empty and relative PATH entries are skipped. Use `./tool` to select a workspace executable explicitly or an absolute executable path to pin a tool on the executor. On Windows, bare names also use the command's `PATHEXT`. The node rejects missing bare executables before registering a job. Use `run --sync` to see registration errors in the submitting command, or inspect an asynchronous submission with `cx status JOB`. To run shell builtins, invoke a shell explicitly, for example `sh -c` on Unix or `pwsh -c` or `cmd /c` on Windows. For a single command job pass `--env 'PATH=/absolute/toolchain/bin:/usr/local/bin:/usr/bin:/bin'` before `--`. This sets the entire PATH on the executor. Pass public configuration in `--env` and keep credentials in the executor's private `env_file`.

OpenCode's engine-wide login summary only says whether any integration is connected. It cannot establish access to a particular provider or deny access to free models. Matching catalogue membership is used when available; otherwise provider readiness is unknown and a notice is emitted. For a logged-out Codex CLI, cx asks app-server whether OpenAI authentication is required; configurations that do not require it are not blocked by a missing OpenAI login.

### Use the OpenCode engine

`--engine opencode` runs each turn with the host's `opencode run` CLI and continues the job's session on the next turn.

- Name the model as `--model PROVIDER/MODEL`. List names and known variants with `cx models HOST --engine opencode`. Select the model variant with `--effort` instead of `MODEL#VARIANT`; supported variants come from that model's engine catalogue.
- Credentials: OpenCode uses the provider's active connection in its database, as configured with `opencode auth login` and `opencode auth switch`. cx checks the engine's reported login state before submission; it does not choose a provider credential or verify its quota. `engine_homes.opencode` in a host profile selects another OpenCode database file through `OPENCODE_DB`. Only the job's provider can serve model calls.
- Sandbox: OpenCode has no OS sandbox, so cx does not emulate one. Jobs use OpenCode's tools with the execution account's file and network access, and can read every project member and `$CX_CONTEXT`. `read-only` only removes the edit and shell tools and keeps the account's global OpenCode configuration from adding them back. `workspace-write` and `danger-full-access` use the account's OpenCode configuration. The snapshot keeps your own checkout untouched; use another engine or a separate execution account when writes must be confined. `workspace-write` needs `--network`.
- Supported: resume, `cx fork` (the fork copies the source session when it starts, then waits for its first message), effort, job messaging tools, `--image` attachments with message text, read records, and cost in `cx ls --usage` and results. Usage covers the job's session and its subagent sessions as OpenCode records them, including compaction; it is marked `(partial)` when only the streamed steps of the main session could be counted. Cost is OpenCode's estimate from model prices, not a billed amount. A running turn can read queued messages with `cxrun_inbox`. Unread messages wait for the next turn. Not supported: steering a running turn, engine approvals and requests, engine RPC commands, `fork --through`, `--own`, image URLs, images without text, and `--env` values for the variables cx sets for OpenCode (`OPENCODE_CONFIG*`, the project-config and file-watcher switches, `OPENCODE_DISABLE_AUTOUPDATE`, `PWD`). cx rejects these at submission.
- Each turn runs a private OpenCode server, so the account's background service is not involved. cx archives the job's sessions so they stay out of OpenCode's session lists. When a turn is interrupted or the runner stops, cx ends the server and the processes it started.

### Use the Antigravity engine

`--engine agy` runs each turn with the host's Antigravity CLI (`agy`) and continues the job's conversation on the next turn.

- Sign in once with the Antigravity app or an interactive `agy` session on the execution account. List models with `cx models HOST --engine agy`; the reasoning level is part of the model ID, and `--effort` is passed through.
- Sandbox: `read-only` denies file writes, shell commands and MCP tools. `workspace-write` allows workspace edits and runs shell commands in Antigravity's OS terminal sandbox; writes outside the workspace and to read-only project members are denied. The terminal sandbox needs unprivileged user namespaces on Linux and Windows 11 24H2 or later, otherwise commands are not confined. URL access needs `--network` or `--web-search`.
- Not supported: job messaging tools (jobs run without them), images, fork, `--own`, steering, engine approvals and RPC commands, cost reporting.

### Mount project repositories and inputs

Register the Git checkouts and any plain input directories the job needs.

```sh
cx project init demo --repo ./app ./library --context ./fixtures --include 'app:.cargo/config.toml'
cx project show demo
cx run local ./app check prompt.txt --project demo
```

Each `--repo` is recorded as given. A linked Git worktree stays a member with its own branch and files, and `--include` can name it by directory name or path. When you select a project and submit from another worktree of a repository configured once in that project, the snapshot uses the submitting worktree for that member. A `--project` name without a definition is only a job namespace. Submission notes that it snapshots a single repository.

In `cx run HOST DIR TAG PROMPTFILE --project NAME`, `DIR` is an existing directory. Pass a project name with `--project NAME`. If a checkout belongs to several definitions, a project made of that repository alone is the default; otherwise cx lists the matching project names and asks for `--project`.

A directory-based project snapshot requires every configured member path. Run `cx project prune` to list missing members and projects whose members are all missing. Run `cx project prune --apply` to remove those members from their definitions. When every member is missing, cx moves the original TOML file to a timestamped directory under `projects/.pruned/`. Restore it by moving the file back to `projects/`. Prune reports projects left with only read-only context members.

Repeat `--context DIR` to add read-only directories, including Git checkouts. The example makes `../fixtures` available from `./app`. In TOML, set `readonly = true` on the corresponding `[[repositories]]` entry and omit `integration_branch`, `publish`, and `include`. Use separate, non-overlapping directories and submit from a writable Git member. Each snapshot freezes the current files, including ignored files in Git context directories. It skips root `.git` metadata and carries no source commit history for context members. Refreshing the baseline updates the input. Only include data you intend to send to the execution node.

Use a node version that supports read-only snapshot members with your job type. All snapshot-backed jobs can use these members, including `--cmd` and `danger-full-access` jobs. The node removes Unix write bits from the checked-out files and directories or sets the Windows read-only attribute. Windows allows new files to be created in directories with that attribute. A job with sufficient permissions can change the file protection. Codex and Claude also exclude these members from their writable sandbox roots. `--own` and module configuration can select writable members. Read-only members are excluded from patches, apply, and branch publication.

With no explicit selection, cx can infer the project from the source repository. The job starts in the selected member's repository root with the project layout preserved, so it can access `../library`. With `workspace-write`, one job can update the library and its consumers together. Go workspace discovery adds other referenced repositories to the snapshot.

Submission warns when the job references a repository the project does not mount: a local `replace` target in `go.mod`, a `use` entry in `go.work`, or an absolute path in the prompt that lies in another repository. The job is still submitted; add the repository to the project if the job must change it.

Repeat `--include REPO:PATH` for each input file or quoted glob. These entries are stored as the repository's `include` list in the project definition. Use them for local configuration needed by the job. Each entry must match a file, and job edits to the matched files are excluded from collected patches. Keep credentials out of these files.

Go builds and checks share writable caches across jobs on the same node. Use `--env KEY=PATH` to override `GOCACHE`, `GOMODCACHE`, `STATICCHECK_CACHE`, or `GOLANGCI_LINT_CACHE` for one job. Use `cx hosts --json` to check whether caches in use exceed the node's configured budget.

## Work by module (按模块工作)

Configure the project's `modules_file` to supply module names, path scopes, optional context and acceptance commands, and direct dependencies. See the [module configuration reference](reference.md#module-configuration). With no module table, use repository-relative path prefixes such as `--module internal/api`.

```sh
cx run local ./app update-api prompt.txt --module api --changeset release-7
cx ls --active --module api --brief
cx result app/update-api
cx result app/update-api --reads
cx result app/update-api --reads --all
cx apply app/update-api
cx ls --all --changeset release-7 --json
```

Repeat `--module` to claim several modules. An active writer with the same module or an overlapping path scope can block submission. Coordinate with the listed job or pass `--module-override "reason"` to continue and record the decision. Active writers for direct dependencies also produce a warning. Overlapping scopes still conflict. Claims are checked against reachable nodes at dispatch. Controllers sharing the same cache reserve pending writes before registration. A batch observes refreshes, resumes and work from independent controllers at the time it reads the nodes. Check `claims_unchecked` in `cx run --json`. Fork and rebase report an active source so you can close it before starting a second writer. Refresh checks the new scope. For a job that only inspects the checkout, use `--sandbox read-only`.

After verifying a patch you integrated outside cx, record where it landed and release its write claim on the execution node:

```sh
cx integrate builder:demo/update-api --turn 1 --revision "$(git rev-parse HEAD)" --module api
cx integrate builder:demo/update-api
```

Use the latest sealed turn of an idle job registered as `PROJECT/JOB`. A single-repository submission still qualifies when cx falls back because the named project has no definition. Jobs that have ended already release their claims. Run the Git command in the integration target. Repeat `--module` to release specific modules, or supply `--tree "$(git write-tree)"` in place of the revision to record an index tree. The second command reads the job's handoff history. The report and patch remain available. Resuming work reacquires the job's declared write scope through the usual conflict checks. A job still running an older runner needs an updated runner before it can release claims.

A parent module can leave a subtree to another job. For example, declare `"paths": ["src/**"], "exclude_paths": ["src/parser"]` on the parent and `"paths": ["src/parser"]` on the parser module. Each exclusion is a literal repository-relative path and covers its descendants. With exclusions enabled, acceptance checks the sealed patch against the combined scope of the job's selected modules. Use `--own` when the agent also needs an enforced filesystem write boundary.

### Require an elevated Windows worker

Use an [administrator Windows node](agent-install.md#configure-an-elevated-windows-session) for jobs that need elevation. Pass `--require windows-elevated` on the original submission. For example, use `cx exec win-admin --require windows-elevated --wait -- whoami`, `cx run win-admin ./app native-test --cmd --require windows-elevated -- go test -v ./...`, or `cx agent --host win-admin --dir ./app --require windows-elevated TEXT`.

The worker measures its Windows token before starting the agent engine or command. Check `windows_elevated` and `required_capability` in `cx status JOB --json` or `cx result JOB --json`. The engine's sandbox still controls its tools. Set `--sandbox danger-full-access` explicitly when the agent's tools need to inherit the elevated worker's unrestricted access. Forks share the source checkout, so pass `--require windows-elevated` explicitly when forking an elevated job. Use the regular node endpoint for ordinary jobs.

### Dispatch and observe a batch

Group prompts for the same host and model in a tab-separated file. The first two columns are the tag and prompt file. An optional third column is a JSON array of module names for that row. The batch checks the target configuration once and takes one full claim listing per host and writable project. Concurrent submissions from the same controller cache can share that listing. Each admission includes newly registered writers and rechecks overlapping jobs that may have finished or released claims. An empty array clears the row’s module selection. Two-column rows inherit the command's `--module` options.

```sh
printf '%s\t%s\t%s\n' update-api api.txt '["api"]' update-parser parser.txt '["parser"]' > jobs.tsv
cx run builder ./app --batch jobs.tsv --project demo --session release-7 --json
cx ls --session release-7 --host builder --brief --json
```

To limit build concurrency across a batch, add `--env GOMAXPROCS=4 --env UV_THREADPOOL_SIZE=4` to the submission. New single-agent jobs accept the same options. GOMAXPROCS limits simultaneous Go execution per process. UV_THREADPOOL_SIZE sets the libuv worker pool used by Node.js tools (1–1024). Tools with their own build worker options may need separate configuration. Command jobs accept other environment names, for example `cx run builder ./app build --cmd --env GOFLAGS=-p=4 -- go build ./...`.

Use the same session on each destination. To inspect individual receipts across sessions, run `cx ls --all --job builder:demo/update-api --job tester:demo/check-parser --brief --json`. Each output row identifies its host. A controller's `submitting` row confirms receipt. The node supplies the running state, `queue_reason` when queued and `completed_turns` when turns seal. If the node is offline and no cached row exists, a known registration appears as `submitted` with `node_unavailable: true`. A cached node row has `stale: true` and an `as_of` timestamp.

The first prompt lists the claims, direct dependencies and generated context at `$CX_CONTEXT/modules/NAME.md`. A refreshed prompt gives the path for its new baseline. If a context command fails, the prompt points to the progress log and the job continues. Include the supplied `Changeset: ID` trailer when committing. After applying, use `ls --changeset ID --json` on the applying controller to look up applied turns, target HEADs at apply time, and result trees. Find final commits by their changeset trailers.

Acceptance runs after the patch seals, in a disposable checkout. Continue the job while checks are pending. Inspect `acceptance` in `cx result JOB --json` or read the acceptance event in `cx outbox JOB`.

The runner freezes the delivery and runs acceptance in a private copy. The result records the acceptance phase and any checks completed. Add `--accept 'COMMAND'` to supply a check for this job, `--accept-timeout 10m` to change its per-command deadline, or `--no-accept` to skip checks. Review failures in `cx result JOB --json`. Use `--reads` to view best-effort paths from the selected turn.

## Observe and follow up

Run everything on cx hosts through cx (`cx run`, `cx exec`, `cx submit`). Do not ssh to a cx host to start work with `nohup`, `setsid` or `&`: cx cannot see, limit, or clean up those processes. `cx ls` marks a running job that has produced no output for 15 minutes or more with `(no output for D)`. A host that does not answer within 45 seconds is shown from its cached snapshot.

### Common mistakes

- **Waiting for jobs.** Choose the mode by how many jobs you wait for. For one job, use `cx wait --job HOST:P/J --timeout 55m` without `--any`: it returns as soon as the job stops, whether it finished, failed or needs input. For several jobs, use `cx wait --any --job HOST:P/A --job HOST:P/B --cursor NAME --timeout 55m`: it returns on the first event, so a job that fails or asks a question is handled at once. Handle that job, then run the same command with the same cursor to keep waiting for the rest. Use `--all` (or `--job` alone) for several jobs only when nothing can be done until every one of them has settled, since it holds back a failed or waiting job until the others stop. Jobs on different hosts go in one command:

  ```sh
  cx wait --any --job linux:p/a --job win:p/b --job local:q/c --cursor lanes --timeout 55m
  ```

  Prefer `--job` over the positional `cx wait JOB` form.
- **Collecting a batch.** Each remote `cx result JOB --wait` can hold an SSH session while its turn runs. Downloads and snapshot transfers share those slots. A single `cx wait --any` polls once per host. When a completion arrives, collect that turn with `cx result HOST:P/J --turn N --full` and reuse the same wait cursor. If many turns are ready, collect a few at a time.

  `waiting for SSH session` followed by `SSH client not started` means the controller's deadline expired before that request left the machine. Reduce concurrent waits and transfers. For exit 9, use the printed retry command with the same `--run-id` and `--turn`. For exit 124 during observation, resume watching with `cx wait --any`. Check `cx ls --brief` for already completed turns when starting a new cursor.
- **Several waiters.** `--all` waits, including `--job` alone, run side by side: they report job states and never block another waiter. `--any` waits consume events, and all of them in one session share the cursor `default`, so give each one (for example each subagent) its own `--cursor NAME`. "another process is waiting on cursor" (exit 14) means another `--any` wait on that cursor is still alive. It may belong to another agent in the session, so stop it only if you started it. The lock is released as soon as its holder exits. A wait also exits on its own a few seconds after the process that started it exits, so an ended session or killed background task does not keep a cursor busy.
- **Command jobs that print nothing.** A command job with neither output nor work for 15 minutes (`--quiet-timeout`, default 15m) is marked `stalled`. CPU use or new processes in the job's process tree count as work, so a slow step piped through `tail` keeps running. A command that waits without using CPU, such as a long network transfer, still needs output or a higher `--quiet-timeout`. `--quiet-timeout 0` turns the check off. Before stopping a stalled command, cx sends SIGQUIT to its processes and waits 10 seconds, so Go programs and test binaries print every goroutine's stack into the job log; the job error states how long it was silent and the limit.
- **Waiting for local processes.** Never poll with `until ! pgrep -f PATTERN`: the pattern also matches the loop's own shell, so the loop never ends and leaves an orphan. Use the shell's `wait PID`.
- **Missing time limits.** Give every command a time limit: an inner `timeout` in the job's command, `--timeout` on `cx run`/`cx exec`, and `--timeout` on `cx wait`. Treat a timeout as a failure to investigate.
- **Finding jobs.** Filter with options instead of filtering the whole table. `--host`, `--project` and `--job` repeat, and one command covers several hosts:

  ```sh
  cx ls --all --active --host linux --host win --project p
  cx ls --job linux:p/a --job win:p/b
  ```

  `cx ls --all win:p/` is not a filter: a project prefix with a trailing slash is rejected. By default `cx ls` shows the current session only; `--all` or `--all-sessions` shows every session.
- **Git history in snapshots.** Snapshots, including `--committed` ones, carry no history by default. For a review by commit ID, pass `--with-history-depth N` (or `--with-history=A..HEAD`) so that `git show` and `git log` work in the job. `--with-history` includes the history of the source checkout's `HEAD` only (or the `A..HEAD` range you give), not its other local branches. For large histories or a fast first send, use a shallow window instead: `--with-history-since YYYY-MM-DD` or `--with-history-depth N`. Each repository of a project is cut separately, and the cut is rounded back to the start of its UTC week (Monday) so repeated sends within a week stay incremental; a repository younger than the window keeps its whole history. Full `--with-history` sends the complete history once per host and repository, then only new commits. For a rebase, check out the branch to move and give a range that reaches the target, or hand the job a `git bundle` of the commits it needs.
- **Running cx inside a job.** A job is not a controller: tell agents not to run `cx` commands in their prompts. Run `cx refresh`, `cx say` and the like from the controller. `cx refresh` waits up to 60 seconds (`--timeout`) for an idle job to install the new baseline and exits nonzero if the node fails to install it. A busy job installs it before its next turn; a failure then arrives as a question event in `cx wait`.
- **Model names.** Pass the full model name exactly as `cx models HOST --engine ENGINE` lists it. Short forms are not resolved and fail at submission.
- **Changing models mid-job.** For a Codex job, run `cx settings JOB --scope turn|thread --model MODEL --effort LEVEL`, then `cx say JOB TEXT`. `thread` applies to every later turn and is kept across resumes; a running turn finishes with its old settings. To switch at once, run `cx interrupt JOB` first. `turn` changes the running turn and needs the Codex feature `step_model_switching`, which is off by default. For an idle job of any engine, or an ended one whose checkout still exists, use `cx resume JOB --model MODEL --effort LEVEL`. Do not close a job to switch models: closing releases its snapshot checkout, and it cannot be resumed. `--hard` only sets effort to `high`; it does not pick a stronger model.
- **Fixed /tmp paths.** Jobs on one host share `/tmp`. Each job gets its own temporary directory in `TMPDIR` (also `TEMP`/`TMP` on Windows), removed when the job is cleaned; `temp_dir` in the host's `host.json` moves these directories to another volume (an absolute path; the free-space check still covers only the state volume); use `$TMPDIR` or `mktemp -d` in prompts and commands, never a fixed path such as `/tmp/base`.
- **Snapshot storage.** The controller keeps every frozen snapshot in Git mirrors under its state directory. `cx snapshot prune` previews, and `cx snapshot prune --apply` removes, snapshots that no job record on this machine still names: submissions, refreshes, downloaded results, cached listings and local jobs. `cx clean JOB` releases a job's snapshots; snapshots made within `--keep-recent` (default 24h) always stay.
- **Background services started by a job.** When a command job ends, cx ends the processes it left behind, including daemons in their own process group such as `adb` or a Gradle daemon. Do not use a job to start a service that should keep running. A process started without the job's environment (`env -i`), or a macOS system program, is not recognised; let the command stop those itself, for example with `adb -P PORT kill-server`. Until such a process ends, the job's build caches can stay protected.
- **Heavy builds.** Keep few concurrent Cargo or other large builds on one Windows host: disk I/O and antivirus scans of new executables can stall test binaries. Run platform-independent checks once, on one host. Move work to another host when one is overloaded.

Keep exactly one watcher per session. After dispatching, run this in the background (a background task, not a shell loop):

```sh
cx wait --any --timeout 55m
```

To wait for particular jobs, name each one: `cx wait --any --job linux:p/a1 --job linux:p/a2 --timeout 55m`. Run it in the background without a shell loop or output filter. It exits after the first event among them.

Add `--skip-notices` to keep plain job messages (`cxrun_send`) from ending the wait; asks, finished turns and failures still return. An `outbox` event names its message type in `outbox_type` (`send`, `ask` or `acceptance`). Context advisories never end a wait; read them in the turn result.

It watches every job this session dispatched, on every host, and returns one JSON line as soon as any job finishes a turn, asks a question, is rate-limited, fails, is blocked from admission, or sends a message. A turn event carries the completed `turn`, the `next` result command, and `rate_limited` to tell a quota stop from a normal finish. For a quota stop, use `reset_at` (the blocking quota reset recorded at turn completion, in Unix seconds, or `null` if unknown) to decide when to continue. To switch models as soon as the job is idle or ended, run `cx resume JOB --model MODEL --effort LEVEL`, then send the next message with `cx say JOB TEXT`. The job keeps its thread and workspace and saves the selected model and effort for future turns. Omit either option to keep its recorded value, or use `--hard` to set effort to `high`. Then:

1. Handle the event: `cx show JOB` for the report, `cx result JOB` to collect it, `cx say JOB TEXT` to continue. A `say` starts a new turn when the agent is idle and resumes an ended job with a saved thread and an available workspace before delivering the message. The brief phase `completed` identifies a `done` job that `say` cannot resume. Its completion arrives as a new event. Use `cx say JOB @FILE` for long messages that exceed the local command-line limit.
2. Start the same command again. It resumes from its saved cursor. On exit 124 (time limit) or 9 (no selected host could be reached), start it again. Exit 14 means another `--any` wait holds the cursor and this one watched nothing: do not retry in a loop, use another `--cursor`.

Use `cx wait --all --cursor batch --job linux:p/a1 --job linux:p/a2 --timeout 55m` to wait for every selected job to settle. A command job settles when it reaches a terminal state. An agent job settles once its latest turn is sealed and it waits for the next instruction; its row reports `event: idle`. `cx wait --job A --job B` with no other filter implies `--all` and says so on stderr. It emits one JSON array of terminal summaries, including jobs that already ended. An empty selection returns an empty array. Turn completions, questions and admission notices do not end this wait. The command returns 0 for success or the first nonzero terminal code in output order, using the same per-job codes as `--any`. A failed command job has terminal code 1 and reports its process exit code in `exit_code`. An observation timeout returns 124. Both modes share the session cursor, but `--all` takes no observer lock. If an `--any` wait is active on the cursor when the batch completes, that wait still reports the same jobs; otherwise a later `--any` does not repeat them. Selected jobs that are still being submitted are waited for in both modes. Use `--all-sessions` to observe across sessions in either mode.

Read both `event` and `status` from the JSON line, even when the wait command exits nonzero.

| What you receive | What to do |
| --- | --- |
| `event: question`, `status: waiting_input` (exit 6) | For a question at the end of a turn, use `next` to fetch the report for that turn. Reply with `cx say JOB TEXT` once you have the answer. |
| `event: completion` | A turn has finished. If its status is still `waiting_input`, leave the question pending. The same turn can emit both a question and a completion with distinct event IDs. |
| `event: submission`, `status: submit_failed` (exit 8) | The job never started: its background submission failed, for the reason in `reason`. Submit it again with `--force`, or to another host. With `status: submit_unverified` the host may still have registered the job, so run `status_command` first. |
| `event: terminal` | Run `status_command` and compare generations. The event records the generation that ended. If the node has already seen a newer runner state, `current` includes that observation. Use `next` to collect the sealed `recoverable_turn` or attempt collection of the unsealed `report_turn`. The command looks up the job currently registered on the host. A successful command job reports `done` with code 0. |

If the first turn times out, a terminal event can report `completed_turns: 0` and `interrupted_turn: 1` with an empty `next`. The worktree can still contain edits. If the current generation has ended, check `cx ls JOB --brief`. A fresh phase of `ended` indicates an agent job with its saved thread and workspace available. Run `cx resume JOB` to start a new runner for that job, or send a fresh `cx say JOB TEXT` to resume and deliver a follow-up. Observe again to learn whether the interrupted turn produces a result. If the checkout was reclaimed or the job was a command, inspect its status and collect any sealed results identified by the event. If a newer generation is already active, continue observing that generation.

Rearm the same session and cursor after each event. Use `event_id` to recognize retries. The AI host must surface the background command's output to the managing session for it to act on an event.

A new cursor starts from the current state, so jobs that finished before it existed are not reported unless you name them: a job given with `--job` that is already idle or ended, and that this cursor has never reported, is returned at once. When you first start watching a whole session (or switch cursors), check `cx ls --active --brief` once and collect the idle jobs, or add `--from-start` to replay retained events. On a session with a long history, `--from-start` replays old jobs one event at a time. A cursor name this session used before resumes from its old position and reports everything finished since then, so pick an unused name for a fresh start. Narrow the watch with `--project P`, `--host H`, or `--job HOST:PROJECT/JOB`. Each flag is repeatable. A job must match every filter supplied. Changing `--job` values keeps the same session cursor. Cursors are kept per session, so watchers of different sessions never share events. A disconnected host is retried on its own while the others keep being watched. Do not poll `cx status` in a loop, wait on each job separately, or use `cx result --wait` to watch jobs.

**Sessions.** Jobs belong to the session that dispatched them, detected from `CX_SESSION`, then Claude Code, Codex and OpenCode session variables. Where none is set, dispatching and multi-job waits stop with exit 2. Set `CX_SESSION` or pass `--session NAME`. Waits and `cx ls` include a job you name by its address whichever session it belongs to. To watch every session pass `--all-sessions`, and for dispatch without a session pass `--no-session`. `cx adopt JOB [--session NAME]` moves an existing job into a session. Agents dispatching their own jobs get `CX_SESSION=HOST:PROJECT/JOB`.

`cx interrupt JOB` stops an active turn. `cx resume JOB` restarts a recoverable agent job. Use `cx say JOB TEXT` to answer a question reported at the end of a turn. For engine requests, use `cx requests JOB`, then `say --request`, `reply`, `approve` or `deny`.

For ordinary input, `cx say` prints the ID of the message accepted into the node's inbox. To inspect its delivery when a turn fails, pass that ID to `cx wait JOB --message ID`. The stderr summary reports the recorded inbox outcome and adds the turn and workspace activity when the selected turn is linked to that ID. If delivery is uncertain or still queued, check the current job and its logs before sending another instruction. If the turn failed after delivery, inspect the existing workspace and recent sealed results. To continue only the unfinished work, send new instructions with `cx say JOB --op-id NEW_ID @CONTINUATION_FILE`. A retry of that send uses the same job run, ID, and content.

### Job messaging tools

- `cxrun_send` posts a message to the parent, a `PROJECT/JOB`, or a `#CHANNEL`. Read a job's outgoing messages and ask IDs with `cx outbox JOB`, or follow them with `cx tail JOB --messages --cursor manager`. To check for questions across jobs, for example after a restart, run `cx outbox --any --active --to parent`: `--active` skips jobs that have ended, and `--host HOST` (repeatable) limits the hosts. The list includes questions you already answered.
- `cxrun_ask` sends a question to the parent. Use `cx say JOB --request ask-N TEXT` to answer it. A blocking ask returns the answer in the tool call, subject to its timeout. A non-blocking ask returns immediately with its request ID. The answer enters the job inbox and may arrive later or never. To verify the request's generation, pass the generation from its outbox record with `cx say JOB --request ask-N --generation GEN @FILE`. Keep working on what you can and check `cxrun_inbox` when the answer would help.
- Submit with `--no-tools` to leave these tools out, for example for a self-contained review that should not stop to ask anything. Then tell the agent in the prompt to decide open points itself and list them in its report.
- `cxrun_inbox` consumes queued messages during a running turn. It returns a mapping from message IDs to text, with `text` and `in_reply_to` fields for answers sent with `--request`. A message consumed by the tool is delivered once. The runner can also deliver pending messages directly, either as steering where supported or as input for the next turn.

## Project channels and group discussion

Channels are shared, persistent message streams for one project. Use them when several agents (or several managers) need the same information: a progress board, proposals and decisions, or a discussion among jobs. Use `cx say` or `cxrun_ask` for one-to-one exchanges. cx provides the channel; how a discussion is organised is up to you.

```sh
cx chat post review "Plan: split the parser work into two jobs" --type proposal
cx chat post review @notes.md
cx chat read review                      # all messages
cx chat read review --cursor manager     # only messages since this cursor's last read
cx chat read review --latest             # newest message per author: a status board
cx chat wait review --mention reviewer   # block until someone writes @reviewer
cx chat forward linux:p/worker 7 review  # copy a job's outbox message 7 into the channel
cx wait --any --chat review              # job events and channel messages in one watcher
```

- **Types.** `--type` is one of `discussion` (default), `report`, `proposal`, `decision` and `escalation`. Readers filter and summarise by type; use `decision` for conclusions that later work depends on.
- **Authors.** A post records the session (`CX_SESSION`) as author and `CX_ROLE` (default `manager`) as role. Inside a job, the author is that job.
- **Agents.** Jobs post with `cxrun_send` to `#CHANNEL`; their messages appear in the job outbox. Read them with `cx outbox --any --to '#CHANNEL'`, or copy one into the shared channel with `cx chat forward JOB SEQ CHANNEL` so other agents and managers see it there.
- **Mentions.** `@NAME` in a message is matched as a whole word; `chat wait --mention NAME` returns when one arrives.
- **Cursors.** `read` and `wait` accept `--cursor NAME` to remember progress, and `--since N` to start after sequence N. Cursors are independent of the job-event cursor of `cx wait --any`; with `--chat`, that watcher reports channel messages alongside job events.
- **Storage.** Each project's channels live as a Git history on the default submit host (`<state>/repos/PROJECT-meta.git`), so they survive restarts and can be read back at any time. Every post carries a random token: retrying a post after a lost connection does not duplicate it. On a macOS controller, `decision` posts are also journaled locally in the project's output directory as `decisions.jsonl`.
- **Page for people.** `cx web` serves `http://127.0.0.1:7717/` (`--port N` to change it) to browsers on this computer: load, memory and disk of every host, and each unfinished job with its model, effort, status and session. It is read-only and queries the hosts only while the page is visible, about every 30 seconds.
- **Overview.** `cx overview` summarises your session's jobs together with the project's channels; add `--all` for every session or `--project P` to pick one.

## Share memory and progress

- **Memory.** The dispatching controller sends three context layers with every agent job as `$CX_CONTEXT`: shared `~/.config/cx/context/`, project `~/.config/cx/projects/PROJECT/context/` (wins on name clashes) and host `~/.config/cx/hosts/HOST/context/` (as `host/`). Keep each `MEMORY.md` a short index; agents read it first and open linked files only when relevant. Update them whenever a durable rule or host fact is learned. Only the manager edits them; agents and sub-managers send proposals to the parent, and the manager decides what to keep.
- **Sub-managers.** A manager on another host dispatches from its own `~/.config/cx/`. Mark that host `manager = true` in `hosts.toml`: each submission to it first refreshes its read-only copy of these layers when they changed (`cx context push HOST` forces it). Its own extra project layers are left untouched.
- **Opting out.** Use `--context project`, `--context shared,host` or `--context none` on `run` and `agent` to start a job without some or all layers.
- **Progress board.** Use `cx ls --brief` for the current phase, last turn outcome, turn counts, applied turns by repository, and plan step. In `cx ls --brief --json` or `cx overview --json`, read `last_completed_status` to check the last finished turn. A runner can return to `waiting` after a failed turn. For a rate-limited job, use `cx ls JOB --brief --json` to read its known `rate_limit.reset_at`. For extra notes, ask agents to `send` one line to `#board` when they start, finish or block, and read `cx outbox --any --to '#board' --latest` (newest line per job).

## Watch context and usage

Use `cx ls --usage` to see token use by project, job and role. The view flags jobs with several turns and high context use. Set `--usage-top`, `--usage-turns` and `--usage-context` to tune it. The listing and sealed results show cached input, fresh input and output separately.

When a turn reaches the context advisory threshold, `cx outbox JOB` and `cx result JOB` offer three choices. Continue, compact in place with `cx compact JOB` and continue the same job (recommended), or ask for a handoff summary and start a new job only when the task changes. Set `--context-warn N` on a new job to change the threshold. Use 0 to disable the advisory. See the [usage reference](reference.md#context-and-token-usage) for controller defaults. A successful `cx compact JOB` receipt reports `accepted`. You can send `cx say JOB TEXT` immediately. cx keeps the message in the inbox until the compaction turn ends. Follow `cx tail JOB` for the `compact/completed` event and its outcome.

`cx wait --any` returns an `outbox` event with `outbox_type` `quota_warning` when the account passes 80% and 95% of a limit. Finish or hand off the important jobs first, hold back new ones, or switch models or hosts. `cx limits --history day` (or `hour`) shows how the quota moved and which jobs used the most tokens. See the [quota reference](reference.md#account-quota).

Use `cx doctor HOST --json` to see the controller’s recent disconnects and reconnects alongside the current node status.

## Run many jobs at once

- Split work along file boundaries: give each set of files to one job, and keep each job to one change that can be collected on its own. Start a separate job for new findings instead of queueing them into a long-running one.
- Name the paths each job owns and the paths it must not touch in its own prompt, or restrict its writable paths with `--own PATH`.
- Keep one background `cx wait --any` per session and handle every event line. Restart it when your job list changes; narrow it with `--job` rather than filtering its output.
- For multi-turn jobs, plain `cx apply JOB` applies only the turns after the last one you applied. When jobs conflict on the same files, redo one on the new base with `cx rebase` instead of merging by hand.
- Bring inputs that Git ignores into snapshots with the project `--include` list.
- When a job stops on a usage limit, check `rate_limited` and `reset_at` in its event. Messages queued before the stop wait until the reset instead of failing one turn after another; a message sent afterwards, or a resume, tries again. Use `cx resume JOB --model MODEL --effort LEVEL` to switch models in the saved session. Use `cx rebase JOB TEXT --host H` to continue on another host or account.
- Collect a batch of similar jobs together once all of them have finished.
- After cx is updated on a host, a job that was already running keeps its old runner: further turns, including `agent --continue` and `say`, run on that process. `cx ls` marks such jobs with `runner_outdated` ("runner predates installed cx"). To move an agent job to the installed cx, wait until it is idle (or run `cx interrupt JOB`), then run `cx resume JOB --effort LEVEL` with its current effort; this restarts the runner in place and keeps its thread and workspace. Do not use `cx close` for this: it releases the snapshot checkout, and the job can no longer be resumed. Command jobs finish on the runner they started with.
- A job waits for an admission slot, earlier queued jobs, and the host load check. Submit with `--now` to start at once, or run `cx admit JOB` for a job that is already queued. Both ignore the slot limit, the queue order and the load check. `cx admit` also starts the job when free disk space is below `min_free_bytes`, but fails with less than 5 GB free; `--now` keeps to `min_free_bytes`. Use them for urgent or short work, since they add load beyond the configured slots.

If the node is unreachable, `cx close JOB` queues the request on the controller for the known run and reports the transport failure. A subsequent `cx ls` that reaches the node resends the request with its original command ID and source. While delivery is unconfirmed, `cx status`, `cx ls`, and `cx result` report “pending close since” with the request time (`pending_close_since` in JSON). Run `cx ls --host HOST` after the node recovers. For a run this controller has never observed, supply the target run ID with `cx close JOB --run-id ID`.

## Troubleshoot

### Linux socket tests hitting EMFILE

If a test opening many sockets reports `EMFILE` (errno 24, too many open files), check the open-file limits inside the command job. A login shell can have different limits. This example raises the soft limit only for the test and its children when it is below 8192. Choose a value that fits the test and stays within the hard limit.

```sh
cx run HOST DIR socket-check --cmd -- bash -c '
  soft=$(ulimit -Sn)
  echo "nofile soft=$soft hard=$(ulimit -Hn)"
  if [ "$soft" != unlimited ] && [ "$soft" -lt 8192 ]; then
    ulimit -Sn 8192 || exit 1
  fi
  exec cargo test
'
```

If the hard limit is lower, reduce test concurrency or choose another host. This command leaves the host configuration unchanged.

### Common symptoms

| Symptom | Cause and action |
| --- | --- |
| `waiting for other submissions to release snapshot mirror` | Several submissions of the same repository take turns writing its snapshot. Leave the command running; it waits up to 10 minutes. |
| `waiting for lock PATH: … deadline exceeded` | Another cx process on the same machine held that file too long. Retry the same command. |
| `nothing was submitted` | The submission timed out before it reached the node. Retry the same command. |
| The submission continues in the background, or a row shows `registering (unconfirmed …)` | The job may already be queued or running. Check `cx ls` instead of submitting again. |
| `worker exited before acquiring ownership: …` | The job's runner failed to start; the text after it is the runner's own error. |
| `waiting for node response … deadline exceeded` during `cx wait` | The host is slow or the link dropped. The job keeps running and its events are kept; run the same `cx wait` again. |
| `transfer … deadline exceeded` | The node was too busy or the link too slow. Retry. |
| `cx ls` times out over a slow link | Use `cx ls --active`, which asks only for active jobs. `cx status JOB`, `cx wait --job` and `cx tail` also keep working. |
| `cx close` says teardown or cleanup is still pending | The close was accepted and the node is finishing. Run `cx close` again later. |
| `cx close` refuses because the node does not answer | The job may already be running. Check `cx ls` once the node answers, or pass `--force`. |
| Submission or `wait` exits 13, or the job shows `queued` | Read `queue_reason`. If disk space is below the node's minimum, free space on that host (`cx hosts HOST` shows free bytes), or start one job anyway with `cx admit JOB` while at least 5 GB is free. This includes `local`: a full disk on the controller machine queues its own jobs. For a slot, FIFO or load delay, an urgent job can use `--now` or `cx admit JOB`. |
| `queued (waiting for cache maintenance)` | The runner has passed admission and has waited about two seconds to publish its cache leases. It continues automatically when the current cache update finishes, so `cx wait` keeps waiting and does not exit 13 for it. Jobs can start while maintenance is measuring cache sizes. |
| Pinned cache over budget | Run `cx host HOST --cache` to read the last scan’s sizes, protected entries, and pin sources. This host warning can appear alongside successful jobs. Check the individual job’s queue reason for admission delays. |
| `privileged` after the status | The job runs with `--sandbox danger-full-access`. |
| `runner_outdated` | The job still runs the cx that was installed when it started. For an agent job, once idle: `cx resume JOB --effort LEVEL` with its current effort. Do not close it; that releases the checkout. |
| No events for a long time | The stall watchdog acts after `--stall` (10 minutes) without engine progress: it queues or steers a nudge, then interrupts and continues, then restarts the engine, then stops with `stalled`. Activity the engine does not stream, such as OpenCode subagents, counts as progress. Check `cx ls JOB --brief` and `cx tail JOB` before intervening. |
| `turn N not sealed yet` from `cx result` | The turn is still running, not failed. Use `cx result JOB --wait` or `cx wait`. |
| `unknown host` inside a job | Jobs cannot dispatch to other hosts; the manager dispatches cross-host steps. |
| Repeated `waiting_input` with no question you can answer | List requests with `cx requests JOB` and answer with `cx say JOB --request ID TEXT`; for an ask in `cx outbox JOB`, use its `ask-N` ID. |
| `cx result` exits 44 | Collection failed or the result is unavailable; the message is on stderr. Retry after checking `cx doctor HOST`. |
| `cx show JOB` reports a transport interruption | The diagnostic describes the SSH path used for observation. cx retries within its transport budget and reports the phase and elapsed time on stderr. If `observation_via` is configured, `show` and `wait --any` job polls can retry through that relay using the same target. After exit 9 from `show`, use the original job ID to retry the query. |

Project definitions are kept in `~/.config/cx/projects/NAME.toml`. Remove definitions created for one-off work when it is finished, so later submissions do not have to disambiguate between projects that mount the same repository.

## Other commands

- **Event history.** `cx events JOB`, `cx plan JOB` and `cx diff JOB` print the recorded events, plan updates and diff events of a job; `cx tail JOB` follows its log. For a command job it follows the command's output. When a background submission fails, `cx wait --job` exits with code 1 within one poll and names the failure, and `cx wait --any` without `--job` returns a `submission` event.
- **Codex-only controls.** For Codex jobs: `cx history JOB` (thread history), `cx threads JOB`, `cx undo JOB --before TURN`, `cx settings JOB --scope turn|thread --model M --effort E`, `cx review JOB --target JSON`, `cx limits JOB` and `cx usage JOB` (account limits and usage), `cx mcp JOB …` and `cx rpc JOB METHOD` for the engine's own MCP and RPC surface. Other engines reject them; see the engine capability table in the [reference](reference.md).
- **Host settings.** `cx host HOST` prints a node's configuration; `cx host HOST --set NAME=VALUE` changes one setting (see the reference for names).
- **Baselines.** `cx mirror DIR` (or `--project P`) publishes a snapshot of the source with its Git history and current branch refs to the default submit host, without starting a job, and prints its ID. Reuse it with `--snapshot ID`; later transfers send only what changed.
- **Local checks.** `cx test ARGS…` runs the program named by `CX_TEST_COMMAND`, and `cx gate DIR ARGS…` runs that directory's `scripts/gate.sh`, passing arguments and exit codes through.
- **Versions.** `cx version` prints the controller build; `cx setup HOST` installs or upgrades a node.

## Work while the manager is away

Jobs run on their hosts without the controller and keep their state on the node. An agent that needs an answer ends its turn with `STATUS: QUESTION`. The job keeps its thread and continues when the manager replies with `cx say`. After reconnecting, reuse your `cx wait --any` cursor or run `cx ls --active --brief` to see running, queued, submitting, and waiting jobs across all hosts and sessions. Repeat `--host HOST` to limit the listing and its usage totals to selected hosts. Add `--json` for structured output. Changing host, project, or job filters keeps the same session cursor. A second `--any` wait on that cursor exits with code 2 and reports the active observer’s PID and start time. Use `--cursor NAME` for an independent cursor, or stop the other wait if you started it.

Use `cx status HOST` for a JSON listing of jobs across sessions on a configured host. Use `cx status HOST:PROJECT/JOB` for one job. Host status, unfiltered `cx ls`, and `cx overview` work without a local project definition. When a host is unreachable, `cx ls` shows its cached jobs with the time of the last successful observation. In JSON listings, check `stale` and `as_of` before acting on a cached job status. After three failed connections in a row, waits and listings of all hosts share a retry interval of up to one minute per host; `cx ls --host HOST` tries at once. When the host answers but its full listing times out, `cx ls` re-reads the jobs the cache shows as active one by one. Those rows have `stale: false`; active jobs that no longer exist are dropped.

## Collect, review, and clean up

1. Use `cx result JOB` to collect and preview a sealed turn. Add `--full` for the full report, `--path` for its absolute local path on one line, `--json` for metadata and artifact paths, or `--log` for the full log. Use `--turn N` to select a turn. By default, cx selects the active turn or the latest sealed turn if the job is idle. Add `--wait` to wait for the selected turn to seal. The overall deadline covers status lookup, waiting, and collection. It defaults to `CXRUN_MONITOR_TIMEOUT` or 24 hours. Collection also has a per-turn limit of `CX_COLLECT_LIMIT` seconds (30 minutes by default). An explicit `--timeout` sets the overall deadline and overrides the collection limit. Result node calls time out after 120 seconds without progress by default. Set `CX_TRANSFER_IDLE` in seconds to change this window. Exit 124 indicates an observation deadline, including during status lookup without `--wait`. An interrupted archive transfer or collection deadline exits 9 and gives a retry command pinned to the original run and turn. Remaining collection errors and unavailable results exit 44 with a reason. If the job ended before sealing the requested agent turn, use `cx patch JOB --refresh --full` before closing to export the retained snapshot worktree. `--path` can reuse a cached report and downloads the standard archive on a cache miss.

   For a command check with large build outputs, use `cx result JOB --wait --summary` directly. It returns JSON with the command report (up to the last 64 KiB of output), exit code and diffstat without transferring patches or artifacts. Add `--exit-code` to propagate the command exit code. Keep the job available for `cx result JOB --run-id ID --turn N --full` using the returned identifiers. A separate `cx wait JOB` can prefetch the archive.

   For command jobs, the result reports the process exit code. For failures, it can also show a short log excerpt near the last reported nonzero exit or the first error line. JSON exposes these as `exit_code` and `failure_context`. Use `--log` to read the entire captured output.
2. Inspect all changed repositories with `cx patch JOB`, or use `cx patch JOB --full --repo PATH` for a single repository. Use `cx apply JOB` to apply changes across all repositories or add `--repo PATH` to select one. Commit through the project's Git workflow.
3. By default, `cx patch` and `cx apply` start after the last applied turn for each repository in the job run, or at the selected result’s baseline if there is no apply record for that repository on that baseline. Patch headers show each starting turn. Use `--since-turn 1` for the cumulative patch or `--since-turn N` for turns N through the latest sealed turn. Add `--turn M` to pin the inclusive end even while the job continues. For just turn M relative to its predecessor, use `--turn M --incremental` with either command. An earlier start is clipped to the first turn of the selected baseline. Run incremental operations from the submitting controller. Ranges and `--incremental` query the node for the current job registration, including with `--repo`. A plain historical `cx patch JOB --turn M` can use the last cached registration offline. Add `--refresh` to check which registration currently owns the name.

   Use `cx refresh JOB [DIR]` to update a running snapshot job when the source advances. The default is the job's original source directory. Check the snapshot ID and activation time in `cx ls`. If the next result says `STATUS: QUESTION`, review the listed conflicts and reply with `cx say JOB TEXT`. The checkout keeps the conflict markers. After refresh, new patches are cumulative from the new snapshot until you apply a turn on that baseline. Earlier sealed results keep their original baselines and turn numbers.

   A preflight failure leaves the previous snapshot active. Follow-up input and reports show its ID alongside the requested snapshot until a refresh succeeds. Use `cx show JOB --turn N` or `cx patch JOB --turn N` to verify a sealed turn's changes. The live `changed_files` count comes from engine events and can miss shell edits.

4. If any selected repository has a conflict, `cx apply` reports the repository and files and leaves all selected repositories untouched. To resolve a single repository locally, select it with `--repo PATH --allow-conflicts`. Or run `cx rebase JOB TEXT` from the submitting controller to dispatch a follow-up against a fresh snapshot. If the current turn is active, cx queues the rebase until the turn is sealed and prints the controller log path. Repeat the command to replace pending text before the child is claimed. After a claim, use `--turn N` to retrieve the same child ID or retry a failed submission. The previous result is available to the child at `$CX_CONTEXT/rebase/result.json`.

   When another fix already covers a file, preview the range with `cx patch JOB --repo MEMBER --since-turn N --turn M`. Apply the rest with `cx apply JOB --repo MEMBER --since-turn N --turn M --keep-path FILE`. Each repeated `--keep-path` names an exact changed file within one repository. Its worktree and staged versions stay as they are, including untracked files. Resolve any existing unmerged index entries first. A typo or a selection covering every changed file stops before the checkout or apply log changes.

   The successful receipt records `applied_paths`, `kept_paths`, and the target index’s actual `result_tree`, which can include unrelated staging. A retry of the same range and selection on the same unchanged target reuses its latest receipt. Subsequent default applications start after M and compare newer changes against M's sealed contents, including for kept files. Use a new `--keep-path` to keep local edits again when a later turn changes that file. Inspect past choices in `cx ls --changeset ID --json` under `applications`.

   To continue after a rate limit or host outage, run `cx rebase JOB TEXT --host H [--profile P]`. The child starts from the current source plus the sealed turn’s cumulative changes. Merge conflicts stop dispatch without editing the source checkout. If the old host is unreachable, use a result already collected by the controller, optionally selecting it with `--turn N`. Omit `--profile` to use the destination’s default.
5. Run `cx ls` on the controller that ran `apply` to see the highest applied turn for each repository on the current baseline. The table shows it in the APPLIED TURN column, and JSON shows it in `applied_turn`.
6. Use `cx close JOB` to end a job and release its private checkout once unused. A closed snapshot job cannot be resumed. A node releases the checkout of a command job by itself one day after the command ends and keeps the record, log, result and patch. Files outside the patch, such as build output, go with the checkout, so collect them as artifacts or copy them in time. Agent jobs keep their checkout until they are closed. Add `--reason TEXT` to record why it was closed. `cx status`, `cx result` and `cx ls` report the closing command, controller host, session and request time, plus the reason when supplied. Missing attribution on older jobs appears as `unknown`. Closing or cleaning a job also removes its private temporary directory. If the close observation times out, the node keeps working. Use `cx close JOB --json --cmd-id ID --timeout 20s` with the reported ID to wait for the same cleanup. Collect what you need before using `cx clean JOB` to remove terminal job state.

Judge task completion using the job state, exit code, and report together.

A pinned-cache warning, printed once per host after the `cx ls` rows, reports that protected caches exceed the maintenance budget. The cache budget does not affect job execution. Periodic scans of a large cache are spaced out in proportion to how long the last one took, so they do not keep the disk busy. Another scan follows the end of a job, so space can come back some minutes after a large build finishes. Go build entries that no build has used for 6 hours are deleted even from caches that open jobs hold. A job left open without activity for 3 days stops protecting its caches. A later resume starts a fresh Go build partition and rebuilds what it needs. Low free disk space can queue new jobs under the separate `min_free_bytes` setting. While jobs wait for free space, cx first trims its own caches; if that is not enough it runs `go clean -cache` on the host user's own Go build cache (at most every 10 minutes), which only costs rebuilds.
