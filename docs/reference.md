# cx reference

Use `cx --help`, `cx COMMAND --help`, and `cx node --help` for command discovery. See the [manager guide](agent-guide.md) for job workflows and the [installation guide](agent-install.md) for setup.

## Host configuration

The controller reads `~/.config/cx/hosts.toml`. The built-in target `local` runs under the controller account. A top-level `hosts_cmd` adds [hosts printed by a command](agent-install.md#list-hosts-with-a-command).

| Setting | Meaning |
| --- | --- |
| `hosts.<target>.ssh` | OpenSSH alias for a remote target. The user's SSH configuration supplies authentication and host-key policy. |
| `hosts.<target>.cx` | Node binary path. Remote default is `.local/bin/cx` under the execution account's home, with `.exe` on Windows. |
| `hosts.<target>.state` | Optional node state root. Use a private local volume. |
| `hosts.<target>.via` | Configured relay target. Its SSH configuration resolves the next hop. |
| `hosts.<target>.observation_via` | Optional alternate cx relay target for transport failures in `cx show JOB` and the job polls in `cx wait --any`. |
| `hosts.<target>.platform` | Target OS and architecture as `GOOS/GOARCH`, detected and recorded by setup. |

Configure the primary and alternate relays so the target's `ssh` alias reaches the same host and execution account through both, with the same verified OpenSSH host key. If your SSH config uses `HostKeyAlias`, use the alias for that pinned key on both relays. Both routes use the target's configured binary, platform, and state root. For example, a host with `via = "relay-main"` can also set `observation_via = "relay-backup"` when both relay names have their own entries. With an alternate configured, cx gives the primary seven seconds to reach the target during these observations. The alternate shares the observation deadline and handles network interruptions such as a reset or wire silence. If SSH rejects a host key or authentication, cx reports the rejection from that route. Setup, submission, and job controls use the primary route.

On controllers with SSH multiplexing, cx limits node connections to eight simultaneous sessions per SSH master. Long observations and streams can use six, leaving two available to short requests. Separate cx processes share this limit. A request can time out while waiting for a session.

Each remote `cx result --wait` observing an unfinished turn uses a long session. Result downloads and snapshot streams compete for the same slots. For a batch, run one `cx wait --any` with repeated `--job` flags, then collect completed turns in small batches with `cx result JOB --turn N`. A result deadline with `waiting for SSH session` and `SSH client not started` identifies a local wait for a slot. Once capacity is available, use the retry command printed on exit 9 to collect the same run and turn.

`cx setup HOST` installs or reuses the node binary and initializes the state root, preserving an existing `host.json`. Local setup uses the same default install path under the controller account's home. Keep the checkout and Go available for a cross-build, or provide a matching binary with `CX_SETUP_BINARY`. A Linux target or relay with Go can compile the node. Setup uses the installed center when available and bootstraps it if its binary is missing. Linux upgrades can use rsync for binary deltas. Submissions can bootstrap a missing node and use an installed node as-is. Run `cx setup HOST` to upgrade it.

Review the execution host's `host.json` with `cx host HOST`. Update an individual setting with `--set`. For example, `cx host local --set slots.agent=2` changes agent concurrency. Edit named profiles in the JSON file on the execution host.

| `host.json` key | Meaning and default |
| --- | --- |
| `slots.agent`, `slots.test` | Positive limits for concurrent agent turns and command jobs, respectively. Each defaults to 10 on Linux, 6 on Windows, and 3 elsewhere. Direct node starts can select a category with `--slot-class`. |
| `slots.system` | System category limit, default 1. Unspecified custom categories use the platform default. |
| `load_cmd` | Optional admission check for all categories. It runs under `sh` on Unix or `cmd.exe` on Windows. Exit 0 allows admission. |
| `min_free_bytes` | Free space required on the state volume. Default is the larger of 20 GB and 5% of the volume. Set 0 to disable the free-space threshold. `cx admit JOB` starts one queued job below this threshold while at least 5 GB is free. |
| `cache_max_bytes` | Budget for cx-managed build and package caches. Defaults to the smaller of 50 GB and 10% of the state volume. Set an explicit byte count to override it. |
| `env_file` | Private UTF-8 environment file for jobs. Use `KEY=VALUE`; blank lines and full-line comments are allowed. `${NAME}` expands to an earlier value in the file or the runner's environment (for example `PATH=C:\tools\bin;${PATH}`); everything else is literal. The last assignment for a key wins, and a job's own `--env` overrides it. |
| `default_profile`, `profiles` | Default account name for new jobs and the map of named accounts. `run`, `agent`, and `exec` accept `--profile NAME`; continuation and resume keep the recorded profile. Fork inherits it by default. |
| `profiles.<name>.engine_homes` | Maps `codex` to its `CODEX_HOME` directory, `claude` to its `CLAUDE_CONFIG_DIR` directory and `opencode` to its `OPENCODE_DB` database file. `agy` has no selectable account directory. |
| `profiles.<name>.env_file` | Uses the profile's file in place of the host file. An omitted value inherits the host file. Relative profile and environment-file paths are resolved from the node state root. |
| `psmux`, `mux_socket` | Windows psmux executable and server namespace. Defaults are `psmux` on PATH and `cx`. |
| `mux_session` | Existing psmux session started from the signed-in desktop; jobs open as its windows. Unset starts each job in its own session. |
| `elevated_mux_socket` | Dedicated psmux socket for a Windows administrator node. This socket must differ from its ordinary psmux socket. |
| `elevated_mux_session` | Existing administrator psmux session on the elevated socket. Use a state root beneath an administrator-only installation directory that also contains the node, psmux and its `.elevated-psmux` registry. |

`cx web [--port N]` serves a read-only page on `127.0.0.1` (port 7717 by default) with every host and its unfinished jobs. `cx hosts [HOST]` compares load, free resources, jobs and shells in a table. Use `cx hosts [HOST] --json` or `cx node facts` for all host facts. `engines.<name>` reports `path`, `version`, and `login_status` (`logged_in`, `logged_out`, or null). After setup, `cx doctor HOST --json` also reports state and cache checks and profile login probes. Use a smoke turn to verify credentials supplied through `env_file`.

## Projects and multi-repository snapshots

Put repositories that a job needs to mount together in the same project. `cx project init NAME --repo DIR [DIR ...]` writes their primary checkouts to `~/.config/cx/projects/NAME.toml`. Use `cx project ls` or `cx project list` to list projects, and `cx project show NAME` to inspect the configuration.

`cx run`, `cx agent`, and `cx snapshot` accept `--project NAME`. Without an explicit selection, cx uses `CX_PROJECT` or matches the source Git repository to a project. When the source belongs to a multi-repository project, cx snapshots all its members relative to their common parent. The source repository root becomes the job working directory, so sibling repositories are available at paths such as `../library`. With `workspace-write`, the job can edit every snapshot member. A source outside the selected project uses its ordinary snapshot layout. Go workspace discovery also runs and adds any additional repositories.

For local inputs such as an ignored build configuration, add `include = [".cargo/config.toml"]` to the appropriate `[[repositories]]` entry. At initialization, repeat `--include REPO:PATH` for each path or glob. `REPO` can be a checkout path or a unique repository directory name. Quote globs to pass them to cx and use paths relative to the repository root with `/` separators. Each entry must match a file. cx reports missing entries and stops the snapshot. Matched files travel with the snapshot and are excluded from collected patches. Keep credentials out of `include`.

Before starting an agent, run `cx snapshot DIR --project NAME --json` and inspect `repositories`. Each row names the actual local worktree (`source`), the source HEAD captured at freeze time (`source_head`), the snapshot commit (`frozen_oid`), and its Git tree (`frozen_tree`). `source_dirty` reflects the index and worktree when observed after freezing. `frozen_dirty` compares the captured files against their Git base with the source repository's Git rules. The frozen comparison includes all captured paths. The `include` list names files explicitly requested by the project. Submission's `--clean-base` check exempts these paths. A missing Git baseline gives null for these checks. `history` is `none`, `full`, or `limited`. A limited history lists its shallow boundary commits in `shallow`. Use the top-level `snapshot` ID with `cx run … --snapshot ID` to dispatch the inspected input. Submission reports added files by comparing the frozen tree with its Git base, excluding explicit includes. Later edits to the source do not change this list. The optional `--clean-base` check still checks both the current checkout and the frozen input. Omitting `--json` prints only the ID.

A destination can specify ordered `snapshot_sources` in the controller's hosts table. When dispatching or publishing a snapshot, cx checks the destination first, asks configured sources that hold the exact snapshot to publish from their own store, and confirms availability through its own route to the destination. A source connects to a directly configured destination in its own hosts table. Both sides verify the destination store identity before object upload. Sources share a five-minute attempt budget, capped at half of the controller's remaining deadline. After misses or unavailable sources, the controller uses its normal incremental and resumable publication. By default that goes straight to the destination. With `snapshot_relay = "HOST"` on the destination, it goes to that host instead, which sends the snapshot on; `HOST` also counts as a source. Both steps transfer only what the receiver lacks. If the relay does not answer or cannot send the snapshot on, the controller uploads directly.

Read the originating controller's receipt with `cx show HOST:PROJECT/JOB --submission` or inspect `snapshot_transfer` in `cx snapshot DIR --json`. It includes the target, source, initial cache hit, each attempted source and its outcome, and `controller_payload_bytes`. Each attempt's `payload_bytes` counts compressed snapshot archive bytes accepted by the sender's transport input, including retries. Control messages, task requests and SSH framing are outside this counter. A lost peer receipt has a null byte count. If the destination confirms the objects after a lost receipt, the source can be unknown. A peer hit uses zero controller payload bytes.

Snapshot agent jobs receive the path to `input/<snapshot-id>/snapshot-provenance.json` within the job's private checkout storage on the worker. It lists the snapshot ID and each member's snapshot-relative `path`, `source_head`, `frozen_oid`, `frozen_tree`, and `history`. After a refresh installs a new baseline, the next turn receives its path. Paths given to earlier turns still identify those turns' snapshots. The checkout's Git HEAD can be synthetic, so use the file for the relevant turn to verify the captured source. A non-Git input has `source_head: null`. Use `--with-history` when the agent needs to inspect source commits.

When the two samples disagree during freezing, cx reports the repositories and paths it observed changing. The diagnostic lists up to eight paths per repository and ten repositories, with totals for entries omitted. Retry once the inputs are stable. Only matching samples publish a snapshot ID.

Use `cx patch JOB` to inspect all changed repositories and `cx apply JOB` to apply their changes together. Select a member with the `# repo:` path printed by `cx patch JOB`. For example, `cx apply JOB /path/to/worktree --repo libs/core` applies the snapshot member `libs/core` to the local target worktree. Both commands start after the last applied turn for each repository in the job run. They use the dispatch snapshot when there is no apply record. Patch headers show each starting turn. Pass `--since-turn N` for N through the latest sealed turn, `--since-turn N --turn M` for an inclusive fixed range, or `--turn M --incremental` for M alone. A start before the selected baseline is clipped to its first turn. Explicit ranges and incremental patches look up the current job registration on the node. A historical `cx patch JOB --turn M` can use a cached registration. Add `--refresh` to look up the current registration. With one changed member, `cx apply JOB --keep-path FILE` accepts the local staged and worktree versions of that file for this range and stages the other paths. Repeat the flag for additional literal repository-relative paths. The receipt records the kept and applied paths. Run `cx ls` on the controller that ran `apply` to see the latest applied turn per repository.

Run `cx rebase JOB TEXT` from the submitting controller to dispatch a follow-up against a fresh snapshot. For an active turn, cx queues the request until the turn is sealed and prints the controller log path. A new request for that turn replaces the pending request until cx claims a child job. After the claim, repeat the command with `--turn N` to retrieve the same child ID or retry a failed submission. The child receives the sealed report and patches under `$CX_CONTEXT/rebase/`.

Use `cx rebase JOB TEXT --host H [--profile P]` to continue on another host with the sealed turn’s cumulative changes merged into the current source snapshot. The source checkout stays untouched. Merge conflicts stop dispatch and list the affected files. Omit `--profile` to use the destination’s default. If the source host is unreachable, cx can use a sealed result already collected by the controller. Specify `--turn N` to select a particular cached turn. The child’s patch is relative to its new snapshot.

Run `cx refresh JOB [DIR]` from the submitting controller to freeze a new baseline for a running snapshot job. `DIR` defaults to the original source directory. After the current turn seals, cx rebases the checkout before starting another turn. A conflict produces a `STATUS: QUESTION` result with the affected paths and leaves the merge state in the checkout. Use `cx say JOB TEXT` to give resolution instructions. If a follow-up was already queued, send it again after deciding how to resolve the conflict.

`cx ls` shows the current snapshot ID and its activation time. Sealed results keep their original baselines. New results use the refreshed snapshot, and the applied-turn tracker starts empty for that baseline. Turn numbers continue to increase.

If a refresh fails before installing the new snapshot, its question identifies the active and requested snapshot IDs. Subsequent turns can inspect or repair the active checkout. Their input, progress log, and report identify both snapshots until a refresh succeeds. Retry `cx refresh JOB [DIR]` before using that job to verify the requested snapshot.

`changed_files_source` names the origin of `changed_files` in `cx ls --json`, `cx status` and `cx show`. During a turn it is `engine_events`: files reported by the engine, without those written by commands. Once the latest snapshot turn is sealed it is `sealed_patch`, including an empty patch. An idle agent job whose turn is not sealed yet, for example after a usage limit, shows `null` with `unsealed` when the engine reported no files. `cx result` or `cx patch` seals the turn. Use `cx patch JOB --turn N` to inspect the changes.


### Module configuration

Set these optional top-level fields in `$XDG_CONFIG_HOME/cx/projects/NAME.toml`. The default location is `~/.config/cx/projects/NAME.toml`. cx reads the module table for submissions with `--module` and when refreshing a job with declared modules.

When applying a job without module claims, a registered project's module table supplies its hotspot patterns. For an unregistered single-repository job, `cx apply` reads the optional `.cx/modules.json` from the frozen snapshot using the JSON format below. Apply prints a skip notice when the project has no table configured or the optional file is absent. If the configured table is unreadable or invalid, apply reports the error as a hotspot diagnostic.

| Field | Meaning |
| --- | --- |
| `modules_file` | Preferred source. Read a repository-relative JSON file from the frozen snapshot. |
| `modules_cmd` | Alternative executable and argument array. It runs in a private snapshot checkout with a minimal environment. Choose one module table source. |
| `modules_output_bytes` | Module table byte budget. Defaults to 1 MiB. |
| `context_output_bytes` | Byte budget for each context package. Defaults to 1 MiB. Truncated packages carry a notice. |
| `modules_repo` | Snapshot repository path or unique repository directory name where the command runs. Defaults to the first configured repository present in the snapshot, or the source repository if the snapshot uses a standalone layout. |

```toml
modules_file = "tools/modules.json"
modules_repo = "app"
```

```json
{
  "modules": [
    {
      "name": "api",
      "paths": ["internal/api/**"],
      "deps": ["shared"],
      "context": ["./tools/context", "api"],
      "accept": [["go", "test", "./internal/api/..."]],
      "hotspot": true
    },
    {
      "name": "shared",
      "paths": ["internal/shared/**"]
    }
  ],
  "hotspots": ["go.mod", "go.sum", "**/*_gen.go"]
}
```

`modules` and `hotspots` are optional. Each module has a unique, filesystem-safe `name`. Its other fields are optional. Paths are relative to the configured repository and use forward slashes. Literal paths cover that path and its descendants, glob characters match within a path segment, and a `**` segment matches zero or more segments. Claim conflicts use the literal directory prefix of a glob. `deps` names direct dependencies. `"hotspot": true` in the JSON module record flags the module during dispatch. Project apply operations are serialized within the applying controller’s `CX_HOME` and `cx apply` prints files matching the table's `hotspots`.

A module may set `exclude_paths` to an array of literal repository-relative paths, for example `"exclude_paths": ["internal/api/parser"]`. Each path removes itself and its descendants from that module's declared writes. Other selected modules can cover that subtree. Missing exclusions keep the original scope. A conflict is cleared only when the excluded subtree covers the entire candidate intersection under both writers' path rules. When a writable agent job uses exclusions, the `module-write-scope` acceptance check reports changes outside its combined declared scope. `--no-accept` skips this check with the other acceptance checks. Use `--own` to restrict filesystem writes during a turn.

| Option | Meaning |
| --- | --- |
| `run`, `submit`, `agent --module NAME` | Claim a module. Repeat to claim more. With no configured module table, use a literal repository-relative path prefix. A named module table requires a snapshot-backed job. |
| `--module-override REASON` | Allow overlapping claims and record the reason in the job input and submission log. |
| `--changeset ID` | Record a changeset, export it as `CX_CHANGESET`, and add the Git trailer instruction `Changeset: ID` to the agent's first prompt. |
| `--accept COMMAND` | Run a shell command from the agent's working directory after each agent turn. Repeat to add checks after the module's checks. |
| `--accept-timeout DURATION` | Limit each acceptance command. Defaults to 20m. |
| `--no-accept` | Skip the module and explicit acceptance commands. |
| `ls --module NAME`, `ls --changeset ID` | Filter jobs by a declared module or exact changeset ID. Multiple module names match any supplied name. Use `--all` to search all sessions. |
| `result --reads [--all]` | Print the selected turn’s read record as JSON or retained read history as JSON lines. |
| `run --json`, `submit --json` | Print the job address and `claims_unchecked` host list. |

`cx submit` takes the same arguments as `cx run`. Before dispatch, cx compares the requested scope with current writable jobs on reachable hosts. Overlap returns exit 15 and lists the jobs. Use `--module-override REASON` to proceed and record the reason. Direct dependencies with active writers get a separate advisory. Path overlap is scoped to a project and repository, with approximate case folding for Windows and Darwin. When a host cannot be checked, dispatch warns and includes that host in `claims_unchecked` with `--json`.

Use `cx run HOST DIR --batch FILE` to submit agent prompts for one destination. Each UTF-8 TSV row contains a tag, a prompt filename and optionally a JSON string array of modules. Omitting the third column inherits the shared `--module` options. An empty array clears them. A batch checks the destination configuration once and reads each configured host’s claim listing once per writable project. Submissions that share a controller cache can reuse a recent complete observation for matching projects and endpoints. If an overlapping query fails, only concurrent submissions can reuse that failure. The next submission queries again. Admission checks current controller reservations, discards observations invalidated by a restart, and can recheck individual overlapping writers. The JSON output contains one receipt per accepted job.

The check is advisory. A shared controller cache serializes admission of conflicting submissions, including pending writers. A change made by refresh, resume or another controller is visible to a new batch when the node reports it. Resume excludes the same run. Fork and rebase name an active source and suggest closing it first. Automatic continuation and refresh also check scope. A refresh pins its definitions to the new effective baseline. Earlier turns retain their original definitions.

The node runs context generators in private snapshot checkouts with a 5m limit per command. Successful stdout is published as a set under `$CX_CONTEXT/modules/<baseline-version>/NAME.md`. The prompt lists the declarations, dependencies, paths and any failures, and the resulting turn references that version. The commands run as the node execution account. `modules_cmd` runs project code as the controller account in a private snapshot checkout with a minimal environment and a timeout.

After a round seals, the node starts acceptance asynchronously in a disposable checkout of its baseline with the sealed patch and declared artifacts. Module checks run from their repository and explicit checks run from the job's working directory within the disposable checkout. The next agent turn can proceed while acceptance runs. `cx result --json` reports `acceptance` as `none`, `pending`, `passed`, `failed`, `interrupted`, or `unknown`. When available, `acceptance_checks` includes each command, exit code, duration in milliseconds, output tail and truncation indicator. Acceptance results arrive separately from the immutable result archive. An `acceptance` outbox event also reports the final status. For an in-place job without a sealed snapshot baseline, acceptance reports `unknown`.

`cx apply` stages patches and reports matching hotspot paths. Global hotspots also apply to jobs with no declared modules. `cx ls --changeset ID --json` reads the applying controller’s application facts, with the operation, turn, role, physical target identity, HEAD at application and resulting index tree. An unborn target branch has a null HEAD. The optional `node` field carries live state. Find final commits using the `Changeset: ID` trailer.

For externally integrated work, `cx integrate JOB --turn N --revision OID --module NAME` records the target and releases the named claims on the node. Use `--tree DIGEST` to record a tree instead. Supply a full 40- or 64-digit hexadecimal identifier from the integration target. Repeat `--module` for additional modules from the same sealed turn. Supply `--run-id RUN` when automating against a specific job generation. The node records the operator-supplied target, turn and modules. `cx integrate JOB` prints the handoff history and `cx ls --json` shows released modules. New writes require checking the original declared scope again. Controllers using the same controller cache serialize project admission. Independent controllers observe claims on reachable hosts.

Read paths are best-effort. Completed structured engine events take priority. Successful recognizable commands contribute literal operands. Each entry carries `source` (`structured` or `parsed`). `cx result JOB --reads` reads the selected turn and `--reads --all` lists retained turns. Both support the result observation deadline. A missing or damaged read record appears as `unavailable` in `reads_status` or the read projection.

## Node state

The default state root is `~/.local/share/cx/state` on Unix and `%LOCALAPPDATA%\cx\state` on Windows. Set `CXRUN_STATE` to override it. Direct node operations that accept `--state PATH` can select it per call. The first job submission marks a new root with `.state-format` containing `1`. If the root has an unknown marker or unrecognized entries without a marker, `cx doctor HOST --json` reports `state_format_error`. Select a separate root for jobs. Node installation and host configuration remain available.

| Location under the state root | Contents |
| --- | --- |
| `host.json` | Host settings and execution profiles. |
| `PROJECT/JOB/` | Project job state. A direct node job without a project uses `JOB/`. |
| `PROJECT/JOB/state/NNNNNN.jsonl` | Numbered append-only job state segments, including configuration, status, and receipts. cx can rotate these segments. |
| `PROJECT/JOB/inbox/NNNNNN.jsonl`, `PROJECT/JOB/outbox/NNNNNN.jsonl` | Numbered message and control streams. |
| `PROJECT/JOB/turns/`, `PROJECT/JOB/blobs/` | Immutable turn reports and referenced agent content when present. |
| `PROJECT/JOB/tmp/` | Job-private temporary directory, removed on close or clean. |
| `PROJECT/JOB/progress.log`, `events.jsonl`, `output.log` | Progress, structured events, and merged command output. `output.log` applies to command jobs. |
| `.work/PROJECT/JOB/` | Private snapshot workspace, with its own `state/` and `blobs/` for checkout metadata. |
| `.job-locks/.close/` | Node-private immutable close intents and cleanup receipts, retained across job-name reuse. |
| `snapshot/`, `cache/` | Snapshot store and shared build and package caches. |

cx shares Cargo build output at `cache/cargo-target/PROJECT/REPO` for jobs in the same project and source repository, and uses a command job's own target directory when it supplies `--env CARGO_TARGET_DIR=PATH`.

cx provides shared, writable defaults for `GOCACHE`, `GOMODCACHE`, `GOPATH`, `STATICCHECK_CACHE`, and `GOLANGCI_LINT_CACHE` under `cache/packages/`. New jobs share the selected Go build-cache partition. A job with an existing pin reuses its partition. When the cache remains over budget or the disk is under pressure, maintenance can switch future jobs to a fresh partition. Idle partitions are reclaimed in order of last use. If open jobs still hold partitions while the cache is over budget or the disk is low, maintenance deletes the entries in them that no build has used for 6 hours; later builds redo that work. A pre-upgrade runner or surviving payload can still hold the original Go build cache. For command jobs, use `--env KEY=PATH` to select a different directory. New agent submissions (including batches) accept positive integer `GOMAXPROCS` and `UV_THREADPOOL_SIZE` settings via `--env`. cx checks the cache budget and free-space threshold while jobs run and reclaims unused entries in least-recently-used order. Look for `cache_warning` in `cx hosts` and `cx ls --json` when pinned caches exceeded the budget. Read the saved scan with `cx host HOST --cache`. Its `status`, `started`, and `finished` describe the latest scan attempt. `measurement.as_of` dates the most recent complete measurement. Older stamps may supply only `pinned_bytes`. Category sizes reflect the scan before reclamation. When maintenance examined pins, the report shows protected paths and sizes, active run records and their reasons, or a held lease with an unknown owner. The detailed lists retain up to 128 runs and the 128 largest observed pinned entries, with omitted counts and full totals. `cx ls --brief` prints a cache warning once per affected host on stderr and keeps queue reasons in the job rows.

Cargo category totals include all measured target directories. In `measurement.cargo_target`, `registered` gives the bytes in targets that passed registration checks. `unmanaged_by_reason` gives totals by identity mismatch, old layout, or other registration problems. `unmanaged_entries` shows the largest affected paths, measured bytes, and any partial measurements. The automatic eviction budget covers the registered entries.

Use `cx host HOST --cache-reclaim PROJECT/REPO` to preview reclaiming a registered Cargo target whose directory identity changed while its registration marker still matches. A successful preview returns a token valid for 10 minutes. After reviewing the path and its size in the cache report, repeat the command with `--cache-token TOKEN` to reclaim that target. The node rechecks the directory, its marker, the mount, active run pins and the target lease while holding the maintenance lock. Legacy layout and unregistered targets are report-only.

The build-cache report counts hard-linked files once in `measurement.objects.unique_bytes`. When `checked_pins` is true, `protected_bytes` counts objects retained by live or resumable work and held leases. `reclaimable_bytes` counts logical bytes whose last link could be removed at the start of maintenance, and `reclaimed_bytes` estimates the logical bytes freed by this pass using the link counts observed during the scan. Concurrent link changes can affect that estimate. When available, `objects.allocated_bytes` and `allocated_category_bytes` report file allocation as seen by the operating system. Allocation can differ from physical usage on compressed or shared-extents filesystems such as Btrfs. The cache budget compares logical bytes. Free disk space uses the filesystem watermarks. Snapshot storage has separate accounting.

Use cx to query and manage state. For direct access on an execution host, use `cx node status --job PROJECT/JOB`, `cx node list`, or `cx node wait --job PROJECT/JOB --timeout 20s`. Node `list` and `wait --any` accept project and session filters. Run `cx result JOB` on the controller to collect the sealed turn and preview its report. Use `--path` to print the absolute path to the local report, `--json` for metadata and artifact paths, or `--log` to stream the log. A transient remote connection failure while collecting the archive triggers one retry for the same run, turn and archive variant, starting at the received byte offset. Sealing, packing, download and local installation failures carry stage information. A lost connection before the node responds is reported during archive preparation. Use `--wait` to wait for the selected turn to seal. The overall result deadline defaults to `CXRUN_MONITOR_TIMEOUT` or 24 hours. Each collected turn is also subject to `CX_COLLECT_LIMIT` (30 minutes by default). `--timeout DURATION` sets the overall deadline and overrides the per-turn collection limit. Result node calls use a progress-based idle timeout (`CX_TRANSFER_IDLE` in seconds, default 120). Observation deadlines exit 124. An interrupted archive transfer or collection deadline exits 9 and prints a retry command with the selected `--turn` and `--run-id`. The retry uses a new deadline and can continue a partial download. Exit 44 reports an unavailable result or a collection error that could not be classified as an interruption. `--path` can reuse either cached archive and fetches the standard archive on a cache miss.

`cx result JOB --turn N --refresh --json` reports the selected agent turn's `outcome`, such as `completed`, `failed`, or `interrupted`. `end_reason` records a known turn timeout with `kind` set to `turn_timeout` and `limit` set to its recorded duration. `report_kind` is `progress`, `final`, or `unknown`, based on the engine's message phase for the report text. An absent outcome, timeout cause, or process exit code appears as `null`. A successful result command confirms collection, and the turn outcome is in the JSON. For an older cached result, `--refresh` can obtain the report kind from retained node events. The sealed archive remains immutable.

If an agent job ends during a turn, `cx result JOB --turn N` exits 44. While its snapshot worktree is retained, run `cx patch JOB --refresh --full` before closing the job to collect the changes against its current snapshot baseline. Add `--repo PATH` to select one member. Earlier sealed reports remain available by turn number.

Unqualified `cx result`, `cx status` and `cx tail` use the same recorded route. If the node has no registration, `cx tail` reports the selected host and job and exits 11. A registered command with no output continues to wait until output, completion or the observation timeout. If the selected node initially reports an unregistered job, `cx result --wait` checks once more on that node when a matching submission receipt or explicit run ID identifies the run. A replacement run is rejected on recheck. A persistent miss returns 11 and prints a host-qualified retry on stderr. Verify the host before retrying.

For a command job, `cx result JOB --wait --summary` prints JSON with the job and turn identifiers, status, `exit_code`, `report` (the last 64 KiB of output, marked when truncated), and per-repository `diffstat`. The node seals the turn and computes the stats there. This request neither packs nor downloads the archive. It requires a reachable node and does not populate the local result cache. Use it directly because `cx wait JOB` can prefetch the archive. For the full delivery later, keep the job and use `cx result JOB --run-id ID --turn N --full` with the returned `run_id` and `turn`. Default collection is unchanged.

`cx result JOB --wait --log > check.log` exits 0 when collection succeeds. Add `--exit-code` to return the recorded command exit code after writing the log. This also works with `--json` and `--summary`. Collection and output errors take precedence. An unavailable command code exits 44 with a diagnostic. Codes outside the controller's portable exit range return 125, with the original code on stderr and in JSON.

Windows workers report their own token elevation in `windows_elevated`. If the query fails, `windows_elevation_error` gives the reason and the elevation field is absent. `exec`, `run` and `agent` submissions with `--require windows-elevated` use the configured administrator psmux session and verify the worker token before starting the payload. The status and sealed result record `required_capability`. Resume keeps the original requirement. Use a separate ordinary state root for jobs without the requirement. See [administrator session setup](agent-install.md#configure-an-elevated-windows-session).

## Close a job

`cx close JOB` asks the node to stop the job and clean up job-owned processes, temporary files, and any unused private checkout. Once the node starts the operation, cleanup continues if the observer times out or disconnects. The runner can still hold `owner.lock` after saving terminal state while it releases resources or finishes host cache maintenance. A successful close is silent by default.

During cache maintenance, at most once an hour, a node also releases private checkouts of command jobs that ended more than a day ago without a close. It seals the result first, keeps the job record and log, and leaves a checkout alone while another active job uses it. Agent jobs are not affected.

Use `cx close JOB --json --timeout 20s --cmd-id ID` to set an observation deadline and choose a stable operation ID before dispatch. The response reports the job's `status`, `terminal`, `run_id`, and `generation` separately from `cleanup`. Cleanup can be `pending`, `complete`, `failed`, `withdrawn`, or `superseded`. When pending, `phase` indicates `waiting_terminal`, `waiting_teardown`, or `cleaning`. An observation timeout exits 124 with `--json` or a positive `--timeout`. The default observer exits 1 when it gives up waiting and prints the ID. Repeat the command with the same ID to observe the same operation. Use `HOST:PROJECT/JOB` to address a retained receipt after `clean`. Anonymous calls for the same runner launch reuse one operation.

The node worker's own deadline follows `CX_TRANSFER_LIMIT`. Reusing the same ID can restart an interrupted worker whose cleanup has no final receipt. If a request was withdrawn or recorded a cleanup failure, check current job status before issuing a fresh request under a new ID. `checkout: "shared"` means cleanup completed while a fork or another job still uses the checkout. A later anonymous close can recheck and release it once unused. Sealed results remain available after close.

## List jobs

One-shot text previews from `cx ls` and `cx overview` end at a line boundary. When the byte budget hides rows, stderr gives the omitted line count and the path to the complete output. The table also shows the count when space permits. Increase `--max-bytes` for a larger preview. JSON and watch output bypass the preview limit.

Use repeated `cx ls --job HOST:PROJECT/JOB` selections to inspect receipts together. The controller reads each selected host once per listing and combines its rows with pending submissions. Use `--all` for receipts from different sessions, or select their shared `--session`. JSON rows include the host and the node's available queue and turn details.

`cx ls` shows job status for the current session. Use `--all` for all sessions or `--session ID` to select one. `cx ls --active --brief` lists running, queued, submitting, and waiting jobs across all configured hosts and sessions. Repeat `--host HOST` to select the execution hosts, including with `--usage`. Add `--json` for the same selection in JSON. When a host is unreachable, cx uses its last successful listing from the controller cache and shows the snapshot time. With `--json`, cached job rows include `host`, `stale: true`, and `as_of` in UTC. A one-shot listing exits with code 1 if any host query fails, even when cached rows are available.

`cx ls --json` and `cx status JOB` show the job's configured `model` and `effort` when set.

### Context and token usage

Use `cx ls --usage` for top token consumers by project, job and role. The default limit is 10 per group. Set `--usage-top N` to change it. The view also lists jobs with at least four completed turns and context at or above 50%. Adjust these with `--usage-turns N` and `--usage-context N`. The same session, project, module and role filters apply. Add `--json` for the ranked groups and `high_context_jobs`.

The full `ls` table, usage view and sealed results show cached input, fresh input, and output tokens when reported by the engine. Fresh input is input minus cache hits. Listing JSON uses `cached_tokens`, `fresh_input_tokens`, `output_tokens` and `tokens` (total). Results bind a measurement to the engine turn and keep the latest known cumulative job counters separately. A null value identifies an unavailable measurement. Usage rankings show the number of known samples for each metric.

At turn completion, a job with context usage at or above the configured threshold records a `context_warning` in its result and its outbox to `parent`. In order, it suggests continuing, compacting in place and continuing in the same job (recommended), or writing a handoff summary and starting a new job only when the task changes. The default is 60%, and `run`, `submit` and `agent --context-warn N` select a per-job threshold. Set it to 0 to disable the advisory. Context percentages are available when the engine reports both current use and its context window. For manual Codex compaction, `cx compact JOB` returns an `accepted` receipt when the engine accepts the request. `cx say JOB TEXT` during compaction queues the message for a regular turn. `cx tail JOB` shows `compact/completed` with the operation ID, turn ID and outcome when the runner observes the compaction turn end. A standalone compaction leaves the job’s last work result and acceptance checks at the preceding work turn.

Set controller defaults in `$XDG_CONFIG_HOME/cx/usage.toml`. The default location is `~/.config/cx/usage.toml`.

```toml
context_warn = 60
usage_top = 10
usage_turns = 4
usage_context = 50
quota_warn = [80, 95]
```

### Account quota

Each host records the usage percentages its engines report and the tokens its jobs use, per account. The log is under `.quota` in the node state directory, survives `cx clean` and keeps the last 12 months.

`cx limits [HOST] --history day` shows the last 30 days, `--history hour` the last 48 hours, in the controller's time zone. Without `HOST` it covers every configured host. Each period lists how far every limit moved, its reset time, and the jobs with the most tokens (`usage_top`). Add `--profile NAME` for one account or `--json` for one object per host and account.

`consumed_percent` belongs to the whole account, including use outside cx or on other hosts. `token_share_percent` is a job's part of the tokens recorded on that host in the period. Engines report no quota per job, so treat the share as an estimate.

When an account reaches a `quota_warn` threshold, a running agent job sends its `parent` a `quota_warning` message. `cx wait --any` returns it as an `outbox` event whose `quota_warning` holds `limit_id`, `window`, `used_percent`, `threshold` and `reset_at`. On each host, a session gets one message per threshold and limit window. If an account passes several thresholds at once, only the highest is reported. New jobs take the thresholds from the controller's `usage.toml`. Use `quota_warn = []` to turn the messages off.

### Transport history

The controller records host disconnects and reconnects in `transport/HOST.log` under the controller cache (`$CX_HOME`, or the user cache directory's `cx` folder). Each UTC record includes the host and reason. A reconnect records the elapsed outage in milliseconds. Each file is capped at 256 KiB and the controller keeps one previous file. `cx doctor HOST` shows the last ten records in `recent_transport`, including when the node is unreachable.

After three connections in a row fail, `cx wait`, `cx ls`, `cx hosts` and `cx web` share a retry interval for that host across all cx processes of the controller. It starts at 5 seconds and doubles up to one minute, and one process tries at a time. An error then names the time of the next attempt. Submissions, job controls, `cx doctor HOST` and listings that name the host, such as `cx ls --host HOST`, always try it, and any answer ends the interval. The record is `transport/HOST.retry`.

## Engine capabilities

| Capability | Codex (`codex`, default) | Claude Code (`claude`) | OpenCode (`opencode`) | Antigravity (`agy`) |
| --- | --- | --- | --- | --- |
| Continue a session, recover with `resume`, set effort, use job messaging tools | Yes | Yes | Yes | Session, resume and effort; no job messaging tools |
| Change model and effort on `resume` | Yes | Yes | Yes | Yes |
| Steer a running turn | Yes | Messages queue for the next turn | Messages queue for the next turn | Messages queue for the next turn |
| Fork | Yes, including `--through` | — | Whole session | — |
| Engine approvals and requests, and engine RPC (for example `review`, `history`) | Yes | — | — | — |
| Host model discovery (`cx models HOST`) | Models and reasoning efforts | Installation/login; models unknown | Models and known variants | Models (effort is part of the ID) |
| Attach images with `--image` or structured input | Yes | PNG, JPEG, GIF, or WebP. Local and embedded images are limited to 5 MiB and 8,000 pixels per side. Up to 100 images per message. | Local files; no image URLs | — (text only) |
| Add writable roots on `cx node start` | Yes | Yes | Yes | Yes |
| Limit writes with `--own` | Yes | Yes | — | — |
| Confine `workspace-write` shell writes to the workspace | Yes | With `--own` | — | Yes, with its OS terminal sandbox where the host supports it |
| Turn off command networking for `workspace-write` | `--no-network` | — | — | — |
| Cost in usage views | — | — | Yes (OpenCode estimate; subagents included) | — |

- `workspace-write` is the default sandbox mode and enables networking by default. In Codex, `read-only` defaults to network off and can opt in with `--network`. For Claude Code, use `read-only` to give only file-reading tools by default. Its `workspace-write` mode gives edit and shell tools and requires networking enabled. Use an execution account suited to the task's permissions.
- For a new snapshot-backed agent, repeat `--own PATH` with `cx run` or `cx agent` to limit workspace writes to existing files or directories. Linux Codex currently requires directories because its Bubblewrap backend cannot start with a writable file root. cx rejects those file grants before registration. Paths are relative to the main repository root. Use `../MEMBER/PATH` for a sibling snapshot repository. Managed caches and job temporary space remain writable. Claude Code requires its native Bash sandbox for scoped jobs.
- OpenCode needs `--model PROVIDER/MODEL` and selects the model variant with `--effort`. It uses the provider's active connection in its database. OpenCode has no OS sandbox and cx does not emulate one: jobs keep the execution account's file and network access, and `read-only` only removes the edit and shell tools. Each turn runs a private OpenCode server, and cx archives the job's sessions.
- Antigravity (`agy`) runs each turn with `agy --output-format stream-json` and continues the conversation with `--conversation`. It shares the sign-in of the Antigravity desktop app. cx passes session-only settings: `read-only` denies file writes, commands and MCP tools; `workspace-write` uses `accept-edits`, runs commands in Antigravity's OS terminal sandbox, adds writable roots by rule and denies writes to read-only project members; `danger-full-access` skips permission checks. Without `--network` or `--web-search`, URL access is denied. The terminal sandbox needs unprivileged user namespaces on Linux and Windows 11 24H2 or later; where it is unavailable, commands are not confined.
- `--web-search` enables live web search. Claude Code and OpenCode also enable web fetch with this option or with `--network`. `danger-full-access` grants the execution account's access and is recorded as privileged.
- For jobs submitted through the controller, job messaging tools are enabled by default. Use `--no-tools` to omit them. A direct node start opts in with `--job-tools`.
- Check `cx COMMAND --help` for the engines supported by engine-specific commands. With Claude Code, keep its session directory writable so the job can continue.

For an idle or ended job, use `cx resume JOB` with one or more of these options. The job keeps its session and working directory.

| Option | Meaning |
| --- | --- |
| `--model MODEL` | Save and use the given model for this and subsequent turns. OpenCode takes `PROVIDER/MODEL`. Omit to keep the recorded model. |
| `--effort LEVEL` | Save and use the given reasoning effort or OpenCode variant. Omit to keep the recorded effort. |
| `--hard` | Set effort to `high`. Use in place of `--effort`. The model stays the same; choose it with `--model`. |
| `--profile NAME` | Require the job's recorded execution profile. |

### Model discovery and submission checks

`cx limits HOST [--profile NAME]` asks the selected Codex account for its rate limits before any job exists. A bare configured host name selects the host. Use `PROJECT/TAG` or `HOST:PROJECT/TAG` to query a job whose tag matches a host name. `cx ls --usage` reports token consumption for jobs in the selected scope.

`cx models HOST [--engine E] [--profile P] [--sandbox S] [--json]` forwards to `cx node models` using the same transport as `cx hosts`. It does not create a job. The selected execution profile defaults to the host's default; sandbox defaults to `workspace-write`. Codex uses a bounded, short-lived app-server and requests hidden models too. OpenCode uses one password-protected, private `serve --stdio` process. Queries close stdin, allow a bounded graceful shutdown, then reap the process tree if needed. Filtered stderr tails accompany failures. Cached model and effort mismatches generate submission notices.

OpenCode's `models --server URL` performs the engine's own readiness wait. An API call to that same server supplies IDs and variants in one response, checked against the CLI ID set. If the sets disagree or metadata fails, CLI IDs are retained with null efforts and an explicit diagnostic. Starting a separate standalone server for the API would always observe its initial empty snapshot and is not used. Passwords stay in child environments and are filtered from diagnostics. Queries use a stable private directory under the state root rather than creating a new OpenCode location each time.

The JSON contract includes `host`, actual `profile`, `config_mode` (`isolated` or `global`), and `engines`. Each engine has `status`, `installed`, `login_status`, and `models`; each model has `id`, `efforts`, and `default_effort` (and known optional metadata such as Codex `hidden`). Status describes catalogue discovery: `available`, `not_installed`, `unsupported`, `unknown` or `error`. Claude uses `unsupported` for model discovery, independently of installation/login. Unknown values are null; confirmed empty lists are `[]`.

All controller host observations, including offline job listings, live in `hosts/HOST.json` under `controllerCacheRoot()` (`$CX_HOME`, otherwise the user cache's `cx` directory). One store supplies endpoint binding, locks and atomic publication. A destination/relay/state-root change invalidates every observation; local identity also includes PATH, XDG/account locations and digests of credential environment variables. Facts contain only installation/login facts, not account paths or environment-file diagnostics. Preinstall shell doctor results are excluded. Successful installation invalidates observations.

Facts, model catalogues and listings have independent call-start timestamps from one clock. Positive facts last 5 minutes; cached missing/logged-out facts are re-probed on the target before refusing. Unknown observations and failed probes have a 60-second backoff. Catalogues last 15 minutes and are keyed by profile, configuration mode and engine. Only explicit model queries refresh catalogues. Old derived caches are discarded rather than maintained through a compatibility layer.

`run`/`submit`/new `agent` validate local options first, then overlap the selected account/engine probe with snapshot preparation and join before upload. Rebase checks once at final dispatch, outside its state lock; existing receipts do not need a new check. Fork, resume and continuation check before restarting an ended engine and before invalidating result references. Command claims identify their status engine as `cmd` and skip engine checks. Alternatives use cached observations only. Unknown/offline facts give a notice and allow submission. Explicit model/effort values are checked only with a fresh matching catalogue; an omitted model leaves default selection to the engine.

Login probes reuse the execution account's environment-file loader, engine-home overrides and shim path. Ordinary host facts probe base/default accounts; doctor probes all profiles; `cx node facts --engine E [--profile P]` probes only the selected account/engine. Its `--base` option selects the recorded empty profile on restarts. `default_profile` is available independently of slow probe completion.

OpenCode engine-wide login is advisory: access belongs to the model/provider, and free models need no credential connection. A fresh matching catalogue can establish model availability; absent catalogues leave provider readiness unknown. Codex `logged_out` is confirmed against app-server `account/read.requiresOpenaiAuth`, so non-OpenAI providers that do not require that login are not falsely blocked. Unknown authentication requirements remain unknown. These observations do not guarantee model-service availability or quota.

Model queries use the OpenCode configuration of a job with the same sandbox: read-only queries an isolated configuration; workspace-write and danger-full-access include the account's providers and plugins. A catalogue from one configuration mode is never used for the other.

## Deadlines

Pass durations such as `15s` or `2m` to deadline flags.

| Deadline | Default |
| --- | --- |
| `--queue-timeout` / command `--timeout` | No limit. Command runtime starts after admission. |
| `--quiet-timeout` | 15 minutes without command output. |
| `--turn-timeout` / `--idle-exit` | 6 hours per agent turn / 30 minutes idle. |
| `--approval-timeout` | 2 minutes on engines that support approvals. |
| `--stall` | 10 minutes without agent events; 0 disables stall handling. |
| Wait, follow, and `result --wait` observation | 24 hours, or `CXRUN_MONITOR_TIMEOUT` when set. An observation deadline leaves the job running. |

Direct agent starts can set `--cmd-stall` (30 minutes for a silent command within a turn) and `--max-restarts` (3 automatic engine restarts per job).

Admission checks the host's disk threshold, load check, and available slots. A queued notice includes `queue_reason` and `event_id`. Single-job `wait` and `agent` share notification acknowledgement; `wait --any` tracks deliveries by cursor.

## Wait for any job

```sh
cx wait --any --host local --host worker --project alpha --project beta --timeout 2m
cx wait --any --job local:alpha/build --job worker:alpha/test --timeout 2m
```

`cx wait --any` prints one JSON event. It watches the current session across configured hosts and projects. Repeat `--host`, `--project`, or `--job HOST:PROJECT/JOB` to select multiple values. Jobs must match every filter supplied. A job named with `--job` counts whichever session it belongs to, unless `--session` is given. Set `--session NAME` to select a session explicitly or `--all-sessions` to watch every session. If cx cannot determine the current session, it exits 2 and asks for an explicit session or scope.

cx selects the first nonempty value among `CX_SESSION`, `CLAUDE_CODE_HOST_SESSION_ID`, `CLAUDE_CODE_SESSION_ID`, `CODEX_THREAD_ID`, and `OPENCODE_SESSION_ID`, in that order. This detects Claude Code, Codex (including desktop when it exports `CODEX_THREAD_ID`), and OpenCode. Set `CX_SESSION` when your tool does not export a recognized variable. When creating a job, use `--session NAME` to override detection or `--no-session` to explicitly leave it ungrouped. With neither flag and no detected session, submission exits 2. Inside an agent or command job, cx clears inherited session identifiers and sets `CX_SESSION` to the job's own `HOST:PROJECT/JOB`. A child submission therefore belongs to that job's session.

A repeated full listing from a remote host transfers a short digest per job and then only the rows that differ from the controller's cached listing. The first listing, one where most rows changed, and one from an older node transfer every row. For a session-scoped `cx ls --brief` without project or job selectors, the node counts other sessions but skips their detailed rows. Pending close requests require a complete listing. The controller keeps the latest session snapshot alongside the last full listing. Use `cx ls --all-sessions` to refresh the full offline view. On timeout, cx still tries to refresh active jobs from the cached listing individually.

Use `cx ls --brief` for a compact progress table or add `--json` for machine-readable rows. For registered jobs, `phase` summarizes progress as `running`, `idle`, `needs_input`, `rate_limited`, `ended`, `completed`, `failed`, or `queued`. An `ended` job has a saved agent thread and an available workspace. A `completed` job finished with status `done` and cannot be resumed by `say`. Check `rate_limit.reset_at` for the known reset time in Unix seconds. Use `cx say JOB TEXT` to send a message, including to an ended agent job with a saved thread. Use `cx say JOB @FILE` for long messages that exceed the local command-line limit.

Read `last_completed_turn_id` and `last_completed_status` in `cx status JOB --json`, `cx ls --brief --json`, and the job rows of `cx overview --json` to check the last finished turn. A runner can show `status: waiting` and `phase: idle` after a turn with `last_completed_status: failed`. In the list table, `LAST OUTCOME` shows the same outcome and displays `-` until a completed outcome is available.

Use `cx adopt JOB [--session NAME]` to move an existing job into the given session or, by default, the current session. `wait --any`, `ls`, and `overview` use the new session after adoption. Cursors keep acknowledgements already recorded for the same job.

A named cursor (default `default`) shares a session baseline across host, project, and job filters. The controller contacts only the job hosts selected by the host and job filters. Each selected host independently establishes its starting position across all jobs in the session on first successful contact. When you widen the selection, hosts with a saved position resume there. Newly selected hosts start at their current position, or replay retained events if you pass `--from-start`. The node form, `cx node wait --any --since-file PATH`, saves the same session-wide baseline for a single host. Baselines persist even if no event arrives. Use `--from-start` when initializing to replay retained events, or choose a different `--cursor NAME` for independent delivery. Use `event_id` to make downstream handling idempotent. Only one observer can hold a session cursor at a time. A second observer exits with code 2 and reports the current observer’s PID and start time. Stop that process by PID or use `--cursor NAME` for an independent cursor. For node waits, use a different `--since-file PATH`.

If a job poll fails, cx retries from the saved cursor. Near the observation deadline it shortens the node poll to leave time to reconnect. If all selected hosts still have observation failures at the deadline, cx reports those hosts and the last successful wait response it recorded for each, when available.

Job events include these fields.

| Field | Meaning |
| --- | --- |
| `turn` | Number of the completed turn associated with this event, or `0` when the event has no completed turn. |
| `next` | Suggested command such as `cx result worker:alpha/check --turn 2`. An empty string means the event has no result command. |
| `rate_limited` | Boolean set when a usage or rate limit ended the selected turn. The existing outcome and exit code still describe the turn result. |
| `reset_at` | Blocking quota window reset recorded when the turn completed, in Unix seconds, or `null` when unknown or inapplicable. |
| `generation`, `restarts` | Generation and restart count of a terminal event's snapshot, when recorded. The event's `status`, `completed_turns`, and `code` describe that snapshot. |
| `current` | The node's later `status`, `generation`, `restarts`, and `completed_turns` if it observed a newer generation or restart while preparing the terminal event. |
| `interrupted_turn` | Work turn left incomplete at the terminal snapshot. A later runner may recover it from the saved thread. |
| `recoverable_turn` | Turn whose sealed result manifest and report the node verified. It can be the last completed turn or an interrupted turn recovered by a newer runner. |
| `report_turn` | Turn with a published report that still needs to be sealed during collection. Collection can fail if the worktree or other artifacts are unavailable. |
| `status_command` | Status command for a terminal event. Run it before deciding whether to resume. The job can advance after the node sends the event, including when `current` is absent. |

For a terminal event, `next` selects `recoverable_turn` first and offers an attempt to collect `report_turn` when only the report is available. The command uses `--refresh` to resolve the job address on the host when it runs, so a replacement under the same name can change which job is selected.

When a poll fails, cx reports the host, elapsed attempt time, and available transport diagnostics on stderr. It retries independently while watching the other hosts and prints one recovery line with the elapsed outage time when polling succeeds. A previously initialized host resumes from its saved position when it reconnects. The command exits 124 when its deadline expires without an event, or 9 if every selected host was unavailable at that point. `--chat CHANNEL` includes channel messages for the selected projects (or the current project when no project is specified).

### Track a follow-up message

`cx say JOB TEXT` prints the inbox receipt ID. On a single-job wait, add `--message ID` to print delivery evidence on stderr with the usual completion summary. `delivery=delivered` means the runner recorded delivery to the engine. `read_by_agent` means the agent fetched the message through its inbox tool. `queued`, `claimed`, `withdrawn`, and `uncertain` describe the recorded mailbox state. The summary includes a turn only when the evidence links the receipt to the selected turn. `failure_stage=engine_turn` identifies a linked engine turn with a failed outcome. `workspace_activity=unobserved` means cx observed no command or file-change events for that turn. Inspect the workspace and result for its actual contents.

After inspecting the original run, use `cx say JOB --op-id NEW_ID @CONTINUATION_FILE` to send a new continuation that accounts for the work already present. To retry the send, verify the job's run ID and reuse the same operation ID and content. The job's inbox deduplicates that send. Use an unused ID for a distinct instruction.

## Environment variables

| Variable | Use |
| --- | --- |
| `CXRUN_STATE` | State root on the machine running cx. |
| `CXRUN_MONITOR_TIMEOUT` | Default observation duration, for example `20s`. |
| `CX_PSMUX`, `CXRUN_TMUX_SOCKET` | Override the Windows psmux executable and namespace. |
| `CX_PROJECT`, `XDG_CONFIG_HOME` | Select a project explicitly or relocate the projects configuration directory. Project membership and source directory supply the fallback name. |
| `CX_SESSION` | Explicit session label for submissions and observation. |
| `CX_PARENT` | Default parent job or session for a submission. Use `--parent` to override it. |
| `CX_CHANGESET` | Changeset ID exported to the job's agent and commands when submitted with `--changeset`. |
| `CX_DEFAULT_HOST`, `CX_HOSTS` | Automatic submission host override and comma-separated host selection for multi-host views and waits. |
| `CX_CONTEXT_DIR`, `CX_POLICY_DIR` | Override project context and policy template directories. Context merges the shared `context/` next to the projects directory with `PROJECT/context/` (project wins); the job gets its copy at `$CX_CONTEXT`, and a `MEMORY.md` there is named in the preamble.  Host notes come from `hosts/HOST/context/` beside it, under `host/`; `--context` selects layers. |
| `CX_SNAPSHOT_STORE`, `CX_HOME` | Override the local snapshot store and the base directory for collected results and the apply log, respectively. |
| `CX_MODULE`, `CX_SETUP_BINARY` | Source module directory (the directory containing `go.mod` in the public checkout) or a prebuilt node binary for setup. |
| `CXRUN_PREAMBLE_FILE` | Default first-turn preamble file for direct `cx node start`. |

Transfer and controller operation limits use seconds without a unit suffix.

| Variable | Default |
| --- | --- |
| `CX_SUBMIT_LIMIT` | 90 minutes for submission. |
| `CX_TRANSFER_LIMIT` | 6 hours for transfer and deployment. |
| `CX_COLLECT_LIMIT` | 30 minutes for result collection. |
| `CX_RPC_LIMIT` | 3 minutes for engine RPC. |
| `CX_COMPILER_INSTALL_LIMIT` | 6 minutes for compiler installation on a build host. |
| `CX_TRANSFER_IDLE`, `CX_PUBLISH_IDLE` | 120 seconds of inactivity during transfer or snapshot publication, respectively. |
| `CX_PUBLISH_RETRY_WINDOW` | 30 minutes for retrying publication after connection failures; 0 disables retries. |

## Exit codes

Read `cx COMMAND --help` for the codes relevant to an operation. `cx node states` prints the terminal state map. Controller `wait JOB` and `exec --wait` also propagate a command process's normal exit code; use job state and `exit_code` to distinguish it.

| Code | Meaning |
| --- | --- |
| 0 | Success, completed turn, or help. |
| 1 | Failed operation, failed or interrupted turn, or patch conflict. |
| 2 | Controller usage, configuration, or other controller error. |
| 3 / 4 / 5 | Stalled, runtime or queue timeout, or orphaned runner. |
| 6 | Waiting for input. |
| 7 | Duplicate submission. |
| 8 / 9 | Background submission failure or transport failure. |
| 10 | `apply` wrote changes and could not read Git status. For direct `cx node log` with a byte offset, the terminal log is drained. |
| 11 | Node observation did not find a registered job. |
| 12 | Result download in progress. Retry or use `result --wait`. |
| 13 | Admission notice when stdout is JSON with `status: "queued"`. The job remains queued. |
| 14 | Another `wait --any` holds the cursor, so nothing was observed. Use another `--cursor`. |
| 15 | An active job holds an overlapping module claim. |
| 44 | Result or required sealed turn unavailable. The reason is printed to stderr. |
| 124 / 130 | Observation timed out or was canceled. |
