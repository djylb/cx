package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
)

type ctlCommand struct {
	usage, summary, flags string
}

const submissionSessionFlags = "session no-session"
const submitFlags = "env project profile engine model effort sandbox own role parent snapshot with-history with-history-since with-history-depth committed input-json image idle-exit turn-timeout approval-timeout stall queue-timeout now inplace interactive web-search hard network no-network force sync no-tools clean-base context context-warn module module-override changeset accept accept-timeout no-accept require " + submissionSessionFlags
const runFlags = submitFlags + " batch cmd script shell reuse timeout quiet-timeout json"
const projectInitUsage = "NAME --repo DIR [DIR ...] [--context DIR ...] [--include REPO:PATH ...] [--default-host HOST]"

var ctlCommands = map[string]ctlCommand{
	"adopt":        {"JOB [--session NAME]", "Move an existing job into a session.", "session"},
	"agent":        {"[--host HOST] [--dir DIR] TEXT|@FILE|-\n  cx agent --continue JOB TEXT|@FILE|-", "Submit or continue an agent and read its report.", submitFlags + " dir host tag continue full"},
	"apply":        {"JOB [DIR]", "Apply selected snapshot patches to their source worktrees, or one repository to target DIR.", "turn since-turn incremental keep-path allow-conflicts repo max-bytes"},
	"approve":      {"JOB", "Approve a pending request.", ""},
	"chat":         {"post|read|wait|forward ...", "Post, read, wait for, or forward project messages.", ""},
	"chat-forward": {"JOB SEQ CHANNEL", "Forward an outbox message to a channel.", "max-bytes"},
	"chat-post":    {"CHANNEL TEXT|@FILE", "Post a message to a channel.", "type max-bytes"},
	"chat-read":    {"CHANNEL", "Read channel messages.", "since cursor timeout max-bytes latest"},
	"chat-wait":    {"CHANNEL", "Wait for matching channel messages.", "since cursor timeout mention max-bytes"},
	"clean":        {"JOB", "Remove a terminal job's private state.", ""},
	"close":        {"JOB [--json] [--timeout DURATION] [--cmd-id ID] [--run-id ID] [--reason TEXT] [--force]", "Close a job and wait for node cleanup. Reuse the same command ID to observe the operation.", "json timeout force"},
	"compact":      {"JOB", "Request thread compaction. The receipt reports acceptance. Follow the result with cx tail JOB.", ""},
	"deny":         {"JOB", "Deny a pending request.", ""},
	"diff":         {"JOB", "Read recorded diff events.", ""},
	"doctor":       {"[HOST ...]", "Check execution hosts.", "json lookup"},
	"events":       {"JOB", "Read recorded events.", ""},
	"exec":         {"HOST [options] -- ARGV...\n  cx exec HOST --script FILE [--shell SHELL] [options]", "Submit a command job.", "project tag cwd timeout quiet-timeout queue-timeout now wait script shell reuse env profile require " + submissionSessionFlags},
	"fork":         {"JOB --job CHILD [--through TURN] [--profile NAME]", "Fork an agent thread on its current host.", "job through profile module-override require " + submissionSessionFlags},
	"gate":         {"DIR [GATE-ARGS ...]", "Run the source directory's scripts/gate.sh.", ""},
	"history":      {"JOB [read|turns|items]", "Read agent thread history.", ""},
	"host":         {"HOST [--cache | --cache-reclaim PROJECT/REPO [--cache-token TOKEN]]", "Inspect or reclaim node caches, or read and update node configuration.", "set cache cache-reclaim cache-token"},
	"hosts":        {"[HOST] [--json]", "Compare the load, free resources, jobs and shells of the execution hosts.", "json"},
	"context":      {"push HOST", "Copy this controller's context layers to HOST for a manager running there.", ""},
	"integrate":    {"JOB [--turn N (--revision OID | --tree DIGEST) --module NAME ...]", "Record external integration and release selected claims, or print the job’s handoff history.", "turn revision tree module run-id"},
	"interrupt":    {"JOB", "Stop an active turn or command.", ""},
	"admit":        {"JOB", "Let a queued job start now, ignoring slots, the queue, the load check and min_free_bytes (at least 5 GB must be free).", ""},
	"limits":       {"HOST [--profile NAME]\n  cx limits JOB [options]\n  cx limits [HOST] --history day|hour [--profile NAME] [--json]", "Read the Codex account's rate limits, or the recorded quota history.", "profile history json"},
	"ls":           {"[JOB]", "List jobs.", "job active finished brief json watch interval host project session all-sessions role module changeset usage usage-top usage-turns usage-context all max-bytes"},
	"mcp":          {"JOB list|reload|login|resource|call", "Call an engine MCP operation.", ""},
	"mirror":       {"[DIR | --project PROJECT]", "Publish a source baseline.", "project"},
	"models":       {"HOST [--engine ENGINE] [--profile NAME] [--sandbox MODE] [--json]", "List models and reasoning efforts reported by an execution host's engines.", "engine profile sandbox json"},
	"node":         {"COMMAND [ARGS ...]", "Run an execution-node command.", ""},
	"outbox":       {"JOB [--since N]\n  cx outbox --any [--active] [--host HOST] [--project PROJECT] [--since N] [--to TARGET] [--latest]", "Read job messages after a sequence.", "any active host project since to latest"},
	"overview":     {"", "Summarize jobs and project channels.", "json project session all max-bytes"},
	"patch":        {"JOB", "Show collected patch statistics or contents.", "turn since-turn incremental refresh full repo max-bytes"},
	"plan":         {"JOB", "Read recorded plan events.", ""},
	"project":      {"ls | list | show NAME | prune [--apply] | init " + projectInitUsage, "List, inspect, initialize, or prune projects.", ""},
	"project-init": {projectInitUsage, "Initialize a project.", ""},
	"project-ls":   {"", "List configured projects.", ""},

	"snapshot-prune": {"[--apply] [--keep-recent DURATION] [--json]", "List, or remove with --apply, local snapshots that no job record still uses.", ""},
	"project-prune":  {"[--apply]", "List stale members and archive projects whose members are all missing with --apply.", ""},

	"project-show": {"NAME", "Print project configuration.", ""},
	"refresh":      {"JOB [DIR]", "Refresh a snapshot job before its next turn.", "module-override timeout"},
	"rebase":       {"JOB TEXT", "Submit a follow-up on a fresh baseline or carry changes to another host.", "turn host profile module-override " + submissionSessionFlags},
	"reply":        {"JOB [--request ID] (--result JSON|@FILE | --error JSON|@FILE)", "Reply to a pending engine request.", ""},
	"requests":     {"JOB", "List pending engine requests.", ""},
	"result":       {"JOB", "Collect a sealed turn or show a command summary.", "turn run-id full json log exit-code reads all path wait timeout refresh max-bytes summary"},
	"resume":       {"JOB [--profile NAME] [--model MODEL] [--effort LEVEL|--hard]", "Restart a recoverable agent job with its recorded settings or model and effort overrides.", "profile model effort hard module-override"},
	"review":       {"JOB --target JSON|@FILE", "Start an engine review.", ""},
	"rpc":          {"JOB METHOD", "Invoke an engine RPC method.", ""},
	"run":          {"HOST DIR TAG PROMPTFILE [options]\n  cx run HOST DIR TAG --cmd [options] -- ARGV...\n  cx run HOST DIR TAG --script FILE [--shell SHELL] [options]\n  cx run HOST DIR --batch FILE [options]", "Submit an agent or command job.", runFlags},
	"submit":       {"HOST DIR TAG PROMPTFILE [options]\n  cx submit HOST DIR TAG --cmd [options] -- ARGV...\n  cx submit HOST DIR TAG --script FILE [--shell SHELL] [options]\n  cx submit HOST DIR --batch FILE [options]", "Submit a job using run syntax.", runFlags},
	"say":          {"JOB [TEXT|@FILE]", "Send input or a reply to a job.", ""},
	"settings":     {"JOB --scope turn|thread [--model MODEL] [--effort EFFORT]", "Update agent turn or thread settings.", ""},
	"setup":        {"HOST", "Install or update cx on an execution host.", ""},
	"show":         {"JOB", "Show a job, turn or controller submission receipt.", "full json turn max-bytes submission"},
	"snapshot":     {"DIR", "Freeze and publish a source snapshot.", "project with-history with-history-since with-history-depth committed json"},
	"status":       {"JOB|HOST", "Print job status or list jobs on a configured host.", "json"},
	"tail":         {"JOB", "Follow job progress, agent messages or raw output.", "raw messages cursor since from-start timeout"},
	"test":         {"[TEST-ARGS ...]", "Run the executable configured by CX_TEST_COMMAND.", ""},
	"threads":      {"JOB [loaded]", "List agent threads.", ""},
	"undo":         {"JOB --before TURN", "Revert an agent thread to before a turn.", ""},
	"usage":        {"JOB", "Read the engine account's usage.", ""},
	"version":      {"", "Print the cx version.", ""},
	"wait":         {"JOB [--timeout DURATION] [--message ID]\n  cx wait (--any | --all) [options]", "Wait for a job event or every selected job to finish.", "any all timeout host project job session all-sessions cursor from-start skip-notices chat message"},
	"web":          {"[--port N]", "Serve a read-only page with the load and jobs of every host to this computer.", "port"},
}

func cliFlags(name string) *flag.FlagSet {
	f := flag.NewFlagSet(name, flag.ContinueOnError)
	f.SetOutput(io.Discard)
	return f
}

// commandHints names the cx command for words that agents try from other tools.
var commandHints = map[string]string{
	"cancel": "cx interrupt JOB stops the current turn or command; cx close JOB ends the job",
	"kill":   "cx interrupt JOB stops the current turn or command; cx close JOB ends the job",
	"stop":   "cx interrupt JOB stops the current turn or command; cx close JOB ends the job",
	"log":    "cx tail JOB follows a running job; cx result JOB --log prints the full log of a finished one",
	"logs":   "cx tail JOB follows a running job; cx result JOB --log prints the full log of a finished one",
	"peek":   "cx tail JOB shows recent activity; cx ls JOB --brief shows the current phase",
	"list":   "cx ls lists jobs",
	"ps":     "cx ls --active lists jobs that have not ended",
	"rm":     "cx clean JOB removes the state of an ended job",
}

func unknownCommand(op string) error {
	if hint := commandHints[op]; hint != "" {
		return fmt.Errorf("unknown cx command %q: %s", op, hint)
	}
	return ctlUsage("", fmt.Errorf("unknown cx command %q", op))
}

func isHelp(arg string) bool { return arg == "-h" || arg == "--help" }

func ctlUsage(op string, err error) error {
	if errors.Is(err, flag.ErrHelp) {
		printCtlHelp(os.Stdout, op)
		return nil
	}
	if op == "" {
		printCtlHelp(os.Stderr, op)
		return err
	}
	// A short usage line plus the error: the full help would bury the actual mistake.
	cmd := ctlCommands[op]
	_, _ = fmt.Fprintf(os.Stderr, "usage: cx %s %s\nRun cx %s --help for options.\n", strings.ReplaceAll(op, "-", " "), cmd.usage, strings.ReplaceAll(op, "-", " "))
	return err
}

func printCtlHelp(w io.Writer, op string) {
	if op == "" {
		_, _ = fmt.Fprintln(w, "Usage: cx COMMAND [ARGS ...]\n\nCommands:")
		printCtlCommands(w, "")
		_, _ = fmt.Fprintln(w, "\nUse cx COMMAND --help for details.\nExit codes: 0 help, 2 invalid command or arguments.")
		return
	}

	cmd := ctlCommands[op]
	_, _ = fmt.Fprintf(w, "Usage: cx %s", strings.ReplaceAll(op, "-", " "))
	if cmd.usage != "" {
		_, _ = fmt.Fprint(w, " ", cmd.usage)
	}
	if cmd.flags != "" && !strings.Contains(cmd.usage, "[options]") {
		_, _ = fmt.Fprint(w, " [options]")
	}
	summary := cmd.summary
	if needs, ok := commandNeeds[op]; ok {
		summary += "\nEngines: " + strings.Join(enginesWith(needs), ", ")
	}
	_, _ = fmt.Fprintf(w, "\n\n%s\n\nOptions:\n  -h, --help\n    \tShow this help and exit.\n", summary)

	var o ctlOptions
	f := ctlFlags(op, &o)
	if isThinControl(op) {
		f = controlFlags(op)
	}
	f.SetOutput(w)
	f.PrintDefaults()

	switch op {
	case "patch":
		_, _ = fmt.Fprintln(w, "\nA historical --turn lookup can use the cached job registration. --refresh, --since-turn and --incremental select the current registration, including with --repo.")
	case "apply":
		_, _ = fmt.Fprintln(w, "\nApply a fixed range with --since-turn N --turn M. For a single turn use --turn M --incremental.")
		_, _ = fmt.Fprintln(w, "  --keep-path accepts the local version for this range and records the choice. The next default apply starts after M.")
	case "limits":
		_, _ = fmt.Fprintln(w, "\nHOST queries the configured host's default_profile or the named profile, before any job is submitted. JSON includes the actual profile and the account response in result. JOB queries the running job's account and accepts --op-id and --params. A bare configured host name selects the host. Use PROJECT/TAG for a job with the same tag. For job token totals use cx ls --usage.\n\n--history shows how each account's usage percentage moved per day (last 30 days) or hour (last 48 hours) and which jobs used the most tokens in that time. Without HOST it covers every configured host.")
	case "models":
		_, _ = fmt.Fprintln(w, "\nNo job is needed. Uses the host's default_profile unless --profile is supplied. The default sandbox is workspace-write; read-only/workspace-write use isolated configuration, danger-full-access uses global configuration. Unknown model lists, efforts and defaults are null in JSON (unknown in text). Login is reported separately; unsupported means the engine has no model discovery API.")
	case "chat", "project":
		_, _ = fmt.Fprintln(w, "\nActions:")
		printCtlCommands(w, op+"-")
	case "close":
		_, _ = fmt.Fprintln(w, "\nClosing ends the job and releases its private snapshot checkout, including work in progress. Sealed turns stay collectable, but cx resume no longer works. To change the model or effort, or to move an agent job to the installed cx, keep the job: once it is idle (cx interrupt JOB stops a running turn), run cx resume JOB --model MODEL or --effort LEVEL.")
	case "resume":
		_, _ = fmt.Fprintln(w, "\nWith --model or --effort, an idle job restarts in place on the installed cx and keeps its thread and checkout; a running turn must finish or be stopped with cx interrupt first. A closed snapshot job has no checkout left to resume.")
	case "settings":
		_, _ = fmt.Fprintln(w, "\nCodex jobs only. --scope thread applies from the next turn on and is kept across resumes; the running turn finishes with its old settings. --scope turn changes the running turn and needs the Codex feature step_model_switching, which is off by default. To switch right away, run cx interrupt JOB, then cx settings JOB --scope thread, then cx say JOB TEXT.")
	case "snapshot-prune":
		_, _ = fmt.Fprintln(w, "\nA snapshot stays while any controller record (submission, refresh, downloaded result) or local job names it, so cx clean on a job releases its snapshots. Snapshots made within --keep-recent (default 24h) always stay. Without --apply nothing changes.")
	case "project-prune":
		_, _ = fmt.Fprintln(w, "\nUse --apply to remove missing members and move fully stale definitions to projects/.pruned/.")
	case "project-init":
		_, _ = fmt.Fprintln(w, "  --repo DIR [DIR ...]\n    \tGit checkouts in the project (required).\n  --context DIR\n    \tRead-only non-Git directory (repeatable).\n  --include REPO:PATH\n    \tSnapshot-only file or glob relative to the named repository (repeatable). Keep credentials out of include.\n  --default-host HOST\n    \tExecution host (CX_DEFAULT_HOST, otherwise local).")
	case "node":
		_, _ = fmt.Fprintln(w, "\nCOMMAND and ARGS use the cxrun execution-node interface and wire protocol.")
	case "test", "gate":
		_, _ = fmt.Fprintln(w, "\nArguments are forwarded to the local executable.")
	}
	if strings.Contains(cmd.usage, "JOB") {
		_, _ = fmt.Fprintln(w, "\nJOB accepts [HOST:]PROJECT/TAG or TAG in the current project.")
	}
	if op == "run" {
		_, _ = fmt.Fprintln(w, "\nDIR is an existing directory. Pass the project name with --project NAME.")
	}
	switch op {
	case "snapshot", "run", "submit", "agent":
		_, _ = fmt.Fprintln(w, "\nPut repositories that should be mounted together in one project with cx project init. A member's snapshot includes all project repositories and any discovered Go workspace repositories.")
	}
	switch op {
	case "adopt", "wait", "run", "submit", "agent", "exec", "fork", "rebase", "ls", "overview":
		_, _ = fmt.Fprintf(w, "\nSession precedence is %s, %s.\n", sessionEnv, strings.Join(toolSessionEnv[:], ", "))
		_, _ = fmt.Fprintln(w, "  Claude Code, Codex and OpenCode are detected when they export these variables. Set CX_SESSION in other environments.")
	}
	switch op {
	case "run", "submit", "agent", "exec", "fork", "rebase":
		_, _ = fmt.Fprintln(w, "  New jobs require a session. Set CX_SESSION, pass --session NAME, or opt out with --no-session.")
	case "adopt":
		_, _ = fmt.Fprintln(w, "  Omit --session to adopt into the detected session.")
		_, _ = fmt.Fprintln(w, "  The updated session applies to ls, overview, and wait --any after a successful adoption.")
	}
	if op == "wait" {
		_, _ = fmt.Fprintln(w, "\nwait --any and --all observe the current session unless --session or --all-sessions is set or --job names the jobs.")
		_, _ = fmt.Fprintln(w, "  When no session is detected, set CX_SESSION or pass --session or --all-sessions.")
		_, _ = fmt.Fprintln(w, "  A new cursor starts at each host's current job state, but a job named with --job is reported once if it is already idle or ended. --from-start replays retained job history for a new cursor.")
		_, _ = fmt.Fprintln(w, "  cx wait --any --cursor X --job HOST:PROJECT/A --job HOST:PROJECT/B")
		_, _ = fmt.Fprintln(w, "  cx wait --all --job HOST:PROJECT/A --job HOST:PROJECT/B")
		_, _ = fmt.Fprintln(w, "  --all returns a JSON array of terminal summaries, including jobs already finished.")
		_, _ = fmt.Fprintln(w, "  It returns 0 if all succeeded, or the first nonzero --any terminal code in output order.")
		_, _ = fmt.Fprintln(w, "  A failed command job has terminal code 1. Its process exit code is in exit_code.")
		_, _ = fmt.Fprintln(w, "  --all waits through admission, turn completions and input requests. --chat, --from-start and --skip-notices require --any.")
		_, _ = fmt.Fprintln(w, "  Host failures are reported and retried independently until the observation deadline.")
		_, _ = fmt.Fprintln(w, "  Job events give turn (0 without a completed turn), next (a result command when available),")
		_, _ = fmt.Fprintln(w, "  and rate_limited (true when a usage or rate limit ended the selected turn). On a rate limit, reset_at is Unix seconds or null.")
	}
	if cmd.flags != "" || isThinControl(op) || op == "fork" {
		_, _ = fmt.Fprintln(w, "Unspecified flags are off or unset unless a default is given.")
	}
	_, _ = fmt.Fprintln(w, "\nExit codes:")
	_, _ = fmt.Fprintln(w, "  0 success or help")
	_, _ = fmt.Fprintln(w, "  2 invalid arguments or controller error")
	switch op {
	case "wait", "tail", "exec":
		for _, state := range []string{"failed", "stalled", "timeout", "orphaned"} {
			name := state
			if state == "timeout" {
				name = "job timeout or queue timeout"
			}
			_, _ = fmt.Fprintf(w, "  %d %s\n", terminalCodes[state], name)
		}
		_, _ = fmt.Fprintln(w, "  6 waiting for input\n  8 submission failed\n  9 transport failure\n  11 job registration not found")
		if op == "wait" {
			_, _ = fmt.Fprintf(w, "  %d admission blocked (JSON with status=queued and queue_reason)\n", exitQueued)
			_, _ = fmt.Fprintln(w, "  Check stdout JSON status=queued to identify an admission block. A command can also exit 13.")
			_, _ = fmt.Fprintf(w, "  %d another --any wait holds the cursor; nothing was observed\n", exitCursorBusy)
			_, _ = fmt.Fprintln(w, "  --any and --all exit 9 when no selected host could be observed before the deadline.")
			_, _ = fmt.Fprintln(w, "  wait --any delivers at least once. Reuse a cursor and deduplicate retries by event_id.")
			_, _ = fmt.Fprintln(w, "  Concurrent waits on the same session cursor share delivery progress.")
		}
		_, _ = fmt.Fprintln(w, "  124 observation timeout\n  130 observation canceled")
		_, _ = fmt.Fprintln(w, "  Command jobs can return the command's exit code.")
	case "agent":
		_, _ = fmt.Fprintf(w, "  1 failed turn\n  6 waiting for input\n  7 duplicate job\n  9 transport failure\n  %d admission blocked (JSON with status=queued and queue_reason)\n  15 module conflict\n  44 result unavailable\n  124 observation timeout\n", exitQueued)
		_, _ = fmt.Fprintln(w, "  Check stdout JSON status=queued to identify an admission block.")
	case "run", "submit":
		_, _ = fmt.Fprintln(w, "  7 duplicate job\n  9 transport failure\n  15 module conflict")
	case "refresh":
		_, _ = fmt.Fprintln(w, "  9 transport failure\n  11 job registration not found")
	case "result", "patch", "apply", "rebase":
		failure := "failed turn or operation"
		if op == "apply" {
			failure = "apply failed or had conflicts (even with --allow-conflicts)"
		}
		_, _ = fmt.Fprintf(w, "  1 %s\n  9 transport failure\n  44 result unavailable (reason on stderr)\n", failure)
		if op == "rebase" {
			_, _ = fmt.Fprintln(w, "  8 child submission failed")
		}
		if op == "result" {
			_, _ = fmt.Fprintln(w, "  9 also covers an interrupted collection with a retry command\n  12 background download in progress\n  124 observation timeout\n  130 observation canceled")
			_, _ = fmt.Fprintln(w, "  Log, JSON and summary collection exit 0 on success. With --exit-code, a recorded command exit code is returned after output.")
		}
		if op == "apply" {
			_, _ = fmt.Fprintln(w, "  10 changes applied but Git status failed")
		}
	case "chat-wait":
		_, _ = fmt.Fprintln(w, "  124 observation timeout")
	case "test", "gate":
		_, _ = fmt.Fprintln(w, "  The executable's exit code is propagated.")
	case "node":
		_, _ = fmt.Fprintln(w, "  Node commands return their own status codes, including 1 for node errors. Use cx node states for job terminal codes.")
	case "version", "project", "project-ls", "project-init", "project-show", "project-prune", "snapshot-prune", "chat":
	default:
		_, _ = fmt.Fprintln(w, "  Execution-node exit codes are propagated when applicable.")
	}
}

var ctlFlagDescriptions = map[string]string{
	"message":         "include delivery evidence for a say receipt in a single-job wait",
	"context-warn":    "advise at context percentage `N` (default 60, 0 disables)",
	"history":         "group recorded quota readings by `PERIOD`: day or hour",
	"usage":           "rank token usage by project, job and role",
	"usage-top":       "show the top `N` entries per usage group (default 10)",
	"usage-turns":     "flag jobs with at least `N` completed turns (default 4)",
	"usage-context":   "flag jobs at or above context percentage `N` (default 50)",
	"module":          "select module `NAME` (repeatable)",
	"module-override": "allow an overlapping module claim and record `REASON`",
	"changeset":       "select changeset `ID`",
	"accept":          "run shell `COMMAND` after each agent turn (repeatable)",
	"accept-timeout":  "timeout per acceptance command (`DURATION`, default 20m)",
	"no-accept":       "skip acceptance commands",
	"submission":      "show the originating controller's JSON submission record, including snapshot transfers",
	"reads":           "show best-effort paths read during the selected turn",
	"summary":         "show the command report, exit code and diffstat as JSON without downloading the archive",
	"cache":           "show the last managed-cache scan, measured sizes and pin sources",
	"cache-reclaim":   "preview reclaiming a registered Cargo cache with a directory identity mismatch",
	"cache-token":     "reclaim the previewed Cargo cache with `TOKEN` (expires after 10 minutes)",

	"keep-path":       "keep staged and working copies of this changed `FILE` for the selected range (repeatable, one repository, at least one file must remain to apply)",
	"since-turn":      "start at turn `N` inclusive, through --turn or the latest sealed turn (a start before the selected baseline is clipped to its first turn)",
	"incremental":     "select only the --turn or latest sealed turn, relative to its predecessor",
	"allow-conflicts": "write merge results with conflicts and exit nonzero",
	"finished":        "also list jobs that finished over a day ago with nothing left to apply", "all": "include every session", "any": "select multiple jobs",
	"batch": "read TSV `FILE` with tag, prompt file, and optional JSON module array", "chat": "watch `CHANNEL` (repeatable)",
	"clean-base": "require a clean Git baseline", "committed": "snapshot each Git member's committed HEAD, ignoring uncommitted edits", "cmd": "run command arguments after --",
	"continue": "continue an existing `JOB`", "cwd": "remote working `DIR` (node default when unset)",
	"dir": "source `DIR` (defaults to the current directory)", "effort": "reasoning `LEVEL` (engine default, or high with --hard)",
	"engine": "agent `ENGINE`: " + strings.Join(engineNames(), " or ") + " (default " + defaultEngine + ")", "env": "set `NAME=VALUE` (repeatable)",
	"exit-code": "return the recorded command exit code after writing --log, --json or --summary",
	"messages":  "follow complete agent messages from the event log",
	"context":   "context `LAYERS` sent to the agent: comma list of shared, project, host, or none (defaults to all)",
	"latest":    "print only the newest message from each author or job, oldest first (a status board)",
	"to":        "keep messages addressed to `TARGET` (parent, PROJECT/JOB or #CHANNEL)",
	"force":     "bypass duplicate detection", "from-start": "follow from the beginning, resetting any saved cursor",
	"skip-notices": "do not return for plain job messages (outbox type send); questions, finished turns and failures still return",
	"full":         "show full output", "hard": "use high reasoning effort (keeps the model; choose it with --model)",
	"host":  "limit to one or more `HOST` values (repeatable, defaults to all configured hosts)",
	"image": "attach image `FILE` (repeatable; png, jpeg, gif or webp)", "inplace": "run in the original directory on local",
	"input-json": "use structured input from `JSON|@FILE`", "interactive": "recognize input questions",
	"interval": "seconds between watch polls (defaults to 1)",
	"port":     "listen on 127.0.0.1 port `N` (defaults to " + webDefaultPort + ", 0 picks a free one)",
	"json":     "emit JSON", "mention": "wait for a mention of `NAME`",
	"job":   "required child job tag `CHILD`",
	"model": "agent `MODEL` (engine default)", "network": "enable sandbox network access (enabled by default with workspace-write)",
	"no-network": "disable sandbox network access", "no-tools": "omit the job-scoped messaging tools",
	"no-session": "explicitly create the job without a session",
	"own":        "limit writes to snapshot `PATH` (repeatable, relative to the main repository root)",
	"parent":     "parent `JOB` or session (defaults to CX_PARENT, then current session)",
	"project":    "select `PROJECT`", "raw": "show raw job output", "refresh": "refresh the cached result",
	"repo": "select the member by its `SNAPSHOT_PATH` shown by cx patch (or its repository ID)", "reuse": "reuse matching successful command output",
	"profile": "execution host credential profile `NAME`", "role": "agent `ROLE` (defaults to worker)", "sandbox": "sandbox `MODE`: read-only (review, research), workspace-write (default; edits inside the checkout), danger-full-access (needs the execution account's full access; recorded as privileged)",
	"script": "upload and run `FILE`", "session": "select `SESSION` (defaults to the detected session where applicable)",
	"set": "update a node setting with `NAME=VALUE` (repeatable)", "snapshot": "reuse snapshot `ID`",
	"sync": "wait for job registration", "tag": "job `TAG` (generated when omitted)",
	"through": "last turn `TURN` to include (defaults to all turns)",
	"turn":    "select sealed turn `N` (defaults to latest)", "type": "message `TYPE` (defaults to discussion)",
	"wait": "wait for completion", "brief": "show a compact progress table", "watch": "refresh the listing continuously", "web-search": "enable live web search",
	"with-history":       "include Git history as `HEAD|A..HEAD` (omitted by default, HEAD when given without a value)",
	"with-history-since": "include each repository's history from the week containing `DATE` (YYYY-MM-DD, weeks start Monday UTC)",
	"with-history-depth": "include each repository's last `N` first-parent commits, extended back to the start of that week (Monday UTC)",
}

func ctlFlagHelp(op, key string) string {
	if key == "require" {
		return "require worker capability CAPABILITY (windows-elevated) before starting the job"
	}
	if op == "integrate" {
		switch key {
		case "revision":
			return "full target commit object ID"
		case "tree":
			return "full target tree digest"
		case "run-id":
			return "require this job registration"
		case "turn":
			return "latest sealed turn number (required to record integration)"
		case "module":
			return "release declared module NAME (repeatable)"
		}
	}
	if op == "result" && key == "run-id" {
		return "select the job registration RUN (requires --turn)"
	}
	switch key {
	case "env":
		if op == "run" || op == "submit" || op == "agent" {
			return "set `NAME=VALUE` (repeatable); new agents and batches accept " + agentEnvNames + " only; command jobs accept any valid name"
		}
	case "refresh":
		if op == "patch" {
			return "look up the current job registration before reading the sealed turn"
		}
	case "lookup":
		return "report where a direct job would find executable `NAME` in its PATH"
	case "json":
		if op == "snapshot" {
			return "emit the snapshot ID and repository sources, frozen contents, and history as JSON"
		}
	case "model":
		if op == "resume" {
			return "persist agent `MODEL` for this and future resumes (defaults to the recorded model)"
		}
	case "effort":
		if op == "resume" {
			return "persist reasoning `LEVEL` (defaults to the recorded effort)"
		}
	case "engine":
		if op == "models" {
			return "query one `ENGINE`: " + strings.Join(engineNames(), " or ") + " (defaults to all)"
		}
	case "active":
		if op == "outbox" {
			return "with --any, read only jobs that have not ended"
		}
		return "list running, queued, submitting and waiting jobs (all hosts and sessions by default)"
	case "from-start":
		if op == "wait" {
			return "replay retained turn completions and pending events for a new --any cursor"
		}
	case "all":
		if op == "wait" {
			return "wait for all selected jobs to reach terminal states"
		}
	case "all-sessions":
		return "include jobs from every session"
	case "force":
		if op == "close" {
			return "queue the close even when the node does not answer and the job may still be running"
		}
	case "job":
		if op == "ls" {
			return "select `HOST:PROJECT/JOB` (repeatable)"
		}
		if op == "wait" {
			return "select `HOST:PROJECT/JOB` (repeatable with --any or --all)"
		}
	case "project":
		switch op {
		case "wait":
			return "select `PROJECT` (repeatable with --any or --all)"
		case "snapshot", "run", "submit", "agent":
			return "select `PROJECT` (otherwise use CX_PROJECT or match DIR to a project member)"
		}
	case "path":
		return "print the absolute path to the collected report"
	case "log":
		return "stream the complete command log or the selected agent turn's progress log"
	case "role":
		if op == "ls" {
			return "filter jobs by `ROLE`"
		}
	case "idle-exit":
		return fmt.Sprintf("idle lifetime `DURATION` (defaults to %s)", defaultIdle)
	case "turn-timeout":
		return fmt.Sprintf("turn deadline `DURATION` (defaults to %s)", defaultTurnLimit)
	case "approval-timeout":
		return fmt.Sprintf("approval deadline `DURATION` (defaults to %s)", defaultApproval)
	case "stall":
		return fmt.Sprintf("agent stall `DURATION` (defaults to %s)", defaultStall)
	case "queue-timeout":
		return "admission deadline `DURATION` (defaults to no deadline)"
	case "now":
		return "start without waiting for admission slots, earlier queued jobs, or the load check (the disk minimum still applies)"
	case "quiet-timeout":
		return fmt.Sprintf("command output inactivity `DURATION` (defaults to %s; 0 turns it off)", defaultQuiet)
	case "timeout":
		if op == "exec" || op == "run" {
			return "command runtime `DURATION` (defaults to no deadline)"
		}
		if op == "refresh" {
			return fmt.Sprintf("wait up to `DURATION` for an idle job to install the refresh; 0 returns once it is queued (default %s)", refreshOutcomeWait)
		}
		if op == "result" {
			return fmt.Sprintf("limit result collection and optional waiting to `DURATION` (defaults to CXRUN_MONITOR_TIMEOUT or %s)", defaultMonitorTimeout)
		}
		return fmt.Sprintf("observation `DURATION` (defaults to CXRUN_MONITOR_TIMEOUT or %s)", defaultMonitorTimeout)
	case "wait":
		if op == "result" {
			return "wait for the selected turn to seal and collect it. Defaults to the active turn or latest sealed turn when idle. For multiple jobs, use one cx wait --any and collect ready turns"
		}
	case "turn":
		if op == "result" {
			return "select turn `N`. Use --wait to wait for that turn to seal"
		}
	case "cursor":
		if op == "wait" || op == "chat-wait" {
			return "consumer cursor `NAME` (defaults to default)"
		}
		return "persist progress under cursor `NAME` (unset by default)"
	case "since":
		if op == "tail" {
			return "start after sequence `N` (otherwise resume the cursor or start at the beginning)"
		}
		return "exclusive sequence `N` (defaults to 0 when no cursor applies)"
	case "shell":
		return "script `SHELL`: " + shellNames + " (defaults to the script's #! line, then powershell on Windows and sh elsewhere)"
	}
	return ctlFlagDescriptions[key]
}

func printCtlCommands(w io.Writer, prefix string) {
	var names []string
	for name := range ctlCommands {
		if prefix == "" && !strings.Contains(name, "-") || prefix != "" && strings.HasPrefix(name, prefix) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	for _, name := range names {
		_, _ = fmt.Fprintf(w, "  %-12s %s\n", strings.TrimPrefix(name, prefix), ctlCommands[name].summary)
	}
}
