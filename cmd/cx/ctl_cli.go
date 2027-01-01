package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/djylb/timeshim"
)

type ctlOptions struct {
	resultCloseSource                                                                         *closeSource
	resultPendingCloseSince                                                                   string
	requiredCapability                                                                        commandRequirement
	revision, tree, runID                                                                     string
	lookup                                                                                    string
	cacheReclaim, cacheToken                                                                  string
	quotaHistory                                                                              string
	contextWarn, usageTop, usageTurns, usageContext                                           string
	modules, accept, keepPaths                                                                []string
	moduleOverride, changeset, acceptTimeout                                                  string
	jobsByHost                                                                                map[string][]string
	env                                                                                       []string
	project, session, tag, cwd, dir, host                                                     string
	child, through                                                                            string
	engine, model, effort, sandbox, role, parent                                              string
	batch, snapshot, history, previous, input, profile                                        string
	historySince, historyDepth                                                                string
	quiet, timeout, idle, turnLimit, approval, stall, queue                                   string
	turn, sinceTurn, cursor, since, kind, mention, repo, script, shell, context, to           string
	waitMessage, port                                                                         string
	hosts, projects, channels, sets, argv, pos, images, own                                   []string
	interval                                                                                  time.Duration
	max                                                                                       int
	cleanBase, committed, all, explicitSession, noSession, cache, submission                  bool
	full, json, log, path, watch, any, wait, raw, refresh, fromStart                          bool
	inplace, interactive, web, hard, network, noNetwork                                       bool
	command, reuse, sync, force, noTools, messages, latest, now                               bool
	skipNotices, incremental, allowConflicts, brief, usage, active, finished, noAccept, reads bool
	exitCode, summary                                                                         bool
	waitAll, allSessions                                                                      bool
}

func ctlFlags(op string, o *ctlOptions) *flag.FlagSet {
	f := cliFlags(op)
	cmd := ctlCommands[op]
	bools := map[string]*bool{
		"usage": &o.usage, "active": &o.active, "finished": &o.finished,
		"exit-code": &o.exitCode, "summary": &o.summary,
		"no-accept": &o.noAccept, "reads": &o.reads,
		"incremental": &o.incremental, "allow-conflicts": &o.allowConflicts,
		"submission": &o.submission, "all": &o.all, "clean-base": &o.cleanBase, "committed": &o.committed,
		"cache":      &o.cache,
		"no-session": &o.noSession,
		"refresh":    &o.refresh, "cmd": &o.command, "reuse": &o.reuse,
		"inplace": &o.inplace, "interactive": &o.interactive, "web-search": &o.web,
		"hard": &o.hard, "network": &o.network, "no-network": &o.noNetwork,
		"force": &o.force, "sync": &o.sync, "no-tools": &o.noTools, "now": &o.now,
		"brief": &o.brief, "full": &o.full, "json": &o.json, "log": &o.log, "path": &o.path, "watch": &o.watch,
		"messages": &o.messages, "any": &o.any, "skip-notices": &o.skipNotices, "wait": &o.wait, "raw": &o.raw, "from-start": &o.fromStart, "latest": &o.latest,
	}
	stringsByName := map[string]*string{
		"cache-reclaim": &o.cacheReclaim, "cache-token": &o.cacheToken,
		"revision": &o.revision, "tree": &o.tree, "run-id": &o.runID,
		"history": &o.quotaHistory, "context-warn": &o.contextWarn, "usage-top": &o.usageTop, "usage-turns": &o.usageTurns, "usage-context": &o.usageContext,
		"module-override": &o.moduleOverride, "changeset": &o.changeset, "accept-timeout": &o.acceptTimeout,
		"type": &o.kind, "mention": &o.mention, "repo": &o.repo,
		"engine": &o.engine, "model": &o.model, "effort": &o.effort,
		"sandbox": &o.sandbox, "role": &o.role, "parent": &o.parent,
		"batch": &o.batch, "snapshot": &o.snapshot, "with-history": &o.history, "with-history-since": &o.historySince, "with-history-depth": &o.historyDepth,
		"profile": &o.profile, "dir": &o.dir, "continue": &o.previous, "input-json": &o.input,
		"lookup":    &o.lookup,
		"idle-exit": &o.idle, "turn-timeout": &o.turnLimit,
		"approval-timeout": &o.approval, "stall": &o.stall, "queue-timeout": &o.queue,
		"script": &o.script, "shell": &o.shell, "project": &o.project,
		"session": &o.session, "tag": &o.tag, "cwd": &o.cwd,
		"job": &o.child, "through": &o.through,
		"timeout": &o.timeout, "quiet-timeout": &o.quiet, "turn": &o.turn,
		"message": &o.waitMessage, "port": &o.port,
		"cursor": &o.cursor, "since": &o.since, "since-turn": &o.sinceTurn, "context": &o.context, "to": &o.to,
	}
	const defaultPreviewBytes = 8192
	o.max = defaultPreviewBytes
	for k := range strings.FieldsSeq(cmd.flags) {
		if op == "wait" && k == "all" {
			f.BoolVar(&o.waitAll, k, false, ctlFlagHelp(op, k))
			continue
		}
		if k == "all-sessions" {
			f.BoolVar(&o.allSessions, k, false, ctlFlagHelp(op, k))
			continue
		}
		if op == "wait" && k == "project" {
			f.Func(k, ctlFlagHelp(op, k), func(v string) error { o.projects = append(o.projects, v); return nil })
			continue
		}
		if (op == "wait" || op == "ls") && k == "job" {
			f.Func(k, ctlFlagHelp(op, k), func(v string) error {
				host, id, ok := strings.Cut(v, ":")
				if !ok && op == "wait" && validateWaitJob(v) == nil {
					// PROJECT/JOB as printed by submit: use the host this controller recorded at submission.
					// Without a record the address stays ambiguous and is rejected below.
					if recorded, routeErr := recordedRoute(v); routeErr == nil && recorded != "" {
						host, id, ok = recorded, v, true
					}
				}
				if !ok || host == "" || validateWaitJob(id) != nil {
					return fmt.Errorf("expected HOST:PROJECT/JOB, got %q", v)
				}
				if o.jobsByHost == nil {
					o.jobsByHost = make(map[string][]string)
				}
				o.jobsByHost[host] = append(o.jobsByHost[host], id)
				return nil
			})
			continue
		}
		if p := bools[k]; p != nil {
			f.BoolVar(p, k, false, ctlFlagHelp(op, k))
			continue
		}
		if p := stringsByName[k]; p != nil {
			f.StringVar(p, k, "", ctlFlagHelp(op, k))
			continue
		}
		switch k {
		case "require":
			f.Func(k, ctlFlagHelp(op, k), o.requiredCapability.set)
		case "max-bytes":
			help := "preview budget in bytes"
			if op == "ls" || op == "overview" {
				help = "preview budget in bytes for one-shot text output"
			}
			f.IntVar(&o.max, k, defaultPreviewBytes, help)
		case "interval":
			o.interval = time.Second
			f.Func(k, ctlFlagHelp(op, k), func(v string) error {
				seconds, err := strconv.ParseFloat(v, 64)
				nanos := seconds * float64(time.Second)
				if err != nil || !(nanos >= 1 && nanos < float64(math.MaxInt64)) {
					return errors.New("interval must be positive and fit in a duration")
				}
				o.interval = time.Duration(nanos)
				return nil
			})
		case "host":
			if op == "rebase" {
				f.StringVar(&o.host, k, "", "execution host for the follow-up")
				continue
			}
			if op == "agent" {
				f.StringVar(&o.host, k, "auto", "execution host (auto uses CX_DEFAULT_HOST, project configuration, or local)")
				continue
			}
			f.Func(k, ctlFlagHelp(op, k), func(v string) error { o.hosts = append(o.hosts, v); return nil })
		case "chat":
			f.Func(k, ctlFlagHelp(op, k), func(v string) error { o.channels = append(o.channels, v); return nil })
		case "env":
			f.Func(k, ctlFlagHelp(op, k), func(v string) error {
				key, _, err := parseCommandEnv(v)
				if err != nil {
					return err
				}
				o.env = append(o.env, v)
				if sensitiveKey(key) {
					warnCredentialKey(key)
				}
				return nil
			})
		case "set":
			f.Func(k, ctlFlagHelp(op, k), func(v string) error { o.sets = append(o.sets, v); return nil })
		case "module", "accept":
			target := &o.modules
			if k == "accept" {
				target = &o.accept
			}
			f.Func(k, ctlFlagHelp(op, k), func(v string) error {
				if strings.TrimSpace(v) == "" {
					return fmt.Errorf("--%s requires a non-empty value", k)
				}
				*target = append(*target, v)
				return nil
			})
		case "keep-path":
			f.Func(k, ctlFlagHelp(op, k), func(v string) error {
				if !snapIncludePath(v) {
					return fmt.Errorf("--keep-path requires a literal repository-relative file path, got %q", v)
				}
				if !slices.Contains(o.keepPaths, v) {
					o.keepPaths = append(o.keepPaths, v)
				}
				return nil
			})
		case "own":
			f.Func(k, ctlFlagHelp(op, k), func(v string) error { o.own = append(o.own, v); return nil })
		case "image":
			f.Func(k, ctlFlagHelp(op, k), func(v string) error { o.images = append(o.images, v); return nil })
		default:
			panic("unregistered flag " + k)
		}
	}
	return f
}

func parseCtl(op string, args []string) (ctlOptions, error) {
	var o ctlOptions
	f := ctlFlags(op, &o)
	hasSeparator := false
	if i := slices.Index(args, "--"); i >= 0 {
		hasSeparator = true
		o.argv = args[i+1:]
		args = args[:i]
	}
	var flags []string
	for i := 0; i < len(args); i++ {
		v := args[i]
		if isHelp(v) {
			return o, flag.ErrHelp
		}
		if v == "-" || !strings.HasPrefix(v, "-") {
			o.pos = append(o.pos, v)
			continue
		}
		key, _, assigned := strings.Cut(strings.TrimLeft(v, "-"), "=")
		opt := f.Lookup(key)
		if opt == nil {
			return o, fmt.Errorf("unknown flag %s", v)
		}
		if key == "with-history" && !assigned {
			next := ""
			if i+1 < len(args) {
				next = args[i+1]
			}
			if next != "HEAD" && (strings.HasPrefix(next, "-") || !strings.HasSuffix(next, "..HEAD")) {
				flags = append(flags, "--with-history=HEAD")
				continue
			}
		}
		flags = append(flags, v)
		if _, ok := opt.Value.(interface{ IsBoolFlag() bool }); !ok && !assigned {
			i++
			if i == len(args) {
				return o, fmt.Errorf("%s needs a value", v)
			}
			flags = append(flags, args[i])
			if key == "chat" || key == "env" && op != "agent" || (key == "host" || key == "project") && op == "wait" {
				for i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
					i++
					flags = append(flags, "--"+key, args[i])
				}
			}
		}
	}
	if hasSeparator && op != "exec" && op != "run" && op != "submit" {
		return o, errors.New("unexpected argument separator")
	}
	e := f.Parse(flags)
	f.Visit(func(fl *flag.Flag) {
		switch fl.Name {
		case "host":
			if op == "rebase" && o.host == "" {
				e = errors.New("--host requires a host name")
			}
		case "session":
			o.explicitSession = true
		case "model", "effort":
			if op == "resume" && strings.TrimSpace(fl.Value.String()) == "" {
				e = fmt.Errorf("--%s requires a non-empty value", fl.Name)
			}
		case "module-override", "changeset", "accept-timeout", "context-warn", "usage-top", "usage-turns", "usage-context":
			if strings.TrimSpace(fl.Value.String()) == "" {
				e = fmt.Errorf("--%s requires a non-empty value", fl.Name)
			}
		case "since-turn":
			if n, err := strconv.ParseInt(o.sinceTurn, 10, 64); err != nil || n < 1 {
				e = errors.New("--since-turn requires a positive turn number")
			}
		case "run-id":
			if op == "result" {
				if _, err := jobPath("", o.runID); err != nil || o.turn == "" {
					e = errors.New("--run-id requires a valid registration ID and --turn")
				}
			}
		}
	})
	if op == "resume" && o.hard && o.effort != "" {
		return o, errors.New("--effort and --hard are mutually exclusive")
	}
	if o.historySince != "" || o.historyDepth != "" {
		if o.history != "" || o.historySince != "" && o.historyDepth != "" {
			return o, errors.New("--with-history, --with-history-since and --with-history-depth are mutually exclusive")
		}
		o.history = historySincePrefix + o.historySince
		if o.historyDepth != "" {
			o.history = historyDepthPrefix + o.historyDepth
		}
		if err := validateHistoryWindow(o.history); err != nil {
			return o, err
		}
	}
	slices.Sort(o.keepPaths)
	if o.sinceTurn != "" && o.incremental {
		return o, errors.New("--since-turn and --incremental are mutually exclusive")
	}
	if o.sinceTurn != "" && o.turn != "" {
		start, _ := strconv.ParseInt(o.sinceTurn, 10, 64)
		end, err := strconv.ParseInt(o.turn, 10, 64)
		if err != nil || end < start {
			return o, errors.New("--turn must be a turn number greater than or equal to --since-turn")
		}
	}
	if o.active && (o.explicitSession || len(o.pos) != 0 || o.changeset != "") {
		return o, errors.New("--active lists active jobs across sessions and cannot be combined with a job, --session, or --changeset")
	}
	if o.all && o.explicitSession {
		return o, errors.New("--all and --session are mutually exclusive")
	}
	if o.noSession && o.explicitSession {
		return o, errors.New("--session and --no-session are mutually exclusive")
	}
	if o.explicitSession && strings.TrimSpace(o.session) == "" && (op == "wait" || f.Lookup("no-session") != nil) {
		return o, errors.New("--session requires a non-empty name")
	}
	if op == "agent" && o.previous != "" && (o.explicitSession || o.noSession) {
		return o, errors.New("session options apply to new jobs")
	}
	if o.raw && o.messages {
		return o, errors.New("--raw and --messages are mutually exclusive")
	}
	if o.fromStart && o.since != "" {
		return o, errors.New("--from-start and --since are mutually exclusive")
	}
	if op == "result" {
		if o.all && (!o.reads || o.turn != "") {
			return o, errors.New("--all requires --reads without --turn")
		}
		if o.exitCode && !o.log && !o.json && !o.summary {
			return o, errors.New("--exit-code requires --log, --json or --summary")
		}
		var outputModes int
		for _, enabled := range []bool{o.full, o.json, o.log, o.path, o.reads, o.summary} {
			if enabled {
				outputModes++
			}
		}
		if outputModes > 1 {
			return o, errors.New("--full, --json, --log, --path, --reads and --summary are mutually exclusive")
		}
	}
	if o.max < 0 {
		return o, errors.New("negative output budget")
	}
	return o, e
}
func defaultProject(ctx context.Context) (string, error) {
	return projectAt(ctx, ".")
}
func projectAt(ctx context.Context, dir string) (string, error) {
	name, _, e := resolveProject(ctx, dir, "")
	return name, e
}
func controller(ctx context.Context, a []string) error {
	if len(a) == 1 && isHelp(a[0]) {
		printCtlHelp(os.Stdout, "")
		return nil
	}
	if len(a) == 0 {
		return ctlUsage("", errors.New("command required"))
	}
	if a[0] == "--max-bytes" && len(a) >= 3 {
		a = append(append([]string{}, a[2:]...), "--max-bytes", a[1])
	} else if strings.HasPrefix(a[0], "--max-bytes=") && len(a) > 1 {
		a = append(append([]string{}, a[1:]...), a[0])
	}
	op := a[0]
	if op == "help" {
		// cx help COMMAND is cx COMMAND --help.
		if len(a) == 1 || isHelp(a[1]) {
			return ctlUsage("", flag.ErrHelp)
		}
		a = []string{a[1], "--help"}
		op = a[0]
	}
	if _, ok := ctlCommands[op]; !ok || strings.HasPrefix(op, "chat-") || strings.HasPrefix(op, "project-") {
		return unknownCommand(op)
	}
	if len(a) > 1 && isHelp(a[1]) {
		return ctlUsage(op, flag.ErrHelp)
	}
	if op == "wait" {
		var cancel context.CancelFunc
		ctx, cancel = untilCallerExits(ctx)
		defer cancel()
	}
	if op == "chat" {
		if len(a) < 2 {
			return ctlUsage(op, errors.New("chat requires an action"))
		}
		action := "chat-" + a[1]
		if _, ok := ctlCommands[action]; !ok {
			return ctlUsage(op, fmt.Errorf("unknown chat action %q", a[1]))
		}
		o, e := parseCtl(action, a[2:])
		if e != nil {
			return ctlUsage(action, e)
		}
		hs, e := loadEndpoints()
		if e != nil {
			return e
		}
		return ctlChat(ctx, hs, a[1], o)
	}
	if op == "test" || op == "gate" {
		if op == "gate" && (len(a) < 2 || strings.HasPrefix(a[1], "-")) {
			return ctlUsage(op, errors.New("gate requires DIR"))
		}
		if op == "gate" && len(a) > 2 && isHelp(a[2]) {
			return ctlUsage(op, flag.ErrHelp)
		}
		return runLocalCheck(ctx, a)
	}
	if op == "project" {
		return ctlProject(ctx, a[1:])
	}
	if op == "snapshot" && len(a) > 1 && a[1] == "prune" {
		// A source directory named prune needs ./prune.
		return ctlSnapshotPrune(ctx, a[2:])
	}
	if op == "context" {
		return ctlContext(ctx, a[1:])
	}
	if op == "version" {
		if len(a) != 1 {
			return ctlUsage(op, errors.New("version takes no arguments"))
		}
		return printVersion()
	}
	if op == "hosts" {
		return ctlHosts(ctx, a[1:])
	}
	if isThinControl(op) || op == "outbox" {
		return ctlForward(ctx, op, a[1:])
	}
	o, e := parseCtl(op, a[1:])
	if e != nil {
		return ctlUsage(op, e)
	}
	if op == "adopt" {
		if !o.explicitSession {
			o.session = currentSession()
		}
		if strings.TrimSpace(o.session) == "" {
			return ctlUsage(op, errors.New("current session unknown; set CX_SESSION or use --session NAME"))
		}
	}
	if op == "fork" || op == "resume" {
		return ctlRestart(ctx, op, o)
	}
	if op == "wait" && o.any && o.waitAll {
		return ctlUsage(op, errors.New("--any and --all are mutually exclusive"))
	}
	if op == "wait" && !o.any && !o.waitAll && len(o.jobsByHost) > 0 && len(o.pos) == 0 &&
		len(o.hosts) == 0 && len(o.projects) == 0 && len(o.channels) == 0 && !o.allSessions && !o.explicitSession && !o.fromStart {
		o.waitAll = true // --job alone asks for those jobs to settle.
		jobs := 0
		for _, ids := range o.jobsByHost {
			jobs += len(ids)
		}
		if jobs > 1 {
			diagnosticf("cx wait: waiting until all %d jobs settle; add --any to return at the first event\n", jobs)
		}
	}
	if op == "wait" && !o.any && !o.waitAll && (o.allSessions || o.explicitSession || len(o.hosts) > 0 || len(o.projects) > 0 || len(o.jobsByHost) > 0 || o.cursor != "" || len(o.channels) > 0 || o.fromStart || o.skipNotices) {
		return ctlUsage(op, errors.New("wait filters require --any or --all; use cx wait --any --cursor X --job HOST:PROJECT/A --job HOST:PROJECT/B"))
	}
	if op == "wait" && (o.any || o.waitAll) {
		if o.waitAll && (len(o.channels) > 0 || o.fromStart || o.skipNotices) {
			return ctlUsage(op, errors.New("--chat, --from-start and --skip-notices require --any"))
		}
		if o.allSessions && o.explicitSession {
			return ctlUsage(op, errors.New("--session and --all-sessions are mutually exclusive"))
		}
		if o.waitMessage != "" {
			return ctlUsage(op, errors.New("--message requires a single job"))
		}
		if err := validateWaitProjects(o.projects); err != nil {
			return ctlUsage(op, err)
		}
	}
	if (op == "ls" || op == "overview" || op == "wait" && (o.any || o.waitAll)) && !o.allSessions && !o.all && !o.active && !o.explicitSession &&
		(op != "ls" || len(o.pos) == 0 && len(o.jobsByHost) == 0) { // ls shows a job named by its address whichever session it belongs to.
		o.session = currentSession()
		if o.session == "" {
			if op == "wait" {
				return ctlUsage(op, errors.New("current session unknown; set CX_SESSION or use --session or --all-sessions"))
			}
			diagnosticf("cx %s: current session unknown, showing jobs from all sessions\n", op)
		}
	}
	if op == "web" {
		return ctlWeb(ctx, o)
	}
	hs, e := loadEndpoints()
	if e != nil {
		return e
	}
	switch {
	case op == "models":
		return ctlModels(ctx, hs, o)
	case op == "mirror":
		return mirror(ctx, hs, o)
	case op == "run" || op == "submit" || op == "agent" || op == "snapshot":
		return ctlSubmit(ctx, hs, op, o)
	case op == "doctor" || op == "ls" || op == "overview":
		return displayHosts(ctx, hs, op, o)
	case op == "status" && len(o.pos) == 1:
		if _, configured := hs[o.pos[0]]; configured {
			return displayHosts(ctx, hs, "ls", ctlOptions{hosts: o.pos, all: true, json: true})
		}
	case op == "wait" && (o.any || o.waitAll):
		return ctlWaitAny(ctx, hs, o)
	}
	if op == "rebase" {
		if len(o.pos) != 2 {
			return ctlUsage(op, errors.New("rebase requires JOB and TEXT"))
		}
		if o.profile != "" && o.host == "" {
			return ctlUsage(op, errors.New("--profile requires --host"))
		}
		if o.host != "" {
			if _, e = hs.get(o.host); e != nil {
				return ctlUsage(op, e)
			}
		}
		o.session, e = o.submissionSession()
		if e != nil {
			return ctlUsage(op, e)
		}
		o.dir = o.pos[1]
		o.pos = o.pos[:1]
	}
	if (op == "apply" || op == "refresh") && len(o.pos) == 2 {
		o.dir = o.pos[1]
		o.pos = o.pos[:1]
	}
	if len(o.pos) != 1 {
		return ctlUsage(op, fmt.Errorf("%s requires one host or job", op))
	}
	name, id := o.pos[0], ""
	if op != "exec" && op != "setup" && op != "host" {
		name, id, e = resolveJob(ctx, name)
		if e != nil {
			return e
		}
	}
	h, e := hs.get(name)
	if e != nil {
		return e
	}
	if op == "show" && o.submission {
		if o.turn != "" || o.full {
			return ctlUsage(op, errors.New("--submission cannot select a job turn or --full"))
		}
		dir, err := submissionDir(name, id)
		if err != nil {
			return err
		}
		progress, err := readSubmissionProgress(dir)
		if err != nil {
			return fmt.Errorf("controller submission record for %s:%s: %w", name, id, err)
		}
		return json.NewEncoder(os.Stdout).Encode(progress)
	}
	if id != "" && op != "clean" && (op != "result" || !o.wait) {
		var d time.Duration
		switch op {
		case "tail", "wait":
			d, e = observation(o.timeout)
			if e != nil {
				return e
			}
		case "adopt":
			d = adoptLimit
		}
		started := time.Now()
		if handled, observeErr := observeSubmission(ctx, name, id, op, d); handled || observeErr != nil {
			return observeErr
		}
		if op == "wait" || op == "tail" {
			remaining := d - time.Since(started)
			if remaining <= 0 {
				return ctlExit(124)
			}
			o.timeout = remaining.String()
		}
	}
	switch op {
	case "adopt":
		return ctlAdopt(ctx, h, id, o.session)
	case "clean":
		if err := cleanControllerJob(ctx, h, name, id); err != nil {
			return err
		}
		diagnosticf("cx: cleaned %s:%s\n", name, id)
		return nil
	case "integrate":
		return ctlIntegrate(ctx, h, id, o)
	case "refresh":
		return ctlRefresh(ctx, hs, h, name, id, o)
	case "rebase":
		return ctlRebase(ctx, h, name, id, o)
	case "result", "patch", "apply":
		return ctlResult(ctx, name, id, op, o)
	case "setup":
		return retryTransfer(ctx, func() error { return deployOnce(ctx, hs, name, true) })
	case "host":
		args := append([]string{"host-config"}, o.sets...)
		limit := 30 * time.Second
		replay := true
		switch {
		case o.cacheReclaim != "":
			if o.cache || len(o.sets) != 0 {
				return ctlUsage(op, errors.New("--cache-reclaim cannot be combined with --cache or --set"))
			}
			args = []string{"host-cache", o.cacheReclaim}
			if o.cacheToken != "" {
				args = append(args, o.cacheToken)
				limit, replay = cacheReclaimLimit, false
			}
		case o.cacheToken != "":
			return ctlUsage(op, errors.New("--cache-token requires --cache-reclaim PROJECT/REPO"))
		case o.cache:
			if len(o.sets) > 0 {
				return ctlUsage(op, errors.New("--cache and --set are mutually exclusive"))
			}
			args = []string{"host-cache"}
		}
		r, callErr := h.invoke(ctx, limit, replay, args...)
		if callErr != nil {
			return callErr
		}
		return r.output()
	case "exec":
		var script []byte
		if o.script != "" {
			if script, e = readSharedFile(o.script); e != nil {
				return e
			}
			if o.shell, e = scriptShell(o.shell, script); e != nil {
				return ctlUsage(op, e)
			}
		}
		if o.script != "" && len(o.argv) > 0 || o.script == "" && o.shell != "" {
			return ctlUsage(op, errors.New("exec uses --script FILE [--shell SHELL] or -- ARGV"))
		}
		if o.script == "" && (len(o.argv) == 0 || o.argv[0] == "") {
			return ctlUsage(op, errors.New("exec requires -- ARGV"))
		}
		if o.project == "" {
			o.project, e = defaultProject(ctx)
			if e != nil {
				return e
			}
		} else if o.cwd == "" {
			diagnosticf("cx: notice: exec names the job after project %s but starts in an empty directory; use cx run HOST DIR TAG --cmd --project %s -- ARGV to run against its source\n", o.project, o.project)
		}
		if o.tag == "" {
			var nonce [4]byte
			if _, e = rand.Read(nonce[:]); e != nil {
				return e
			}
			o.tag = fmt.Sprintf("%s-%x", time.Now().Format("20060102-150405"), nonce)
		}
		id = o.project + "/" + o.tag
		if _, e = jobDir("", id); e != nil {
			return e
		}
		for _, notice := range commandNotices(h, name, o.argv, script) {
			diagnosticf("cx: notice: %s\n", notice)
		}
		if o.reuse {
			env, err := reuseCommandEnv(ctx, h, o.env)
			if err != nil {
				return err
			}
			q := reuseQuery{RequiredCapability: o.requiredCapability, Host: name, ID: id, Dir: o.cwd, Argv: o.argv, Shell: o.shell, Env: env, Profile: o.profile}
			if o.script != "" {
				q.ScriptHash, e = fileHash(o.script)
				if e != nil {
					return e
				}
			}
			found, reuseErr := lookupReuse(ctx, h, q, "")
			if reuseErr != nil || found {
				return reuseErr
			}
		}
		o.session, e = o.submissionSession()
		if e != nil {
			return ctlUsage(op, e)
		}
		args := []string{"submit-command", id, o.cwd, "--job-host", name}
		if o.requiredCapability != "" {
			args = append(args, "--require", string(o.requiredCapability))
		}
		for _, entry := range o.env {
			args = append(args, "--env", entry)
		}
		for _, kv := range [][2]string{{"--profile", o.profile}, {"--session", o.session}, {"--queue-timeout", o.queue}, {"--quiet-timeout", o.quiet}, {"--timeout", o.timeout}} {
			if kv[1] != "" {
				args = append(args, kv[0], kv[1])
			}
		}
		if o.now {
			args = append(args, "--now")
		}
		var r reply
		if o.script != "" {
			if h.SSH != "" {
				if e = deploy(ctx, hs, name); e != nil {
					return e
				}
				h = hs[name]
			}
			r, e = submitScript(ctx, h, args, o.script, o.shell)
		} else {
			r, e = submitCommand(ctx, hs, name, append(append(args, "--"), o.argv...))
		}
		h = hs[name]
		if e != nil {
			return e
		}
		if r.code != 0 {
			return r.output()
		}
		dst := os.Stdout
		if o.wait {
			dst = os.Stderr
		}
		if e = forgetResult(name, id); e != nil {
			return e
		}
		if e = rememberRoute(id, name); e != nil {
			return e
		}
		if _, e = fmt.Fprintln(dst, id); e != nil {
			return e
		}
		var ack status
		if ackErr := json.Unmarshal(r.data, &ack); ackErr == nil {
			rememberObservedRegistration(ctx, h, name, id, observedRegistration{RunID: ack.RunID, Session: o.session})
		} else if o.wait {
			return ackErr
		}
		if !o.wait {
			return nil
		}
		return follow(ctx, h, name, id, ctlOptions{raw: true, wait: true, cursor: "exec-" + ack.RunID})
	case "tail":
		return follow(ctx, h, name, id, o)
	case "status":
		return ctlCloseStatus(ctx, h, name, id)
	case "show":
		opts := invocationOptions{replay: true, diagnose: true, observation: "cx show " + name + ":" + id}
		r, e := h.invokeWithOptions(ctx, 30*time.Second, opts, "show", id, o.turn, fmt.Sprint(o.json || o.full))
		if e != nil {
			return e
		}
		return r.output()
	case "wait":
		limit, e := observation(o.timeout)
		if e != nil {
			return e
		}
		return waitOne(ctx, h, name, id, limit, o.waitMessage)
	}
	return errors.New("invalid command")
}
func waitOne(ctx context.Context, h endpoint, host, id string, limit time.Duration, messageID string) error {
	clock := timeshim.Or(contextClock(ctx))
	deadline := clock.Now().Add(limit)
	marker, seen, cacheErr := resultMarkerSnapshot(host, id)
	args := []string{"observe-one", id, limit.String()}
	if messageID != "" {
		if _, err := jobPath("", messageID); err != nil {
			return ctlUsage("wait", err)
		}
		args = append(args, messageID)
	}
	r, e := h.call(ctx, limit+2*time.Second, args...)
	if e != nil {
		return e
	}
	if r.code == exitQueued {
		return printQueuedWait(ctx, h, id, r)
	}
	if r.code == 6 {
		var notice waitObservation
		if e = json.Unmarshal(r.data, &notice); e != nil {
			return e
		}
		if _, e = fmt.Printf("job=%s status=waiting_input input_kind=%s\n", notice.Job, notice.InputKind); e != nil {
			return e
		}
		return acknowledgeWait(ctx, h, id, notice, r.code)
	}
	// The node appends the observation to the ordinary wait diagnostic.
	first, last, ok := bytes.Cut(r.data, []byte("\n{"))
	if ok {
		var s waitObservation
		if e = json.Unmarshal(append([]byte("{"), last...), &s); e != nil {
			return e
		}
		if s.State == "queued" && s.QueueReason != "" {
			diagnosticf("cx wait: %s is still queued: %s\n", shellQuote(host+":"+id), s.QueueReason)
		}
		if s.Message != nil {
			s.Message.print(host, id, s.RunID)
		} else if messageID == "" && s.Engine != "cmd" && s.CompletedStatus == "failed" {
			diagnosticf("cx wait: to check a follow-up, use the receipt ID printed by cx say: cx wait %s --message ID\n", shellQuote(host+":"+id))
		}
		if cacheErr == nil && s.Result != nil {
			defer func() {
				prefetchCtx, cancel := timeshim.WithDeadline(ctx, clock, deadline)
				defer cancel()
				prefetchResult(prefetchCtx, h, host, id, marker, seen, *s.Result)
			}()
		}
		if isTerminal(s.State) {
			fmt.Printf("job=%s status=%s completed_turn=%s outcome=%s", s.Job, s.State, s.LastCompleted, s.CompletedStatus)
			if s.ExitCode != nil {
				fmt.Printf(" exit_code=%d", *s.ExitCode)
			}
			fmt.Println()
			return resultCode(s.status, r.code)
		}
		r.data = append(first, '\n')
	}
	return r.output()
}

func printQueuedWait(ctx context.Context, h endpoint, id string, r reply) error {
	var notice waitObservation
	if err := json.Unmarshal(r.data, &notice); err != nil || notice.State != "queued" {
		return r.output()
	}
	row := notice
	row.NoticeKey = ""
	if err := json.NewEncoder(os.Stdout).Encode(row); err != nil {
		return err
	}
	return acknowledgeWait(ctx, h, id, notice, r.code)
}

func acknowledgeWait(ctx context.Context, h endpoint, id string, notice waitObservation, code int) error {
	r, err := h.call(ctx, 5*time.Second, "wait-ack", id, notice.RunID, notice.NoticeKey, notice.EventID)
	if err != nil {
		return err
	}
	if r.code != 0 {
		return r.output()
	}
	return ctlExit(code)
}
func observation(s string) (time.Duration, error) {
	if s == "" {
		s = os.Getenv("CXRUN_MONITOR_TIMEOUT")
	}
	if s == "" {
		return defaultMonitorTimeout, nil
	}
	d, e := time.ParseDuration(s)
	if e != nil || d <= 0 {
		return 0, errors.New("invalid observation timeout")
	}
	return d, nil
}
func resultCode(s status, fallback int) error {
	if s.Engine == "cmd" {
		if code, ok := recordedCommandExit(s.State, s.ExitCode); ok {
			fallback = int(code)
		} else if code, ok := terminalCodes[s.State]; ok {
			fallback = code
		}
	}
	if fallback != 0 {
		return ctlExit(fallback)
	}
	return nil
}

func recordedCommandExit(state string, code *int64) (int64, bool) {
	if code == nil || *code < 0 || state != "done" && state != "failed" {
		return 0, false
	}
	return *code, true
}
func (o ctlOptions) previewBudget(size int) int {
	if o.json || o.watch || o.full {
		return size
	}
	return min(size, max(0, o.max))
}

func preview(b []byte, o ctlOptions) error {
	n := o.previewBudget(len(b))
	if n == len(b) {
		_, e := os.Stdout.Write(b)
		return e
	}
	path, e := saveFullPreview(b)
	if e != nil {
		return e
	}
	diagnosticf("%s\n", path)
	for n > 0 && b[n]&0xc0 == 0x80 {
		n--
	}
	_, e = os.Stdout.Write(b[:n])
	return e
}

func saveFullPreview(b []byte) (string, error) {
	f, e := os.CreateTemp("", "cx-output-*")
	if e != nil {
		return "", e
	}
	_, e = f.Write(b)
	if e = errors.Join(e, f.Close()); e != nil {
		return "", errors.Join(e, os.Remove(f.Name()))
	}
	return f.Name(), nil
}
func cursorFile(parts ...string) (string, error) {
	home, e := controllerCacheRoot()
	if e != nil {
		return "", e
	}
	p := filepath.Join(home, "cursors")
	for _, part := range parts {
		p, e = jobPath(p, part)
		if e != nil {
			return "", e
		}
	}
	return p, os.MkdirAll(filepath.Dir(p), 0700)
}

var keyEvent = regexp.MustCompile("^(item/(started|completed) commandExecution|command/(start|exit|stop)|turn/(plan/updated|steer|start|completed|interrupt)|compact/completed|item/completed plan|error|stall|agent/(ask|send)|server/request|failed|restart|refresh/baseline|(opencode|claude|agy)/tool)$")

func splitJobAddress(ctx context.Context, address string) (name, id string, e error) {
	name, id, qualified := strings.Cut(address, ":")
	if !qualified {
		name, id = "", address
	} else if name == "" {
		return "", "", errors.New("job address requires a host before ':'")
	}
	if !strings.Contains(id, "/") {
		p, err := defaultProject(ctx)
		if err != nil {
			return "", "", err
		}
		id = p + "/" + id
	}
	id = strings.TrimPrefix(id, "/")
	if _, e = jobDir("", id); e != nil {
		return "", "", e
	}
	return name, id, nil
}

func resolveJob(ctx context.Context, address string) (name, id string, e error) {
	name, id, e = splitJobAddress(ctx, address)
	if e == nil && name == "" {
		name, e = lookupRoute(ctx, id)
	}
	return name, id, e
}
