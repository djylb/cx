package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

func controllerPolicy(name string) (string, error) {
	if d := os.Getenv("CX_POLICY_DIR"); d != "" {
		b, e := os.ReadFile(filepath.Join(d, name))
		if !os.IsNotExist(e) {
			return string(b), e
		}
	}
	text, ok := builtInPolicies[name]
	if !ok {
		return "", fmt.Errorf("unknown policy %q", name)
	}
	return text, nil
}

type jobSubmission struct {
	moduleWork
	Sources                                         map[string]string  `json:",omitempty"`
	Branches                                        map[string]*string `json:",omitempty"`
	ReuseKey                                        string
	RequiredCapability                              commandRequirement `json:",omitempty"`
	ID, Host, Role, Parent, Session, Source, Prompt string
	Snapshot                                        SnapshotID
	Options, Command                                []string
	Context                                         map[string][]byte
	Preamble, Nudge                                 string
	Images                                          []attachment
	Script                                          []byte `json:",omitempty"` // run by Shell in place of Command
	Shell                                           string `json:",omitempty"`
}

func defaultSubmitHost() string {
	if v := os.Getenv("CX_DEFAULT_HOST"); v != "" {
		return v
	}
	return "local"
}
func submitSnapshot(ctx context.Context, src, project string, o ctlOptions, def projectDefinition) (SnapshotID, error) {
	if o.snapshot == "" {
		sid, _, e := Freeze(ctx, src, FreezeOptions{History: o.history, Committed: o.committed, Project: project, Repositories: def.Repositories})
		return sid, e
	}
	if o.history != "" || o.committed || !snapHex(o.snapshot, 64) {
		return "", errors.New("invalid pinned snapshot or incompatible history")
	}
	return SnapshotID(o.snapshot), nil
}
func loadSnapshot(sid SnapshotID) (Manifest, error) {
	var m Manifest
	store, e := snapStore()
	if e != nil {
		return m, e
	}
	if !snapHex(string(sid), 64) {
		return m, errors.New("invalid snapshot id")
	}
	m, _, e = snapManifest(store, string(sid))
	return m, e
}
func ctlSubmit(ctx context.Context, hs endpoints, op string, o ctlOptions) error {
	return ctlSubmitWithRebase(ctx, hs, op, o, rebaseInput{})
}

type rebaseInput struct {
	source *claimAddress
	files  map[string][]byte
	key    string
	carry  string
}

func ctlSubmitWithRebase(ctx context.Context, hs endpoints, op string, o ctlOptions, rebase rebaseInput) error {
	return ctlSubmitJob(ctx, hs, op, o, rebase, nil)
}

// Agent jobs expose only build parallelism settings on the controller CLI.
const (
	agentGoMaxProcs       = "GOMAXPROCS"
	agentUVThreadpoolSize = "UV_THREADPOOL_SIZE"
	agentEnvNames         = agentGoMaxProcs + " and " + agentUVThreadpoolSize
)

func validateAgentEnv(entries []string) error {
	for _, entry := range entries {
		key, value, err := parseCommandEnv(entry)
		if err != nil {
			return err
		}
		if key != agentGoMaxProcs && key != agentUVThreadpoolSize {
			return fmt.Errorf("agent --env accepts only %s", agentEnvNames)
		}
		n, err := strconv.ParseUint(value, 10, 31)
		if err != nil || n == 0 {
			return fmt.Errorf("agent --env %s requires a positive integer", key)
		}
		if key == agentUVThreadpoolSize && n > 1024 {
			return fmt.Errorf("agent --env %s must be between 1 and 1024", key)
		}
	}
	return nil
}

func ctlSubmitJob(ctx context.Context, hs endpoints, op string, o ctlOptions, rebase rebaseInput, batch *batchRow) error {
	if op == "snapshot" {
		if len(o.pos) != 1 {
			return errors.New("snapshot requires DIR")
		}
		project, def, e := resolveProject(ctx, o.pos[0], o.project)
		if e != nil {
			return e
		}
		id, e := submitSnapshot(ctx, o.pos[0], project, o, def)
		if e != nil {
			return e
		}
		var report snapshotReport
		if o.json {
			report, e = describeSnapshot(ctx, id, o.pos[0])
			if e != nil {
				return e
			}
		}
		h, e := hs.get(defaultSubmitHost())
		if e != nil {
			return e
		}
		if report.Transfer, e = hs.publishWithSources(ctx, h, id, nil); e != nil {
			return e
		}
		if o.json {
			return json.NewEncoder(os.Stdout).Encode(report)
		}
		fmt.Println(id)
		return nil
	}
	if len(o.env) > 0 && !o.command {
		if o.previous != "" {
			if o.requiredCapability != "" {
				return ctlUsage(op, errors.New("--require applies to the original submission"))
			}
			return ctlUsage(op, errors.New("--env applies to a new agent job"))
		}
		if err := validateAgentEnv(o.env); err != nil {
			return ctlUsage(op, err)
		}
	}
	if o.batch == "" {
		if err := o.validateModuleOptions(); err != nil {
			return ctlUsage(op, err)
		}
	}
	if len(o.own) > 0 && (o.command || o.inplace || o.previous != "" || o.sandbox != "" && o.sandbox != "workspace-write") {
		return ctlUsage(op, errors.New("--own requires a new snapshot-backed workspace-write agent"))
	}
	var script []byte
	if o.script != "" || o.shell != "" {
		if o.script == "" || len(o.argv) > 0 || o.batch != "" {
			return ctlUsage(op, errors.New("use --script FILE [--shell SHELL] or --cmd -- ARGV"))
		}
		var err error
		if script, err = readSharedFile(o.script); err != nil {
			return err
		}
		if o.shell, err = scriptShell(o.shell, script); err != nil {
			return ctlUsage(op, err)
		}
		// The node runs the attached script; this names it in the request.
		o.command = true
		o.argv = []string{"script", filepath.Base(o.script)}
	}
	if op == "run" && len(o.pos) >= 2 {
		dir := o.pos[1]
		if info, err := os.Stat(dir); err != nil || !info.IsDir() {
			if _, projectErr := readProject(dir); projectErr == nil {
				return fmt.Errorf("%q is a project name. Use cx run HOST DIR TAG --project %s with an existing directory for DIR", dir, dir)
			}
		}
	}
	session, sessionErr := o.submissionSession()
	if o.previous == "" && !o.reuse && sessionErr != nil {
		return ctlUsage(op, sessionErr)
	}
	var host, src, tag, prompt string
	if op == "agent" {
		if len(o.pos) != 1 {
			return errors.New("agent requires a prompt")
		}
		prompt = o.pos[0]
		var e error
		if prompt == "-" {
			b, err := io.ReadAll(os.Stdin)
			prompt, e = string(b), err
		} else if strings.HasPrefix(prompt, "@") {
			prompt, e = readInputText(prompt[1:])
		}
		if e != nil {
			return e
		}
		if o.previous != "" {
			if o.contextWarn != "" {
				return ctlUsage(op, errors.New("--context-warn applies to a new agent job"))
			}
			if o.project != "" {
				return errors.New("--project applies to new jobs")
			}
			name, id, continueErr := resolveJob(ctx, o.previous)
			if continueErr != nil {
				return continueErr
			}
			h, continueErr := hs.get(name)
			if continueErr != nil {
				return continueErr
			}
			if o.queue != "" {
				return errors.New("--queue-timeout applies to the original submission")
			}
			shown := id
			if strings.Contains(o.previous, ":") {
				shown = o.previous
			}
			diagnosticf("JOB=%s\n", shown)
			argv := []string{"continue-job", name, id, prompt, o.profile}
			address := claimAddress{Host: name, Job: id}
			r, continueErr := withRestartClaim(ctx, hs, h, address, address, o.moduleOverride, "", modelOptions{}, func(info jobClaimInfo) (reply, error) {
				if err := forgetResult(name, id); err != nil {
					return reply{}, err
				}
				return h.invoke(ctx, controlCallIdle, false, append(argv, info.wire())...)
			})
			if continueErr != nil {
				return continueErr
			}
			if r.code != 0 {
				return r.output()
			}
			return agentReport(ctx, name, h, id, o.full)
		}
		src = o.dir
		if src == "" {
			src = "."
		}
		tag = o.tag
		if tag == "" {
			var nonce [4]byte
			if _, e = rand.Read(nonce[:]); e != nil {
				return e
			}
			tag = fmt.Sprintf("%s-%x", time.Now().Format("20060102-150405"), nonce)
		}
		host = o.host
	} else {
		if len(o.pos) < 2 {
			return errors.New("run HOST DIR TAG PROMPTFILE")
		}
		host, src = o.pos[0], o.pos[1]
		if o.batch != "" {
			return submitBatch(ctx, hs, o)
		}
		if batch != nil {
			tag, prompt = batch.id, batch.prompt
		} else if o.command {
			if len(o.pos) != 3 || len(o.argv) == 0 {
				return errors.New("run HOST DIR TAG --cmd -- ARGV, or --script FILE")
			}
			tag = o.pos[2]
		} else {
			if len(o.pos) != 4 || len(o.argv) != 0 {
				return errors.New("run HOST DIR TAG PROMPTFILE")
			}
			var e error
			prompt, e = readInputText(o.pos[3])
			if e != nil {
				return e
			}
			tag = o.pos[2]
		}
	}
	src, e := filepath.Abs(src)
	if e != nil {
		return e
	}
	p, j, e := submissionTag(tag, o.project)
	if e != nil {
		return e
	}
	var def projectDefinition
	var projectSource string
	if batch != nil {
		def, projectSource = batch.project.definition, batch.projectSource
	} else {
		p, def, projectSource, e = resolveProjectSource(ctx, src, p)
		projectSource = submissionProjectSource(tag, o.project, projectSource)
		if e != nil {
			return e
		}
	}
	if op == "agent" && (host == "auto" || host == "") {
		host = defaultSubmitHost()
		if os.Getenv("CX_DEFAULT_HOST") == "" && def.Host != "" {
			host = def.Host
		}
	}
	h, e := hs.get(host)
	if e != nil {
		return e
	}
	if o.requiredCapability != "" && !o.command && h.Platform != "" && !strings.HasPrefix(h.Platform, "windows/") {
		return ctlUsage(op, errors.New("--require windows-elevated needs a Windows node"))
	}
	if o.requiredCapability != "" && (h.Platform == "" || strings.HasPrefix(h.Platform, "windows/")) {
		check, checkErr := h.call(ctx, 10*time.Second, "check-worker-capability", string(o.requiredCapability))
		if checkErr != nil {
			return checkErr
		}
		if check.code != 0 {
			return check.output()
		}
	}
	id := p + "/" + j
	if _, e = jobDir("", id); e != nil {
		return e
	}
	req := jobSubmission{ID: id, Host: host, Role: o.role, Parent: o.parent, Session: session, Command: o.argv, Prompt: prompt}
	req.RequiredCapability = o.requiredCapability
	req.Script, req.Shell = script, o.shell
	if req.Role == "" {
		req.Role = "worker"
	}
	if req.Parent == "" {
		req.Parent = os.Getenv("CX_PARENT")
		if req.Parent == "" {
			req.Parent = req.Session
		}
	}
	if o.inplace {
		for _, member := range def.Repositories {
			if member.Readonly {
				return errors.New("read-only project members require a snapshot-backed job")
			}
		}
		if host != "local" || o.snapshot != "" || o.history != "" || o.committed || o.cleanBase {
			return errors.New("inplace requires local without a snapshot")
		}
		req.Source = src
	}
	if o.reuse && !o.command {
		return errors.New("--reuse requires a command job")
	}
	if o.contextWarn != "" && (o.command || o.previous != "") {
		return ctlUsage(op, errors.New("--context-warn applies to a new agent job"))
	}
	if o.command && (o.engine != "" || o.interactive || o.web || o.input != "" || len(o.images) > 0) {
		return errors.New("agent options on command job")
	}
	if !o.command && strings.TrimSpace(prompt) == "" && o.input == "" && len(o.images) == 0 {
		return errors.New("empty prompt")
	}
	if !o.command && o.quiet != "" {
		return errors.New("quiet timeout requires --cmd")
	}
	if o.sandbox == "" {
		o.sandbox = defaultSandbox
	}
	if o.network && o.noNetwork {
		return errors.New("conflicting network options")
	}
	network := o.network || o.sandbox == "workspace-write" && !o.noNetwork
	if network {
		req.Options = append(req.Options, "--network")
	} else {
		req.Options = append(req.Options, "--no-network")
	}
	o.effort = o.effectiveEffort()
	jobTools := false
	if !o.command {
		// Check the engine's capabilities here so an unsupported option fails before any upload.
		eng, engineErr := lookupEngine(o.engine)
		if engineErr != nil {
			return engineErr
		}
		o.engine = eng.name
		settings, usageErr := loadUsageSettings()
		if usageErr != nil {
			return usageErr
		}
		if o.contextWarn != "" {
			settings.ContextWarn, usageErr = usagePercent(o.contextWarn)
			if usageErr != nil {
				return ctlUsage(op, usageErr)
			}
		}
		req.Options = append(req.Options, "--context-warn", fmt.Sprint(settings.ContextWarn))
		if settings.QuotaWarn != nil {
			req.Options = append(req.Options, "--quota-warn", strings.Trim(strings.ReplaceAll(fmt.Sprint(settings.QuotaWarn), " ", ","), "[]"))
		}
		c := config{Effort: o.effort, Model: o.model, Network: network, Sandbox: o.sandbox, Own: o.own, JobTools: !o.noTools && eng.caps().JobTools}
		if engineErr = c.checkEngineOptions(eng, options{input: o.input, images: o.images}, o.approval != ""); engineErr != nil {
			return engineErr
		}
		jobTools = c.JobTools
	}
	for _, kv := range [][2]string{{"profile", o.profile}, {"sandbox", o.sandbox}, {"model", o.model}, {"effort", o.effort}, {"engine", o.engine}, {"idle-exit", o.idle}, {"turn-timeout", o.turnLimit}, {"stall", o.stall}, {"approval-timeout", o.approval}, {"queue-timeout", o.queue}, {"timeout", o.timeout}, {"quiet-timeout", o.quiet}} {
		if kv[1] != "" {
			req.Options = append(req.Options, "--"+kv[0], kv[1])
		}
	}
	if jobTools {
		req.Options = append(req.Options, "--job-tools")
	}
	if o.now {
		req.Options = append(req.Options, "--now")
	}
	if o.web {
		req.Options = append(req.Options, "--web-search")
	}
	if o.interactive {
		req.Options = append(req.Options, "--interactive")
	}
	if o.input != "" {
		b, inputErr := rawArg(o.input)
		if inputErr != nil {
			return inputErr
		}
		warnInputCredentials(b)
		req.Options = append(req.Options, "--input-json", string(b))
	}
	for _, image := range o.images {
		data, readErr := os.ReadFile(image)
		if readErr != nil {
			return readErr
		}
		req.Images = append(req.Images, attachment{Ext: filepath.Ext(image), Data: data})
	}
	if batch == nil && o.profile != "" {
		// Check before snapshot preparation; the runner validates again at registration.
		if e = checkSubmissionProfile(ctx, hs, host, o.profile); e != nil {
			return e
		}
		h = hs[host]
	}
	if o.command && batch == nil {
		if e = preflightCommand(ctx, h, host, src, o, script, def); e != nil {
			return e
		}
	}
	if e = attachContext(&req, p, o.interactive, o.context); e != nil {
		return e
	}
	for name, data := range rebase.files {
		if _, exists := req.Context[name]; exists {
			return fmt.Errorf("submission context already contains %q", name)
		}
		req.Context[name] = data
	}

	if jobTools && req.Preamble != "" {
		req.Preamble = strings.TrimRight(req.Preamble, "\n") + "\n" + jobToolsNote
	}
	// Without a preamble the caller submits its input verbatim.
	if o.sandbox != dangerFullAccess && req.Preamble != "" {
		req.Preamble = strings.TrimRight(req.Preamble, "\n") + "\n" + sandboxNote
	}
	var waitEngine func() error
	if !o.command && batch == nil {
		var stopEngine func()
		waitEngine, stopEngine = startEngineCheck(ctx, func(checkCtx context.Context) error {
			return checkSubmissionEngine(checkCtx, hs, h, host, o.engine, o.profile, o.model, o.effort, o.sandbox, true)
		})
		defer stopEngine()
	}
	if batch != nil {
		req.Snapshot = batch.project.snapshot
	} else if !o.inplace {
		req.Snapshot, e = submitSnapshot(ctx, src, p, o, def)
	}
	if e != nil {
		return e // Deferred stopEngine cancels and joins the independent probe.
	}
	if waitEngine != nil {
		if err := waitEngine(); err != nil {
			return err
		}
	}
	if len(def.Repositories) > 0 {
		reportMissingMembers(ctx, src, req.Prompt, def)
	}
	if len(o.own) > 0 {
		if e = validateSnapshotOwnership(ctx, req.Snapshot, o.own, o.engine, h); e != nil {
			return e
		}
		for _, path := range o.own {
			req.Options = append(req.Options, "--own", path)
		}
	}
	if req.Snapshot != "" {
		if e = verifySourceBase(ctx, src, &req, o); e != nil {
			return e
		}
		if rebase.carry != "" {
			req.Snapshot, e = carryRebaseChanges(ctx, req.Snapshot, rebase.carry)
			if e != nil {
				return e
			}
		}
	}
	req.FoldPaths = h.Platform == "" || foldTargetPaths(h.Platform)
	if e = prepareModuleWork(ctx, &req, def, o); e != nil {
		return e
	}
	for _, entry := range o.env {
		req.Options = append(req.Options, "--env", entry)
	}
	if o.command {
		command := req.Command
		if script != nil {
			command = []string{"script", o.shell, snapSum(script)}
		}
		req.ReuseKey = runReuseKey(req.Snapshot, src, command, o.env)
		if req.hasModuleWork() {
			metadata, err := json.Marshal(req.moduleWork)
			if err != nil {
				return err
			}
			req.ReuseKey = snapSum(append([]byte(req.ReuseKey), metadata...))
		}
		if o.reuse {
			found, reuseErr := lookupReuse(ctx, h, reuseQuery{RequiredCapability: o.requiredCapability, ID: id, Host: host, Key: req.ReuseKey, Profile: o.profile}, projectSource)
			if found && !o.json {
				diagnosticf("project %s (from %s)\n", p, projectSource)
			}
			if reuseErr != nil || found {
				return reuseErr
			}
		}
	}
	if sessionErr != nil {
		return ctlUsage(op, sessionErr)
	}
	if h.Manager {
		if e = pushContext(ctx, h, host, false); e != nil {
			return fmt.Errorf("refresh context copy on %s: %w", host, e)
		}
	}
	canonical, e := filepath.EvalSymlinks(src)
	if e != nil {
		return e
	}
	origin := submissionOrigin{Source: canonical, Snapshot: req.Snapshot, JobOptions: req.Options, ModuleOptions: o.moduleArguments(), Role: req.Role, Parent: req.Parent, Command: o.command, History: o.history, Committed: o.committed, CleanBase: o.cleanBase}
	if req.RequiredCapability != "" {
		// Older nodes also need to see the requirement when parsing start flags.
		req.Options = append(req.Options, "--require", string(req.RequiredCapability))
	}
	if e = forgetResult(host, id); e != nil {
		return e
	}
	var unchecked []string
	queued := queuedJob{Request: req, Origin: origin, Rebase: rebase.key, ClaimSource: rebase.source}
	if batch != nil {
		queued.claimScan = &batch.project.claims
	}
	if e = queueJob(ctx, hs, queued, o.sync || o.inplace || op == "agent", o.force, &unchecked); e != nil {
		var later backgroundSubmission
		if !errors.As(e, &later) && (errors.Is(e, context.DeadlineExceeded) || errors.Is(e, ctlExit(9))) {
			// The detached worker never started, so the node has nothing to register.
			return fmt.Errorf("%w; nothing was queued, so it is safe to submit %s:%s again (add --force if cx reports a previous submission)", e, host, id)
		}
		return e
	}
	if op == "agent" {
		diagnosticf("JOB=%s\n", id)
		return agentReport(ctx, host, h, id, o.full)
	}
	if rebase.key == "" {
		if o.json {
			return json.NewEncoder(os.Stdout).Encode(fields{"job": id, "host": host, "project": p, "project_source": projectSource, "claims_unchecked": append([]string{}, unchecked...)})
		}
		diagnosticf("project %s (from %s)\n", p, projectSource)
		fmt.Println(id)
	}
	return nil
}

// Check the frozen object before queuing, including for pinned snapshots.
func validateSnapshotOwnership(ctx context.Context, sid SnapshotID, paths []string, engine string, h endpoint) error {
	m, e := loadSnapshot(sid)
	if e != nil {
		return e
	}
	store, e := snapStore()
	if e != nil {
		return e
	}
	members := make([]string, 0, len(m.Repositories))
	for _, repo := range m.Repositories {
		members = append(members, repo.Path)
	}
	for _, path := range paths {
		index, rel, pathErr := ownedMember(m.Main, members, path)
		if pathErr != nil {
			return pathErr
		}
		repo := m.Repositories[index]
		if err := repo.requireWritable(); err != nil {
			return fmt.Errorf("--own %q: %w", path, err)
		}
		if rel == "." {
			continue
		}
		git := snapGit{ctx: ctx, dir: repo.bare(store)}
		entry, treeErr := git.get("ls-tree", "-z", repo.OID, "--", ":(literal)"+filepath.ToSlash(rel))
		if treeErr != nil {
			return treeErr
		}
		if strings.HasPrefix(entry, "040000 ") {
			continue
		}
		if !strings.HasPrefix(entry, "100644 ") && !strings.HasPrefix(entry, "100755 ") {
			return fmt.Errorf("--own %q must name an existing snapshot file or directory", path)
		}
		if engine == "codex" && h.Platform == "" {
			probe, cancel := context.WithTimeout(ctx, 20*time.Second)
			var platformErr error
			h.Platform, platformErr = detectPlatform(probe, h)
			cancel()
			if platformErr != nil {
				return fmt.Errorf("--own %q: cannot determine the target platform: %w", path, platformErr)
			}
		}
		if err := validateOwnedFile(path, engine, h.Platform); err != nil {
			return err
		}
	}
	return nil
}

func submissionTag(tag, project string) (string, string, error) {
	if p, j, ok := strings.Cut(tag, "/"); ok {
		if p == "" || project != "" && p != project {
			return "", "", errors.New("job project does not match --project")
		}
		return p, j, nil
	}
	return project, tag, nil
}

func submissionProjectSource(tag, explicit, source string) string {
	if explicit == "" && strings.Contains(tag, "/") {
		return "qualified tag"
	}
	return source
}

type batchProject struct {
	definition projectDefinition
	snapshot   SnapshotID
	claims     moduleClaimScan
}

type batchRow struct {
	id, prompt, projectSource string
	modules                   []string
	project                   *batchProject
}

func batchModules(raw string) ([]string, error) {
	var values []*string
	if err := json.Unmarshal([]byte(raw), &values); err != nil || values == nil {
		return nil, errors.New("modules must be a JSON string array")
	}
	names := make([]string, 0, len(values))
	for _, value := range values {
		if value == nil || strings.TrimSpace(*value) == "" || strings.ContainsAny(*value, "\x00\r\n") {
			return nil, errors.New("module names must be nonempty single-line strings")
		}
		names = append(names, *value)
	}
	return names, nil
}

func submitBatch(ctx context.Context, hs endpoints, o ctlOptions) error {
	if len(o.pos) != 2 || o.command || o.inplace || len(o.argv) != 0 {
		return errors.New("batch needs HOST DIR and snapshot jobs")
	}
	host, src := o.pos[0], o.pos[1]
	_, err := hs.get(host)
	if err != nil {
		return err
	}
	eng, err := lookupEngine(o.engine)
	if err != nil {
		return err
	}
	if o.sandbox == "" {
		o.sandbox = defaultSandbox
	}
	o.effort = o.effectiveEffort()
	c := config{Model: o.model, Effort: o.effort, Sandbox: o.sandbox, Own: o.own,
		Network: o.network || o.sandbox == "workspace-write" && !o.noNetwork, JobTools: !o.noTools && eng.caps().JobTools}
	if err = c.checkEngineOptions(eng, options{input: o.input, images: o.images}, o.approval != ""); err != nil {
		return err
	}
	b, e := os.ReadFile(o.batch)
	if e != nil {
		return e
	}
	if !utf8.Valid(b) {
		return errors.New("batch requires UTF-8 text")
	}
	var jobs []batchRow
	var defaultName, defaultSource string
	projects := map[string]*batchProject{}
	seen := map[string]bool{}
	lineNumber := 0
	for line := range strings.SplitSeq(strings.TrimSuffix(string(b), "\n"), "\n") {
		lineNumber++
		parts := strings.Split(strings.TrimSuffix(line, "\r"), "\t")
		if len(parts) < 2 || len(parts) > 3 || parts[0] == "" || parts[1] == "" {
			return fmt.Errorf("batch line %d: expected TAG, PROMPTFILE and optional modules", lineNumber)
		}
		rowOptions := o
		if len(parts) == 3 {
			rowOptions.modules, e = batchModules(parts[2])
			if e != nil {
				return fmt.Errorf("batch line %d: %w", lineNumber, e)
			}
		}
		if e = rowOptions.validateModuleOptions(); e != nil {
			return fmt.Errorf("batch line %d: %w", lineNumber, e)
		}
		project, tag, tagErr := submissionTag(parts[0], o.project)
		if tagErr != nil {
			return tagErr
		}
		source := "--project"
		if project == "" {
			project, source = defaultName, defaultSource
		}
		if projects[project] == nil {
			name, def, resolvedSource, projectErr := resolveProjectSource(ctx, src, project)
			if projectErr != nil {
				return projectErr
			}
			if project == "" {
				defaultName, defaultSource = name, resolvedSource
			}
			if projects[name] == nil {
				projects[name] = &batchProject{definition: def}
			}
			project, source = name, resolvedSource
		}
		id := project + "/" + tag
		if _, e = jobDir("", id); e != nil {
			return e
		}
		p, readErr := readInputText(parts[1])
		if readErr != nil {
			return readErr
		}
		if seen[id] || strings.TrimSpace(p) == "" {
			return fmt.Errorf("batch line %d: duplicate tag or empty prompt", lineNumber)
		}
		seen[id] = true
		jobs = append(jobs, batchRow{id: id, prompt: p, projectSource: submissionProjectSource(parts[0], o.project, source), modules: rowOptions.modules, project: projects[project]})
	}
	if err = checkSubmissionProfile(ctx, hs, host, o.profile); err != nil {
		return err
	}
	if err = checkSubmissionEngine(ctx, hs, hs[host], host, eng.name, o.profile, o.model, o.effort, o.sandbox, true); err != nil {
		return err
	}
	for _, row := range jobs {
		if row.project.snapshot == "" {
			project, _, _ := strings.Cut(row.id, "/")
			row.project.snapshot, e = submitSnapshot(ctx, src, project, o, row.project.definition)
			if e != nil {
				return e
			}
		}
	}
	o.batch, o.history, o.committed = "", "", false
	var first error
	for _, row := range jobs {
		rowOptions := o
		rowOptions.snapshot, rowOptions.modules = string(row.project.snapshot), row.modules
		if e = ctlSubmitJob(ctx, hs, "run", rowOptions, rebaseInput{}, &row); first == nil {
			first = e
		}
	}
	return first
}

// attachContext ships context files with the job: the shared layer next to the
// project definitions, then the project layer, whose files replace same-named shared
// ones, and the target host's notes under host/. All layers live only on the controller.
func attachContext(req *jobSubmission, p string, interactive bool, layers string) error {
	use, e := contextLayers(layers)
	if e != nil {
		return e
	}
	base, e := projectDirectory()
	if e != nil {
		return e
	}
	dir := os.Getenv("CX_CONTEXT_DIR")
	if dir == "" {
		dir = filepath.Join(base, p, "context")
	}
	req.Context = map[string][]byte{}
	config := filepath.Dir(base)
	for _, layer := range []struct{ name, root string }{{"shared", filepath.Join(config, "context")}, {"project", dir}} {
		if !use[layer.name] {
			continue
		}
		if e = readContextLayer(layer.root, req.Context); e != nil {
			return e
		}
	}
	host := map[string][]byte{}
	if use["host"] {
		if _, e = jobPath("", req.Host); e != nil {
			return e
		}
		if e = readContextLayer(filepath.Join(config, "hosts", req.Host, "context"), host); e != nil {
			return e
		}
		for k, b := range host {
			req.Context["host/"+k] = b
		}
	}
	if len(req.Command) > 0 {
		return nil
	}
	template := "preamble.md"
	if interactive {
		template = "interactive.md"
	}
	req.Preamble, e = controllerPolicy(template)
	if e != nil {
		return e
	}
	req.Nudge, e = controllerPolicy("stall-nudge.md")
	if e != nil {
		return e
	}
	if b, ok := req.Context[template]; ok {
		req.Preamble = string(b)
	}
	if len(req.Context) > 0 {
		req.Preamble += "\nProject context is available in $CX_CONTEXT.\n"
	}
	if _, ok := req.Context[contextIndex]; ok {
		req.Preamble += "Read $CX_CONTEXT/" + contextIndex + " before starting; open the files it points to only when relevant.\n"
	}
	if _, ok := host[contextIndex]; ok {
		req.Preamble += "Read $CX_CONTEXT/host/" + contextIndex + " for this host's environment.\n"
	}
	return nil
}

// contextLayers parses --context: a comma list of shared, project and host, or none.
// The default sends all three.
func contextLayers(v string) (map[string]bool, error) {
	use := map[string]bool{"shared": true, "project": true, "host": true}
	if v == "" {
		return use, nil
	}
	use = map[string]bool{}
	if v == "none" {
		return use, nil
	}
	for name := range strings.SplitSeq(v, ",") {
		switch name {
		case "shared", "project", "host":
			use[name] = true
		default:
			return nil, fmt.Errorf("invalid --context layer %q (shared, project, host or none)", name)
		}
	}
	return use, nil
}

// jobToolsNote tells an agent what the job tools reach and how to wait for a
// manager that may be offline: a blocking ask is bounded by the tool timeout.
const jobToolsNote = "Job tools: ask (the parent), send (parent, PROJECT/JOB or #CHANNEL; the manager relays channel posts) and inbox. " +
	"A blocking ask waits only a few minutes. To wait longer for an answer, end the turn with STATUS: QUESTION and the question; the job keeps its state and continues when answered. " +
	"$CX_CONTEXT is a read-only copy: to add or change shared memory (for example host tools or environment you discovered), send the proposed text to the parent, which decides.\n"

// sandboxNote tells a sandboxed agent how to ask for host privileges.
const sandboxNote = "If the task needs host privileges the sandbox denies (network namespaces, TUN devices, host process tables, local sockets), do not work around the sandbox: report STATUS: BLOCKED and say it needs --sandbox danger-full-access.\n"

// contextIndex is the context file agents read first when it exists.
const contextIndex = "MEMORY.md"

func readContextLayer(dir string, into map[string][]byte) error {
	return filepath.WalkDir(dir, func(path string, d fs.DirEntry, e error) error {
		if path == dir && os.IsNotExist(e) {
			return nil
		}
		if e != nil {
			return e
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("context requires regular files: %s", path)
		}
		k, e := filepath.Rel(dir, path)
		if e != nil {
			return e
		}
		b, e := readSharedFile(path)
		into[filepath.ToSlash(k)] = b
		return e
	})
}

func runLocalCheck(ctx context.Context, args []string) error {
	ctx, cancel := context.WithTimeout(ctx, submitLimit)
	defer cancel()
	tool := os.Getenv("CX_TEST_COMMAND")
	operands := args[1:]
	if args[0] == "gate" {
		var err error
		tool, err = filepath.Abs(filepath.Join(operands[0], "scripts", "gate.sh"))
		if err != nil {
			return err
		}
		operands = operands[1:]
	} else if tool == "" {
		return errors.New("set CX_TEST_COMMAND to the test executable")
	}
	cmd := exec.CommandContext(ctx, tool, operands...)
	cmd.Stdout, cmd.Stderr, cmd.Stdin = os.Stdout, os.Stderr, os.Stdin
	err := cmd.Run()
	if ex, ok := errors.AsType[*exec.ExitError](err); ok {
		return ctlExit(ex.ExitCode())
	}
	return err
}

func verifySourceBase(ctx context.Context, src string, req *jobSubmission, o ctlOptions) error {
	m, e := loadSnapshot(req.Snapshot)
	if e != nil {
		return e
	}
	root, e := m.sourceRoot(ctx, src)
	if e != nil {
		return e
	}
	req.Sources = map[string]string{}
	req.Branches = map[string]*string{}
	for _, r := range m.Repositories {
		req.Sources[r.Path] = filepath.Join(root, r.Path)
		if r.Readonly {
			continue
		}
		if r.Head == nil {
			if o.cleanBase {
				return fmt.Errorf("missing base commit: %s", r.Path)
			}
			continue
		}
		g := snapGit{ctx: ctx, dir: filepath.Join(root, r.Path), env: []string{"GIT_OPTIONAL_LOCKS=0"}}
		head, e := g.get("rev-parse", "HEAD")
		if e != nil {
			return e
		}
		if head == *r.Head {
			branch := probe(ctx, "git", "-C", g.dir, "symbolic-ref", "--quiet", "--short", "HEAD")
			if branch != "" {
				req.Branches[r.Path] = &branch
			}
		}
		if o.snapshot == "" && head != *r.Head {
			return fmt.Errorf("HEAD moved: %s", r.Path)
		}
		// Only the clean-base policy also checks the current checkout.
		// A reused or committed snapshot may never have contained its drafts.
		if o.cleanBase {
			dirty, err := r.sourceStatus(g)
			if err != nil {
				return err
			}
			if dirty != "" {
				first, _, _ := strings.Cut(dirty, "\x00")
				return fmt.Errorf("dirty source: %s: Git status %q", r.Path, first)
			}
		}
		path, added, e := r.frozenChange(g)
		if e != nil {
			return e
		}
		if path != "" {
			if o.cleanBase {
				return fmt.Errorf("dirty source: %s: frozen snapshot differs from its Git base at %q", r.Path, path)
			}
			if len(added) == 0 {
				diagnosticf("cx: frozen snapshot of %s differs from its Git base at %q\n", r.Path, path)
				continue
			}
			shown := added[:min(len(added), 5)]
			more := ""
			if len(added) > len(shown) {
				more = fmt.Sprintf(" and %d more", len(added)-len(shown))
			}
			diagnosticf("cx: %s: frozen snapshot includes %d added file(s) relative to its Git base: %q%s\n", r.Path, len(added), shown, more)
		}
	}
	return nil
}
