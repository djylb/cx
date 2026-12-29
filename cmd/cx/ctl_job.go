package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

func startNodeJob(ctx context.Context, raw string) error {
	var req jobSubmission
	if e := json.Unmarshal([]byte(raw), &req); e != nil {
		return e
	}
	root, e := stateRoot()
	if e != nil {
		return e
	}
	if req.RequiredCapability != "" && (runtime.GOOS == "windows" || len(req.Command) == 0) {
		if _, err := elevatedMuxWindow(root, "", req.RequiredCapability); err != nil {
			return err
		}
	}
	dir, e := jobDir(root, req.ID)
	if e != nil {
		return e
	}
	work, e := jobDir(filepath.Join(root, ".work"), req.ID)
	if e != nil {
		return e
	}
	bound, e := bindWorkspace(root, req.Source)
	if e != nil {
		return e
	}
	unlock, e := bound.lock(ctx, root, req.ID)
	if e != nil {
		return e
	}
	defer unlock()
	receipt := filepath.Join(work, "request.json")
	if _, _, e = jobStatusRecord(dir); e == nil {
		b, receiptErr := readSharedFile(receipt)
		if receiptErr != nil || string(b) != raw {
			return errors.New("job already registered with different input")
		}
		return printStatus(ctx, dir)
	} else if !errors.Is(e, os.ErrNotExist) {
		return e
	}
	// No status record: any inputs here belong to a registration that never completed
	// (for example a job closed before it started). Under the workspace lock nothing else
	// is registering this job, so a different request replaces them.
	if b, receiptErr := readSharedFile(receipt); receiptErr == nil && string(b) != raw {
		if e = os.RemoveAll(work); e != nil {
			return fmt.Errorf("discard abandoned registration: %w", e)
		}
	}
	if e = os.MkdirAll(work, 0700); e != nil {
		return e
	}
	if e = snapImmutable(receipt, []byte(raw)); e != nil {
		return e
	}
	var prep PreparedSnapshot
	if req.Source == "" {
		m, snapshotErr := loadSnapshot(req.Snapshot)
		if snapshotErr != nil {
			return snapshotErr
		}
		prep, snapshotErr = Materialize(ctx, work, m, "")
		if snapshotErr != nil {
			return snapshotErr
		}
	} else {
		prep.Source = bound.path
	}
	if req.Source == "" {
		bound, e = bindWorkspace(root, prep.Source)
		if e != nil {
			return e
		}
	}
	env := prep.Env
	if env == nil {
		env = map[string]string{}
	}
	env["CX_PARENT"] = req.Host + ":" + req.ID
	if len(req.Context) > 0 || len(req.Modules) > 0 {
		d := filepath.Join(work, "context")
		for key, b := range req.Context {
			if !snapPath(key) {
				return errors.New("invalid context path")
			}
			path := filepath.Join(d, key)
			if e = snapImmutable(path, b); e != nil {
				return e
			}
		}
		if e = os.MkdirAll(d, 0700); e != nil {
			return e
		}
		env["CX_CONTEXT"] = d
	}
	argv := []string{"start", "--job", req.ID, "--dir", prep.Source, "--session", req.Session, "--job-host", req.Host}
	argv = append(argv, req.Options...)
	if req.hasModuleWork() {
		argv = append(argv, "--module-work-file", receipt)
	}
	for i := range argv {
		if argv[i] == "--input-json" && i+1 < len(argv) {
			path := filepath.Join(work, "start-input.json")
			if e = snapImmutable(path, []byte(argv[i+1])); e != nil {
				return e
			}
			argv[i+1] = "@" + path
		}
	}

	for _, item := range []struct {
		flag string
		name string
		data []byte
	}{{"--prompt-file", "prompt.txt", []byte(req.Prompt)}, {"--preamble-file", "preamble.md", []byte(req.Preamble)}, {"--stall-nudge-file", "nudge.md", []byte(req.Nudge)}} {
		if len(item.data) > 0 {
			p := filepath.Join(work, item.name)
			if e = snapImmutable(p, item.data); e != nil {
				return e
			}
			argv = append(argv, item.flag, p)
		}
	}
	for i, image := range req.Images {
		p := filepath.Join(work, fmt.Sprintf("image-%d%s", i+1, safeExt(image.Ext)))
		if e = snapImmutable(p, image.Data); e != nil {
			return e
		}
		argv = append(argv, "--image", p)
	}
	command := req.Command
	if len(req.Script) > 0 {
		shell := defaultShell(req.Shell)
		ext, extErr := scriptExtension(shell)
		if extErr != nil {
			return extErr
		}
		path := filepath.Join(work, "script"+ext)
		if e = snapImmutable(path, req.Script); e != nil {
			return e
		}
		if command, e = scriptArgv(shell, path); e != nil {
			return e
		}
	}
	if len(command) > 0 {
		argv = append(argv, "--cmd", "--")
		argv = append(argv, command...)
	}
	if e = launchRunner(ctx, root, dir, work, argv, env, jobIdentity{}, bound, req.RequiredCapability, unlock, os.Stdout); e != nil {
		// Another submission of the same receipt can win the worker's
		// operation lock after the launcher hands it off.
		identity, current, _, readErr := captureJobIdentity(dir)
		if readErr != nil || current.PID == 0 && !current.final {
			return e
		}
		data, readErr := readSharedFile(receipt)
		if readErr != nil || string(data) != raw || identity.checkDir(dir) != nil {
			return e
		}
		return json.NewEncoder(os.Stdout).Encode(current.view(dir, statusTime(ctx)))
	}
	return nil
}

const commandRejectionPrefix = "command-not-found: "

func commandRejectionPath(work, token string) (string, error) {
	return jobPath(work, "launch-"+token+".rejected")
}

// The runner owns its lifetime. The caller waits only for registration.
func launchRunner(ctx context.Context, root, dir, work string, argv []string, env map[string]string, source jobIdentity, workIdentity workspaceBinding, required commandRequirement, release func(), out io.Writer) error {
	exe, e := os.Executable()
	if e != nil {
		return e
	}
	token := rand.Text()
	argv = append([]string{argv[0], "--launch-id", token}, argv[1:]...)
	var expected string
	if argv[0] == "resume" {
		expected = source.run
	}
	if source.key != "" {
		argv = append([]string{argv[0], "--expect-run", source.run, "--expect-dir", source.key}, argv[1:]...)
	}
	if workIdentity.key != "" {
		argv = append([]string{argv[0], "--expect-workspace", workIdentity.key}, argv[1:]...)
	}
	if runtime.GOOS == "windows" {
		return launchMuxRunner(ctx, root, exe, dir, work, argv, env, expected, token, required, release, out)
	}
	rejected, e := commandRejectionPath(work, token)
	if e != nil {
		return e
	}
	defer removeBestEffort(rejected)
	log, e := openJobFile(filepath.Join(work, "launch.log"), jobFileAppendCreate)
	if e != nil {
		return e
	}
	defer closeBestEffort(log)
	started, e := log.Seek(0, io.SeekEnd)
	if e != nil {
		return e
	}
	cmd := exec.Command(exe, append([]string{"node"}, argv...)...)
	cmd.Stdout = log
	cmd.Stderr = log
	cmd.Env = os.Environ()
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	if e = startDetachedWorker(cmd); e != nil {
		return e
	}
	// The worker takes the same operation locks and rechecks both identities
	// before it publishes ownership. The acknowledgement comes after that.
	release()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	e = awaitRunner(ctx, dir, expected, token, cmd.Process.Pid, done, rejected, out)
	if errors.Is(e, errWorkerExited) {
		if reason := launchFailure(log.Name(), started); reason != "" {
			return fmt.Errorf("%w: %s", e, reason)
		}
	}
	return e
}

var errWorkerExited = errors.New("worker exited before acquiring ownership")

// launchFailure returns the end of what this launch wrote to its log.
func launchFailure(path string, from int64) string {
	data, err := readSharedFile(path)
	if err != nil || int64(len(data)) <= from {
		return ""
	}
	data = data[from:]
	const limit = 2000
	if len(data) > limit {
		data = data[len(data)-limit:]
	}
	return strings.TrimSpace(strings.ToValidUTF8(string(data), ""))
}

// A worker acknowledges ownership with its launch token or, for the command
// handoff, the expected RunID and its first nonzero PID/terminal publication.
func awaitRunner(ctx context.Context, dir, runID, token string, pid int, done <-chan error, rejected string, out io.Writer) error {
	end, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	observer, err := openJobObservation(dir, stateCursor{}, runID)
	if err != nil {
		return err
	}
	defer closeBestEffort(observer)
	var workerErr error
	var exited bool
	for {
		if err := observer.read(); err != nil {
			return err
		}
		s := observer.s
		if runID != "" && s.RunID != "" && s.RunID != runID {
			return errJobReplaced
		}
		if (token != "" && s.LaunchID == token && (s.PID != 0 && (s.PID == pid || pid == 0 || s.Engine == "cmd") || s.final)) ||
			(token == "" && s.RunID == runID && (s.PID != 0 || s.final)) {
			return json.NewEncoder(out).Encode(s.view(dir, statusTime(ctx)))
		}
		if rejected != "" {
			data, err := readSharedFile(rejected)
			if err != nil && !os.IsNotExist(err) {
				return err
			}
			switch string(data) {
			case "owner-busy":
				return errJobOwnerBusy
			case "job-replaced":
				return errJobReplaced
			}
			if message, ok := strings.CutPrefix(string(data), commandRejectionPrefix); ok {
				return errors.New(message)
			}
		}
		if exited {
			return errors.Join(errWorkerExited, workerErr)
		}
		select {
		case <-end.Done():
			return fmt.Errorf("runner ownership unconfirmed: %w", end.Err())
		case workerErr = <-done:
			exited = true
		case <-time.After(25 * time.Millisecond):
		}
	}
}

type restartRequest struct {
	CloseSource        *closeSource       `json:"close_source,omitempty"`
	Op                 string             `json:"op"`
	Host               string             `json:"host"`
	Job                string             `json:"job"`
	Child              string             `json:"child,omitempty"`
	Through            string             `json:"through,omitempty"`
	Profile            string             `json:"profile,omitempty"`
	Session            string             `json:"session,omitempty"`
	Overrides          modelOptions       `json:"overrides,omitzero"`
	RequiredCapability commandRequirement `json:"required_capability,omitempty"`
}

var errResumeModelActive = errors.New("cannot change model or effort until the job is idle or ended")

func canResumeWithModel(state, turnStatus string) bool {
	return !activeClaimState(state) ||
		turnStatus != "inProgress" && (state == "waiting" || state == "waiting_input")
}

func ctlRestart(ctx context.Context, op string, o ctlOptions) error {
	if len(o.pos) != 1 {
		return ctlUsage(op, fmt.Errorf("%s needs a job", op))
	}
	var session string
	if op == "fork" {
		if _, e := jobPath("", o.child); e != nil {
			return ctlUsage(op, e)
		}
		var e error
		session, e = o.submissionSession()
		if e != nil {
			return ctlUsage(op, e)
		}
	}
	hs, e := loadEndpoints()
	if e != nil {
		return e
	}
	host, id, e := resolveJob(ctx, o.pos[0])
	if e != nil {
		return e
	}
	h, e := hs.get(host)
	if e != nil {
		return e
	}
	source := claimAddress{Host: host, Job: id}
	target := source
	child := o.child
	if op == "fork" {
		if p, _, ok := strings.Cut(id, "/"); ok {
			child = p + "/" + child
		}
		target.Job = child
	}
	req := restartRequest{Op: op, Host: host, Job: id, Child: o.child, Through: o.through,
		Profile: o.profile, Session: session, RequiredCapability: o.requiredCapability,
		Overrides: modelOptions{Model: o.model, Effort: o.effectiveEffort()}}
	if !req.Overrides.empty() {
		req.CloseSource = newCloseSource("cx resume")
		req.CloseSource.Reason = "restart idle runner to change model or effort"
	}
	raw, e := json.Marshal(req)
	if e != nil {
		return e
	}
	profile := o.profile
	if op == "resume" {
		profile = "" // Resume keeps the recorded account; the node rejects a requested change.
	}
	r, e := withRestartClaim(ctx, hs, h, source, target, o.moduleOverride, profile, req.Overrides, func(info jobClaimInfo) (reply, error) {
		if op == "resume" {
			if err := forgetResult(host, id); err != nil {
				return reply{}, err
			}
		}
		idle := 20 * time.Second
		if !req.Overrides.empty() {
			idle = controlCallIdle
		}
		return h.invoke(ctx, idle, false, "restart-job", string(raw), info.wire())
	})
	if e != nil {
		return e
	}
	if r.code != 0 || op == "resume" {
		return r.output()
	}
	if e = rememberRoute(child, host); e != nil {
		return e
	}
	fmt.Println(host + ":" + child)
	return nil
}
func restartNode(ctx context.Context, req restartRequest, expected *jobIdentity, out io.Writer, binding ...jobClaimInfo) error {
	op, host, id := req.Op, req.Host, req.Job
	if op == "resume" && req.RequiredCapability != "" || op != "resume" && (op != "fork" || !req.Overrides.empty()) {
		return errors.New("invalid restart request")
	}
	root, e := stateRoot()
	if e != nil {
		return e
	}
	dir, e := jobDir(root, id)
	if e != nil {
		return e
	}
	target := id
	if op == "fork" {
		if _, e = jobPath("", req.Child); e != nil {
			return e
		}
		target = req.Child
		p, _, ok := strings.Cut(id, "/")
		if ok {
			target = p + "/" + target
		}
	}
	identity, s, _, e := captureJobIdentity(dir)
	if e != nil {
		return e
	}
	if len(binding) != 0 && (binding[0].RunID != identity.run || binding[0].Directory != identity.key) {
		return errJobReplaced
	}
	if op == "resume" && activeClaimState(s.State) {
		if _, e = projectJobStatus(ctx, dir, &s, identity); e != nil {
			return e
		}
		if activeClaimState(s.State) && req.Overrides.empty() {
			if e = holdRestartClaims(ctx, dir, identity, binding...); e != nil {
				return e
			}
			return json.NewEncoder(out).Encode(s.view(dir, statusTime(ctx)))
		}
	}
	if len(binding) != 0 && binding[0].ActiveOnly {
		return errors.New("job ended during active resume; retry the command")
	}
	if expected != nil {
		if *expected != identity {
			return errJobReplaced
		}
		if !isTerminal(s.State) {
			return nil
		}
	}
	work, e := workDir(dir, s)
	if e != nil {
		return e
	}
	saved, prep, e := readRestartInputs(ctx, dir, work, s, expected != nil)
	if e != nil {
		return e
	}
	if op == "fork" && req.RequiredCapability != saved.RequiredCapability {
		return errors.New("fork shares the source checkout and must explicitly request the same worker capability")
	}
	if saved.RequiredCapability != "" {
		if _, e = elevatedMuxWindow(root, "", saved.RequiredCapability); e != nil {
			return e
		}
	}
	bound, e := bindWorkspace(root, saved.Dir)
	if e != nil {
		return e
	}
	if !req.Overrides.empty() && activeClaimState(s.State) {
		if !canResumeWithModel(s.State, s.TurnStatus) {
			return errResumeModelActive
		}
		if len(binding) != 0 {
			if e = binding[0].check(dir, s); e != nil {
				return e
			}
		}
		if e = req.checkResumeConfig(root, s.Profile, &saved); e != nil {
			return e
		}
		if e = holdRestartClaims(ctx, dir, identity, binding...); e != nil {
			return e
		}
		// An empty turn target withdraws the close if the runner starts a turn.
		// Wait outside the workspace lock so that a concurrent refresh can finish.
		idle := ""
		source := req.CloseSource
		if source == nil {
			source = newCloseSource("cx resume")
			source.Reason = "restart idle runner to change model or effort"
		}
		stopped, err := deliverClose(ctx, dir, &identity, markerOptions{Turn: &idle, Source: source.knownFields()}, nil)
		if err != nil {
			return err
		}
		if stopped == nil {
			return errResumeModelActive
		}
	}
	unlock, e := bound.lock(ctx, root, target, id)
	if e != nil {
		return e
	}
	defer unlock()
	if _, e = readJobStatus(dir, &s); e != nil {
		return e
	}
	if e = identity.check(dir, s); e != nil {
		return e
	}
	if len(binding) != 0 {
		if op == "resume" && activeClaimState(s.State) {
			if !req.Overrides.empty() {
				return errJobOwnerBusy
			}
			if e = holdRestartClaims(ctx, dir, identity, binding...); e != nil {
				return e
			}
			return json.NewEncoder(out).Encode(s.view(dir, statusTime(ctx)))
		}
		if e = binding[0].check(dir, s); e != nil {
			return e
		}
		saved, prep, e = readRestartInputs(ctx, dir, work, s, expected != nil)
		if e != nil {
			return e
		}
	}

	if expected != nil && !isTerminal(s.State) {
		return nil
	}
	// The request was validated as either resume or fork.
	if op == "resume" {
		if e = req.checkResumeConfig(root, s.Profile, &saved); e != nil {
			return e
		}
	} else {
		selected := req.Profile
		if selected == "" {
			selected = s.Profile
		}
		if _, _, e = selectedProfile(root, selected, false); e != nil {
			return e
		}
	}
	argv := []string{"resume", "--job", id}
	env := map[string]string{"CX_PARENT": host + ":" + id}
	if prep != nil {
		manifest, manifestErr := readCheckoutManifest(work)
		if manifestErr != nil {
			return manifestErr
		}
		store, err := snapStore()
		if err != nil {
			return err
		}
		if err := validateSnapshotRepos(ctx, store, manifest); err != nil {
			return fmt.Errorf("snapshot repository unavailable: %w", err)
		}
		maps.Copy(env, prep.Env)
	}
	if st, statErr := os.Stat(filepath.Join(work, "context")); statErr == nil && st.IsDir() {
		env["CX_CONTEXT"] = filepath.Join(work, "context")
	}
	if op == "resume" && readyResult(s) {
		if _, e = sealTurn(ctx, dir, s, s.Finished); e != nil {
			return e
		}
	}
	if op == "fork" {
		child := req.Child
		if s.Project != "" {
			child = s.Project + "/" + child
		}
		dir, e = jobDir(root, child)
		if e != nil {
			return e
		}
		if _, e = os.Stat(dir); e == nil {
			return errors.New("fork destination exists")
		} else if !os.IsNotExist(e) {
			return e
		}
		argv = []string{"fork", id, "--job", child, "--job-host", host, "--session", req.Session}
		if req.Through != "" {
			argv = append(argv, "--through", req.Through)
		}
		if req.RequiredCapability != "" {
			argv = append(argv, "--require", string(req.RequiredCapability))
		}
	}
	if req.Profile != "" {
		argv = append(argv, "--profile", req.Profile)
	}
	if req.Overrides.Model != "" {
		argv = append(argv, "--model", req.Overrides.Model)
	}
	if req.Overrides.Effort != "" {
		argv = append(argv, "--effort", req.Overrides.Effort)
	}
	if len(binding) != 0 {
		argv = append([]string{argv[0], "--expect-baseline", binding[0].Baseline}, argv[1:]...)
		if binding[0].Override != "" {
			argv = append([]string{argv[0], "--claim-override", binding[0].Override}, argv[1:]...)
		}
	}
	if op == "resume" {
		if e = holdRestartClaims(ctx, dir, identity, binding...); e != nil {
			return e
		}
	}
	return launchRunner(ctx, root, dir, work, argv, env, identity, bound, saved.RequiredCapability, unlock, out)
}

func (req restartRequest) checkResumeConfig(root, profile string, c *config) error {
	if err := checkResumeProfile(root, profile, req.Profile); err != nil {
		return err
	}
	return req.Overrides.applyResume(c)
}

func continueNode(ctx context.Context, host, id, text, profile string, binding ...jobClaimInfo) error {
	root, e := stateRoot()
	if e != nil {
		return e
	}
	dir, e := jobDir(root, id)
	if e != nil {
		return e
	}
	var s status
	if e = projected(ctx, dir, &s); e != nil {
		return e
	}
	if e = checkResumeProfile(root, s.Profile, profile); e != nil {
		return e
	}
	return nodeAction(ctx, []string{"say", id, host, "--cx-text", text}, binding...)
}

// readRestartInputs checks the saved thread and workspace used by automatic
// resume. Explicit restart may recreate a first turn without a saved thread.
func readRestartInputs(ctx context.Context, dir, work string, s status, requireThread bool) (config, *PreparedSnapshot, error) {
	var saved config
	if requireThread {
		if s.Engine == "cmd" {
			return saved, nil, errors.New("command jobs cannot be replayed by resume")
		}
		if s.Thread == "" {
			return saved, nil, errors.New("job has no saved thread to resume")
		}
	}
	if err := readJobConfigIn(ctx, dir, &saved); err != nil {
		return saved, nil, err
	}

	var prep *PreparedSnapshot
	source := saved.Dir
	if work != dir {
		p, prepared, err := readPreparedSnapshot(ctx, work)
		if err != nil {
			return saved, nil, err
		}
		if prepared {
			prep, source = &p, p.Source
		}
	}
	if source == "" && prep == nil {
		return saved, nil, nil
	}
	info, err := os.Stat(source)
	switch {
	case os.IsNotExist(err) && prep != nil:
		return saved, nil, errors.New("job checkout was reclaimed (closing a job releases it); submit a new job")
	case err != nil:
		return saved, nil, err
	case !info.IsDir():
		return saved, nil, fmt.Errorf("working directory is not a directory: %s", source)
	default:
		return saved, prep, nil
	}
}
