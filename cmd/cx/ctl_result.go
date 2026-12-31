package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/djylb/timeshim"
)

type turnPatch struct {
	*ResultBase
	Source    string `json:"source,omitempty"`
	mergeBase string // reconstructed for an incremental application
	SnapshotPatch
}

type ResultBase struct {
	Base   *string `json:"base"`
	Branch *string `json:"branch"`
}

type turnResult struct {
	CloseSource      *closeSource       `json:"close_source,omitempty"`
	Role             string             `json:"role,omitempty"`
	CumulativeUsage  *usageCounters     `json:"cumulative_usage"`
	Usage            *usageSummary      `json:"usage"`
	ContextWarning   *contextWarning    `json:"context_warning,omitempty"`
	Modules          []string           `json:"modules,omitempty"`
	Session          string             `json:"session,omitempty"`
	AcceptanceStatus string             `json:"acceptance_status"`
	Changeset        string             `json:"changeset,omitempty"`
	ModuleRepository string             `json:"module_repository,omitempty"`
	FoldPaths        bool               `json:"fold_paths,omitempty"`
	Hotspots         []string           `json:"hotspots,omitempty"`
	Acceptance       []acceptanceResult `json:"-"`
	ContextVersion   string             `json:"context_version,omitempty"`
	ReportKind       string             `json:"report_kind,omitempty"`
	ReadsPath        string             `json:"reads_path,omitempty"`
	Baseline         jobBaseline        `json:"baseline,omitzero"`
	*ResultDetails
	Bases        map[string]ResultBase `json:"bases"`
	TurnID       string                `json:"turn_id"`
	Outcome      string                `json:"outcome,omitempty"`
	Repositories []turnPatch           `json:"repositories"`
	Artifacts    []SnapshotArtifact    `json:"artifacts"`
	Turn         int64                 `json:"turn"`
}

// changedFiles counts the files in the sealed patch. Results without a snapshot have none.
func (m *turnResult) changedFiles() (int, bool) {
	count := 0
	for _, repo := range m.Repositories {
		count += repo.Files
	}
	return count, m.Baseline.Snapshot != "" || len(m.Repositories) > 0
}

type resultUnavailable string

func (e resultUnavailable) Error() string { return string(e) }
func (e resultUnavailable) Unwrap() error { return ctlExit(44) }

type resultTransferInterrupted struct{ error }

func (e resultTransferInterrupted) Unwrap() error { return e.error }

// pendingCloseRun picks the run whose queued close applies to a lookup. The
// status can be partial when the lookup failed, and an unreachable node (exit 9)
// still allows the cached close record to be reported.
func pendingCloseRun(s status, err error, requested string) (string, bool) {
	if s.CloseSource != nil || s.RunID == "" && !errors.Is(err, ctlExit(9)) {
		return "", false
	}
	if s.RunID == "" {
		return requested, true
	}
	if requested != "" && requested != s.RunID {
		return "", false
	}
	return s.RunID, true
}

func unsealedTurn(n int64, s status) error {
	msg := fmt.Sprintf("turn %d not sealed yet", n)
	if s.State == "queued" && s.QueueReason != "" {
		msg += "; job is queued: " + s.QueueReason
	}
	return resultUnavailable(msg)
}

func currentTurnID(s status) string {
	if s.Turn != "" {
		return s.Turn
	}
	return s.LastCompleted
}

func resultInProgress(s status) bool {
	return !isTerminal(s.State) && (s.TurnStatus == "inProgress" || s.State == "running" ||
		s.State == "queued" || s.State == "waiting_approval" ||
		s.State == "waiting_input" && s.InputKind == "server_request")
}

func readyResult(s status) bool {
	if resultInProgress(s) {
		return false
	}
	if s.Finished == 0 {
		return s.State != "waiting"
	}
	return s.LastCompleted != "" && currentTurnID(s) == s.LastCompleted
}

func canSealResult(s status) bool {
	// Admission can queue the next turn before it starts. Its runner seals
	// the prior turn before allowing any further worktree changes.
	return readyResult(s) || s.State == "queued" && s.TurnStatus != "inProgress" &&
		s.LastCompleted != "" && currentTurnID(s) == s.LastCompleted
}

func resultCheckout(work string) (string, error) {
	if _, err := os.Stat(filepath.Join(work, "input", "manifest.json")); err == nil {
		return work, nil
	} else if !os.IsNotExist(err) {
		return "", err
	}
	return "", nil
}

func (r *runner) sealSnapshotTurn() error {
	if r.s.Finished == 0 || !readyResult(r.s) {
		return nil
	}
	work, err := workDir(r.dir, r.s)
	if err != nil {
		return err
	}
	checkout, err := resultCheckout(work)
	if err != nil || checkout == "" {
		return err
	}
	_, err = sealTurn(r.ctx, r.dir, r.s, r.s.Finished)
	return err
}

func sealTurn(ctx context.Context, dir string, s status, n int64) (string, error) {
	work, e := workDir(dir, s)
	if e != nil {
		return "", e
	}
	base := filepath.Join(work, "result")
	if e = os.MkdirAll(base, 0700); e != nil {
		return "", e
	}
	folder := filepath.Join(base, fmt.Sprintf("turn-%d", n))
	// Another seal of this job holds the lock while it collects patches, which
	// can take longer than a short lock wait on a busy host. Wait within the
	// caller's budget instead.
	lock, e := lockUntilFor(ctx, filepath.Join(base, ".lock"), collectLimit)
	if e != nil {
		return "", e
	}
	defer closeBestEffort(lock)
	var current status
	if e = loadJobStatusInto(dir, &current); e != nil {
		return "", e
	}
	if s.RunID != current.RunID {
		return "", errJobReplaced
	}
	s = current
	if _, e = os.Stat(filepath.Join(folder, "result.json")); e == nil {
		return folder, syncJobTree(base, work)
	} else if !os.IsNotExist(e) {
		return "", e
	}
	if n > s.Finished {
		return "", unsealedTurn(n, s)
	}
	if n < s.Finished {
		return "", resultUnavailable(fmt.Sprintf("turn %d was not sealed before the job advanced", n))
	}
	missingReport := resultUnavailable(fmt.Sprintf("turn %d report missing", n))
	if n > 0 && s.LastCompleted == "" && !resultInProgress(s) {
		return "", missingReport
	}
	if !canSealResult(s) {
		return "", unsealedTurn(n, s)
	}
	report, e := readTurnReport(ctx, dir, s.LastCompleted)
	if os.IsNotExist(e) || e == nil && report == nil && s.LastCompleted != "" {
		return "", missingReport
	}
	if e != nil {
		return "", e
	}
	var result SnapshotResult
	var scope moduleWork
	checkout, e := resultCheckout(work)
	if e != nil {
		return "", e
	}
	if checkout != "" {
		result, e = Collect(ctx, checkout)
	} else {
		result.Dir, e = os.MkdirTemp(work, ".seal-")
		if e == nil {
			defer removeTreeBestEffort(result.Dir)
			var c config
			if e = readJobConfig(dir, &c); e == nil {
				if c.Work != nil {
					scope = *c.Work
				}
				if c.Dir != "" {
					e = copySnapshotArtifacts(filepath.Join(c.Dir, "artifacts"), &result)
				}
			}
		}
	}
	if e != nil {
		return "", e
	}
	defer removeTreeBestEffort(result.Dir)
	// last.md is the report entry in the sealed result archive.
	if e = writeJobBytes(filepath.Join(result.Dir, "last.md"), report); e != nil {
		return "", e
	}
	meta := turnResult{CloseSource: s.CloseSource, AcceptanceStatus: "none", Turn: n, TurnID: s.LastCompleted, Repositories: []turnPatch{}, Bases: map[string]ResultBase{}}
	if s.Engine != "cmd" {
		meta.Outcome = s.CompletedStatus
	}
	if readyResult(s) && s.Finished == n {
		// Fix the turn's state at seal time so later details do not depend on
		// when the result is first collected.
		meta.ResultDetails = s.resultDetails()
		if s.Engine == "cmd" && commandFailed(meta.ResultDetails) {
			meta.FailureContext, e = commandFailureContext(ctx, dir, true)
			if e != nil {
				return "", e
			}
		}
	}
	var req jobSubmission
	if err := readJSON(filepath.Join(work, "request.json"), &req); err == nil {
		scope = req.moduleWork
	} else if !os.IsNotExist(err) {
		return "", err
	}
	meta.Changeset, meta.ModuleRepository, meta.Hotspots = scope.Changeset, scope.ModuleRepository, scope.Hotspots
	meta.FoldPaths = scope.FoldPaths
	meta.Modules, meta.Session, meta.Role = scope.Modules, s.Session, req.Role
	if meta.Role == "" {
		meta.Role = "worker"
	}
	if checkout != "" {
		manifest, manifestErr := readCheckoutManifest(checkout)
		if manifestErr != nil {
			return "", manifestErr
		}
		meta.Baseline, e = readJobBaseline(checkout)
		if e != nil {
			return "", e
		}
		meta.Baseline.Question, meta.Baseline.Request = "", ""
		if work := meta.Baseline.Work; work != nil {
			meta.Changeset, meta.ModuleRepository, meta.Hotspots = work.Changeset, work.ModuleRepository, work.Hotspots
			meta.FoldPaths = work.FoldPaths
			meta.Baseline.Work = nil
		}
		if meta.Baseline.Snapshot != "" {
			req.Sources, req.Branches = meta.Baseline.Sources, meta.Baseline.Branches
		} else {
			meta.Baseline.Snapshot = req.Snapshot
		}
		meta.Baseline.Sources, meta.Baseline.Branches = nil, nil
		for _, r := range manifest.Repositories {
			if r.Head != nil {
				meta.Bases[r.Path] = ResultBase{Base: r.Head, Branch: req.Branches[r.Path]}
			}
		}
		for _, r := range result.Repositories {
			var provenance *ResultBase
			if v, ok := meta.Bases[r.Path]; ok {
				provenance = &v
			}
			meta.Repositories = append(meta.Repositories, turnPatch{SnapshotPatch: r, Source: req.Sources[r.Path], ResultBase: provenance})
		}
	}
	if result.Artifacts == nil {
		result.Artifacts = []SnapshotArtifact{}
	}
	meta.Artifacts = result.Artifacts
	if e = stageTurnMetadata(dir, result.Dir, &meta); e != nil {
		return "", e
	}
	data, e := json.Marshal(meta)
	if e != nil {
		return "", e
	}
	if e = snapImmutable(filepath.Join(result.Dir, "result.json"), data); e != nil {
		return "", e
	}
	var after status
	if _, e = readJobStatus(dir, &after); e != nil {
		return "", e
	}
	if s.Finished != after.Finished || s.Turn != after.Turn || s.LastCompleted != after.LastCompleted ||
		s.CompletedStatus != after.CompletedStatus || s.RunID != after.RunID || !canSealResult(after) {
		return "", errors.New("job changed during collection")
	}
	if e = syncFileTree(result.Dir, syncJobDir, func(path string) error { return syncExistingJobFile(path, syncJobFile) }); e != nil {
		return "", e
	}
	if e = os.Rename(result.Dir, folder); e != nil {
		return "", e
	}
	return folder, syncJobTree(base, work)
}

func resultArchive(ctx context.Context, folder, dir string, s status, details bool) (string, error) {
	path := resultVariant(folder, details) + ".tar.gz"
	if _, e := os.Stat(path); e == nil {
		return path, nil
	}
	var extra string
	var progress receiveProgress
	if details {
		var e error
		extra, e = os.MkdirTemp(filepath.Dir(folder), ".result-details-")
		if e != nil {
			return "", e
		}
		defer removeTreeBestEffort(extra)
		if e = stageResultDetails(ctx, dir, folder, extra, s, &progress); e != nil {
			return "", e
		}
	}
	f, e := createJobTemp(filepath.Dir(path), ".archive-")
	if e != nil {
		return "", e
	}
	defer removeBestEffort(f.Name())
	z := gzip.NewWriter(f)
	w := tar.NewWriter(z)
	payload := io.MultiWriter(w, &progress)
	add := func(root, p string, d fs.DirEntry, e error) error {
		if e != nil || d.IsDir() {
			return e
		}
		if !d.Type().IsRegular() {
			return errors.New("unexpected result entry")
		}
		st, e := d.Info()
		if e != nil {
			return e
		}
		rel, e := filepath.Rel(root, p)
		if e != nil {
			return e
		}
		if e = w.WriteHeader(&tar.Header{Name: filepath.ToSlash(rel), Mode: 0600, Size: st.Size(), Typeflag: tar.TypeReg}); e != nil {
			return e
		}
		in, e := openJobFile(p, jobFileRead)
		if e != nil {
			return e
		}
		defer closeBestEffort(in)
		_, e = io.Copy(payload, resultReader{ctx, in})
		return e
	}
	manifestPath := filepath.Join(folder, "result.json")
	e = filepath.WalkDir(folder, func(p string, d fs.DirEntry, walkErr error) error {
		if p == filepath.Join(folder, acceptanceFilename) || details && p == manifestPath {
			return walkErr
		}
		if p == filepath.Join(folder, readsFilename) && walkErr == nil {
			// An unreadable read log must not block the report and patch.
			in, openErr := openJobFile(p, jobFileRead)
			if openErr != nil {
				diagnosticf("cx: skip unreadable read log: %v\n", openErr)
				return nil
			}
			closeBestEffort(in)
		}
		return add(folder, p, d, walkErr)
	})
	if e == nil && details {
		e = filepath.WalkDir(extra, func(p string, d fs.DirEntry, walkErr error) error {
			return add(extra, p, d, walkErr)
		})
	}
	if e = errors.Join(e, w.Close(), z.Close(), f.Close()); e != nil {
		return "", e
	}
	if e = os.Link(f.Name(), path); e != nil && !os.IsExist(e) {
		return "", e
	}
	return path, nil
}
func nodeResult(ctx context.Context, a []string) error {
	mode, e := resultTransferMode(a)
	if e != nil {
		return e
	}
	n, e := strconv.ParseInt(a[2], 10, 64)
	if e != nil || n < 0 {
		return errors.New("invalid result turn")
	}
	offset, e := strconv.ParseInt(a[3], 10, 64)
	if e != nil || offset < 0 {
		return errors.New("invalid result offset")
	}
	root, e := stateRoot()
	if e != nil {
		return e
	}
	dir, e := jobDir(root, a[0])
	if e != nil {
		return e
	}
	var s status
	if _, e = readJobStatus(dir, &s); e != nil {
		return e
	}
	if s.RunID != a[1] {
		return errors.New("job generation changed")
	}
	if mode == "summary" && s.Engine != "cmd" {
		return errors.New("--summary requires a command job")
	}
	folder, e := sealTurn(ctx, dir, s, n)
	if e != nil {
		if unavailable, ok := errors.AsType[resultUnavailable](e); ok {
			return resultUnavailable("seal result turn: " + unavailable.Error())
		}
		return fmt.Errorf("seal result turn: %w", e)
	}
	if mode == "summary" {
		return writeCommandSummary(ctx, folder, a[0], s, n)
	}
	archive, e := resultArchive(ctx, folder, dir, s, mode == "details")
	if e != nil {
		return fmt.Errorf("pack result archive: %w", e)
	}
	if e = sendResultArchive(ctx, archive, offset); e != nil {
		return fmt.Errorf("download result archive: %w", e)
	}
	return nil
}

type commandSummary struct {
	observedResult
	ResultDetails
	Job      string `json:"job"`
	Report   string `json:"report"`
	Diffstat string `json:"diffstat"`
}

// A command has one turn. Read its sealed report and compute the cumulative
// diffstat on the node, leaving both downloadable archive variants untouched.
func writeCommandSummary(ctx context.Context, folder, id string, s status, n int64) error {
	target := observedResult{RunID: s.RunID, Number: n, TurnID: s.LastCompleted}
	var m turnResult
	if err := readJSON(filepath.Join(folder, "result.json"), &m); err != nil {
		return err
	}
	if err := m.validate(target); err != nil {
		return err
	}
	target.TurnID = m.TurnID
	// Older manifests did not record the exit status at seal time.
	if m.ResultDetails == nil && n == s.Finished && readyResult(s) {
		m.ResultDetails = s.resultDetails()
	}
	if m.ResultDetails == nil || m.Engine != "cmd" {
		return resultUnavailable("sealed command metadata unavailable")
	}
	report, err := readSharedFile(filepath.Join(folder, "last.md"))
	if err != nil {
		return err
	}
	rows := make([]selectedPatch, 0, len(m.Repositories))
	for _, row := range m.Repositories {
		rows = append(rows, selectedPatch{turnPatch: row, dir: folder, since: n})
	}
	var stat bytes.Buffer
	if err := writePatches(ctx, &stat, rows, ctlOptions{}); err != nil {
		return fmt.Errorf("command diffstat: %w", err)
	}
	return json.NewEncoder(os.Stdout).Encode(commandSummary{
		observedResult: target,
		ResultDetails:  ResultDetails{Status: m.Status, ExitCode: m.ExitCode, Engine: m.Engine, commandPrivilege: m.commandPrivilege},
		Job:            id, Report: string(report), Diffstat: stat.String(),
	})
}

func sendResultArchive(ctx context.Context, archive string, offset int64) error {
	f, e := openJobFile(archive, jobFileRead)
	if e != nil {
		return e
	}
	defer closeBestEffort(f)
	st, e := f.Stat()
	if e != nil {
		return e
	}
	if offset > st.Size() {
		return errors.New("invalid result offset")
	}
	_, e = f.Seek(offset, io.SeekStart)
	if e != nil {
		return e
	}
	if _, e = fmt.Fprintln(os.Stdout, st.Size()); e != nil {
		return e
	}
	_, e = io.Copy(os.Stdout, resultReader{ctx, f})
	return e
}

func completedResultCount(s status) int64 {
	return s.Finished
}

func resultTurnCompleted(s status, n int64) bool {
	return n <= s.Finished && (n < s.Finished || !s.final) && (s.Finished > 0 || readyResult(s))
}

func nodeObserveResult(ctx context.Context, a []string) error {
	if len(a) != 3 {
		return errors.New("invalid result observation arguments")
	}
	n, err := strconv.ParseInt(a[2], 10, 64)
	if err != nil || n < 0 {
		return errors.New("invalid result turn")
	}
	root, err := stateRoot()
	if err != nil {
		return err
	}
	dir, err := jobDir(root, a[0])
	if err != nil {
		return err
	}
	observer, err := openJobObservation(dir, stateCursor{}, "")
	if err != nil {
		return err
	}
	defer closeBestEffort(observer)
	var progress receiveProgress
	for {
		if observer.s.RunID != a[1] {
			return errJobReplaced
		}
		if resultTurnCompleted(observer.s, n) || observer.s.final {
			observeCloseSource(&observer.s, dir)
			return json.NewEncoder(os.Stdout).Encode(observer.s)
		}
		if err = pause(ctx, 200*time.Millisecond); err == nil {
			err = observer.poll(ctx)
		}
		if err != nil {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return errObserveTimeout
			}
			return err
		}
		// A successful poll confirms that the node is still observing the turn.
		if _, err = progress.Write(nil); err != nil {
			return err
		}
	}
}

type resultReader struct {
	ctx context.Context
	io.Reader
}

func (r resultReader) Read(p []byte) (int, error) {
	if e := r.ctx.Err(); e != nil {
		return 0, e
	}
	return r.Reader.Read(p)
}

func validateResultTurn(dir string, target observedResult) error {
	var m turnResult
	if e := readJSON(filepath.Join(dir, "result.json"), &m); e != nil {
		return e
	}
	return m.validate(target)
}

func (m *turnResult) validate(target observedResult) error {
	if m.Turn != target.Number || target.TurnID != "" && m.TurnID != target.TurnID {
		return errors.New("result manifest does not match the requested turn")
	}
	for _, row := range m.Repositories {
		if !snapPath(row.Patch) {
			return errors.New("invalid patch path")
		}
	}
	for _, art := range m.Artifacts {
		if !snapPath(art.Path) {
			return errors.New("invalid artifact path")
		}
	}
	return nil
}

func unpackTurn(ctx context.Context, archive, dest string, target observedResult) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	f, e := openJobFile(archive, jobFileRead)
	if e != nil {
		return e
	}
	defer closeBestEffort(f)
	z, e := gzip.NewReader(resultReader{ctx, f})
	if e != nil {
		return e
	}
	defer closeBestEffort(z)
	reader := resultReader{ctx, z}
	r := tar.NewReader(reader)
	tmp, e := os.MkdirTemp(filepath.Dir(dest), ".unpack-")
	if e != nil {
		return e
	}
	defer removeTreeBestEffort(tmp)
	for {
		h, unpackErr := r.Next()
		if unpackErr == io.EOF {
			break
		}
		if unpackErr != nil {
			return unpackErr
		}
		if h.Typeflag != tar.TypeReg || !snapPath(h.Name) {
			return errors.New("invalid result archive entry")
		}
		p := filepath.Join(tmp, h.Name)
		if unpackErr = os.MkdirAll(filepath.Dir(p), 0700); unpackErr != nil {
			return unpackErr
		}
		out, unpackErr := openJobFile(p, jobFileNew)
		if unpackErr != nil {
			return unpackErr
		}
		_, unpackErr = io.Copy(out, r)
		if unpackErr = errors.Join(unpackErr, out.Close()); unpackErr != nil {
			return unpackErr
		}
	}
	if _, e = io.Copy(io.Discard, reader); e != nil {
		return e
	}
	if e = validateResultTurn(tmp, target); e != nil {
		return e
	}
	if e = ctx.Err(); e != nil {
		return e
	}
	return os.Rename(tmp, dest)
}

func fetchTurn(ctx context.Context, h endpoint, id, gen, turn, dest string, details bool) error {
	n, e := strconv.ParseInt(turn, 10, 64)
	if e != nil || n < 0 {
		return errors.New("invalid result turn")
	}
	return fetchResultTurn(ctx, h, id, dest, details, observedResult{RunID: gen, Number: n})
}

func fetchResultTurn(ctx context.Context, h endpoint, id, dest string, details bool, target observedResult) error {
	ctx, cancel := timeshim.WithTimeout(ctx, timeshim.Or(contextClock(ctx)), collectLimit)
	defer cancel()
	return collectResultTurn(ctx, h, id, dest, details, target)
}

func collectResultTurn(ctx context.Context, h endpoint, id, dest string, details bool, target observedResult) error {
	lock, e := transferLock(ctx, dest+".lock")
	if e != nil {
		return e
	}
	defer closeBestEffort(lock)
	if e = validateResultTurn(dest, target); !os.IsNotExist(e) {
		return e
	}
	partial := dest + ".part"
	f, e := openJobFile(partial, jobFileAppendCreate)
	if e != nil {
		return e
	}
	defer closeBestEffort(f)
	st, e := f.Stat()
	if e != nil {
		return e
	}
	var total int64
	if st.Size() == 0 || readJSON(dest+".total", &total) != nil || total != st.Size() {
		if e = downloadTurn(ctx, h, id, dest, details, target, f, st.Size()); e != nil {
			return e
		}
	}
	if e = f.Close(); e != nil {
		return e
	}
	if e = installResultTurn(ctx, partial, dest, target); e != nil {
		return fmt.Errorf("install result archive: %w", e)
	}
	removeBestEffort(dest + ".total")
	return nil
}

func installResultTurn(ctx context.Context, partial, dest string, target observedResult) error {
	if e := unpackTurn(ctx, partial, dest, target); e != nil {
		if !errors.Is(e, context.Canceled) && !errors.Is(e, context.DeadlineExceeded) {
			removeBestEffort(partial)
		}
		return e
	}
	return os.Remove(partial)
}

func downloadTurn(ctx context.Context, h endpoint, id, dest string, details bool, target observedResult, f *os.File, offset int64) error {
	args := []string{"result-download", id, target.RunID, strconv.FormatInt(target.Number, 10), ""}
	if details {
		args = append(args, "details")
	}
	var sink resultStream
	var diag string
	var err error
	// The result is immutable once sealed. Retry a dropped remote transport
	// once under the original budget, using the same run, turn and archive.
	for range 2 {
		args[4] = strconv.FormatInt(offset, 10)
		sink = resultStream{file: f, offset: offset, total: -1, progress: dest + ".total"}
		diag, err = h.runIdle(ctx, &sink, args...)
		if sink.writeErr != nil {
			return fmt.Errorf("download result archive: %w", sink.writeErr)
		}
		if err == nil || ctx.Err() != nil || h.SSH == "" && h.relay == nil {
			break
		}
		if retry, _ := sshRouteFailure(err, diag); !retry {
			break
		}
		offset = sink.offset
	}
	if err != nil {
		step := "download result archive"
		if sink.total < 0 {
			step = "prepare result archive"
		}
		if code, ok := h.nodeExit(err); ok {
			if code == 44 {
				reason := strings.TrimPrefix(diag, "cx: ")
				if reason == "" {
					reason = fmt.Sprintf("turn %d unavailable on %s", target.Number, id)
				}
				return resultUnavailable(reason)
			}
			if diag != "" {
				diagnosticf("%s: %s\n", step, diag)
			}
			return fmt.Errorf("%s: %w", step, ctlExit(code))
		}
		failure := idleCallError(ctx, step, diag, err)
		if retry, _ := sshRouteFailure(err, diag); retry {
			return resultTransferInterrupted{failure}
		}
		return failure
	}
	if sink.total < 0 || sink.offset != sink.total {
		return resultTransferInterrupted{fmt.Errorf("download result archive: %w: interrupted result transfer", ctlExit(9))}
	}
	return nil
}

func resultDest(host, id, gen, turn string) (string, error) {
	base, err := controllerCacheRoot()
	if err != nil {
		return "", err
	}
	p, e := jobPath(filepath.Join(base, "out", ".hosts"), host)
	if e != nil {
		return "", e
	}
	p, e = jobDir(p, id)
	if e != nil {
		return "", e
	}
	if gen != "" {
		p, e = jobPath(p, gen)
		if e != nil {
			return "", e
		}
	}
	p = filepath.Join(p, "result")
	if e = os.MkdirAll(p, 0700); e != nil {
		return "", e
	}
	return filepath.Join(p, "turn-"+turn), nil
}

type resultSelection int

const (
	currentResult resultSelection = iota
	includeInterruptedTurn
	waitForResult
	latestSealedResult
)

// A successful submission receipt can pin one recheck to its original run.
// Never search another host or accept a replacement job after a miss.
func submittedResultRun(host, id string) string {
	dir, err := submissionDir(host, id)
	if err != nil {
		return ""
	}
	receipt, err := readSubmissionProgress(dir)
	if err != nil || receipt.State != "submitted" || receipt.Host != host || waitJobID(receipt.Project, receipt.Job) != id {
		return ""
	}
	return receipt.RunID
}

func selectResultTurn(ctx context.Context, h endpoint, id string, o ctlOptions, selection resultSelection) (status, observedResult, error) {
	turn, runID := o.turn, o.runID
	var target observedResult
	if turn != "" {
		n, err := strconv.ParseInt(turn, 10, 64)
		if err != nil || n < 0 {
			return status{}, target, errors.New("invalid result turn")
		}
		target.Number = n
	}
	r, err := h.callIdle(ctx, "look up result status", "status", "--job", id)
	if err != nil {
		return status{}, target, err
	}
	if r.code == 11 && selection == waitForResult {
		if runID == "" {
			runID = submittedResultRun(h.name, id)
		}
		if runID != "" {
			r, err = h.callIdle(ctx, "recheck result registration", "status", "--job", id)
			if err != nil {
				return status{}, target, err
			}
		}
		if r.code == 11 {
			diagnosticf("cx: %s:%s not registered; check the host and retry: %s\n", h.name, id, resultRetryCommand(h.name, id, turn, runID, o))
		}
	}
	if r.code != 0 {
		return status{}, target, r.output()
	}
	var s status
	if err = json.Unmarshal(r.data, &s); err != nil {
		return s, target, err
	}
	if runID != "" && runID != s.RunID {
		return s, target, errJobReplaced
	}
	target.RunID = s.RunID
	if turn == "" {
		target.Number = s.Finished
		if selection == latestSealedResult {
			// A later turn may still be active or may have died before sealing.
			if s.Finished == 0 || s.LastCompleted == "" {
				return s, target, resultUnavailable("no completed turn selected by the job")
			}
		} else if n := interruptedTurn(s); n > 0 && (selection == includeInterruptedTurn || selection == waitForResult) {
			target.Number = n
		} else if resultInProgress(s) {
			target.Number++
		} else if !readyResult(s) && (selection != waitForResult || s.LastCompleted == "") {
			return s, target, resultUnavailable("no completed turn selected by the job")
		}
	}
	if selection == waitForResult && !resultTurnCompleted(s, target.Number) && !isTerminal(s.State) {
		r, err = h.callIdle(ctx, "wait for result turn", "observe-result", id, target.RunID, strconv.FormatInt(target.Number, 10))
		if err != nil {
			return s, target, err
		}
		if r.code != 0 {
			return s, target, r.output()
		}
		s = status{}
		if err = json.Unmarshal(r.data, &s); err != nil {
			return s, target, err
		}
		if s.RunID != target.RunID {
			return s, target, errJobReplaced
		}
	}
	if !resultTurnCompleted(s, target.Number) {
		if !isTerminal(s.State) {
			return s, target, unsealedTurn(target.Number, s)
		}
		reason := fmt.Sprintf("turn %d not sealed (job is %s)", target.Number, s.State)
		if target.Number > 0 && target.Number == interruptedTurn(s) {
			reason += fmt.Sprintf("; if the snapshot worktree is retained, collect its changes before closing with cx patch %s --refresh --full", shellQuote(h.name+":"+id))
		}
		return s, target, resultUnavailable(reason)
	}
	if turn == "" && target.Number == s.Finished {
		target.TurnID = s.LastCompleted
	}
	return s, target, nil
}

func ctlResult(ctx context.Context, host, id, op string, o ctlOptions) (err error) {
	selection := currentResult
	switch {
	case op == "result" && o.wait:
		selection = waitForResult
	case (op == "apply" || op == "patch") && (o.sinceTurn != "" || o.incremental):
		selection = latestSealedResult
	case op == "result" || op == "patch" && o.refresh && o.turn == "":
		selection = includeInterruptedTurn
	}
	if op == "result" {
		limit, e := observation(o.timeout)
		if e != nil {
			return e
		}
		var cancel context.CancelFunc
		ctx, cancel = timeshim.WithTimeout(ctx, timeshim.Or(contextClock(ctx)), limit)
		defer cancel()
		defer func() {
			_, interrupted := errors.AsType[resultTransferInterrupted](err)
			if cause := ctx.Err(); err != nil && cause != nil && !interrupted && !errors.Is(err, ctlExit(44)) && !errors.Is(err, cause) {
				err = cause
			}
		}()
		if selection == waitForResult {
			if handled, e := observeSubmission(ctx, host, id, "wait", limit); handled || e != nil {
				return e
			}
		}
	}
	fetch := fetchResultTurn
	if op == "result" && o.timeout != "" {
		// The explicit command deadline also bounds collection.
		fetch = collectResultTurn
	}
	details := o.json || o.log
	if op == "result" {
		if o.turn != "" && !o.refresh && !o.summary {
			cached, generation, e := cachedResultDir(host, id, o.turn, o.runID, details, o.path)
			if e != nil {
				return e
			}
			if cached != "" {
				if hs, loadErr := loadEndpoints(); loadErr == nil {
					if h, lookupErr := hs.get(host); lookupErr == nil {
						_, requests := loadPendingCloses(h, host)
						o.resultPendingCloseSince = oldestPendingClose(requests, id, generation).Source.At
					}
				}
				if !o.path && !o.log && !o.reads {
					n, parseErr := strconv.ParseInt(o.turn, 10, 64)
					if parseErr != nil {
						return parseErr
					}
					if hs, loadErr := loadEndpoints(); loadErr == nil {
						if h, lookupErr := hs.get(host); lookupErr == nil {
							if collectErr := collectTurnAcceptance(ctx, h, id, cached, observedResult{RunID: generation, Number: n}); collectErr != nil {
								diagnosticf("cx: acceptance attachment: %v\n", collectErr)
							}
						}
					}
				}
				if o.resultPendingCloseSince != "" && (!o.json || o.path || o.log || o.reads) {
					diagnosticf("cx: %s\n", pendingCloseText(o.resultPendingCloseSince))
				}
				return displayTurn(cached, id, op, o)
			}
		}
	}
	hs, e := loadEndpoints()
	if e != nil {
		return e
	}
	h, e := hs.get(host)
	if e != nil {
		return e
	}
	var pending map[string]pendingClose
	if op == "result" {
		_, pending = loadPendingCloses(h, host)
	}
	if op == "result" && o.reads && o.all {
		s, target, selectErr := selectResultTurn(ctx, h, id, o, selection)
		if run, ok := pendingCloseRun(s, selectErr, ""); ok {
			if p := oldestPendingClose(pending, id, run); p.ID != "" {
				diagnosticf("cx: %s\n", pendingCloseText(p.Source.At))
			}
		}
		if selectErr != nil {
			return selectErr
		}
		response, callErr := h.callIdle(ctx, "collect read history", "reads-history", id, target.RunID)
		if callErr != nil {
			return callErr
		}
		return response.output()
	}
	// A historical lookup can use the last observed registration offline.
	// Ranges must resolve the live registration, just like their matching apply.
	if op == "patch" && selection == currentResult && o.turn != "" && !o.refresh {
		cached, generation, cacheErr := cachedResultDir(host, id, o.turn, "", false, false)
		if cacheErr != nil {
			return cacheErr
		}
		if cached != "" {
			return ctlSealedPatches(ctx, h, host, id, generation, cached, op, o)
		}
	}
	publish := (op == "result" && !o.summary) || op == "agent" || op == "patch"
	var marker string
	var seen resultReference
	if publish {
		marker, seen, e = resultMarkerSnapshot(host, id)
		if e != nil {
			return e
		}
	}
	s, target, e := selectResultTurn(ctx, h, id, o, selection)
	if run, ok := pendingCloseRun(s, e, o.runID); ok {
		o.resultPendingCloseSince = oldestPendingClose(pending, id, run).Source.At
	}
	if o.resultPendingCloseSince != "" {
		defer func() {
			if err != nil || !o.json || o.path || o.log || o.reads {
				diagnosticf("cx: %s\n", pendingCloseText(o.resultPendingCloseSince))
			}
		}()
	}
	if e != nil {
		if o.resultPendingCloseSince != "" && o.json && !o.path && !o.log && !o.reads {
			return errors.Join(e, json.NewEncoder(os.Stdout).Encode(fields{
				"job": id, "status": s.State, "pending_close_since": o.resultPendingCloseSince, "error": e.Error(),
			}))
		}
		if op == "patch" && selection == includeInterruptedTurn && errors.Is(e, ctlExit(44)) && target.Number > 0 && target.Number == interruptedTurn(s) {
			return collectWorktreePatch(ctx, h, id, s, o)
		}
		if op == "result" && errors.Is(e, ctlExit(44)) && s.CloseSource != nil {
			if o.json && !o.path && !o.log && !o.reads {
				return errors.Join(e, json.NewEncoder(os.Stdout).Encode(fields{
					"job": id, "status": s.State, "close_source": s.CloseSource, "error": e.Error(),
				}))
			}
			return resultUnavailable(fmt.Sprintf("%v (%s)", e, s.CloseSource.text()))
		}
		if op == "result" && !o.wait && s.CloseSource == nil && strings.Contains(e.Error(), "not sealed yet") {
			return resultUnavailable(fmt.Sprintf("%v; instead of polling cx result, wait with cx wait --job %s:%s --timeout 55m (repeat --job for several jobs) or add --wait", e, host, id))
		}
		return e
	}
	o.resultCloseSource = s.CloseSource
	if o.summary {
		if s.Engine != "cmd" {
			return errors.New("--summary requires a command job")
		}
		return collectCommandSummary(ctx, h, host, id, target, o)
	}
	n := target.Number
	turn := strconv.FormatInt(n, 10)
	dest, e := resultDest(host, id, s.RunID, turn)
	if e != nil {
		return e
	}
	dest = resultVariant(dest, details)
	if publish {
		if e = publishResultMarker(ctx, marker, seen, s.RunID, s.Finished); e != nil {
			return e
		}
	}
	if o.path {
		cached, err := cachedResultReport(dest, target)
		if err != nil {
			return err
		}
		if cached != "" {
			return displayTurn(cached, id, op, o)
		}
	}
	if _, e = os.Stat(filepath.Join(dest, "result.json")); os.IsNotExist(e) {
		if e = fetch(ctx, h, id, dest, details, target); e != nil {
			if op == "result" && !errors.Is(e, ctlExit(44)) {
				_, interrupted := errors.AsType[resultTransferInterrupted](e)
				if interrupted || errors.Is(e, context.DeadlineExceeded) || errors.Is(e, ctlExit(124)) {
					return resultCollectionRetry(host, id, target, o, e)
				}
				return resultUnavailable(fmt.Sprintf("collect turn %d for %s: %v", n, id, e))
			}
			return e
		}
	} else if e != nil {
		return e
	} else if o.turn == "" {
		if e = validateResultTurn(dest, target); e != nil {
			return e
		}
	}
	if op == "apply" || op == "patch" {
		return ctlSealedPatches(ctx, h, host, id, target.RunID, dest, op, o)
	}
	if !o.path && !o.log && !o.reads {
		if collectErr := collectTurnAcceptance(ctx, h, id, dest, target); collectErr != nil {
			diagnosticf("cx: acceptance attachment: %v\n", collectErr)
		}
	}
	if o.json {
		collectResultReportKind(ctx, h, id, dest, target)
	}
	return displayTurn(dest, id, op, o)
}

func collectCommandSummary(ctx context.Context, h endpoint, host, id string, target observedResult, o ctlOptions) error {
	if o.timeout == "" {
		var cancel context.CancelFunc
		ctx, cancel = timeshim.WithTimeout(ctx, timeshim.Or(contextClock(ctx)), collectLimit)
		defer cancel()
	}
	turn := strconv.FormatInt(target.Number, 10)
	r, err := h.callIdle(ctx, "collect command summary", "result-download", id, target.RunID, turn, "0", "summary")
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ctlExit(9)) || errors.Is(err, ctlExit(124)) {
			return resultCollectionRetry(host, id, target, o, err)
		}
		return err
	}
	if r.code != 0 {
		return r.output()
	}
	var summary commandSummary
	if err = json.Unmarshal(r.data, &summary); err != nil {
		return fmt.Errorf("decode command summary: %w", err)
	}
	if summary.Job != id || summary.Engine != "cmd" || summary.RunID != target.RunID ||
		summary.Number != target.Number || target.TurnID != "" && summary.TurnID != target.TurnID {
		return errors.New("command summary does not match the requested job and turn")
	}
	if err = r.output(); err != nil || !o.exitCode {
		return err
	}
	return collectedCommandExit(&summary.ResultDetails)
}

func resultRetryCommand(host, id, turn, runID string, o ctlOptions) string {
	args := []string{"cx", "result", shellQuote(host + ":" + id)}
	if turn != "" {
		args = append(args, "--turn", turn)
		if runID != "" {
			args = append(args, "--run-id", shellQuote(runID))
		}
	}
	for _, flag := range []struct {
		name string
		set  bool
	}{
		{"--log", o.log}, {"--json", o.json}, {"--exit-code", o.exitCode},
		{"--path", o.path}, {"--reads", o.reads}, {"--full", o.full}, {"--summary", o.summary}, {"--wait", o.wait}, {"--all", o.all},
	} {
		if flag.set {
			args = append(args, flag.name)
		}
	}
	return strings.Join(args, " ")
}

func resultCollectionRetry(host, id string, target observedResult, o ctlOptions, cause error) error {
	o.wait = false // This turn has already sealed.
	retry := resultRetryCommand(host, id, strconv.FormatInt(target.Number, 10), target.RunID, o)
	message := fmt.Errorf("collect turn %d for %s: %v\nretry collection: %s", target.Number, id, cause, retry)
	diagnosticf("cx: %s\n", message)
	return resultTransferInterrupted{fmt.Errorf("%w: %w", ctlExit(9), message)}
}

func displayTurn(dir, id, op string, o ctlOptions) error {
	if o.path {
		path, err := resultReportPath(dir)
		if err != nil {
			return err
		}
		if err = checkResultReport(path); err != nil {
			return resultUnavailable(err.Error())
		}
		_, err = fmt.Fprintln(os.Stdout, path)
		return err
	}
	if o.reads {
		return displayResultReads(os.Stdout, dir)
	}
	if o.json || o.log {
		return displayResultDetails(os.Stdout, dir, id, o.log, o.exitCode, o.resultCloseSource, o.resultPendingCloseSince)
	}
	if op == "result" {
		var b bytes.Buffer
		e := writeTurn(&b, dir, id, op, o)
		if e != nil && !errors.Is(e, ctlExit(1)) {
			return e
		}
		if previewErr := preview(b.Bytes(), o); previewErr != nil {
			return errors.Join(previewErr, e)
		}
		if !o.full {
			report, pathErr := resultReportPath(dir)
			if pathErr != nil {
				return errors.Join(pathErr, e)
			}
			diagnosticf("cx: summary shown; full report: %s (use --full)\n", report)
		}
		return e
	}
	return writeTurn(os.Stdout, dir, id, op, o)
}
func writeTurn(out io.Writer, dir, id, op string, o ctlOptions) error {
	var m turnResult
	if e := readJSON(filepath.Join(dir, "result.json"), &m); e != nil {
		return e
	}
	addAcceptanceToResult(dir, &m)
	p := filepath.Join(dir, "last.md")
	b, e := readSharedFile(p)
	if e != nil {
		return e
	}
	if source := firstCloseSource(o.resultCloseSource, m.CloseSource); op == "result" && source != nil {
		_, _ = fmt.Fprintln(out, source.text())
	}
	if op == "result" && m.ResultDetails != nil && m.Engine == "cmd" {
		if m.ExitCode != nil {
			_, _ = fmt.Fprintf(out, "Command exit code: %d\n", *m.ExitCode)
		} else {
			_, _ = fmt.Fprintln(out, "Command exit code: unavailable")
		}
		if m.FailureContext != "" {
			_, _ = fmt.Fprintf(out, "Command failure context:\n%s\n", m.FailureContext)
		}
	}
	report := string(b)
	if !o.full {
		decisions := ""
		if span := decisionHeading.FindStringIndex(report); span != nil {
			end := len(report)
			if next := nextHeading.FindStringIndex(report[span[1]:]); next != nil {
				end = span[1] + next[0]
			}
			decisions = report[span[0]:end]
			report = report[:span[0]]
		}
		lines := strings.Split(report, "\n")
		lines = lines[:min(10, len(lines))]
		blank := false
		for i, line := range lines {
			if blank && strings.HasPrefix(line, "## ") {
				lines = lines[:i]
				break
			}
			blank = blank || strings.TrimSpace(line) == ""
		}
		report = strings.TrimSpace(strings.Join(lines, "\n"))
		if decisions != "" {
			report += "\n\n" + decisions
		}
	}
	if op != "agent" {
		_, _ = fmt.Fprintln(out, p)
	}
	_, _ = fmt.Fprintln(out, strings.TrimSuffix(report, "\n"))
	if op == "agent" {
		_, _ = fmt.Fprintln(out, p)
	}
	if m.Usage != nil {
		if m.Usage.Turn != nil {
			_ = writeUsageCounters(out, "Tokens (turn)", m.Usage.Turn)
		}
		if m.Usage.ContextPercent != nil {
			_, _ = fmt.Fprintf(out, "Context %.1f%%\n", *m.Usage.ContextPercent)
		}
	}
	if m.ContextWarning != nil {
		_, _ = fmt.Fprintln(out, m.ContextWarning.text())
	}
	_ = writeUsageCounters(out, "Tokens (job)", m.CumulativeUsage)
	if m.AcceptanceStatus != "" && m.AcceptanceStatus != "none" {
		_, _ = fmt.Fprintf(out, "Acceptance: %s\n", m.AcceptanceStatus)
	}
	for _, check := range m.Acceptance {
		outcome := "PASS"
		if check.Exit != 0 {
			outcome = "FAIL"
		}
		_, _ = fmt.Fprintf(out, "Acceptance %s %s %q (exit %d, %d ms)\n", outcome, check.Module, check.Cmd, check.Exit, check.Duration)
	}
	for _, a := range m.Artifacts {
		_, _ = fmt.Fprintf(out, "%s (%d bytes)\n", filepath.Join(dir, a.Path), a.Bytes)
	}
	if op == "agent" {
		patch := "none"
		if len(m.Repositories) > 0 {
			patch = filepath.Join(dir, "result.json")
		}
		first, _, _ := strings.Cut(report, "\n")
		state := reportStatus(first)
		if state == "" {
			state = "UNKNOWN"
		}
		_, _ = fmt.Fprintf(out, "JOB=%s STATUS=%s patch=%s repos=%d\n", id, state, patch, len(m.Repositories))
	} else if o.full {
		_, _ = fmt.Fprintln(out, filepath.Join(dir, "result.json"))
		_, _ = fmt.Fprintf(out, "%d changed repositories\n", len(m.Repositories))
		for _, r := range m.Repositories {
			_, _ = fmt.Fprintf(out, "%s: %d files changed, %d bytes (%s)\n", r.Path, r.Files, r.Bytes, r.Patch)
		}
	}
	if op == "result" && m.Outcome == "failed" {
		return ctlExit(1)
	}
	return nil
}
func agentReport(ctx context.Context, host string, h endpoint, id string, full bool) error {
	d, e := observation("")
	if e != nil {
		return e
	}
	r, e := h.call(ctx, d+time.Second, "observe-one", id, d.String())
	if e != nil {
		return e
	}
	if r.code == exitQueued {
		return printQueuedWait(ctx, h, id, r)
	}
	var notice waitObservation
	if r.code == 6 {
		if e = json.Unmarshal(r.data, &notice); e != nil {
			return e
		}
		if notice.InputKind == "server_request" {
			if _, e = fmt.Println("STATUS: QUESTION"); e != nil {
				return e
			}
			if e = json.NewEncoder(os.Stdout).Encode(notice.Approvals); e != nil {
				return e
			}
			if _, e = fmt.Printf("JOB=%s STATUS=QUESTION patch=none repos=0\n", id); e != nil {
				return e
			}
			return acknowledgeWait(ctx, h, id, notice, r.code)
		}
	}
	if r.code == 124 {
		return r.output()
	}
	if e = ctlResult(ctx, host, id, "agent", ctlOptions{wait: true, full: full}); e != nil {
		return e
	}
	if r.code == 6 {
		return acknowledgeWait(ctx, h, id, notice, r.code)
	}
	if r.code != 0 {
		return ctlExit(r.code)
	}
	return nil
}

// result-download seals a ready turn under the result lock before streaming it.
// An unavailable selected turn (44) gives this observer no reason to poll again.
const prefetchLimit = 2 * time.Second

func prefetchResult(ctx context.Context, h endpoint, host, id, marker string, seen resultReference, target observedResult) {
	ctx, cancel := timeshim.WithTimeout(ctx, timeshim.Or(contextClock(ctx)), prefetchLimit)
	defer cancel()
	if ctx.Err() != nil {
		return
	}
	dest, e := resultDest(host, id, target.RunID, strconv.FormatInt(target.Number, 10))
	if e != nil {
		return
	}
	if e = fetchResultTurn(ctx, h, id, resultVariant(dest, false), false, target); e == nil {
		_ = publishResultMarker(ctx, marker, seen, target.RunID, target.Number)
	}
}

type resultReference struct {
	Generation string
	Turn       int64
	Epoch      uint64
}

func resultMarker(host, id string) (string, error) {
	d, e := resultDest(host, id, "", "0")
	if e != nil {
		return "", e
	}
	return filepath.Join(filepath.Dir(d), "latest.json"), nil
}
func readResultReference(path string) (resultReference, error) {
	var ref resultReference
	e := readJSON(path, &ref)
	if os.IsNotExist(e) {
		e = nil
	}
	return ref, e
}

func resultMarkerSnapshot(host, id string) (string, resultReference, error) {
	path, e := resultMarker(host, id)
	if e != nil {
		return "", resultReference{}, e
	}
	ref, e := readResultReference(path)
	return path, ref, e
}

func publishResultMarker(ctx context.Context, path string, seen resultReference, gen string, turn int64) error {
	lock, e := lockUntil(ctx, path+".lock")
	if e != nil {
		return e
	}
	defer closeBestEffort(lock)
	old, e := readResultReference(path)
	if e != nil {
		return e
	}
	// Invalidation fences writers that started before it. A new generation can
	// replace only the marker observed before the status or wait request.
	if old.Epoch != seen.Epoch || (old.Generation != gen && old != seen) ||
		(old.Generation == gen && old.Turn >= turn) {
		return nil
	}
	if e = ctx.Err(); e != nil {
		return e
	}
	return writeJSON(path, resultReference{Generation: gen, Turn: turn, Epoch: old.Epoch})
}

func forgetResult(host, id string) error {
	path, e := resultMarker(host, id)
	if e != nil {
		return e
	}
	lock, e := lockUntil(context.Background(), path+".lock")
	if e != nil {
		return e
	}
	defer closeBestEffort(lock)
	old, e := readResultReference(path)
	if e != nil {
		return e
	}
	return writeJSON(path, resultReference{Epoch: old.Epoch + 1})
}

func cachedResultDir(host, id, turn, runID string, details, reportOnly bool) (string, string, error) {
	ref := resultReference{Generation: runID}
	var e error
	if runID == "" {
		_, ref, e = resultMarkerSnapshot(host, id)
		if e != nil {
			return "", "", e
		}
	}
	if ref.Generation == "" {
		return "", "", nil
	}
	n := ref.Turn
	if turn != "" {
		n, e = strconv.ParseInt(turn, 10, 64)
		if e != nil || n < 0 {
			return "", "", errors.New("invalid result turn")
		}
	}
	d, e := resultDest(host, id, ref.Generation, strconv.FormatInt(n, 10))
	if e != nil {
		return "", "", e
	}
	if reportOnly {
		report, reportErr := cachedResultReport(d, observedResult{RunID: ref.Generation, Number: n})
		return report, ref.Generation, reportErr
	}
	d = resultVariant(d, details)
	if _, e = os.Stat(filepath.Join(d, "result.json")); os.IsNotExist(e) {
		return "", "", nil
	} else if e != nil {
		return "", "", e
	}
	return d, ref.Generation, nil
}

// The size line and archive share stdout. Preserve every received archive byte
// even when SSH returns an error; the next attempt advertises that exact offset.
type resultStream struct {
	file          *os.File
	progress      string
	header        []byte
	offset, total int64
	writeErr      error
}

func (s *resultStream) Write(b []byte) (_ int, err error) {
	defer func() { s.writeErr = err }()
	n := len(b)
	if s.total < 0 {
		i := bytes.IndexByte(b, '\n')
		if i < 0 {
			if len(s.header)+len(b) > 24 {
				return 0, errors.New("invalid result header")
			}
			s.header = append(s.header, b...)
			return n, nil
		}
		if len(s.header)+i > 24 {
			return 0, errors.New("invalid result header")
		}
		line := append(s.header, b[:i]...)
		total, e := strconv.ParseInt(string(line), 10, 64)
		if e != nil || total <= 0 || total < s.offset {
			return 0, errors.New("invalid result size")
		}
		s.total = total
		// This runs on the transport's stdout copier, which WaitDelay bounds once
		// the node exits; an fsync stall on a busy disk would truncate the
		// download. The size hint is as durable as the unsynced .part it describes.
		if e = atomicWriteHint(s.progress, []byte(strconv.FormatInt(total, 10)+"\n")); e != nil {
			return 0, e
		}
		b = b[i+1:]
	}
	if int64(len(b)) > s.total-s.offset {
		return 0, errors.New("excess result data")
	}
	count, e := s.file.Write(b)
	s.offset += int64(count)
	if e != nil {
		return 0, e
	}
	return n, nil
}
