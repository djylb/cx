package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

type waitMessage struct {
	ID           string `json:"id"`
	Delivery     string `json:"delivery"`
	Turn         string `json:"turn,omitempty"`
	Activity     string `json:"activity,omitempty"`
	FailureStage string `json:"failure_stage,omitempty"`
}

func (m waitMessage) print(host, job, runID string) {
	line := fmt.Sprintf("message=%s run_id=%s receipt=received delivery=%s", m.ID, runID, m.Delivery)
	if m.Turn != "" {
		line += fmt.Sprintf(" turn=%s workspace_activity=%s", m.Turn, m.Activity)
	}
	if m.FailureStage != "" {
		line += " failure_stage=" + m.FailureStage
	}
	diagnosticf("%s\n", line)
	if m.FailureStage == "engine_turn" && m.Delivery == "delivered" {
		diagnosticf("cx wait: inspect the retained workspace before continuing. For a new continuation use: cx say %s --op-id NEW_ID @CONTINUATION_FILE\n",
			shellQuote(host+":"+job))
	}
}

func observeWaitMessage(ctx context.Context, dir string, identity jobIdentity, s status, receipt stateRecord) (*waitMessage, error) {
	if err := identity.check(dir, s); err != nil {
		return nil, err
	}
	in, err := scanInbox(dir)
	if err != nil {
		return nil, err
	}
	m := &waitMessage{ID: receipt.ID, Delivery: "queued"}
	if ack := in.acks[receipt.Seq]; ack.ID == receipt.ID {
		m.Delivery = ack.Result
	} else if claim := in.claims[receipt.Seq]; claim.ID == receipt.ID {
		m.Delivery = "claimed"
	}
	// A current or later completion is unrelated unless the recorded
	// engine acceptance names both the message and the selected turn.
	if s.LastCompleted != "" {
		bound, bindErr := messageAcceptedForTurn(ctx, dir, receipt.ID, s.LastCompleted)
		if bindErr != nil {
			return nil, bindErr
		}
		if bound {
			m.Turn = s.LastCompleted
			m.Activity, err = observedTurnActivity(ctx, dir, m.Turn)
			if err != nil {
				return nil, err
			}
			if s.CompletedStatus == "failed" {
				m.FailureStage = "engine_turn"
			}
		}
	}
	current, _, err := loadJobStatus(dir)
	if err != nil {
		return nil, err
	}
	if err := identity.check(dir, current); err != nil {
		return nil, err
	}
	return m, nil
}

func messageAcceptedForTurn(ctx context.Context, dir, id, turnID string) (bool, error) {
	f, err := openJobFile(filepath.Join(dir, "progress.log"), jobFileRead)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer closeBestEffort(f)
	want := id + " → " + turnID
	r := bufio.NewReader(f)
	for ctx.Err() == nil {
		line, err := r.ReadString('\n')
		if err == io.EOF {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		kind, detail := progressRecord(line)
		if (kind == "turn/start" || kind == "turn/steer") && detail == want {
			return true, nil
		}
	}
	return false, ctx.Err()
}

func observedTurnActivity(ctx context.Context, dir, turnID string) (string, error) {
	f, err := openJobFile(filepath.Join(dir, "events.jsonl"), jobFileRead)
	if os.IsNotExist(err) {
		return "unobserved", nil
	}
	if err != nil {
		return "", err
	}
	defer closeBestEffort(f)
	r := bufio.NewReader(f)
	for ctx.Err() == nil {
		line, err := r.ReadBytes('\n')
		if err == io.EOF {
			return "unobserved", nil
		}
		if err != nil {
			return "", err
		}
		var ev struct {
			Method string
			Params struct {
				TurnID string
				Item   struct{ Type string }
			}
		}
		if err := json.Unmarshal(line, &ev); err != nil {
			return "", err
		}
		if ev.Params.TurnID == turnID && (ev.Method == "item/started" || ev.Method == "item/completed") &&
			(ev.Params.Item.Type == "commandExecution" || ev.Params.Item.Type == "fileChange") {
			return "observed_in_turn", nil
		}
	}
	return "", ctx.Err()
}

// ResultDetails records the engine state and log of a sealed turn.
type ResultDetails struct {
	commandPrivilege
	Status         *string `json:"status"`
	ExitCode       *int64  `json:"exit_code"`
	Engine         string  `json:"engine"`
	Log            string  `json:"log,omitempty"`
	FailureContext string  `json:"failure_context,omitempty"`
}

func (s status) resultDetails() *ResultDetails {
	state := s.State
	return &ResultDetails{commandPrivilege: s.commandPrivilege, Status: &state, ExitCode: s.ExitCode, Engine: s.Engine}
}

// The detailed archive includes the same sealed turn plus a log. Its separate
// name keeps previously advertised byte offsets valid for both variants.
func resultVariant(path string, details bool) string {
	if details {
		return path + ".details"
	}
	return path
}

func resultTransferMode(a []string) (string, error) {
	switch {
	case len(a) == 4:
		return "", nil
	case len(a) == 5 && (a[4] == "details" || a[4] == "summary" && a[3] == "0"):
		return a[4], nil
	default:
		return "", errors.New("invalid result transfer arguments")
	}
}

func stageResultDetails(ctx context.Context, dir, folder, extra string, s status, progress io.Writer) error {
	var m turnResult
	if err := readJSON(filepath.Join(folder, "result.json"), &m); err != nil {
		return err
	}
	latest := s.Finished == m.Turn && readyResult(s)
	log, bounded, err := copyResultLog(ctx, dir, extra, s.logName(), m.TurnID, latest, progress)
	if err != nil {
		return err
	}
	observeCloseSource(&s, dir)
	m.CloseSource = firstCloseSource(s.CloseSource, m.CloseSource)
	sealed := m.ResultDetails
	m.ResultDetails = &ResultDetails{Engine: s.Engine, Log: log}
	if sealed != nil {
		m.Status, m.ExitCode, m.commandPrivilege = sealed.Status, sealed.ExitCode, sealed.commandPrivilege
		m.FailureContext = sealed.FailureContext
	}
	if latest {
		var after status
		if err = loadJobStatusInto(dir, &after); err != nil {
			return err
		}
		if s.RunID != after.RunID {
			return errJobReplaced
		}
		if s.Finished == after.Finished && s.Turn == after.Turn && readyResult(after) {
			m.Status, m.ExitCode, m.commandPrivilege = &after.State, after.ExitCode, after.commandPrivilege
		} else if !bounded && log != "" {
			// An unbounded log belongs to the result only while it is current.
			if err = os.Remove(filepath.Join(extra, log)); err != nil {
				return err
			}
			m.Log = ""
		}
	}
	if m.Engine == "cmd" && commandFailed(m.ResultDetails) && m.FailureContext == "" && m.Log == commandOutputName {
		m.FailureContext, err = commandFailureContext(ctx, extra, false)
		if err != nil {
			return err
		}
	}
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return snapImmutable(filepath.Join(extra, "result.json"), data)
}

func copyResultLog(ctx context.Context, dir, stage, name, turnID string, latest bool, progress io.Writer) (string, bool, error) {
	if (name == commandOutputName || turnID == "") && !latest {
		return "", false, nil
	}
	var in *os.File
	var end int64
	var err error
	if name == commandOutputName {
		in, end, err = openCommandOutput(dir, nil)
	} else {
		in, err = openJobFile(filepath.Join(dir, name), jobFileRead)
	}
	if os.IsNotExist(err) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	defer closeBestEffort(in)
	if name != commandOutputName {
		fi, statErr := in.Stat()
		if statErr != nil {
			return "", false, statErr
		}
		end = fi.Size()
	}
	var start int64
	var found bool
	if name == "progress.log" && turnID != "" {
		start, end, found, err = turnLogRange(ctx, io.TeeReader(in, progress), turnID, end)
		if err != nil || (!found && !latest) {
			return "", false, err
		}
	}
	out, err := openJobFile(filepath.Join(stage, name), jobFileNew)
	if err != nil {
		return "", false, err
	}
	copied, err := io.Copy(io.MultiWriter(out, progress), io.NewSectionReader(in, start, end-start))
	if err = errors.Join(err, out.Close()); err != nil {
		return "", false, err
	}
	if copied != end-start {
		return "", false, errors.New("log changed while collecting result")
	}
	return name, found, nil
}

func turnLogRange(ctx context.Context, in io.Reader, id string, size int64) (start, end int64, found bool, err error) {
	start = -1
	previousEnd := int64(0)
	reader := bufio.NewReader(io.LimitReader(in, size))
	for offset := int64(0); offset < size; {
		if err = ctx.Err(); err != nil {
			return 0, 0, false, err
		}
		line, readErr := reader.ReadString('\n')
		if readErr != nil && readErr != io.EOF {
			return 0, 0, false, readErr
		}
		next := offset + int64(len(line))
		kind, detail := progressRecord(line)
		switch kind {
		case "turn/started":
			if start == -1 && detail == id {
				start = offset
			}
		case "turn/start":
			if start == -1 && strings.HasSuffix(detail, " → "+id) {
				start = offset
			}
		case "turn/completed":
			completed, _, _ := strings.Cut(detail, " ")
			if completed == id {
				if start == -1 {
					start = previousEnd
				}
				return start, next, true, nil
			}
			previousEnd = next
		}
		if readErr == io.EOF {
			break
		}
		offset = next
	}
	if start == -1 {
		start = previousEnd
	}
	return start, size, false, nil
}

type resultOutput struct {
	PendingCloseSince string       `json:"pending_close_since,omitempty"`
	CloseSource       *closeSource `json:"close_source,omitempty"`
	commandPrivilege
	CumulativeUsage  *usageCounters     `json:"cumulative_usage"`
	Usage            *usageSummary      `json:"usage"`
	ContextWarning   *contextWarning    `json:"context_warning,omitempty"`
	AcceptanceStatus string             `json:"acceptance"`
	Acceptance       []acceptanceResult `json:"acceptance_checks,omitempty"`
	ContextVersion   string             `json:"context_version,omitempty"`
	Changeset        string             `json:"changeset,omitempty"`
	ReadsStatus      string             `json:"reads_status"`
	ReadsPath        *string            `json:"reads_path"`
	Status           *string            `json:"status"`
	ExitCode         *int64             `json:"exit_code"`
	Outcome          *string            `json:"outcome"`
	FailureContext   string             `json:"failure_context,omitempty"`
	EndReason        *turnEndReason     `json:"end_reason"`
	ReportKind       string             `json:"report_kind"`
	LogPath          *string            `json:"log_path"`
	Job              string             `json:"job"`
	Engine           string             `json:"engine"`
	ReportPath       string             `json:"report_path"`
	PatchManifest    string             `json:"patch_manifest"`
	Artifacts        []SnapshotArtifact `json:"artifacts"`
	Turn             int64              `json:"turn"`
}

func resultReportPath(dir string) (string, error) {
	return filepath.Abs(filepath.Join(dir, "last.md"))
}

func checkResultReport(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("result report is not a regular file")
	}
	return nil
}

func cachedResultReport(dest string, target observedResult) (string, error) {
	for _, dir := range []string{dest, resultVariant(dest, true)} {
		if err := validateResultTurn(dir, target); os.IsNotExist(err) {
			continue
		} else if err != nil {
			return "", err
		}
		if err := checkResultReport(filepath.Join(dir, "last.md")); os.IsNotExist(err) {
			continue
		} else if err != nil {
			return "", err
		}
		return dir, nil
	}
	return "", nil
}

func firstCloseSource(current, sealed *closeSource) *closeSource {
	if current != nil {
		return current
	}
	return sealed
}

func displayResultDetails(out io.Writer, dir, id string, logOnly, passExitCode bool, source *closeSource, pendingCloseSince string) (err error) {
	manifest := filepath.Join(dir, "result.json")
	var m turnResult
	if err = readJSON(manifest, &m); err != nil {
		return err
	}
	if m.ResultDetails == nil {
		return errors.New("result archive lacks details")
	}
	if passExitCode {
		defer func() {
			if err == nil {
				err = collectedCommandExit(m.ResultDetails)
			}
		}()
	}
	var logPath *string
	switch m.Log {
	case "":
	case "output.log", "progress.log":
		path := filepath.Join(dir, m.Log)
		logPath = &path
	default:
		return errors.New("invalid result log path")
	}
	if logOnly {
		if logPath == nil {
			diagnosticf("cx: result log unavailable\n")
			return ctlExit(9)
		}
		log, openErr := openJobFile(*logPath, jobFileRead)
		if openErr != nil {
			return fmt.Errorf("read result log: %w", openErr)
		}
		_, err = io.Copy(out, log)
		if err = errors.Join(err, log.Close()); err != nil {
			return fmt.Errorf("stream result log: %w", err)
		}
		return nil
	}
	report, err := resultReportPath(dir)
	if err != nil {
		return err
	}
	if passExitCode {
		if err = checkResultReport(report); err != nil {
			return resultUnavailable(fmt.Sprintf("read result report: %v", err))
		}
		if logPath != nil {
			if err = checkResultReport(*logPath); err != nil {
				return resultUnavailable(fmt.Sprintf("read result log: %v", err))
			}
		}
	}
	artifacts := make([]SnapshotArtifact, 0, len(m.Artifacts))
	for _, row := range m.Artifacts {
		row.Path = filepath.Join(dir, row.Path)
		artifacts = append(artifacts, row)
	}
	reads, path := readResultReads(dir, m.Turn)
	addAcceptanceToResult(dir, &m)
	outcome := m.Outcome
	var reason *turnEndReason
	if logPath != nil && m.Log == "progress.log" && m.TurnID != "" {
		recorded, timeout := readResultTurnLog(*logPath, m.TurnID)
		if outcome == "" {
			outcome = recorded
		}
		if recorded == outcome && (outcome == "interrupted" || outcome == "failed") {
			reason = timeout
		}
	}
	var recordedOutcome *string
	if outcome != "" {
		recordedOutcome = &outcome
	}
	return json.NewEncoder(out).Encode(resultOutput{
		CloseSource: firstCloseSource(source, m.CloseSource), PendingCloseSince: pendingCloseSince,
		ContextVersion: m.ContextVersion, Usage: m.Usage, CumulativeUsage: m.CumulativeUsage, ContextWarning: m.ContextWarning, AcceptanceStatus: m.AcceptanceStatus, Acceptance: m.Acceptance, Changeset: m.Changeset, ReadsPath: path, ReadsStatus: reads.Status,
		commandPrivilege: m.commandPrivilege, Job: id, Engine: m.Engine, Status: m.Status, ExitCode: m.ExitCode, Turn: m.Turn,
		Outcome: recordedOutcome, EndReason: reason, FailureContext: m.FailureContext, ReportKind: resultReportKind(dir, m),
		ReportPath: report, LogPath: logPath, PatchManifest: manifest, Artifacts: artifacts,
	})
}

func collectedCommandExit(details *ResultDetails) error {
	if details.Engine != "cmd" {
		return errors.New("--exit-code requires a command job")
	}
	if details.Status != nil {
		if code, ok := recordedCommandExit(*details.Status, details.ExitCode); ok {
			if code != 0 {
				diagnosticf("cx: command exit code %d\n", code)
				return ctlExit(code)
			}
			return nil
		}
	}
	// A failed precondition prevents process creation, so there is no child
	// exit code. Preserve that fact and return the failed job’s exit status.
	if details.Status != nil && *details.Status == "failed" && (details.WindowsElevated != nil || details.WindowsElevationError != "") {
		if err := details.checkRequiredCapability(); err != nil {
			diagnosticf("cx: %s\n", err)
			return ctlExit(1)
		}
	}
	return resultUnavailable("command exit code unavailable for the selected result")
}

func readResultReads(dir string, number int64) (turnReads, *string) {
	missing := turnReads{Turn: number, Status: "unavailable"}
	path, err := filepath.Abs(filepath.Join(dir, readsFilename))
	if err != nil {
		return missing, nil
	}
	var reads turnReads
	if err := readJSON(path, &reads); err != nil || reads.Turn != number || reads.Paths == nil ||
		slices.ContainsFunc(reads.Paths, func(p readObservation) bool {
			return p.Path == "" || p.Source != "structured" && p.Source != "parsed"
		}) {
		return missing, nil
	}
	reads.Status = "available"
	return reads, &path
}

func displayResultReads(out io.Writer, dir string) error {
	var meta turnResult
	if err := readJSON(filepath.Join(dir, "result.json"), &meta); err != nil {
		return err
	}
	reads, _ := readResultReads(dir, meta.Turn)
	return json.NewEncoder(out).Encode(reads)
}
