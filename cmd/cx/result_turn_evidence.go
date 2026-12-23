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
	"strconv"
	"strings"
	"time"

	"github.com/djylb/timeshim"
)

type turnEndReason struct {
	Kind  string `json:"kind"`
	Limit string `json:"limit"`
}

// A detailed archive can predate the JSON projection. Its progress log is
// already restricted to this turn when the node retained its completion.
// Even an older unbounded log supplies evidence only for the exact turn ID.
func readResultTurnLog(path, turnID string) (string, *turnEndReason) {
	f, err := openJobFile(path, jobFileRead)
	if err != nil {
		return "", nil
	}
	defer closeBestEffort(f)
	var reason *turnEndReason
	r := bufio.NewScanner(f)
	for r.Scan() {
		kind, detail := progressRecord(r.Text())
		switch kind {
		case "failed":
			if limit, ok := strings.CutPrefix(detail, "turn "+turnID+" exceeded "); ok {
				limit, _, _ = strings.Cut(limit, " ")
				if duration, err := time.ParseDuration(limit); err == nil && duration > 0 {
					reason = &turnEndReason{Kind: "turn_timeout", Limit: limit}
				}
			}
		case "turn/completed":
			id, rest, _ := strings.Cut(detail, " ")
			if id == turnID {
				outcome, _, _ := strings.Cut(rest, " ")
				return outcome, reason
			}
		}
	}
	return "", nil
}

const reportKindFilename = "report-kind.json"

func agentReportKind(phase string) string {
	switch phase {
	case "commentary", "partial_answer":
		return "progress"
	case "final_answer":
		return "final"
	default:
		return "unknown"
	}
}

func (r *runner) rememberAgentMessage(i item) {
	r.lastText, r.lastReportKind = i.Text, agentReportKind(i.Phase)
	if strings.TrimSpace(i.Text) == "" {
		r.lastReportKind = ""
	}
}

func knownReportKind(kind string) bool { return kind == "progress" || kind == "final" }

func resultReportKind(dir string, m turnResult) string {
	if knownReportKind(m.ReportKind) {
		return m.ReportKind
	}
	var kind string
	if err := readJSON(filepath.Join(dir, reportKindFilename), &kind); err == nil && knownReportKind(kind) {
		return kind
	}
	return "unknown"
}

// Ask an upgraded node for evidence missing from a legacy detailed archive.
// This optional observation uses its own cache file and keeps both archive
// variants byte-stable, including byte offsets for incomplete transfers.
func collectResultReportKind(ctx context.Context, h endpoint, id, dest string, target observedResult) {
	var m turnResult
	if err := readJSON(filepath.Join(dest, "result.json"), &m); err != nil || m.ResultDetails == nil ||
		m.Engine != "codex" || m.Turn != target.Number || m.TurnID == "" || knownReportKind(resultReportKind(dest, m)) {
		return
	}
	report, err := readSharedFile(filepath.Join(dest, "last.md"))
	if err != nil || len(report) == 0 {
		return
	}
	bounded, cancel := timeshim.WithTimeout(ctx, timeshim.Or(contextClock(ctx)), 2*time.Second)
	defer cancel()
	response, err := h.callIdle(bounded, "collect report kind", "result-report-kind", id, target.RunID,
		strconv.FormatInt(target.Number, 10), m.TurnID, snapSum(report))
	if err != nil || response.code != 0 {
		return
	}
	var kind string
	if err := json.Unmarshal(response.data, &kind); err == nil && knownReportKind(kind) {
		_ = snapImmutable(filepath.Join(dest, reportKindFilename), response.data)
	}
}

func nodeResultReportKind(ctx context.Context, args []string) error {
	if len(args) != 5 || !snapHex(args[4], 64) {
		return errors.New("invalid result report kind request")
	}
	n, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil || n <= 0 || args[3] == "" {
		return errors.New("invalid result report kind target")
	}
	root, err := stateRoot()
	if err != nil {
		return err
	}
	dir, err := jobDir(root, args[0])
	if err != nil {
		return err
	}
	identity, s, _, err := captureJobIdentity(dir)
	if err != nil {
		return err
	}
	if identity.run != args[1] || n > s.Finished {
		return errJobReplaced
	}
	work, err := workDir(dir, s)
	if err != nil {
		return err
	}
	folder := filepath.Join(work, "result", fmt.Sprintf("turn-%d", n))
	var m turnResult
	if err = readJSON(filepath.Join(folder, "result.json"), &m); err != nil {
		return err
	}
	report, err := readSharedFile(filepath.Join(folder, "last.md"))
	if err != nil {
		return err
	}
	if m.Turn != n || m.TurnID != args[3] || snapSum(report) != args[4] {
		return errors.New("sealed result changed before reading report kind")
	}
	kind := m.ReportKind
	if !knownReportKind(kind) && s.Engine == "codex" && len(report) > 0 {
		kind = recordedMessageKind(ctx, dir, m.TurnID, string(report))
	}
	if err := identity.checkDir(dir); err != nil {
		return err
	}
	if !knownReportKind(kind) {
		kind = "unknown"
	}
	return json.NewEncoder(os.Stdout).Encode(kind)
}

func recordedMessageKind(ctx context.Context, dir, id, report string) string {
	f, err := openJobFile(filepath.Join(dir, "events.jsonl"), jobFileRead)
	if err != nil {
		return "unknown"
	}
	defer closeBestEffort(f)
	var kind string
	match := func(i item) bool {
		if i.Type != "agentMessage" || i.Text != report {
			return true
		}
		phase := agentReportKind(i.Phase)
		if kind != "" && kind != phase {
			return false
		}
		kind = phase
		return true
	}
	r := bufio.NewReader(f)
	for ctx.Err() == nil {
		line, err := r.ReadBytes('\n')
		if err == io.EOF {
			break
		}
		if err != nil {
			return "unknown"
		}
		var record struct {
			Method string
			Params json.RawMessage
		}
		if err := json.Unmarshal(line, &record); err != nil {
			return "unknown"
		}
		if record.Method != "item/completed" && record.Method != "turn/completed" {
			continue
		}
		var params struct {
			TurnID string
			Item   item
			Turn   turn
		}
		if err := json.Unmarshal(record.Params, &params); err != nil {
			return "unknown"
		}
		switch record.Method {
		case "item/completed":
			if params.TurnID == id && !match(params.Item) {
				return "unknown"
			}
		case "turn/completed":
			if params.Turn.ID == id {
				for _, i := range params.Turn.Items {
					if !match(i) {
						return "unknown"
					}
				}
			}
		}
	}
	if ctx.Err() != nil || kind == "" {
		return "unknown"
	}
	return kind
}
