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
	"strconv"
	"strings"
	"time"
)

// The node owns these immutable receipts. Replay derives the held claims from
// the job's declared modules without changing its baseline or write scope.
type integrationTarget struct {
	Revision string   `json:"revision,omitempty"`
	Tree     string   `json:"tree,omitempty"`
	Modules  []string `json:"modules"`
	Turn     int64    `json:"turn"`
}

type integrationReceipt struct {
	integrationTarget
	Action   string    `json:"action"`
	Job      string    `json:"job"`
	RunID    string    `json:"run_id"`
	TurnID   string    `json:"turn_id"`
	Override string    `json:"module_override,omitempty"`
	Time     time.Time `json:"time"`
}

func (t integrationTarget) validate() error {
	if t.Turn < 1 || len(t.Modules) == 0 || (t.Revision == "") == (t.Tree == "") || !snapOID(t.Revision+t.Tree) {
		return errors.New("supply --turn N, at least one --module, and one full hexadecimal --revision or --tree (40 or 64 digits)")
	}
	return nil
}

type claimHistory []integrationReceipt

func readClaimHistory(dir, run string) (claimHistory, error) {
	base := filepath.Join(dir, "module-handoffs")
	entries, err := os.ReadDir(base)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var history claimHistory
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".json") {
			continue // unpublished candidate
		}
		var r integrationReceipt
		if err := readJSON(filepath.Join(base, entry.Name()), &r); err != nil {
			return nil, err
		}
		if entry.Name() != receiptFilename(len(history)) || r.RunID != run || (r.Action != "integrated" && r.Action != "reacquired") {
			return nil, errors.New("invalid module handoff history")
		}
		history = append(history, r)
	}
	return history, nil
}

func receiptFilename(index int) string { return fmt.Sprintf("%020d.json", index+1) }

func (h claimHistory) released() []string {
	var names []string
	for _, r := range h {
		if r.Action == "reacquired" {
			names = nil
		} else {
			names = append(names, r.Modules...)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

func (h claimHistory) append(dir string, r integrationReceipt) error {
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return publishImmutable(filepath.Join(dir, "module-handoffs", receiptFilename(len(h))), data, dir)
}

func ctlIntegrate(ctx context.Context, h endpoint, id string, o ctlOptions) error {
	var t integrationTarget
	if o.turn != "" || len(o.modules) != 0 || o.revision != "" || o.tree != "" {
		n, _ := strconv.ParseInt(o.turn, 10, 64)
		t = integrationTarget{Revision: strings.ToLower(o.revision), Tree: strings.ToLower(o.tree), Modules: o.modules, Turn: n}
		if err := t.validate(); err != nil {
			return ctlUsage("integrate", err)
		}
	}
	info, err := getJobClaimInfo(ctx, h, id)
	if err != nil {
		return err
	}
	if o.runID != "" && o.runID != info.RunID {
		return errJobReplaced
	}
	raw, err := json.Marshal(t)
	if err != nil {
		return err
	}
	r, err := h.call(ctx, 30*time.Second, "integrate-job", id, info.wire(), string(raw))
	if err != nil {
		return err
	}
	return r.output()
}

func nodeIntegrate(ctx context.Context, args []string) error {
	if len(args) != 3 {
		return errors.New("invalid integration request")
	}
	var info jobClaimInfo
	var t integrationTarget
	if err := json.Unmarshal([]byte(args[1]), &info); err != nil {
		return err
	}
	if err := json.Unmarshal([]byte(args[2]), &t); err != nil {
		return err
	}
	root, err := stateRoot()
	if err != nil {
		return err
	}
	id := args[0]
	dir, err := jobDir(root, id)
	if err != nil {
		return err
	}
	// Share the operation lock with workspace refresh/worker handoff and the
	// inbox lock with publication and follow-up admission.
	op, err := jobOperationLock(ctx, root, id)
	if err != nil {
		return err
	}
	defer closeBestEffort(op)
	lock, s, err := lockJobMailbox(ctx, dir, "inbox", jobIdentity{run: info.RunID, key: info.Directory})
	if err != nil {
		return err
	}
	defer closeBestEffort(lock)
	history, err := readClaimHistory(dir, s.RunID)
	if err != nil {
		return err
	}
	if t.Turn == 0 && t.Revision == "" && t.Tree == "" && len(t.Modules) == 0 {
		if history == nil {
			history = claimHistory{}
		}
		return json.NewEncoder(os.Stdout).Encode(history)
	}
	if err = t.validate(); err != nil {
		return err
	}
	slices.Sort(t.Modules)
	t.Modules = slices.Compact(t.Modules)
	for _, r := range history {
		if r.Action == "integrated" && r.Turn == t.Turn && r.Revision == t.Revision && r.Tree == t.Tree && slices.Equal(r.Modules, t.Modules) {
			if err = syncJobTree(filepath.Join(dir, "module-handoffs"), dir); err != nil {
				return err
			}
			return json.NewEncoder(os.Stdout).Encode(r)
		}
	}
	if s.Project == "" {
		return errors.New("module handoff requires a PROJECT/JOB registration")
	}
	if !s.ModuleHandoff && !s.final && !isTerminal(s.State) {
		return errors.New("this runner does not support module handoff; restart the job with an updated runner")
	}
	// A runner can start its own continuation without an inbox message.
	// Never wait for it while holding the operation and mailbox locks.
	start, err := lockPath(filepath.Join(dir, moduleTurnLock), os.O_CREATE)
	if err != nil {
		return err
	}
	if start == nil {
		return errors.New("job is starting a turn; wait for it before integrating")
	}
	defer closeBestEffort(start)
	if err = info.check(dir, s); err != nil {
		return err
	}
	if err = checkIntegrationTurn(s, t.Turn); err != nil {
		return err
	}
	if info.ClaimVersion != len(history) || info.TurnID != s.LastCompleted {
		return errors.New("job changed during integration; retry the command")
	}
	work, err := workDir(dir, s)
	if err != nil {
		return err
	}
	dest := filepath.Join(work, "result", fmt.Sprintf("turn-%d", t.Turn))
	if err = validateResultTurn(dest, observedResult{Number: t.Turn, TurnID: s.LastCompleted}); os.IsNotExist(err) {
		return unsealedTurn(t.Turn, s)
	} else if err != nil {
		return err
	}
	c, _, err := readClaimConfig(dir, work, s.RunID)
	if err != nil {
		return err
	}
	released := history.released()
	for _, name := range t.Modules {
		if c.Work == nil || !c.Work.writableClaim() || !slices.Contains(c.Work.Modules, name) || slices.Contains(released, name) {
			return fmt.Errorf("module %q must be declared by this job and currently held", name)
		}
	}
	in, err := scanInbox(dir)
	if err != nil {
		return err
	}
	if err = integrationInboxIdle(ctx, dir, s, in); err != nil {
		return err
	}
	// A runner may have consumed a message between the initial status read
	// and the scan of its acknowledgements.
	if err = loadJobStatusInto(dir, &s); err != nil {
		return err
	}
	if s.RunID != info.RunID || s.LastCompleted != info.TurnID {
		return errors.New("job left the selected idle turn during integration")
	}
	if err = checkIntegrationTurn(s, t.Turn); err != nil {
		return err
	}
	r := integrationReceipt{integrationTarget: t, Job: id, Action: "integrated", RunID: s.RunID, TurnID: s.LastCompleted, Time: time.Now().UTC()}
	if err = history.append(dir, r); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(r)
}

func checkIntegrationTurn(s status, turn int64) error {
	switch {
	case s.final || isTerminal(s.State):
		return fmt.Errorf("job is %s and no longer holds module claims", s.State)
	case s.State != "waiting" || resultInProgress(s):
		return fmt.Errorf("job is busy (status %s, turn status %s); wait for it to become idle before integrating", s.State, s.TurnStatus)
	case turn < s.Finished:
		return fmt.Errorf("turn %d is no longer the latest completed turn (turn %d)", turn, s.Finished)
	case turn > s.Finished || !readyResult(s):
		return unsealedTurn(turn, s)
	}
	return nil
}

// Reviews and raw turn/start calls can return before their work finishes,
// including on a thread whose activity does not update the main job status.
func integrationInboxIdle(ctx context.Context, dir string, s status, in *inboxState) error {
	type engineTurn struct{ thread, turn string }
	pending := make(map[engineTurn]bool)
	for _, record := range in.queue {
		if _, acked := in.acks[record.Seq]; !acked && (record.Kind == "msg" || record.Kind == "rpc" || record.Kind == refreshKind || record.Kind == "close") {
			return errors.New("job has a pending operation; wait for it before integrating")
		}
		if record.Kind != "rpc" {
			continue
		}
		var e envelope
		if err := json.Unmarshal(record.Value, &e); err != nil {
			return err
		}
		if e.Kind != "call" || (e.Method != "turn/start" && e.Method != "review/start" && e.Method != detachedReview) {
			continue
		}
		receipt := in.receipts[record.ID]
		if receipt.Generation != s.Generation || receipt.Status == "error" {
			continue
		}
		if receipt.Status == "uncertain" {
			return errors.New("engine turn start is uncertain; resolve the runner generation before integrating")
		}
		if receipt.Status != "completed" {
			continue
		}
		var result struct {
			ReviewThreadID string
			Turn           struct{ ID string }
		}
		if err := json.Unmarshal(receipt.Answer, &result); err != nil {
			return err
		}
		thread := result.ReviewThreadID
		if thread == "" {
			var params struct{ ThreadID string }
			if err := json.Unmarshal(e.Params, &params); err != nil {
				return err
			}
			thread = params.ThreadID
		}
		if thread == "" || result.Turn.ID == "" {
			return errors.New("engine turn start has no identity; cannot confirm idle")
		}
		pending[engineTurn{thread, result.Turn.ID}] = true
	}
	if len(pending) == 0 {
		return nil
	}
	f, err := openJobFile(filepath.Join(dir, "events.jsonl"), jobFileRead)
	if err != nil {
		return err
	}
	defer closeBestEffort(f)
	r := bufio.NewReader(f)
	for len(pending) != 0 {
		if err = ctx.Err(); err != nil {
			return err
		}
		line, readErr := r.ReadBytes('\n')
		if readErr == io.EOF {
			return errors.New("an engine turn or review has no completion event; wait before integrating")
		}
		if readErr != nil {
			return readErr
		}
		var ev struct {
			Method string
			Params struct {
				ThreadID string
				Turn     struct{ ID string }
			}
		}
		if err = json.Unmarshal(line, &ev); err != nil {
			return err
		}
		if ev.Method == "turn/completed" {
			delete(pending, engineTurn{ev.Params.ThreadID, ev.Params.Turn.ID})
		}
	}
	return nil
}

const moduleTurnLock = "module-turn.lock"

var errClaimsReleased = errors.New("module claims were released; use cx resume JOB to reacquire them")

// Reacquisition requires the inbox lock and a controller check of this exact
// release and effective baseline. Runner callers only test the current state.
func requireModuleClaims(dir string, s status, binding ...jobClaimInfo) error {
	h, err := readClaimHistory(dir, s.RunID)
	if err != nil {
		return err
	}
	names := h.released()
	if len(names) == 0 {
		return nil
	}
	if len(binding) == 0 || !binding[0].Reacquire || binding[0].ClaimVersion != len(h) {
		return errClaimsReleased
	}
	if err := binding[0].check(dir, s); err != nil {
		return err
	}
	r := integrationReceipt{integrationTarget: integrationTarget{Turn: s.Finished, Modules: names}, Action: "reacquired", Job: s.Project + "/" + s.Job, RunID: s.RunID, TurnID: s.LastCompleted, Time: time.Now().UTC(), Override: binding[0].Override}
	return h.append(dir, r)
}

func holdRestartClaims(ctx context.Context, dir string, identity jobIdentity, binding ...jobClaimInfo) error {
	lock, s, err := lockJobMailbox(ctx, dir, "inbox", identity)
	if err != nil {
		return err
	}
	defer closeBestEffort(lock)
	return requireModuleClaims(dir, s, binding...)
}
