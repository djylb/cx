package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/djylb/timeshim"
)

type envelope struct {
	Kind       string          `json:"kind"`
	Method     string          `json:"method,omitempty"`
	Params     json.RawMessage `json:"params,omitempty"`
	Request    json.RawMessage `json:"request_id,omitempty"`
	Question   string          `json:"question_id,omitempty"`
	Result     json.RawMessage `json:"result,omitempty"`
	Error      json.RawMessage `json:"error,omitempty"`
	Version    int             `json:"version"`
	Generation uint64          `json:"generation,omitempty"`
}
type rpcReceipt struct {
	Error      *rpcError       `json:"error,omitempty"`
	Op         string          `json:"op_id"`
	State      string          `json:"status"`
	Result     json.RawMessage `json:"result,omitempty"`
	Generation uint64          `json:"generation"`
}

// receiptRecord is the state-log payload. rpcReceipt preserves the CLI
// response fields used by controllers.
type receiptRecord struct {
	Error      *rpcError       `json:"error,omitempty"`
	AgentReply *agentReply     `json:"agent_reply,omitempty"`
	Op         string          `json:"op"`
	Status     string          `json:"status"`
	Answer     json.RawMessage `json:"answer,omitempty"`
	Generation uint64          `json:"generation"`
}

type agentReply struct {
	Request string          `json:"request"`
	Answer  json.RawMessage `json:"answer"`
	Error   json.RawMessage `json:"error"`
}

func (r *runner) commitReceipt(receipt receiptRecord) error {
	if err := r.stateLog.Append("receipt", receipt); err != nil {
		return err
	}
	r.inbox.applyReceipt(receipt)
	return nil
}

func (r *runner) recoverRPC() error {
	if err := r.refreshInbox(); err != nil {
		return err
	}
	if claim, ok := r.inbox.claims[0]; ok {
		if err := r.commitReceipt(uncertainReceipt(claim)); err != nil {
			return err
		}
	}
	for _, record := range r.inbox.queue {
		if record.Kind != "rpc" {
			continue
		}
		claim, claimed := r.inbox.claims[record.Seq]
		receipt, done := r.inbox.receipts[record.ID]
		if !claimed && !done {
			continue
		}
		if !done {
			receipt = uncertainReceipt(claim)
			if err := r.commitReceipt(receipt); err != nil {
				return err
			}
		}
		if err := r.ackInbox(record, receipt.inboxResult()); err != nil {
			return err
		}
	}
	return nil
}

func uncertainReceipt(claim inboxClaim) receiptRecord {
	return receiptRecord{Op: claim.ID, Generation: claim.Generation, Status: "uncertain",
		Error: &rpcError{Code: -32002, Message: "connection ended before receipt"}}
}

func (receipt receiptRecord) inboxResult() string {
	if receipt.Status == "uncertain" {
		return "uncertain"
	}
	return "delivered"
}

// Nested calls may pump replies, but never start another client call.
func (r *runner) rpcFiles(repliesOnly bool) error {
	if err := r.refreshInbox(); err != nil {
		return err
	}
	for _, record := range r.inbox.queue {
		if record.Kind != "rpc" {
			continue
		}
		if _, claimed := r.inbox.claims[record.Seq]; claimed {
			continue
		}
		if receipt, done := r.inbox.receipts[record.ID]; done {
			return r.ackInbox(record, receipt.inboxResult())
		}
		var env envelope
		parseErr := json.Unmarshal(record.Value, &env)
		if repliesOnly && env.Kind != "reply" {
			continue
		}
		if err := r.claimInbox(record, "deliver"); err != nil {
			return err
		}
		receipt, transportErr, err := r.finishRPC(record.ID, env, parseErr)
		if err != nil {
			return err
		}
		return errors.Join(transportErr, r.ackInbox(record, receipt.inboxResult()))
	}
	return nil
}

// finishRPC returns a committed receipt when receiptErr is nil. A separate transport
// error lets the caller acknowledge the receipt before handling a disconnect.
func (r *runner) finishRPC(id string, env envelope, parseErr error) (receipt receiptRecord, transportErr, receiptErr error) {
	receipt = receiptRecord{Op: id, Generation: r.s.Generation, Status: "completed"}
	if parseErr == nil {
		receipt.Answer, parseErr = r.executeRPC(id, env, &receipt.AgentReply)
	}
	if parseErr == nil && env.Kind == "call" && env.Method == startCompaction {
		receipt.Status = "accepted"
	}
	if len(receipt.Answer) != 0 {
		filtered, err := r.c.secret.jsonOutput(receipt.Answer)
		if err != nil {
			return receiptRecord{}, nil, err
		}
		receipt.Answer = filtered
	}
	if parseErr != nil {
		receipt.AgentReply = nil
		receipt.Status = "error"
		if remote, ok := errors.AsType[*rpcError](parseErr); ok {
			receipt.Error = remote
		} else {
			receipt.Error = &rpcError{Code: -32000, Message: parseErr.Error()}
		}
		if errors.Is(parseErr, errServerClosed) || errors.Is(parseErr, errRPCUncertain) || r.ctx.Err() != nil {
			receipt.Status = "uncertain"
		}
	}
	if err := r.commitReceipt(receipt); err != nil {
		return receiptRecord{}, nil, err
	}
	if errors.Is(parseErr, errServerClosed) {
		return receipt, parseErr, nil
	}
	return receipt, nil, nil
}

const detachedReview = "cxrun/reviewDetached"
const startCompaction = "thread/compact/start"
const threadSettingsUpdate = "thread/settings/update"
const turnSettingsUpdate = "turn/settings/update"

var errRPCUncertain = errors.New("RPC outcome uncertain")

// The request can be accepted before the app-server publishes the turn ID.
// This fence is specific to the current app-server process.
type pendingCompaction struct {
	since      time.Time
	op         string
	beforeTurn string
	turn       string
}

// The association is committed before a reconnect can interpret an untyped
// history turn. ContextCompaction items can also occur in ordinary work turns.
func (r *runner) compactionEvent(method string, e event) (bool, error) {
	c := r.compaction
	switch method {
	case "turn/started":
		id := e.Turn.ID
		if slices.Contains(r.s.CompactTurns, id) {
			return true, nil
		}
		if c == nil || c.op == "" || c.turn != "" || id == "" || id == c.beforeTurn || id == r.s.LastCompleted {
			return false, nil
		}
		c.turn = id
		r.s.CompactTurns = append(r.s.CompactTurns, id)
		return true, r.save()
	case "turn/completed":
		if !slices.Contains(r.s.CompactTurns, e.Turn.ID) {
			return false, nil
		}
		if f := r.turnFailure; f != nil && f.id == e.Turn.ID {
			r.turnFailure = nil
			e.Turn.Error = f.failure
		}
		outcome := e.Turn.Status
		if e.Turn.Error != nil && outcome != "interrupted" {
			outcome = "failed"
		}
		return true, r.finishCompaction(e.Turn.ID, outcome)
	case "error":
		// The normal error grace period still applies to the active compaction.
		return slices.Contains(r.s.CompactTurns, e.TurnID) && (c == nil || c.turn != e.TurnID), nil
	default:
		return e.TurnID != "" && slices.Contains(r.s.CompactTurns, e.TurnID), nil
	}
}

func (r *runner) finishCompaction(id, outcome string) error {
	c := r.compaction
	if c == nil || c.turn != id {
		return nil
	}
	r.compaction = nil
	r.idleSince = timeshim.Or(r.clock).Now()
	return r.writeProgress("compact/completed", c.op+" "+id+" "+outcome)
}

func compactSteerRejection(e *rpcError) bool {
	if e.Code != -32600 {
		return false
	}
	if len(e.Data) == 0 || bytes.Equal(e.Data, []byte("null")) {
		return e.Message == "cannot steer a compact turn"
	}
	var data struct {
		CodexErrorInfo struct {
			ActiveTurnNotSteerable struct{ TurnKind string }
		}
	}
	return json.Unmarshal(e.Data, &data) == nil && data.CodexErrorInfo.ActiveTurnNotSteerable.TurnKind == "compact"
}

func (r *runner) executeRPC(id string, e envelope, reply **agentReply) (json.RawMessage, error) {
	if !r.c.driver().capabilities().RPC && !e.agentAskReply() {
		return nil, fmt.Errorf("engine RPC not supported by engine %s", r.c.Engine)
	}
	// An installed node can publish to a runner that survived an upgrade.
	if e.Version != 1 {
		return nil, errors.New("unsupported envelope version")
	}
	switch e.Kind {
	case "reply":
		if e.Generation != r.s.Generation {
			return nil, errors.New("stale connection generation")
		}
		if (e.Result == nil) == (e.Error == nil) {
			return nil, errors.New("reply requires exactly one result or error")
		}
		for _, a := range r.s.Approvals {
			if bytes.Equal(a.ID, e.Request) && timeshim.Or(r.clock).Now().Before(a.Deadline) {
				if a.Method == agentAsk {
					var request string
					if err := json.Unmarshal(a.ID, &request); err != nil {
						return nil, err
					}
					*reply = &agentReply{Request: request, Answer: e.Result, Error: e.Error}
					return json.RawMessage("null"), r.removeApproval(a.ID)
				}
				p := fields{"id": a.ID}
				if e.Error != nil {
					p["error"] = e.Error
				} else {
					p["result"] = e.Result
				}
				if err := r.srv.send(p); err != nil {
					return nil, err
				}
				return json.RawMessage("null"), r.removeApproval(a.ID)
			}
		}
		return nil, errors.New("request already resolved or expired")
	case "call":
		if r.s.ModuleHandoff && !readOnlyClaimRPC(e.Method) {
			if err := requireModuleClaims(r.dir, r.s); err != nil {
				return nil, err
			}
		}
		if e.Method == "" {
			return nil, errors.New("missing RPC method")
		}
		var target struct{ ThreadID string }
		_ = json.Unmarshal(e.Params, &target)
		var compact *pendingCompaction
		var after int64
		if e.Method == startCompaction && target.ThreadID != "" && target.ThreadID == r.s.Thread {
			if r.compaction != nil {
				return nil, errors.New("thread compaction already pending")
			}
			fi, err := r.events.Stat()
			if err != nil {
				return nil, err
			}
			after = fi.Size()
			compact = &pendingCompaction{op: id, beforeTurn: r.s.Turn, since: timeshim.Or(r.clock).Now()}
			r.compaction = compact
		}
		var result json.RawMessage
		method := e.Method
		if method == detachedReview {
			var params map[string]json.RawMessage
			if err := json.Unmarshal(e.Params, &params); err != nil || params["target"] == nil {
				return nil, errors.New("detached review requires a target")
			}
			var child struct{ Thread struct{ ID string } }
			threadParams, paramsErr := r.codexThreadParams()
			if paramsErr != nil {
				return nil, paramsErr
			}
			if err := r.call("thread/start", threadParams, &child); err != nil {
				return nil, err
			}
			if child.Thread.ID == "" {
				return nil, fmt.Errorf("%w: thread/start omitted id", errRPCUncertain)
			}
			r.s.ReviewThread, r.s.ReviewTurn = child.Thread.ID, ""
			if err := r.save(); err != nil {
				return nil, errors.Join(errRPCUncertain, err)
			}
			params["threadId"], _ = json.Marshal(child.Thread.ID)
			params["delivery"] = json.RawMessage(`"inline"`)
			e.Params, _ = json.Marshal(params)
			method = "review/start"
		}
		if err := r.call(method, e.Params, &result); err != nil {
			if compact != nil && r.compaction == compact {
				if _, rejected := errors.AsType[*rpcError](err); rejected {
					r.compaction = nil
				}
			}
			return nil, explainSettingsError(method, err)
		}
		switch method {
		case threadSettingsUpdate:
			if target.ThreadID == r.s.Thread {
				if err := r.adoptThreadSettings(e.Params); err != nil {
					return result, errors.Join(errRPCUncertain, err)
				}
			}
		case "thread/revert":
			if target.ThreadID == r.s.Thread {
				if err := r.refreshHistory(); err != nil {
					return result, fmt.Errorf("%w: revert accepted, history refresh: %w", errRPCUncertain, err)
				}
			}
		case "review/start":
			var review struct {
				ReviewThreadID string
				Turn           turn
			}
			if err := json.Unmarshal(result, &review); err != nil {
				return result, err
			}
			r.s.ReviewThread = review.ReviewThreadID
			r.s.ReviewTurn = review.Turn.ID
		case startCompaction:
			if compact != nil {
				r.s.CompactOp = id
				r.s.CompactAfter = after
			}
		}
		if err := r.save(); err != nil {
			return result, errors.Join(errRPCUncertain, err)
		}
		return result, nil
	default:
		return nil, errors.New("unknown envelope kind")
	}
}

// adoptThreadSettings records an accepted model or effort change in the job
// config. Every later turn/start and resume sends the config's values, so
// without this the next turn would put the submitted settings back.
func (r *runner) adoptThreadSettings(params json.RawMessage) error {
	var changed modelOptions
	if err := json.Unmarshal(params, &changed); err != nil {
		return err
	}
	if changed.empty() {
		return nil
	}
	if changed.Model != "" {
		r.c.Model = changed.Model
	}
	if changed.Effort != "" {
		r.c.Effort = changed.Effort
	}
	return r.stateLog.Append("config", r.c)
}

// explainSettingsError adds the working alternative when Codex refuses to
// change a running turn because its experimental feature is off.
func explainSettingsError(method string, err error) error {
	remote, ok := errors.AsType[*rpcError](err)
	if !ok || method != turnSettingsUpdate || !strings.Contains(remote.Message, "step_model_switching") {
		return err
	}
	explained := *remote
	explained.Message += "; this Codex feature is off by default. Use --scope thread to change every later turn, and cx interrupt first if the running turn should not finish with the old settings"
	return &explained
}

func (r *runner) refreshHistory() error {
	latest, err := r.latestWorkTurn()
	if err != nil {
		return err
	}
	r.lastText, r.lastReportKind = "", ""
	if latest.ID != "" {
		return r.finish(latest)
	}
	r.clearCurrentTurn()
	return nil
}

func (r *runner) latestWorkTurn() (turn, error) {
	params := fields{"threadId": r.s.Thread, "sortDirection": "desc", "limit": 1, "itemsView": "full"}
	// Only known compact turns can consume an extra page.
	for range len(r.s.CompactTurns) + 1 {
		var page struct {
			Data       []turn
			NextCursor string
		}
		if err := r.call("thread/turns/list", params, &page); err != nil {
			return turn{}, err
		}
		for _, t := range page.Data {
			if !slices.Contains(r.s.CompactTurns, t.ID) {
				return t, nil
			}
		}
		if page.NextCursor == "" {
			return turn{}, nil
		}
		params["cursor"] = page.NextCursor
	}
	return turn{}, errors.New("codex history did not advance past compact turns")
}

func (r *runner) clearCurrentTurn() {
	r.s.Turn = ""
	r.s.LastCompleted = ""
	r.s.CompletedStatus = ""
	r.s.CompletedRateLimited = false
	r.s.CompletedRetryable = false
	r.s.CompletedResetAt = nil
	r.s.TurnStatus = ""
	r.s.InputKind = ""
	r.s.turnSummary = turnSummary{}
	r.deriveState()
	r.idleSince = timeshim.Or(r.clock).Now()
}

func (r *runner) hasUncertainRevert() bool {
	inbox := filepath.Join(r.dir, "inbox")
	for id, receipt := range r.inbox.receipts {
		if receipt.Status != "uncertain" {
			continue
		}
		frame, err := findMailboxID(inbox, filepath.Join(inbox, ".ids", snapSum([]byte(id))), id)
		var env envelope
		if err == nil && frame.Kind == "rpc" && json.Unmarshal(frame.Value, &env) == nil && env.Method == "thread/revert" {
			var target struct{ ThreadID string }
			if json.Unmarshal(env.Params, &target) == nil && target.ThreadID == r.s.Thread {
				return true
			}
		}
	}
	return false
}

const initialForkOp = "initial-fork"

// Registration holds the source thread. The child owns the call and its receipt,
// so reconnecting after a lost response cannot create a second fork.
func (r *runner) fork(params fields, dst any) error {
	raw, err := json.Marshal(params)
	if err != nil {
		return err
	}
	return r.forkOnce(dst, func() (receiptRecord, error) {
		e := envelope{Version: 1, Kind: "call", Method: "thread/fork", Params: raw}
		receipt, transportErr, err := r.finishRPC(initialForkOp, e, nil)
		if err != nil {
			return receiptRecord{}, err
		}
		return receipt, transportErr
	})
}

// forkOnce performs a job's initial fork at most once. The claim and receipt in the state
// log keep a restarted runner from forking again; a fork cut short becomes uncertain.
func (r *runner) forkOnce(dst any, perform func() (receiptRecord, error)) error {
	if err := r.refreshInbox(); err != nil {
		return err
	}
	receipt, ok := r.inbox.receipts[initialForkOp]
	if !ok {
		if err := r.claimInbox(stateRecord{ID: initialForkOp}, "deliver"); err != nil {
			return err
		}
		var err error
		if receipt, err = perform(); err != nil {
			return err
		}
	}
	if receipt.Error != nil {
		return receipt.Error
	}
	return json.Unmarshal(receipt.Answer, dst)
}

// localForkReceipt commits the receipt of an initial fork the runner performed itself.
func (r *runner) localForkReceipt(answer json.RawMessage, forkErr error) (receiptRecord, error) {
	receipt := receiptRecord{Op: initialForkOp, Generation: r.s.Generation, Status: "completed", Answer: answer}
	if forkErr != nil {
		receipt.Answer = nil
		receipt.Status = "error"
		receipt.Error = &rpcError{Code: -32000, Message: r.c.secret.text(forkErr.Error())}
		if r.ctx.Err() != nil {
			receipt.Status = "uncertain"
		}
	}
	return receipt, r.commitReceipt(receipt)
}
