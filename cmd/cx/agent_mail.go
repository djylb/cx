package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/djylb/timeshim"
)

const agentAsk = "agent_ask"

// agentAskReply reports an answer to a job-tool ask. cx delivers it itself, so it needs no
// engine RPC.
func (e envelope) agentAskReply() bool { return e.Kind == "reply" && e.Method == agentAsk }

const outboxSeenKind = "outbox_seen"
const outboxRequestKind = "outbox_request"

type pendingAgentAsk struct {
	Request    string `json:"request_id"`
	Generation uint64 `json:"generation"`
}

type agentMail struct {
	Acceptance     string          `json:"acceptance,omitempty"`
	Turn           int64           `json:"turn,omitempty"`
	ContextWarning *contextWarning `json:"context_warning,omitempty"`
	QuotaWarning   *quotaWarning   `json:"quota_warning,omitempty"`
	Deadline       *time.Time      `json:"deadline,omitempty"`
	Time           time.Time       `json:"time"`
	Type           string          `json:"type"`
	To             string          `json:"to"`
	Text           string          `json:"text,omitempty"`
	Question       string          `json:"question,omitempty"`
	Request        string          `json:"request_id,omitempty"`
	RunID          string          `json:"run_id"`
	Options        []string        `json:"options,omitempty"`
	Timeout        time.Duration   `json:"timeout_ns,omitempty"`
	Seq            uint64          `json:"seq"`
	Generation     uint64          `json:"generation"`
	Blocking       bool            `json:"blocking,omitempty"`
}

// contextWarningMail is advice attached to a turn that also reports its own
// completion. It stays readable in the outbox and the turn result but does not
// end a wait.
const contextWarningMail = "context_warning"

func appendMail(ctx context.Context, dir string, identity jobIdentity, operation string, m *agentMail) error {
	_, err := appendJobMailbox(ctx, dir, "outbox", &identity, stateRecord{Kind: m.Type, ID: operation},
		func(record *stateRecord, previous stateRecord, s status) error {
			if s.Engine == "cmd" {
				return errors.New("messaging requires an agent job")
			}
			if previous.Seq != 0 {
				var original agentMail
				if err := json.Unmarshal(previous.Value, &original); err != nil {
					return err
				}
				m.Seq, m.Time, m.Deadline = original.Seq, original.Time, original.Deadline
				m.Request, m.Generation, m.RunID = original.Request, original.Generation, original.RunID
			} else {
				m.Seq, m.Time = record.Seq, record.Time
				m.Generation, m.RunID = s.Generation, s.RunID
				if m.Type == "ask" {
					m.Request = fmt.Sprintf("ask-%d", m.Seq)
				}
				if m.Blocking {
					deadline := m.Time.Add(m.Timeout)
					m.Deadline = &deadline
				}
			}
			var err error
			// Outbox retries compare payload bytes. Preserve the existing field
			// order with timeout_ns first in the on-disk JSON.
			type mailFields agentMail
			wire := struct {
				Timeout *time.Duration `json:"timeout_ns,omitempty"`
				*mailFields
			}{mailFields: (*mailFields)(m)}
			if m.Timeout != 0 {
				wire.Timeout = &m.Timeout
			}
			record.Value, err = json.Marshal(wire)
			return err
		})
	return err
}

func openOutboxTail(dir string, from stateCursor) (*stateTail, error) {
	return openMailboxTail(filepath.Join(dir, "outbox"), from)
}

func readMail(dir string, since uint64, visit func(agentMail) error) error {
	tail, err := openOutboxTail(dir, stateCursor{})
	if err != nil {
		return err
	}
	defer closeBestEffort(tail)
	return readMailTail(tail, since, visit)
}

func readMailTail(tail *stateTail, since uint64, visit func(agentMail) error) error {
	records, err := tail.Next()
	if err != nil {
		return err
	}
	for _, record := range records {
		if record.Seq <= since {
			continue
		}
		var m agentMail
		if err := json.Unmarshal(record.Value, &m); err != nil {
			return fmt.Errorf("%w: invalid outbox record %d: %w", errLogDamage, record.Seq, err)
		}
		if m.Seq != record.Seq || m.Type != record.Kind {
			return fmt.Errorf("%w: invalid outbox record %d", errLogDamage, record.Seq)
		}
		if err := visit(m); err != nil {
			return err
		}
	}
	return nil
}

func nonblockingAsk(dir, run, request string, generation uint64) (string, error) {
	if strings.HasPrefix(request, `"`) {
		var decoded string
		if json.Unmarshal([]byte(request), &decoded) != nil {
			return "", nil
		}
		request = decoded
	}
	number, ok := strings.CutPrefix(request, "ask-")
	if !ok {
		return "", nil
	}
	seq, err := strconv.ParseUint(number, 10, 64)
	if err != nil || seq == 0 {
		return "", nil
	}
	var matched string
	err = readMail(dir, seq-1, func(m agentMail) error {
		if m.Seq == seq && m.Type == "ask" && m.RunID == run && !m.Blocking && m.Request == request {
			if generation != 0 && generation != m.Generation {
				return fmt.Errorf("--generation %d does not match outbox generation %d for request %s", generation, m.Generation, m.Request)
			}
			matched = m.Request
		}
		return nil
	})
	return matched, err
}

func (r *runner) pollAgentMail() error {
	if r.inbox == nil {
		if err := r.refreshInbox(); err != nil {
			return err
		}
	}
	in := r.inbox
	if in.outboxTail == nil {
		tail, err := openOutboxTail(r.dir, in.outbox)
		if err != nil {
			return err
		}
		in.outboxTail = tail
	}
	var arrived []agentMail
	if err := readMailTail(in.outboxTail, in.outbox.Seq, func(m agentMail) error {
		if m.RunID != r.s.RunID {
			return errJobReplaced
		}
		arrived = append(arrived, m)
		return nil
	}); err != nil || len(arrived) == 0 {
		return err
	}
	at := in.outboxTail.Cursor()
	// The checkpoint can outlive the current owner. Persist the source
	// frames before publishing a durable state that can skip them.
	if err := syncMailboxPrefix(filepath.Join(r.dir, "outbox"), in.outbox, at); err != nil {
		return err
	}
	for _, m := range arrived {
		if m.Blocking && !in.answered[m.Request] {
			ask := pendingAgentAsk{Request: m.Request, Generation: m.Generation}
			if err := r.stateLog.Append(outboxRequestKind, ask); err != nil {
				return err
			}
			in.pendingAsks[m.Request] = ask
			if m.Generation == r.s.Generation && m.Deadline != nil && timeshim.Or(r.clock).Now().Before(*m.Deadline) {
				id, _ := json.Marshal(m.Request)
				r.s.Approvals = append(r.s.Approvals, approval{Generation: m.Generation, ID: id, Method: agentAsk, Summary: m.Question, Requested: m.Time, Deadline: *m.Deadline})
				r.deriveState()
			}
		}
		if err := r.note("agent/"+m.Type, fmt.Sprintf("seq=%d %s", m.Seq, brief(m.Question))); err != nil {
			return err
		}
		if err := r.save(); err != nil {
			return err
		}
	}
	if err := r.stateLog.Append(outboxSeenKind, at); err != nil {
		return err
	}
	in.outbox = at
	return nil
}

func waitAgentAnswer(ctx context.Context, dir string, identity jobIdentity, request string) (fields, error) {
	receipt, err := waitReceipt(ctx, dir, identity, func(record receiptRecord) bool {
		return record.AgentReply != nil && record.AgentReply.Request == request
	})
	if err != nil {
		return nil, err
	}
	return fields{"answer": receipt.AgentReply.Answer, "error": receipt.AgentReply.Error}, nil
}

// Commit the whole read before returning any bodies. The runner uses this
// same lock to claim a message for the engine or withdraw queued input.
func agentInbox(ctx context.Context, dir string, identity jobIdentity) (fields, error) {
	lock, s, err := lockJobMailbox(ctx, dir, "inbox", identity)
	if err != nil {
		return nil, err
	}
	defer closeBestEffort(lock)
	messages := fields{}
	if s.final || s.TurnStatus != "inProgress" {
		return messages, nil
	}
	in, err := scanInbox(dir)
	if err != nil {
		return nil, err
	}
	var acks []inboxAck
	for _, record := range in.queue {
		if record.Kind != "msg" || in.first[record.ID] != record.Seq {
			continue
		}
		if err = in.checkInboxIdentity(record); err != nil {
			return nil, err
		}
		_, acked := in.acks[record.Seq]
		_, claimed := in.claims[record.Seq]
		if acked || claimed {
			continue
		}
		var msg inboxMessage
		if err = json.Unmarshal(record.Value, &msg); err != nil {
			return nil, err
		}
		if len(msg.Input) > 0 {
			body, marshalErr := json.Marshal(msg.Input)
			if marshalErr != nil {
				return nil, marshalErr
			}
			msg.Text = string(body)
		}
		if msg.InReplyTo == "" {
			messages[record.ID] = msg.Text
		} else {
			messages[record.ID] = fields{"text": msg.Text, "in_reply_to": msg.InReplyTo}
		}
		acks = append(acks, inboxAck{Seq: record.Seq, ID: record.ID, Result: agentReadResult})
	}
	if len(acks) == 0 {
		return messages, nil
	}
	read, err := newRecord(agentReadKind, acks)
	if err != nil {
		return nil, err
	}
	read.ID = "read/" + rand.Text()
	mailbox := filepath.Join(dir, "inbox")
	written, err := appendSegmented(mailbox, read, nil)
	if err != nil {
		return nil, err
	}
	if err := syncMailboxPrefix(mailbox, stateCursor{}, written.position); err != nil {
		return nil, err
	}
	return messages, nil
}
