package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/djylb/timeshim"
)

type closeSource struct {
	Command string `json:"command"`
	Host    string `json:"host"`
	Session string `json:"session"`
	At      string `json:"at"`
	Reason  string `json:"reason,omitempty"`
}

type closeSourceKey struct{}

func newCloseSource(command string) *closeSource {
	host, _ := os.Hostname()
	return &closeSource{Command: command, Host: host, Session: currentSession(), At: time.Now().UTC().Format(time.RFC3339Nano)}
}

func (s closeSource) knownFields() *closeSource {
	for _, field := range []*string{&s.Command, &s.Host, &s.Session, &s.At} {
		if *field == "" {
			*field = "unknown"
		}
	}
	return &s
}

func (s closeSource) text() string {
	source := s.knownFields()
	text := fmt.Sprintf("closed by %s from host %s, session %s at %s", source.Command, source.Host, source.Session, source.At)
	if source.Reason != "" {
		text += fmt.Sprintf(" (reason: %q)", source.Reason)
	}
	return text
}

func observeCloseSource(s *status, dir string) {
	if s.CloseSource != nil {
		s.CloseSource = s.CloseSource.knownFields()
		return
	}
	// Old runners left delivery receipts even though their status had no source.
	if !s.final {
		return
	}
	current, cursor, err := loadJobStatus(dir)
	if err != nil || !current.final || current.RunID != s.RunID || current.Restarts != s.Restarts {
		return
	}
	// Terminal delivery acknowledgements are committed in the final segment.
	// A close from an earlier runner must not be attributed to a resumed job.
	tail, err := openStateTail(dir, stateCursor{Seg: cursor.Seg})
	if err != nil {
		return
	}
	defer closeBestEffort(tail)
	records, err := tail.Next()
	if err != nil {
		return
	}
	for _, record := range records {
		if record.position.Seg != cursor.Seg || record.Seq >= cursor.Seq {
			break
		}
		var ack inboxAck
		if record.Kind != "inbox_ack" || json.Unmarshal(record.Value, &ack) != nil || ack.Result != "delivered" {
			continue
		}
		request, err := inboxRecord(dir, ack.ID)
		if err == nil && request.Kind == "close" && request.Seq == ack.Seq {
			var marker controlMarker
			if json.Unmarshal(request.Value, &marker) == nil && marker.Source != nil {
				s.CloseSource = marker.Source.knownFields()
			} else {
				s.CloseSource = (closeSource{}).knownFields()
			}
			return
		}
	}
}

type markerOptions struct {
	Source      *closeSource
	Turn        *string
	ID          string
	ExpectedRun string
	DefaultTurn *string
}

type controlMarker struct {
	Source  *closeSource    `json:"close_source,omitempty"`
	ID      string          `json:"id"`
	Turn    *string         `json:"turn_id"`
	Request json.RawMessage `json:"request_id,omitempty"`
}

func isMarker(op string) bool {
	return op == "close" || op == "interrupt" || op == "admit" || op == "approve" || op == "deny"
}

func targetTurn(s status) string {
	if s.TurnStatus == "inProgress" {
		return s.Turn
	}
	return ""
}

type closeConfirmation struct {
	id     jobIdentity
	status status
	cursor stateCursor
}

func (c *closeConfirmation) check(dir string, s status, pos stateCursor) error {
	if err := c.id.check(dir, s); err != nil {
		return err
	}
	if !s.final || c.cursor != pos {
		return errJobReplaced
	}
	return nil
}

func deliverClose(ctx context.Context, dir string, expected *jobIdentity, opt markerOptions, args []string) (*closeConfirmation, error) {
	if len(args) != 0 {
		return nil, errors.New("unexpected control arguments")
	}
	id, s, start, err := captureJobIdentity(dir)
	if err != nil {
		return nil, err
	}
	if expected != nil && id != *expected {
		return nil, errJobReplaced
	}
	if s.final {
		return &closeConfirmation{id, s, start}, nil
	}
	if opt.ID == "" {
		opt.ID, err = newMarkerID()
		if err != nil {
			return nil, err
		}
	}
	record, err := publishControlFor(ctx, dir, &id, "close", opt, args)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return nil, closeRequestError(opt.ID, "publication unconfirmed", err)
		}
		return nil, err
	}
	if record.Seq == 0 {
		record.ID = opt.ID // The job became terminal before a request was appended.
	}
	clock := timeshim.Or(contextClock(ctx))
	ctx, cancel := timeshim.WithTimeout(ctx, clock, 60*time.Second)
	defer cancel()
	return awaitDeliveredClose(ctx, dir, id, s, start, record, id.check)
}

func awaitDeliveredClose(ctx context.Context, dir string, id jobIdentity, s status, start stateCursor, record stateRecord, check func(string, status) error) (*closeConfirmation, error) {
	tail, err := openStateTail(dir, start)
	if err != nil {
		return nil, err
	}
	defer closeBestEffort(tail)
	clock := timeshim.Or(contextClock(ctx))
	var probe time.Time
	for {
		if err := id.checkDir(dir); err != nil {
			return nil, err
		}
		records, err := tail.Next()
		if err != nil {
			return nil, err
		}
		var withdrawn bool
		var closing *closeConfirmation
		for _, item := range records {
			if item.Final {
				var terminal status
				if err := decodeJobStatus(item, &terminal); err != nil {
					return nil, err
				}
				if err := check(dir, terminal); err != nil {
					return nil, err
				}
				closing = &closeConfirmation{id, terminal, item.position}
				break
			}
			if item.Kind == "inbox_ack" {
				var ack inboxAck
				if err := json.Unmarshal(item.Value, &ack); err != nil {
					return nil, err
				}
				if ack.Seq == record.Seq && ack.ID == record.ID && ack.Result == "withdrawn" {
					withdrawn = true
				}
			}
		}
		if withdrawn {
			return nil, nil
		}
		if closing != nil {
			return closing, nil
		}
		if clock.Now().After(probe) {
			if _, err := projectBoundJobStatus(ctx, dir, &s, (*stateWriter).syncHistory, check, id); err != nil {
				if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
					return checkPendingClose(dir, id, record, err, check)
				}
				return nil, err
			}
			s, cursor, err := loadJobStatus(dir)
			if err != nil {
				return nil, err
			}
			if err := check(dir, s); err != nil {
				return nil, err
			}
			if s.final && cursor.Seq >= start.Seq {
				if closeWasWithdrawn(dir, record) {
					return nil, nil
				}
				return &closeConfirmation{id, s, cursor}, nil
			}
			probe = clock.Now().Add(time.Second)
		}
		if err := timeshim.Sleep(ctx, clock, 50*time.Millisecond); err != nil {
			return checkPendingClose(dir, id, record, err, check)
		}
	}
}

// Re-read the retained receipts and then status when observation ends. A
// matching claim records the runner's intent to shut down, and the final frame
// establishes terminality even if the worker has yet to release ownership.
func checkPendingClose(dir string, id jobIdentity, record stateRecord, cause error, check func(string, status) error) (*closeConfirmation, error) {
	in, receiptErr := readInboxState(dir)
	s, cursor, err := loadJobStatus(dir)
	if err != nil {
		return nil, closeRequestError(record.ID, "job state unavailable", errors.Join(cause, err))
	}
	if err := check(dir, s); err != nil {
		return nil, err
	}
	if receiptErr == nil && record.Seq != 0 && in.acks[record.Seq] == (inboxAck{ID: record.ID, Result: "withdrawn", Seq: record.Seq}) {
		return nil, nil
	}
	if s.final {
		return &closeConfirmation{id, s, cursor}, nil
	}
	if record.Seq == 0 {
		return nil, closeRequestError(record.ID, "terminal state changed before publication", cause)
	}
	if receiptErr != nil {
		return nil, closeRequestError(record.ID, "was published but runner claim is unavailable", errors.Join(cause, receiptErr))
	}
	if err := in.checkInboxIdentity(record); err != nil {
		return nil, err
	}
	if in.claims[record.Seq].Action == "close" {
		return nil, closeRequestError(record.ID, "was claimed by the runner and terminal state is pending", cause)
	}
	return nil, closeRequestError(record.ID, "was published and runner claim is unconfirmed. Job state is "+s.State, cause)
}

func closeWasWithdrawn(dir string, record stateRecord) bool {
	if record.Seq == 0 {
		return false
	}
	in, err := readInboxState(dir)
	return err == nil && in.acks[record.Seq] == (inboxAck{ID: record.ID, Result: "withdrawn", Seq: record.Seq})
}

func closeRequestError(id, phase string, cause error) error {
	return fmt.Errorf("close request %s (cmd-id %q). Check job status (`cx status JOB`) and reuse the same --cmd-id and target when retrying: %w", phase, id, cause)
}

func newMarkerID() (string, error) {
	var b [16]byte
	_, err := rand.Read(b[:])
	return hex.EncodeToString(b[:]), err
}

func publishMarker(dir, op string, opt markerOptions, args []string) error {
	_, err := publishControl(context.Background(), dir, op, opt, args)
	return err
}

var errAlreadyClosed = errors.New("job already closed")

func publishControl(ctx context.Context, dir, op string, opt markerOptions, args []string) (stateRecord, error) {
	return publishControlFor(ctx, dir, nil, op, opt, args)
}

func publishControlFor(ctx context.Context, dir string, expected *jobIdentity, op string, opt markerOptions, args []string) (stateRecord, error) {
	if !isMarker(op) {
		return stateRecord{}, fmt.Errorf("invalid control operation %q", op)
	}
	if opt.ID == "" {
		var err error
		opt.ID, err = newMarkerID()
		if err != nil {
			return stateRecord{}, err
		}
	}
	m := controlMarker{ID: opt.ID, Turn: opt.Turn}
	if len(args) > 0 {
		if len(args) != 1 || (op != "approve" && op != "deny") || !json.Valid([]byte(args[0])) {
			return stateRecord{}, errors.New("unexpected control arguments")
		}
		m.Request = json.RawMessage(args[0])
	}
	if m.Turn == nil {
		if turn, ok := os.LookupEnv("CXRUN_TURN_ID"); ok {
			m.Turn = &turn
		}
	}
	record, err := appendJobMailbox(ctx, dir, "inbox", expected, stateRecord{Kind: op, ID: m.ID}, func(record *stateRecord, previous stateRecord, s status) error {
		if previous.Seq != 0 {
			if previous.Kind != op {
				return fmt.Errorf("log ID %q already has a different record", m.ID)
			}
			var original controlMarker
			if err := json.Unmarshal(previous.Value, &original); err != nil {
				return err
			}
			m.Source = original.Source // A retry keeps the first request’s provenance.
			if m.Turn == nil {
				m.Turn = original.Turn
			}
		} else {
			if op == "close" {
				m.Source = opt.Source
				if m.Source == nil {
					m.Source = (closeSource{}).knownFields()
				}
			}
			if s.Engine == "cmd" && op != "close" && op != "admit" {
				return errors.New("command only accepts close or admit")
			}
			if op == "admit" && s.State != "queued" {
				// A waiver left in the inbox would silently apply to a later admission.
				return errors.New("job is not queued")
			}
			if op == "admit" {
				root := filepath.Dir(filepath.Dir(dir))
				host, err := readHostConfig(root)
				if err != nil {
					return err
				}
				if reason := host.diskStatus(root).queueReason(true); reason != "" {
					return fmt.Errorf("cannot admit: %s", reason)
				}
			}
			if isTerminal(s.State) {
				if op == "close" {
					return errAlreadyClosed
				}
				return fmt.Errorf("job is %s", s.State)
			}
			if m.Turn == nil {
				turn := targetTurn(s)
				m.Turn = &turn
			}
		}
		var err error
		record.Value, err = json.Marshal(m)
		return err
	})
	if errors.Is(err, errAlreadyClosed) {
		err = nil
	}
	return record, err
}

func (r *runner) marker(record stateRecord) (controlMarker, bool, error) {
	var m controlMarker
	if err := json.Unmarshal(record.Value, &m); err != nil {
		return m, false, err
	}
	return m, m.Turn != nil && *m.Turn == targetTurn(r.s), nil
}

func (r *runner) takeMarker(op string) (controlMarker, bool, error) {
	if err := r.refreshInbox(); err != nil {
		return controlMarker{}, false, err
	}
	if op == "close" {
		// All runners check for close, including during admission. Publish
		// pending session changes before acting on that terminal control.
		if err := r.consumeAdoptions(); err != nil {
			return controlMarker{}, false, err
		}
	}
	for _, record := range r.inbox.queue {
		if record.Kind != op {
			continue
		}
		m, valid, err := r.marker(record)
		if err != nil {
			return m, false, err
		}
		if op == "close" && (valid || r.inbox.claims[record.Seq].Action == "close") {
			if r.closeRequest == 0 {
				if claimErr := r.claimInbox(record, "close"); claimErr != nil {
					return m, false, claimErr
				}
				r.closeRequest = record.Seq
				if m.Source == nil {
					m.Source = &closeSource{}
				}
				r.s.CloseSource = m.Source.knownFields()
			}
			return m, true, nil
		}
		result := "delivered"
		if !valid {
			result = "withdrawn"
		}
		if err = r.ackInbox(record, result); err != nil {
			return m, false, err
		}
		if valid {
			return m, true, nil
		}
	}
	return controlMarker{}, false, nil
}

func (r *runner) processInterrupt(record stateRecord) error {
	_, valid, err := r.marker(record)
	if err != nil {
		return err
	}
	if !valid {
		return r.ackInbox(record, "withdrawn")
	}
	if !r.active() {
		if len(r.interruptTargets(record)) > 0 {
			if err := r.claimInbox(record, "withdraw"); err != nil {
				return err
			}
			return r.withdrawQueued(record)
		}
	}
	if r.interruptTurnID() != "" {
		if err := r.claimInbox(record, "deliver"); err != nil {
			return err
		}
	}
	if err := r.interrupt(); err != nil {
		return err
	}
	return r.ackInbox(record, "delivered")
}
