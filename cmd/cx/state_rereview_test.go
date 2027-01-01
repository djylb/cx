package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

func appendFaultFrame(t *testing.T, file *os.File, record stateRecord) {
	t.Helper()
	b, err := encodeFrame(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeFrame(file.Write, b); err != nil {
		t.Fatal(err)
	}
}

func TestFinalDirectoryBarrierCanBeRetriedOnSameTail(t *testing.T) {
	dir := t.TempDir()
	w, release := openTestLogWriter(t, dir)
	defer release()
	if err := w.Append("status", "running"); err != nil {
		t.Fatal(err)
	}
	_, start, err := latestState(dir)
	if err != nil {
		t.Fatal(err)
	}
	tail, err := openStateTail(dir, start)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(tail)
	fault := errors.New("injected post-link namespace failure")
	var calls int
	w.syncDirFn = func(path string) error {
		calls++
		if calls == 2 {
			return fault
		}
		return syncJobDir(path)
	}
	receipt, err := newRecord("receipt", receiptRecord{Op: "close", Status: "completed"})
	if err != nil {
		t.Fatal(err)
	}
	if finalErr := w.Final("done", receipt); !errors.Is(finalErr, fault) {
		t.Fatalf("final did not report post-link error: %v", finalErr)
	}
	tail.syncDir = func(string) error { return fault }
	if records, tailErr := tail.Next(); !errors.Is(tailErr, fault) || len(records) != 0 || tail.Cursor() != start {
		t.Fatalf("unconfirmed batch escaped: %v %v %v", records, tail.Cursor(), tailErr)
	}
	tail.syncDir = syncJobDir
	records, err := tail.Next()
	if err != nil || len(records) != 2 || records[0].Kind != "receipt" || !records[1].Final {
		t.Fatalf("Tail retry lost the transaction: %v %v", records, err)
	}
	record, cursor, err := latestState(dir)
	if err != nil || !record.Final || cursor != tail.Cursor() {
		t.Fatalf("Latest could not confirm the same candidate: %v %v %v", record, cursor, err)
	}
}

func TestRecoveryRejectsCrossSegmentSequenceReuse(t *testing.T) {
	root := t.TempDir()
	initFixtureState(t, root)
	dir := filepath.Join(root, "agent")
	c := config{RunID: "r", Engine: "codex", Dir: root}
	s := status{Job: "agent", RunID: c.RunID, Engine: c.Engine, State: "waiting"}
	if err := register(root, dir, c, s); err != nil {
		t.Fatal(err)
	}
	_, base, err := loadJobStatus(dir)
	if err != nil {
		t.Fatal(err)
	}
	f, err := createSegment(filepath.Join(dir, "state"), base.Seg+1)
	if err != nil {
		t.Fatal(err)
	}
	claim, err := newRecord("inbox_claim", inboxClaim{Seq: 1, ID: "side-effect", Action: "deliver"})
	if err != nil {
		t.Fatal(err)
	}
	// CRC and segment-internal sequencing are valid. Only the shared
	// boundary detects that Tail would skip the claim.
	claim.Seq = base.Seq
	appendFaultFrame(t, f, claim)
	next, err := newRecord("status", s)
	if err != nil {
		t.Fatal(err)
	}
	next.Seq = base.Seq + 1
	appendFaultFrame(t, f, next)
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := fixtureContext(t)
	defer cancel()
	if err := run(ctx, []string{"resume", "--state", root, "--job", s.Job}); !errors.Is(err, errLogDamage) {
		t.Fatalf("resume reached the engine after losing a valid claim: %v", err)
	}
}

func TestRegistrationConfigBarrierPrecedesMutableFiles(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "agent")
	c := config{RunID: "retry", Engine: "codex", Dir: root}
	s := status{Job: "agent", Engine: c.Engine, State: "queued"}
	fault := errors.New("config flush failed")
	err := registerFixtureJob(t.Context(), root, dir, c, s, func(w *stateWriter) error {
		record, err := jobConfigRecord(dir)
		if err != nil || record.Seq == 0 {
			t.Fatalf("barrier ran before config append: %v %v", record, err)
		}
		for _, name := range []string{"progress.log", "events.jsonl", "handoff.lock"} {
			if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
				t.Fatalf("stream %s already existed at config barrier: %v", name, err)
			}
		}
		return fault
	})
	if !errors.Is(err, fault) {
		t.Fatalf("registration ignored failed config barrier: %v", err)
	}
	// Model loss of unflushed config bytes. The directory remains retryable.
	if err := os.RemoveAll(filepath.Join(dir, "state")); err != nil {
		t.Fatal(err)
	}
	if err := register(root, dir, c, s); err != nil {
		t.Fatalf("retry of unfinished registration: %v", err)
	}
}

func TestCloseWaitUsesLatestPastDamageAfterPublication(t *testing.T) {
	dir := fixture(t, "running")
	owner, err := lockPath(filepath.Join(dir, "owner.lock"), 0)
	if err != nil || owner == nil {
		t.Fatal(owner, err)
	}
	defer closeBestEffort(owner)
	_, start, err := loadJobStatus(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := fixtureContext(t)
	defer cancel()
	type answer struct {
		confirmation *closeConfirmation
		err          error
	}
	done := make(chan answer, 1)
	go func() {
		got, closeErr := deliverClose(ctx, dir, nil, markerOptions{ID: "close-with-damage"}, nil)
		done <- answer{got, closeErr}
	}()
	for {
		record, mailboxErr := findMailboxID(filepath.Join(dir, "inbox"), filepath.Join(dir, "inbox", ".ids", snapSum([]byte("close-with-damage"))), "close-with-damage")
		if mailboxErr != nil {
			t.Fatal(mailboxErr)
		}
		if record.Seq != 0 {
			break
		}
		if pauseErr := pause(ctx, 5*time.Millisecond); pauseErr != nil {
			t.Fatal("close did not publish its request")
		}
	}
	f, err := openJobFile(segmentPath(filepath.Join(dir, "state"), start.Seg), jobFileAppend)
	if err != nil {
		t.Fatal(err)
	}
	if _, writeErr := fmt.Fprintln(f, "damaged frame"); writeErr != nil {
		t.Fatal(writeErr)
	}
	final, err := newRecord("status", status{Job: "j", Engine: "codex", State: "done"})
	if err != nil {
		t.Fatal(err)
	}
	final.Final, final.Seq = true, start.Seq+2
	appendFaultFrame(t, f, final)
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-done:
		if got.err != nil || got.confirmation == nil || got.confirmation.cursor.Seq != final.Seq {
			t.Fatalf("close did not find the later final: %+v %v", got.confirmation, got.err)
		}
	case <-ctx.Done():
		t.Fatal("close stayed on the damaged Tail")
	}
}

func TestWaitAnySeparatelyDeliversWithdrawalAndCompletion(t *testing.T) {
	t.Run("initial cursor", func(t *testing.T) { testWaitAnyWithdrawalAndCompletion(t, false) })
	t.Run("saved cursor", func(t *testing.T) { testWaitAnyWithdrawalAndCompletion(t, true) })
}

func testWaitAnyWithdrawalAndCompletion(t *testing.T, saved bool) {
	t.Helper()
	root := t.TempDir()
	dir := filepath.Join(root, "j")
	c := config{RunID: "r", Engine: "codex"}
	s := status{Job: "j", RunID: c.RunID, Engine: c.Engine, State: "waiting", Finished: 1,
		LastCompleted: "first", CompletedStatus: "completed"}
	if err := register(root, dir, c, s); err != nil {
		t.Fatal(err)
	}
	owner, err := lockPath(filepath.Join(dir, "owner.lock"), 0)
	if err != nil || owner == nil {
		t.Fatal(owner, err)
	}
	defer closeBestEffort(owner)
	_, start, err := loadJobStatus(dir)
	if err != nil {
		t.Fatal(err)
	}
	msg, err := newRecord("msg", inboxMessage{Text: "withdraw this"})
	if err != nil {
		t.Fatal(err)
	}
	msg.ID = "withdraw"
	msg, err = appendJobMailbox(t.Context(), dir, "inbox", nil, msg, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := runner{dir: dir, c: c, s: s}
	startFixtureWriter(t, &r)
	ctx, cancel := fixtureContext(t)
	defer cancel()
	ticks := make(chan time.Time)
	baseline := make(map[string]waitCursor)
	if saved {
		dirKey, keyErr := jobDirectoryKey(dir)
		if keyErr != nil {
			t.Fatal(keyErr)
		}
		baseline["j"] = waitCursor{DirKey: reattachedKey(dirKey), RunID: s.RunID, Finished: 1, StateCursor: start.String()}
	}
	before := baseline["j"].Finished
	type answer struct {
		report *waitReport
		err    error
	}
	done := make(chan answer, 1)
	go func() {
		row, pollErr := selectWaitAny(ctx, root, waitPollRequest{}, baseline, ticks, nil)
		done <- answer{row, pollErr}
	}()
	tick := func() {
		t.Helper()
		select {
		case ticks <- time.Now():
		case got := <-done:
			t.Fatalf("unexpected event before matching ACK: %+v (%v)", got.report, got.err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	tick()
	if appendErr := r.stateLog.Append("inbox_ack", inboxAck{Seq: msg.Seq, ID: "wrong-id", Result: "withdrawn"}); appendErr != nil {
		t.Fatal(appendErr)
	}
	tick()
	tick() // the observer processed the wrong ID and returned to the clock.
	ack, err := newRecord("inbox_ack", inboxAck{Seq: msg.Seq, ID: msg.ID, Result: "withdrawn"})
	if err != nil {
		t.Fatal(err)
	}
	r.s.Finished, r.s.LastCompleted, r.s.CompletedStatus = 2, "other", "failed"
	finished, err := newRecord("status", r.s)
	if err != nil {
		t.Fatal(err)
	}
	// Publish the ACK and unrelated completion as a single visible batch.
	if commitErr := r.stateLog.commit(ack, finished); commitErr != nil {
		t.Fatal(commitErr)
	}
	var got answer
	select {
	case got = <-done:
	case ticks <- time.Now():
		select {
		case got = <-done:
		case <-ctx.Done():
			t.Fatal("wait-any did not observe a matching ACK")
		}
	case <-ctx.Done():
		t.Fatal("wait-any did not observe a matching ACK")
	}
	if got.err != nil || got.report == nil || got.report.Outcome != "interrupted" ||
		baseline["j"].Finished != before || baseline["j"].StateCursor != start.String() {
		t.Fatalf("wrong withdrawal: %+v %v, baseline %+v", got.report, got.err, baseline)
	}
	row, err := selectWaitAny(ctx, root, waitPollRequest{}, baseline, ticks, nil)
	if err != nil || row == nil || row.Outcome != "failed" || row.Finished != 2 || baseline["j"].Finished != 2 {
		t.Fatalf("unrelated completion was lost: %+v (%v), baseline %+v", row, err, baseline)
	}
}

func TestCloseFailureIsUncertainInTerminalReceipt(t *testing.T) {
	dir := fixture(t, "running")
	req, err := publishControl(t.Context(), dir, "close", markerOptions{ID: "fail-close"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := runner{dir: dir, s: status{Job: "j", Engine: "codex"}}
	startFixtureWriter(t, &r)
	fault := errors.New("injected process reclaim failure")
	err = r.serveAgent(func() error {
		if _, ok, takeErr := r.takeMarker("close"); takeErr != nil || !ok {
			t.Fatalf("close intent not acquired: %v %v", ok, takeErr)
		}
		return fault
	})
	if !errors.Is(err, fault) {
		t.Fatal(err)
	}
	in, err := readInboxState(dir)
	if err != nil || in.acks[req.Seq].ID != req.ID || in.acks[req.Seq].Result != "uncertain" {
		t.Fatalf("close failure got a successful delivery: %+v %v", in, err)
	}
}

func TestWorkspaceUserIgnoresLostOwnerWithoutTakingRegistry(t *testing.T) {
	root := t.TempDir()
	work, dir := filepath.Join(root, "workspace"), filepath.Join(root, "consumer")
	c := config{RunID: "r", Engine: "codex", Dir: filepath.Join(work, "source")}
	if err := os.MkdirAll(c.Dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := register(root, dir, c, status{Job: "consumer", State: "waiting", Engine: c.Engine}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := fixtureContext(t)
	defer cancel()
	registry, err := registryLock(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(registry)
	if got, lookupErr := workspaceUser(ctx, root, work, ""); lookupErr != nil || got != "" {
		t.Fatalf("lost owner blocked cleanup: %q %v", got, lookupErr)
	}
	owner, err := lockPath(filepath.Join(dir, "owner.lock"), 0)
	if err != nil || owner == nil {
		t.Fatal(owner, err)
	}
	defer closeBestEffort(owner)
	if got, err := workspaceUser(ctx, root, work, ""); err != nil || got != "consumer" {
		t.Fatalf("active checkout user was ignored: %q %v", got, err)
	}
}

func TestDetachedFlatJobDoesNotReapProjectTrash(t *testing.T) {
	root := t.TempDir()
	flat, project := filepath.Join(root, "p"), filepath.Join(root, "project-fixture")
	for _, path := range []string{flat, project} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := detachCleanJob(root, flat, status{Job: "p"}); err != nil {
		t.Fatal(err)
	}
	if err := detachCleanJob(root, project, status{Project: "p", Job: "j"}); err != nil {
		t.Fatal(err)
	}
	if err := reapDetachedJobs(root, "", "p"); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(trashJobDir(root, "p", "j"))
	if err != nil || len(entries) != 1 {
		t.Fatalf("flat job removed project trash: %v %v", entries, err)
	}
}

func TestEmptyMailboxTailDoesNotRelistEveryPoll(t *testing.T) {
	tail, err := openOutboxTail(t.TempDir(), stateCursor{})
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(tail)
	var listings int
	tail.segments = func(string) ([]uint64, error) {
		listings++
		return nil, nil
	}
	for range 20 {
		if err := readMailTail(tail, 0, func(agentMail) error { return errors.New("unexpected message") }); err != nil {
			t.Fatal(err)
		}
		tail.nextScan = time.Now().Add(time.Hour)
	}
	if listings != 1 {
		t.Fatalf("enumerated an empty mailbox %d times", listings)
	}
}

func TestClaudeExitGraceMeasuresReadsNotBackpressure(t *testing.T) {
	t.Run("backpressure", func(t *testing.T) {
		reader, writer, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer closeBestEffort(reader)
		defer closeBestEffort(writer)
		const grace = time.Second
		clock := timeshim.NewFake(time.Now())
		pipe := &turnOutput{file: reader, grace: grace, clock: clock}
		if _, err := fmt.Fprintln(writer, `{"type":"first"}`); err != nil {
			t.Fatal(err)
		}
		event := make(chan string)
		unblock := make(chan struct{})
		done := make(chan error, 1)
		ctx, cancel := fixtureContext(t)
		defer cancel()
		go func() {
			done <- decodeTurnOutput(pipe, func(f turnFrame[claudeEvent]) bool {
				select {
				case event <- f.event.Type:
				case <-ctx.Done():
					return false
				}
				if f.event.Type == "first" {
					select {
					case <-unblock:
					case <-ctx.Done():
						return false
					}
				}
				return true
			})
		}()
		select {
		case got := <-event:
			if got != "first" {
				t.Fatal(got)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		pipe.childExited()
		if clock.Pending() != 0 {
			t.Fatal("a pipe read timer was armed during event delivery")
		}
		clock.Advance(4 * grace)
		if _, err := fmt.Fprintln(writer, `{"type":"second"}`); err != nil {
			t.Fatalf("pipe closed during backpressure: %v", err)
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		close(unblock)
		select {
		case got := <-event:
			if got != "second" {
				t.Fatal(got)
			}
		case err := <-done:
			t.Fatalf("decoder stopped before the second event: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		select {
		case err := <-done:
			if !errors.Is(err, io.EOF) {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	})
	for _, name := range []string{"inherited-writer", "exit-during-read"} {
		t.Run(name, func(t *testing.T) {
			reader, inherited, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer closeBestEffort(reader)
			defer closeBestEffort(inherited)
			ctx, cancel := fixtureContext(t)
			defer cancel()
			clock := timeshim.NewFake(time.Now())
			pipe := &turnOutput{file: reader, grace: time.Second, clock: clock}
			if name == "inherited-writer" {
				pipe.childExited()
			}
			done := make(chan error, 1)
			go func() { done <- decodeTurnOutput(pipe, func(turnFrame[claudeEvent]) bool { return true }) }()
			if name == "exit-during-read" {
				if err = awaitFixtureCondition(ctx, func() (bool, error) {
					pipe.mu.Lock()
					defer pipe.mu.Unlock()
					return pipe.reading, nil
				}); err != nil {
					t.Fatal(err)
				}
				pipe.childExited()
			}
			advanceFixture(t, ctx, clock)
			select {
			case err := <-done:
				if !errors.Is(err, io.EOF) {
					t.Fatalf("idle inherited stdout did not end cleanly: %v", err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}

func TestTerminalScansOnlyOutboxSuffixAfterRestart(t *testing.T) {
	dir := fixture(t, "running")
	id, s, _, err := captureJobIdentity(dir)
	if err != nil {
		t.Fatal(err)
	}
	r := runner{dir: dir, s: s}
	startFixtureWriter(t, &r)
	r.log, err = openJobFile(filepath.Join(dir, "progress.log"), jobFileAppend)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(r.log)
	ask := agentMail{Type: "ask", To: "parent", Question: "pending?", Blocking: true, Timeout: time.Hour}
	if mailErr := appendMail(t.Context(), dir, id, "ask", &ask); mailErr != nil {
		t.Fatal(mailErr)
	}
	if pollErr := r.pollAgentMail(); pollErr != nil {
		t.Fatal(pollErr)
	}
	if closeErr := r.stateLog.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	closeBestEffort(r.inbox.outboxTail)
	late := agentMail{Type: "ask", To: "parent", Question: "late?", Blocking: true, Timeout: time.Hour}
	if mailErr := appendMail(t.Context(), dir, id, "late", &late); mailErr != nil {
		t.Fatal(mailErr)
	}
	// Force a full-history reader to stop at the prefix. The persisted
	// cursor, pending question and later CRC-valid frame remain intact.
	outbox := segmentPath(filepath.Join(dir, "outbox"), 1)
	f, err := openJobFile(outbox, jobFileLockExisting)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteAt([]byte("!"), 0)
	if updateErr := errors.Join(err, f.Close()); updateErr != nil {
		t.Fatal(updateErr)
	}
	restarted := runner{dir: dir, s: s}
	restarted.s.State = "done"
	startFixtureWriter(t, &restarted)
	if terminalErr := restarted.saveTerminal(); terminalErr != nil {
		t.Fatal(terminalErr)
	}
	in, err := readInboxState(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, request := range []string{ask.Request, late.Request} {
		receipt := in.receipts["closed/"+request]
		if receipt.AgentReply == nil || receipt.AgentReply.Request != request || !json.Valid(receipt.AgentReply.Error) {
			t.Fatalf("no terminal receipt for %s: %+v", request, receipt)
		}
	}
}

func TestOrphanPublicationBarriersCoverOlderReportReference(t *testing.T) {
	dir := fixture(t, "running")
	r := runner{dir: dir, s: status{Job: "j", Engine: "codex", State: "waiting", Turn: "first",
		LastCompleted: "first", Finished: 1, CompletedStatus: "completed"}}
	startFixtureWriter(t, &r)
	if err := r.publishTurnReport("first", []byte("retained report")); err != nil {
		t.Fatal(err)
	}
	if err := r.save(); err != nil {
		t.Fatal(err)
	}
	predecessor := segmentPath(r.stateLog.dir, r.stateLog.seg)
	if err := r.stateLog.Close(); err != nil {
		t.Fatal(err)
	}
	fault := errors.New("older report segment did not flush")
	prior, _, err := loadJobStatus(dir)
	if err != nil {
		t.Fatal(err)
	}
	_, err = projectJobStatusWithBarrier(t.Context(), dir, &prior, func(w *stateWriter) error {
		w.syncFn = func(file *os.File) error {
			if file.Name() == predecessor {
				return fault
			}
			return syncJobFile(file)
		}
		return w.syncHistory()
	})
	if !errors.Is(err, fault) {
		t.Fatalf("orphan final bypassed the predecessor barrier: %v", err)
	}
	current, _, err := loadJobStatus(dir)
	if err != nil || current.final {
		t.Fatalf("orphan was confirmed despite I/O failure: %+v (%v)", current, err)
	}
	if changed, projectErr := projectJobStatus(t.Context(), dir, &current); projectErr != nil || !changed || !current.final {
		t.Fatalf("orphan did not recover: %+v (%v)", current, projectErr)
	}
	b, err := readTurnReport(t.Context(), dir, current.LastCompleted)
	if err != nil || string(b) != "retained report" {
		t.Fatalf("final cannot resolve its retained report: %q %v", b, err)
	}
}

func TestPreparedReferenceWaitsForCheckoutAndLinkedMetadata(t *testing.T) {
	dir := t.TempDir()
	tree := filepath.Join(dir, "work", "tree")
	admin := filepath.Join(t.TempDir(), "source.git", "worktrees", "tree")
	for _, path := range []string{tree, admin, filepath.Join(dir, "input")} {
		if err := os.MkdirAll(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	files := map[string]string{
		filepath.Join(dir, "input", "manifest.json"): "snapshot inputs",
		filepath.Join(tree, ".git"):                  "gitdir: " + admin,
		filepath.Join(admin, "gitdir"):               filepath.Join(tree, ".git"),
		filepath.Join(admin, "HEAD"):                 "head",
		filepath.Join(tree, "payload"):               "worktree contents",
		filepath.Join(dir, "work", "go.work"):        "go 1.26",
		filepath.Join(dir, "review.diff"):            "review",
	}
	for path, b := range files {
		if err := writeJobBytes(path, []byte(b)); err != nil {
			t.Fatal(err)
		}
	}
	w, err := openStateLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(w)
	record, err := newRecord("blob", blobRef{Role: preparedBlobRole, SHA256: "dummy"})
	if err != nil {
		t.Fatal(err)
	}
	fault := errors.New("linked worktree metadata failed to sync")
	w.syncFn = func(f *os.File) error {
		if f.Name() == filepath.Join(admin, "HEAD") {
			return fault
		}
		return syncJobFile(f)
	}
	if commitErr := w.commit(record); !errors.Is(commitErr, fault) {
		t.Fatalf("prepared reference ignored checkout durability failure: %v", commitErr)
	}
	r, _, err := latestStateKind(dir, "blob")
	if err != nil || r.Seq != 0 {
		t.Fatalf("invalid prepared reference became visible: %+v %v", r, err)
	}
	seen := make(map[string]bool)
	ns := make(map[string]bool)
	w.syncFn = func(f *os.File) error {
		seen[f.Name()] = true
		return syncJobFile(f)
	}
	w.syncDirFn = func(path string) error {
		ns[path] = true
		return syncJobDir(path)
	}
	if err := w.commit(record); err != nil {
		t.Fatal(err)
	}
	for path := range files {
		if !seen[path] {
			t.Errorf("did not sync %s before committing prepared reference", path)
		}
	}
	for _, path := range []string{dir, filepath.Join(dir, "input"), filepath.Join(dir, "work"), tree, admin, filepath.Dir(admin)} {
		if !ns[path] {
			t.Errorf("did not sync checkout directory %s", path)
		}
	}
}

func TestWaitSelectsCorrectedTurnFromRetainedCheckpoint(t *testing.T) {
	dir := fixture(t, "running")
	o, err := openJobObservation(dir, stateCursor{}, "")
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(o)
	o.floor = &status{Finished: 1}
	r := runner{dir: dir, s: status{Job: "j", Engine: "codex", State: "waiting"}}
	startFixtureWriter(t, &r)
	r.stateLog.SetRotateBytes(1)
	for _, turn := range []struct {
		id, end string
		n       int64
	}{{"target", "completed", 2}, {"target", "failed", 2}, {"later", "completed", 3}, {"latest", "completed", 4}} {
		r.s.Finished, r.s.LastCompleted, r.s.CompletedStatus = turn.n, turn.id, turn.end
		if saveErr := r.save(); saveErr != nil {
			t.Fatal(saveErr)
		}
	}
	segments, err := logSegments(r.stateLog.dir)
	if err != nil || len(segments) != 2 || segments[0] <= 2 {
		t.Fatalf("the checkpoint test did not reclaim history: %v %v", segments, err)
	}
	if err := o.read(); err != nil {
		t.Fatal(err)
	}
	if o.selected == nil || o.selected.Number != 2 || o.selected.TurnID != "target" || o.selected.Outcome != "failed" {
		t.Fatalf("compaction lost the first turn or its correction: %+v", o.selected)
	}
}

func TestWorkerWaitsForOwnerProbeGate(t *testing.T) {
	root := t.TempDir()
	initFixtureState(t, root)
	dir := filepath.Join(root, "worker")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	c := config{RunID: "fixture-probe", Engine: "cmd", Argv: []string{exe, "fixture-command", "argv", "check", "stderr"}}
	s := status{Job: "worker", Engine: c.Engine, State: "queued"}
	if registerErr := register(root, dir, c, s); registerErr != nil {
		t.Fatal(registerErr)
	}
	gate, err := lockPath(ownerProbePath(dir), 0)
	if err != nil || gate == nil {
		t.Fatal(gate, err)
	}
	defer closeBestEffort(gate)
	probe, err := lockPath(filepath.Join(dir, "owner.lock"), 0)
	if err != nil || probe == nil {
		t.Fatal(probe, err)
	}
	defer closeBestEffort(probe)
	f, err := openJobFile(filepath.Join(dir, "owner.lock"), jobFileLockExisting)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(f)
	canceled, stop := context.WithCancel(t.Context())
	stop()
	if _, acquireErr := tryAcquireJobOwner(canceled, dir, f); !errors.Is(acquireErr, context.Canceled) {
		t.Fatalf("worker reported owner busy while only the probe held it: %v", acquireErr)
	}
	key, err := jobDirectoryKey(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := fixtureContext(t)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, []string{"_command", "--state", root, "--job", s.Job,
			"--expect-run", c.RunID, "--expect-dir", key})
	}()
	for {
		guard, lockErr := lockPath(filepath.Join(root, ".admit", "registry.lock"), 0)
		if lockErr != nil && !os.IsNotExist(lockErr) {
			t.Fatal(lockErr)
		}
		if lockErr == nil && guard == nil {
			break
		}
		if guard != nil {
			closeBestEffort(guard)
		}
		select {
		case runErr := <-done:
			t.Fatalf("worker exited during ownership probe: %v", runErr)
		default:
		}
		if pauseErr := pause(ctx, time.Millisecond); pauseErr != nil {
			t.Fatal(pauseErr)
		}
	}
	if closeErr := errors.Join(probe.Close(), gate.Close()); closeErr != nil {
		t.Fatal(closeErr)
	}
	select {
	case runErr := <-done:
		if runErr != nil {
			t.Fatal(runErr)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	got, _, err := loadJobStatus(dir)
	if err != nil || !got.final || got.ExitCode == nil || *got.ExitCode != 37 {
		t.Fatalf("worker failed to take ownership: %+v %v", got, err)
	}
}

func TestResumeWaitsForTerminalOwner(t *testing.T) {
	h := newRuns(t, "complete")
	const job = "terminal"
	if err := h.finishFirstTurn(job); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(h.root, job)
	before, _, err := loadJobStatus(dir)
	if err != nil || !before.final {
		t.Fatalf("expected a terminal job: %+v %v", before, err)
	}

	owner, err := lockPath(filepath.Join(dir, "owner.lock"), 0)
	if err != nil || owner == nil {
		t.Fatal(owner, err)
	}
	defer closeBestEffort(owner)
	gate, err := lockUntil(h.ctx, ownerProbePath(dir))
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	clock := h.withClock(job)
	go func() {
		defer close(result)
		result <- run(runnerClockContext(h.ctx, clock), []string{"resume", "--job", job, "--launch-id", "terminal-handoff"})
	}()
	defer func() {
		closeBestEffort(gate)
		closeBestEffort(owner)
		if resumeErr := <-result; resumeErr != nil {
			t.Error(resumeErr)
		}
	}()

	// Force the first ownership attempt while the predecessor still holds
	// its lock. The resume worker holds the registry while blocked at the gate.
	for {
		registry, lockErr := lockPath(filepath.Join(h.root, ".admit", "registry.lock"), 0)
		if lockErr != nil {
			t.Fatal(lockErr)
		}
		if registry == nil {
			break
		}
		closeBestEffort(registry)
		if pauseErr := pause(h.ctx, time.Millisecond); pauseErr != nil {
			t.Fatal(pauseErr)
		}
	}
	if gateErr := gate.Close(); gateErr != nil {
		t.Fatal(gateErr)
	}
	registry, err := registryLock(h.ctx, h.root)
	if err != nil {
		t.Fatal(err)
	}
	if closeErr := errors.Join(owner.Close(), registry.Close()); closeErr != nil {
		t.Fatal(closeErr)
	}
	if resumeErr := h.idleExit(job, result, func(s status) bool {
		return s.Generation > before.Generation && s.State == "waiting"
	}); resumeErr != nil {
		t.Fatal(resumeErr)
	}
	after, _, err := loadJobStatus(dir)
	if err != nil || !after.final || after.Generation != before.Generation+1 || after.LaunchID != "terminal-handoff" {
		t.Fatalf("resume did not publish the next generation: %+v %v", after, err)
	}
}

func TestRevertEmptyHistoryKeepsHistoricalReportAcrossResume(t *testing.T) {
	h := newRuns(t, "revert-empty")
	const job = "reverted"
	done := h.start(job, "--idle-exit", "2m")
	s := h.await(job, func(s status) bool { return s.State == "waiting" && s.LastCompleted == "first" })
	dir := filepath.Join(h.root, job)
	archive := filepath.Join(dir, "result", "turn-1")
	if err := os.MkdirAll(archive, 0700); err != nil {
		t.Fatal(err)
	}
	if err := writeJobBytes(filepath.Join(archive, "result.json"), []byte(`{"turn_id":"first"}`)); err != nil {
		t.Fatal(err)
	}
	const history = "historical report"
	if err := writeJobBytes(filepath.Join(archive, "last.md"), []byte(history)); err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	show := func(turn, want string) {
		t.Helper()
		var got struct{ Report string }
		reply := cliOutput(t, 0, nil, exe, "node", "show", job, turn, "true")
		if err := json.Unmarshal(reply, &got); err != nil || got.Report != want {
			t.Fatalf("show %q returned %s (%v), want %q", turn, reply, err, want)
		}
	}
	show("", history)
	if err := h.ctl("undo", job, "--before", "first", "--op-id", "empty-history"); err != nil {
		t.Fatal(err)
	}
	show("", "")
	show("1", history)
	if err := h.ctl("close", job); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	resumed := make(chan error, 1)
	go func() { resumed <- h.ctl("resume", job) }()
	h.await(job, func(next status) bool {
		return next.Generation > s.Generation && next.State == "waiting" && next.Finished == 1 &&
			next.Turn == "" && next.LastCompleted == ""
	})
	show("", "")
	show("1", history)
	if err := h.ctl("close", job); err != nil {
		t.Fatal(err)
	}
	if err := <-resumed; err != nil {
		t.Fatal(err)
	}
}

func TestDedupClaimRetiresSupersededAttempts(t *testing.T) {
	root := t.TempDir()
	s := status{Job: "unused"}
	for i := range 12 {
		c := config{RunID: fmt.Sprintf("attempt-%d", i), DedupKey: "same-key"}
		if err := claimKey(root, c, s); err != nil {
			t.Fatal(err)
		}
		dir, claim, err := dedupReceipt(root, c.DedupKey)
		if err != nil || claim.RunID != c.RunID {
			t.Fatalf("claim %d: %+v %v", i, claim, err)
		}
		segments, err := logSegments(filepath.Join(dir, "state"))
		if err != nil || len(segments) != 1 || segments[0] != uint64(i+1) {
			t.Fatalf("obsolete claims remain on the retry path: %v %v", segments, err)
		}
	}
}

func TestLiveJobProjectionDoesNotWaitForRegistry(t *testing.T) {
	dir := fixture(t, "running")
	ctx, cancel := fixtureContext(t)
	defer cancel()
	guard, err := registryLock(ctx, filepath.Dir(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(guard)
	f, err := lockPath(filepath.Join(dir, "owner.lock"), 0)
	if err != nil || f == nil {
		t.Fatal(f, err)
	}
	defer closeBestEffort(f)
	identity, s, _, err := captureJobIdentity(dir)
	if err != nil {
		t.Fatal(err)
	}
	if changed, err := projectJobStatus(ctx, dir, &s, identity); err != nil || changed {
		t.Fatalf("ordinary live polling waited on registry: %v %v", changed, err)
	}
}

func TestCleanupRetriesDetachedDirectoryAfterReapFailure(t *testing.T) {
	if runtime.GOOS == "windows" || os.Getuid() == 0 {
		t.Skip("requires permissions to block recursive deletion")
	}
	root := t.TempDir()
	initFixtureState(t, root)
	dir := filepath.Join(root, "job")
	if err := register(root, dir, config{RunID: "first", Engine: "codex"}, status{Job: "job", Engine: "codex", State: "done"}); err != nil {
		t.Fatal(err)
	}
	stale := filepath.Join(trashJobDir(root, "", "job"), "stale")
	if err := os.MkdirAll(stale, 0700); err != nil {
		t.Fatal(err)
	}
	if err := writeJobBytes(filepath.Join(stale, "blocked"), nil); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(stale, 0500); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(stale, 0700) }()
	ctx, cancel := fixtureContext(t)
	defer cancel()
	args := []string{"clean", "--state", root, "--job", "job"}
	if err := run(ctx, args); err == nil {
		t.Fatal("clean ignored recursive deletion failure")
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("failed recursive deletion left a live registration: %v", err)
	}
	// No registry lock is left behind, and retry discovers the detached job.
	guard, err := registryLock(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	closeBestEffort(guard)
	if err := os.Chmod(stale, 0700); err != nil {
		t.Fatal(err)
	}
	if err := run(ctx, args); err != nil {
		t.Fatalf("trash could not be retried by job ID: %v", err)
	}
	if entries, err := os.ReadDir(filepath.Dir(stale)); err != nil || len(entries) != 0 {
		t.Fatalf("cleanup did not reap detached job: %v %v", entries, err)
	}
}

func TestMaterializeRetriesUnpublishedCheckout(t *testing.T) {
	ctx := snapTestCtx(t)
	src := t.TempDir()
	snapWriteTest(t, filepath.Join(src, "file.txt"), "from the snapshot")
	_, manifest, err := Freeze(ctx, src, FreezeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	prepared, err := Materialize(ctx, dir, manifest, "")
	if err != nil {
		t.Fatal(err)
	}
	snapWriteTest(t, filepath.Join(prepared.Source, "unpublished.txt"), "partial attempt")
	if removeErr := os.RemoveAll(filepath.Join(dir, "state")); removeErr != nil {
		t.Fatal(removeErr)
	}
	recovered, err := Materialize(ctx, dir, manifest, "")
	if err != nil {
		t.Fatalf("could not reclaim and retry the unpublished checkout: %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(recovered.Source, "unpublished.txt")); !os.IsNotExist(statErr) {
		t.Fatalf("retried checkout reused unpublished bytes: %v", statErr)
	}
	git := snapGit{ctx: ctx, dir: recovered.Source}
	head, err := git.get("rev-parse", "HEAD")
	if err != nil || head != recovered.SnapshotOID {
		t.Fatalf("retried checkout was not registered with Git: %q (%v)", head, err)
	}
}

// cancelledOnceExists reports cancellation as soon as path exists.
type cancelledOnceExists struct {
	context.Context
	path string
	done chan struct{}
}

func (c cancelledOnceExists) Err() error {
	if _, err := os.Lstat(c.path); err == nil {
		return context.Canceled
	}
	return c.Context.Err()
}

func (c cancelledOnceExists) Done() <-chan struct{} {
	if c.Err() != nil {
		return c.done
	}
	return c.Context.Done()
}

func TestMaterializeContinuesCancelledCheckout(t *testing.T) {
	ctx := snapTestCtx(t)
	src := t.TempDir()
	for _, name := range []string{"kept.txt", "missing.txt", "partial.txt"} {
		snapWriteTest(t, filepath.Join(src, name), name+" from the snapshot")
	}
	_, manifest, err := Freeze(ctx, src, FreezeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	dir := canonicalPath(t.TempDir())
	tree := filepath.Join(dir, "work", "tree", manifest.Repositories[0].Path)
	stopped := cancelledOnceExists{ctx, filepath.Join(tree, ".git", "info", "attributes"), make(chan struct{})}
	close(stopped.done)
	if _, err = Materialize(stopped, dir, manifest, ""); !errors.Is(err, context.Canceled) {
		t.Fatalf("checkout was not cancelled: %v", err)
	}
	// What a stopped git checkout leaves: some files, one of them cut short, and its lock.
	kept := filepath.Join(tree, "kept.txt")
	snapWriteTest(t, kept, "kept.txt from the snapshot")
	snapWriteTest(t, filepath.Join(tree, "partial.txt"), "partial")
	snapWriteTest(t, filepath.Join(tree, ".git", "index.lock"), "")
	before, err := os.Stat(kept)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := Materialize(ctx, dir, manifest, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"kept.txt", "missing.txt", "partial.txt"} {
		if data, readErr := os.ReadFile(filepath.Join(prepared.Source, name)); readErr != nil || string(data) != name+" from the snapshot" {
			t.Errorf("%s = %q, %v", name, data, readErr)
		}
	}
	if after, statErr := os.Stat(kept); statErr != nil || !os.SameFile(before, after) {
		t.Errorf("complete file was written again: %v", statErr)
	}
	git := snapGit{ctx: ctx, dir: prepared.Source}
	if head, headErr := git.get("rev-parse", "HEAD"); headErr != nil || head != prepared.SnapshotOID {
		t.Errorf("HEAD = %q, %v; want %s", head, headErr, prepared.SnapshotOID)
	}
	if changes, statusErr := git.get("status", "--porcelain"); statusErr != nil || changes != "" {
		t.Errorf("continued checkout is not clean: %q, %v", changes, statusErr)
	}
	if _, statErr := os.Lstat(filepath.Join(dir, checkoutResumeFile)); !os.IsNotExist(statErr) {
		t.Errorf("resume marker was kept: %v", statErr)
	}
}

func TestIndexedRetryDoesNotReplayOlderMailboxFrames(t *testing.T) {
	dir := fixture(t, "running")
	first, err := newRecord("msg", inboxMessage{Text: "old"})
	if err != nil {
		t.Fatal(err)
	}
	first.ID = "earlier"
	if _, appendErr := appendJobMailbox(t.Context(), dir, "inbox", nil, first, nil); appendErr != nil {
		t.Fatal(appendErr)
	}
	request, err := newRecord("msg", inboxMessage{Text: "same"})
	if err != nil {
		t.Fatal(err)
	}
	request.ID = "stable"
	published, err := appendJobMailbox(t.Context(), dir, "inbox", nil, request, nil)
	if err != nil {
		t.Fatal(err)
	}
	path := segmentPath(filepath.Join(dir, "inbox"), 1)
	f, err := openJobFile(path, jobFileLockExisting)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteAt([]byte("!"), 0)
	if updateErr := errors.Join(err, f.Close()); updateErr != nil {
		t.Fatal(updateErr)
	}
	retry, err := appendJobMailbox(t.Context(), dir, "inbox", nil, request, nil)
	if err != nil {
		t.Fatalf("indexed retry failed with a damaged prefix: %v", err)
	}
	if retry.Seq != published.Seq {
		t.Fatalf("indexed retry returned sequence %d, want %d", retry.Seq, published.Seq)
	}
}

func TestArchiveFailureLeavesOriginalJobRegistered(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "job")
	c := config{RunID: "archived-run", DedupKey: "archive-key", Engine: "codex"}
	s := status{Job: "job", RunID: c.RunID, Engine: "codex", State: "done", CompletedStatus: "completed"}
	// Node entry points mark the state root before claiming a key.
	if err := ensureNodeStateFormat(t.Context(), root); err != nil {
		t.Fatal(err)
	}
	if err := claimKey(root, c, s); err != nil {
		t.Fatal(err)
	}
	if err := register(root, dir, c, s); err != nil {
		t.Fatal(err)
	}
	dedup, _, err := dedupReceipt(root, c.DedupKey)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := fixtureContext(t)
	defer cancel()
	guard, err := registryLock(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	fault := errors.New("archive namespace flush failed after link")
	err = archiveAndDetachJob(ctx, root, dir, c, s, func(archive, bound string) error {
		entries, readErr := os.ReadDir(archive)
		if readErr != nil || len(entries) != 1 || bound != root {
			t.Errorf("archive had no link when its barrier ran: %v %v", entries, readErr)
		}
		if _, statErr := os.Stat(dir); statErr != nil {
			t.Errorf("job was detached before the archive barrier: %v", statErr)
		}
		return fault
	})
	closeBestEffort(guard)
	if !errors.Is(err, fault) {
		t.Fatalf("clean ignored a failed terminal archive barrier: %v", err)
	}
	if got, _, err := loadJobStatus(dir); err != nil || !got.final || got.RunID != c.RunID {
		t.Fatalf("job was detached without a durable archive: %+v (%v)", got, err)
	}
	if err := run(ctx, []string{"clean", "--state", root, "--job", s.Job}); err != nil {
		t.Fatal(err)
	}
	if got, err := archivedDedupStatus(dedup, receipt{RunID: c.RunID}); err != nil || !got.final {
		t.Fatalf("archive missing after retry: %+v (%v)", got, err)
	}
}

func TestWaitStartBindsMessageWithDifferentExistingACKID(t *testing.T) {
	dir := fixture(t, "waiting")
	msg, err := newRecord("msg", inboxMessage{Text: "keep queued"})
	if err != nil {
		t.Fatal(err)
	}
	msg.ID = "correct"
	msg, err = appendJobMailbox(t.Context(), dir, "inbox", nil, msg, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := runner{dir: dir}
	startFixtureWriter(t, &r)
	if appendErr := r.stateLog.Append("inbox_ack", inboxAck{Seq: msg.Seq, ID: "wrong", Result: "withdrawn"}); appendErr != nil {
		t.Fatal(appendErr)
	}
	o, err := openJobObservation(dir, stateCursor{}, "")
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(o)
	if busy, err := waitStart(o); err != nil || !busy || o.pending[msg.Seq] != msg.ID {
		t.Fatalf("prior ACK for a different ID hid the queued message: %v %v %+v", busy, err, o.pending)
	}
	if err := r.refreshInbox(); !errors.Is(err, errLogDamage) {
		t.Fatalf("runner recovered a mismatched consumption log: %v", err)
	}
}

func TestInboxClaimDoesNotOutliveMissingMessageSegment(t *testing.T) {
	dir := fixture(t, "waiting")
	msg, err := newRecord("msg", inboxMessage{Text: "not yet applied"})
	if err != nil {
		t.Fatal(err)
	}
	msg.ID = "durable"
	if _, appendErr := appendJobMailbox(t.Context(), dir, "inbox", nil, msg, nil); appendErr != nil {
		t.Fatal(appendErr)
	}
	r := runner{dir: dir}
	startFixtureWriter(t, &r)
	if refreshErr := r.refreshInbox(); refreshErr != nil {
		t.Fatal(refreshErr)
	}
	defer closeBestEffort(r.inbox.tail)
	if len(r.inbox.queue) != 1 {
		t.Fatal(r.inbox.queue)
	}
	item := r.inbox.queue[0]
	// Renaming the fixture models loss of the source namespace while the
	// runner still has its Open handle and has parsed the message.
	path := segmentPath(filepath.Join(dir, "inbox"), item.position.Seg)
	if renameErr := os.Rename(path, path+".lost"); renameErr != nil {
		t.Fatal(renameErr)
	}
	if claimErr := r.claimInbox(item, "deliver"); claimErr == nil {
		t.Fatal("runner persisted a claim without its input frame")
	}
	in, err := readInboxState(dir)
	if err != nil || in.claims[item.Seq].Seq != 0 {
		t.Fatalf("unsafe claim entered the state log: %v %v", in, err)
	}
}
