package main

import (
	"encoding/json"
	"errors"
	"time"
)

type commandDriver struct{}
type codexDriver struct{}
type claudeDriver struct{}
type opencodeDriver struct{}
type agyDriver struct{}

// invalidDriver reports a configuration whose engine is missing or not registered.
type invalidDriver struct{ err error }

var errMissingEngine = errors.New("job configuration names no engine")

func (commandDriver) capabilities() capabilities { return capabilities{} }
func (codexDriver) capabilities() capabilities {
	return capabilities{Steer: true, Fork: true, ForkThrough: true, Resume: true, ResumeModel: true, Approvals: true, StructuredEvents: true,
		JobTools: true, Effort: true, Network: true, WritableRoots: true, ScopedWrites: true, RPC: true, NetworkIsolation: true}
}

// Claude runs one CLI process per turn; continuity comes from --resume of its session.
func (claudeDriver) capabilities() capabilities {
	return capabilities{Resume: true, ResumeModel: true, StructuredEvents: true, JobTools: true, Effort: true, Network: true, WritableRoots: true, ScopedWrites: true}
}

// OpenCode runs one CLI process per turn with --session. It has permission rules but no
// OS sandbox, so it cannot isolate command networking or confine shell writes.
func (opencodeDriver) capabilities() capabilities {
	return capabilities{Fork: true, Resume: true, ResumeModel: true, StructuredEvents: true, JobTools: true, Effort: true, Network: true, WritableRoots: true}
}

// Antigravity runs one CLI process per turn with --conversation. Its OS terminal sandbox
// confines command writes; read-only project members are protected by deny rules.
func (agyDriver) capabilities() capabilities {
	return capabilities{Resume: true, ResumeModel: true, StructuredEvents: true, Effort: true, Network: true, WritableRoots: true}
}
func (invalidDriver) capabilities() capabilities { return capabilities{} }

func (commandDriver) run(r *runner) error { return r.serveCommand() }
func (codexDriver) run(r *runner) error   { return r.serveAgent(r.serveCodex) }
func (claudeDriver) run(r *runner) error {
	return r.serveAgent(func() error { return serveTurns(r, "Claude", &claudeTurns{}) })
}
func (opencodeDriver) run(r *runner) error {
	return r.serveAgent(func() error { return serveTurns(r, "OpenCode", &opencodeTurns{}) })
}
func (agyDriver) run(r *runner) error {
	return r.serveAgent(func() error { return serveTurns(r, "Antigravity", &agyTurns{}) })
}
func (d invalidDriver) run(*runner) error   { return d.err }
func (commandDriver) restartAction() string { return "restart command" }
func (codexDriver) restartAction() string   { return "restart app-server, resume thread, continue" }
func (claudeDriver) restartAction() string {
	return "stop the CLI turn, continue the session with --resume"
}
func (opencodeDriver) restartAction() string {
	return "stop the CLI turn, continue the session with --session"
}
func (agyDriver) restartAction() string {
	return "stop the CLI turn, continue the conversation with --conversation"
}
func (invalidDriver) restartAction() string { return "" }

func (commandDriver) unstreamedProgress(*runner) time.Time { return time.Time{} }
func (codexDriver) unstreamedProgress(*runner) time.Time   { return time.Time{} }
func (claudeDriver) unstreamedProgress(*runner) time.Time  { return time.Time{} }
func (invalidDriver) unstreamedProgress(*runner) time.Time { return time.Time{} }
func (agyDriver) unstreamedProgress(*runner) time.Time     { return time.Time{} }

// OpenCode streams only the main session: subagent sessions show progress only through their
// update times in the session tree.
func (opencodeDriver) unstreamedProgress(r *runner) time.Time {
	if r.s.Thread == "" {
		return time.Time{}
	}
	sessions, err := r.opencodeSessions(r.s.Thread)
	if err != nil {
		return time.Time{}
	}
	var latest int64
	for _, s := range sessions {
		latest = max(latest, s.Time.Updated)
	}
	if latest == 0 {
		return time.Time{}
	}
	return time.UnixMilli(latest).UTC()
}

// restart performs stall-recovery step 3. The queued continuation then starts the next turn.
func (commandDriver) restart(*runner) error    { return nil }
func (codexDriver) restart(r *runner) error    { return r.restartServer() }
func (claudeDriver) restart(r *runner) error   { r.turns.interrupt(r); return nil }
func (opencodeDriver) restart(r *runner) error { r.turns.interrupt(r); return nil }
func (agyDriver) restart(r *runner) error      { r.turns.interrupt(r); return nil }
func (d invalidDriver) restart(*runner) error  { return d.err }

// interrupt stops the active turn.
func (commandDriver) interrupt(*runner) error { return errors.New("command jobs have no turns") }
func (codexDriver) interrupt(r *runner) error {
	id := r.interruptTurnID()
	err := r.call("turn/interrupt", fields{"threadId": r.s.Thread, "turnId": id}, nil)
	var rejected *rpcError
	if err != nil && (!errors.As(err, &rejected) || r.interruptTurnID() == id) {
		return err
	}
	return nil
}
func (claudeDriver) interrupt(r *runner) error   { r.turns.interrupt(r); return nil }
func (opencodeDriver) interrupt(r *runner) error { r.turns.interrupt(r); return nil }
func (agyDriver) interrupt(r *runner) error      { r.turns.interrupt(r); return nil }
func (d invalidDriver) interrupt(*runner) error  { return d.err }

// The app-server validates its own input; per-turn CLI input is converted and checked locally.
func (commandDriver) checkInput([]json.RawMessage) error {
	return errors.New("command jobs take no input")
}
func (codexDriver) checkInput([]json.RawMessage) error { return nil }
func (claudeDriver) checkInput(parts []json.RawMessage) error {
	_, err := claudeContent(parts)
	return err
}
func (opencodeDriver) checkInput(parts []json.RawMessage) error {
	_, _, err := opencodeMessage(parts)
	return err
}
func (agyDriver) checkInput(parts []json.RawMessage) error {
	_, err := agyText(parts)
	return err
}
func (d invalidDriver) checkInput([]json.RawMessage) error { return d.err }

// checkConfig validates engine-specific job settings before the job is registered.
func (commandDriver) checkConfig(*config) error    { return nil }
func (codexDriver) checkConfig(*config) error      { return nil }
func (claudeDriver) checkConfig(*config) error     { return nil }
func (opencodeDriver) checkConfig(c *config) error { return c.checkOpencode() }
func (agyDriver) checkConfig(*config) error        { return nil }
func (d invalidDriver) checkConfig(*config) error  { return d.err }

func (c *config) driver() driver {
	if len(c.Argv) > 0 {
		return commandDriver{}
	}
	if c.Engine == "" {
		return invalidDriver{errMissingEngine}
	}
	e, err := lookupEngine(c.Engine)
	if err != nil {
		return invalidDriver{err}
	}
	return e.drv
}
