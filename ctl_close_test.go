package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestControllerReplaysPendingClose(t *testing.T) {
	for name, flag := range map[string]string{"full listing": "--all", "active listing": "--active"} {
		t.Run(name, func(t *testing.T) { testPendingCloseReplay(t, flag) })
	}
}

func testPendingCloseReplay(t *testing.T, recovery string) {
	t.Helper()
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	offline := filepath.Join(f.home, "offline")
	t.Setenv("CX_FIXTURE_OFFLINE", offline)
	snapWriteTest(t, filepath.Join(f.home, ".config", "cx", "hosts.toml"), "[hosts.remote]\nssh = 'fixture'\ncx = 'cx'\nvia = 'relay'\n[hosts.relay]\nssh = 'relay'\ncx = 'cx'\n")
	writeCredentialFixture(t, filepath.Join(f.home, "ssh"), `#!/bin/sh
while [ "$1" != -- ]; do shift; done
target=$2
shift 2
if [ "$#" -eq 0 ]; then exit 0; fi
if [ "$target" = fixture ] && [ -f "$CX_FIXTURE_OFFLINE" ]; then exit 255; fi
exec sh -c "$1"
`, 0700)
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))

	finish := filepath.Join(f.home, "finish")
	t.Cleanup(func() { snapWriteTest(t, finish, "") })
	for _, job := range []string{"offline", "other-close"} {
		cliOutput(t, 0, nil, f.cx, "exec", "local", "--tag", job, "--timeout", "90s", "--",
			"sh", "-c", `while ! test -f "$1"; do sleep .05; done`, "fixture", finish)
	}
	for _, job := range []string{"cleaned", "replaced"} {
		cliOutput(t, 0, nil, f.cx, "exec", "local", "--tag", job, "--wait", "--", "true")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	dir := filepath.Join(root, "p", "offline")
	for _, job := range []string{"offline", "other-close"} {
		if err := awaitFixtureCondition(ctx, func() (bool, error) {
			s, _, err := loadJobStatus(filepath.Join(root, "p", job))
			return s.CommandPID != 0, err
		}); err != nil {
			t.Fatal(err)
		}
	}
	list := []string{"ls", "--host", "remote", "--all"}
	cliOutput(t, 0, nil, f.cx, list...)
	snapWriteTest(t, offline, "")
	for _, job := range []string{"offline", "cleaned", "other-close", "replaced"} {
		_, diag := cliStreams(t, 9, nil, f.cx, "close", "remote:p/"+job, "--cmd-id", "request-"+job, "--reason", "fixture requested", "--force")
		if !strings.Contains(diag, "pending close since") {
			t.Fatal(diag)
		}
	}
	// Without --force, an unreachable node leaves the job's state unknown: refuse, queue nothing.
	if _, diag := cliStreams(t, 9, nil, f.cx, "close", "remote:p/offline", "--cmd-id", "unforced"); !strings.Contains(diag, "may be running") || strings.Contains(diag, "close queued") {
		t.Fatalf("close without --force: %s", diag)
	}
	hosts, err := loadEndpoints()
	if err != nil {
		t.Fatal(err)
	}
	_, requests := loadPendingCloses(hosts["remote"], "remote")
	p := requests[observationKey("p/offline", "request-offline")]
	if len(requests) != 4 || p.RunID == "" || p.Source.Reason != "fixture requested" || p.Source.Session != "fixture" {
		t.Fatalf("persisted requests: %+v", requests)
	}
	for _, op := range []string{"status", "result"} {
		data, diag := cliStreams(t, 9, nil, f.cx, op, "remote:p/offline", "--json")
		var row fields
		if decodeErr := json.Unmarshal(data, &row); decodeErr != nil || row["pending_close_since"] != p.Source.At || !strings.Contains(diag, pendingCloseText(p.Source.At)) {
			t.Fatalf("%s: %s, %s (%v)", op, data, diag, decodeErr)
		}
	}
	if data := cliOutput(t, 1, nil, f.cx, list...); !bytes.Contains(data, []byte(pendingCloseText(p.Source.At))) {
		t.Fatalf("offline listing: %s", data)
	}

	cliOutput(t, 0, nil, f.cx, "clean", "local:p/cleaned")
	cliOutput(t, 0, nil, f.cx, "close", "local:p/other-close")
	cliOutput(t, 0, nil, f.cx, "clean", "local:p/replaced")
	cliOutput(t, 0, nil, f.cx, "exec", "local", "--tag", "replaced", "--wait", "--", "true")
	if err = os.Remove(offline); err != nil {
		t.Fatal(err)
	}
	if data := cliOutput(t, 0, nil, f.cx, "ls", "--host", "remote", recovery); bytes.Contains(data, []byte("pending close since")) {
		t.Fatalf("recovered listing: %s", data)
	}
	o, err := newCloseOperation(root, dir, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err = awaitFixtureFile(ctx, o.receiptPath(false)); err != nil {
		t.Fatal(err)
	}
	nodeStatus := cliOutput(t, 0, nil, f.cx, "status", "remote:p/offline")
	var s status
	if err := json.Unmarshal(nodeStatus, &s); err != nil || s.CloseSource == nil || *s.CloseSource != p.Source || s.RunID != p.RunID {
		t.Fatalf("replayed status: %s (%v)", nodeStatus, err)
	}
	_, requests = loadPendingCloses(hosts["remote"], "remote")
	if len(requests) != 0 {
		t.Fatalf("unretired requests: %+v", requests)
	}
	for _, job := range []string{"cleaned", "other-close", "replaced"} {
		o, err := newCloseOperation(root, filepath.Join(root, "p", job), "request-"+job)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(o.slot); !os.IsNotExist(err) {
			t.Fatalf("stale close for %s reached the node: %v", job, err)
		}
	}
}
