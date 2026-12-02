package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSnapshotPeerDispatch(t *testing.T) {
	f := newControllerFixture(t)
	work := t.TempDir()
	t.Setenv("CX_PUBLISH_RETRY_WINDOW", "0")
	t.Setenv("CX_SNAPSHOT_STORE", "")
	t.Setenv("CX_PEER_FIXTURES", f.home)
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	// Each SSH alias executes the real node with its own account configuration
	// and snapshot store. The controller route and peer route have distinct aliases.
	mock := `#!/bin/sh
set -eu
while test "$1" != --; do shift; done
shift
alias=$1
shift
case "$alias" in
  peer-node) machine=peer ;;
  dest-node|dest-lan) machine=destination ;;
  other-lan) machine=other ;;
  offline) exit 255 ;;
  *) exit 2 ;;
esac
export HOME="$CX_PEER_FIXTURES/$machine"
export CXRUN_STATE="$HOME/state"
unset CX_SNAPSHOT_STORE
cd "$HOME"
if test "${CX_PEER_LOSE_REPLY:-}" = 1 && test "$alias" = peer-node; then
  case "$1" in *" node watch-wire") sh -c "$1" >/dev/null && exit 255 ;; esac
fi
if test "${CX_PEER_LEGACY:-}" = 1 && test "$alias" = dest-node; then
  case "$1" in *" node wire")
    request=$(cat)
    case "$request" in *'"snap-ready"'*) exit 2 ;; esac
    printf '%s' "$request" | sh -c "$1"
    exit $?
  esac
fi
exec sh -c "$1"
`
	writeCredentialFixture(t, filepath.Join(f.home, "ssh"), mock, 0700)
	host := func(name, alias, extra string) string {
		return fmt.Sprintf("[hosts.%s]\nssh=%q\nplatform='linux/amd64'\ncx=%q\n%s\n", name, alias, f.cx, extra)
	}
	config := func(home, data string) {
		t.Helper()
		snapWriteTest(t, filepath.Join(home, ".config", "cx", "hosts.toml"), data)
	}
	for _, name := range []string{"peer", "destination", "other"} {
		setTestHost(t, filepath.Join(f.home, name, "state"), nil, "")
	}
	sources := func(option string) {
		config(f.home, host("peer", "peer-node", "")+host("destination", "dest-node", option)+host("offline", "offline", ""))
	}
	config(filepath.Join(f.home, "peer"), host("destination", "dest-lan", ""))
	sources(`snapshot_sources=["peer"]`)
	freeze := func(dest, content string) SnapshotID {
		t.Helper()
		snapWriteTest(t, filepath.Join(work, "data"), content)
		t.Setenv("CX_DEFAULT_HOST", dest)
		id := strings.TrimSpace(string(cliOutput(t, 0, nil, f.cx, "snapshot", work)))
		if !snapHex(id, 64) {
			t.Fatalf("bad snapshot ID: %s", id)
		}
		return SnapshotID(id)
	}
	run := func(tag string, id SnapshotID) snapshotTransfer {
		t.Helper()
		cliOutput(t, 0, nil, f.cx, "run", "destination", work, tag, "--snapshot", string(id), "--sync", "--cmd", "--", "git", "--version")
		address := "destination:p/" + tag
		cliOutput(t, 0, nil, f.cx, "wait", address, "--timeout", "1m")
		var s submissionProgress
		if err := json.Unmarshal(cliOutput(t, 0, nil, f.cx, "show", address, "--submission"), &s); err != nil {
			t.Fatal(err)
		}
		if s.State != "submitted" || s.SnapshotTransfer == nil || s.SnapshotTransfer.Snapshot != id {
			t.Fatalf("invalid registration receipt: %+v", s)
		}
		return *s.SnapshotTransfer
	}
	id := freeze("peer", "content on peer")
	cold := run("cold", id)
	if cold.Source != "peer" || cold.CacheHit || cold.ControllerBytes != 0 || len(cold.Attempts) != 1 ||
		cold.Attempts[0].Status != "sent" || cold.Attempts[0].PayloadBytes == nil || *cold.Attempts[0].PayloadBytes <= 0 {
		t.Fatalf("peer publication: %+v", cold)
	}
	hot := run("hot", id)
	if hot.Source != "destination" || !hot.CacheHit || hot.ControllerBytes != 0 || len(hot.Attempts) != 1 ||
		hot.Attempts[0].PayloadBytes == nil || *hot.Attempts[0].PayloadBytes != 0 {
		t.Fatalf("hot publication: %+v", hot)
	}
	lostID := freeze("peer", "peer import with a lost receipt")
	t.Setenv("CX_PEER_LOSE_REPLY", "1")
	lost := run("lost-receipt", lostID)
	t.Setenv("CX_PEER_LOSE_REPLY", "")
	if lost.Source != "" || lost.CacheHit || lost.ControllerBytes != 0 || len(lost.Attempts) != 1 ||
		lost.Attempts[0].Status != "unknown" || lost.Attempts[0].PayloadBytes != nil {
		t.Fatalf("lost source receipt incorrectly attributed bytes: %+v", lost)
	}
	sources(`snapshot_sources=["offline", "peer"]`)
	miss := run("fallback", freeze("local", "not on the peer"))
	if miss.Source != "controller" || miss.ControllerBytes <= 0 || miss.CacheHit || len(miss.Attempts) != 3 ||
		miss.Attempts[0].Status != "unknown" || miss.Attempts[0].PayloadBytes != nil || miss.Attempts[1].Status != "miss" {
		t.Fatalf("fallback receipt: %+v", miss)
	}
	sources(`snapshot_sources=["peer"]`)
	config(filepath.Join(f.home, "peer"), host("destination", "other-lan", ""))
	wrongID := freeze("peer", "private to the intended target")
	wrong := run("wrong-route", wrongID)
	if wrong.Source != "controller" || len(wrong.Attempts) != 2 || !strings.Contains(wrong.Attempts[0].Detail, "identity mismatch") ||
		wrong.Attempts[0].PayloadBytes == nil || *wrong.Attempts[0].PayloadBytes != 0 {
		t.Fatalf("different destination store: %+v", wrong)
	}
	if _, err := os.Stat(filepath.Join(f.home, "other", "state", "snapshot", "manifests", string(wrongID)+".json")); !os.IsNotExist(err) {
		t.Fatalf("objects published to other store: %v", err)
	}
	t.Setenv("CX_PEER_LEGACY", "1")
	legacy := run("legacy", freeze("local", "legacy destination"))
	t.Setenv("CX_PEER_LEGACY", "")
	if legacy.Source != "controller" || legacy.ControllerBytes <= 0 || len(legacy.Attempts) != 2 ||
		legacy.Attempts[0].Status != "probe_failed" {
		t.Fatalf("legacy destination did not use direct publication: %+v", legacy)
	}
	sources("")
	direct := run("direct", freeze("local", "no source policy"))
	if direct.Source != "controller" || direct.ControllerBytes <= 0 || len(direct.Attempts) != 1 {
		t.Fatalf("direct publication: %+v", direct)
	}
}
