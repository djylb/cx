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
if test "$alias" = dest-node; then
  case "$1" in
  *" node wire "*)
    if test -n "${CX_PEER_EXPECT_NO_ARCHIVE:-}" && test -f "$CX_PEER_EXPECT_NO_ARCHIVE"; then
      printf 'archive\n' >> "$CX_PEER_FIXTURES/direct-probes"
    fi
    ;;
  *" node wire")
    request=$(cat)
    case "$request" in *'"snap-ready"'*)
      if test -n "${CX_PEER_EXPECT_NO_ARCHIVE:-}"; then
        test ! -e "$CX_PEER_EXPECT_NO_ARCHIVE" || exit 88
        printf 'ready\n' >> "$CX_PEER_FIXTURES/direct-probes"
      fi
      if test "${CX_PEER_LEGACY:-}" = 1; then exit 2; fi
      if test "${CX_PEER_STALLED_PROBE:-}" = 1; then exec sleep 60; fi
      ;;
    esac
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
	sources(`snapshot_relay="peer"`)
	relayed := run("relayed", freeze("local", "new to the relay"))
	if relayed.Source != "peer" || relayed.ControllerBytes <= 0 || relayed.CacheHit || len(relayed.Attempts) != 3 ||
		relayed.Attempts[0].Status != "miss" || relayed.Attempts[1].Relay != "peer" || relayed.Attempts[1].Status != "sent" || relayed.Attempts[2].Status != "sent" {
		t.Fatalf("relayed receipt: %+v", relayed)
	}
	config(filepath.Join(f.home, "peer"), "")
	unrelayed := run("relay-failed", freeze("local", "the relay cannot send it on"))
	config(filepath.Join(f.home, "peer"), host("destination", "dest-lan", ""))
	if last := unrelayed.Attempts[len(unrelayed.Attempts)-1]; unrelayed.Source != "controller" || last.Source != "controller" || last.Relay != "" || last.Status != "sent" {
		t.Fatalf("direct upload after a failed relay: %+v", unrelayed)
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
	directID := freeze("local", "no source policy")
	direct := run("direct", directID)
	if direct.Source != "controller" || direct.ControllerBytes <= 0 || len(direct.Attempts) != 1 {
		t.Fatalf("direct publication: %+v", direct)
	}
	hosts, err := loadEndpoints()
	if err != nil {
		t.Fatal(err)
	}
	store, err := snapStore()
	if err != nil {
		t.Fatal(err)
	}
	receipts := snapshotReceipts(store, hosts["destination"])
	t.Setenv("CX_PEER_EXPECT_NO_ARCHIVE", filepath.Join(receipts, string(directID)+".tar"))
	checkDirectHit := func(tag string) {
		t.Helper()
		got := run(tag, directID)
		if got.Source != "destination" || !got.CacheHit || got.ControllerBytes != 0 || len(got.Attempts) != 1 {
			t.Fatalf("direct cache hit: %+v", got)
		}
	}
	checkDirectHit("direct-hot")
	t.Setenv("CX_PEER_LEGACY", "1")
	checkDirectHit("direct-legacy-hot")
	t.Setenv("CX_PEER_LEGACY", "")
	t.Setenv("CX_PEER_STALLED_PROBE", "1")
	checkDirectHit("direct-stalled-probe")
	t.Setenv("CX_PEER_STALLED_PROBE", "")
	if err := os.RemoveAll(filepath.Join(f.home, "destination", "state", "snapshot")); err != nil {
		t.Fatal(err)
	}
	restored := run("direct-restored", directID)
	if restored.Source != "controller" || restored.CacheHit || restored.ControllerBytes <= 0 || len(restored.Attempts) != 1 {
		t.Fatalf("direct republish after collection: %+v", restored)
	}
	sources(`snapshot_sources=["peer"]`)
	t.Setenv("CX_PEER_LEGACY", "1")
	peerFallback := run("peer-fallback-hot", directID)
	if !peerFallback.CacheHit || len(peerFallback.Attempts) != 2 || peerFallback.Attempts[0].Status != "probe_failed" ||
		peerFallback.Attempts[1].Status != "cached" {
		t.Fatalf("expected legacy peer probe failure followed by a cache hit: %+v", peerFallback)
	}
	const expected = "ready\nready\narchive\nready\narchive\nready\narchive\narchive\nready\narchive\n"
	if data, err := os.ReadFile(filepath.Join(f.home, "direct-probes")); err != nil || string(data) != expected {
		t.Fatalf("expected no archive on probe hit and republish on unavailable or collected snapshots: %q, %v", data, err)
	}
}
