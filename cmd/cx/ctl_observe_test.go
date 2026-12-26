package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

func TestControllerListCachedHost(t *testing.T) {
	f := newControllerFixture(t)
	stateRoot := filepath.Join(f.home, "state")
	for _, s := range []status{
		{Project: "p", Job: "selected", Session: "fixture", State: "done"},
		{Project: "p", Job: "other-session", Session: "different", State: "done"},
		{Project: "q", Job: "other-project", Session: "fixture", State: "done"},
	} {
		dir := filepath.Join(stateRoot, s.Project, s.Job)
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := writeFixtureStatus(dir, s); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := fixtureContext(t)
	defer cancel()
	stamp := time.Date(2026, 11, 28, 4, 0, 0, 123, time.UTC)
	clock := timeshim.NewFake(stamp)
	ctx = clockContext(ctx, clock)
	run := func(want ctlExit, args ...string) string {
		t.Helper()
		return observationCLIOutput(t, ctx, want, append([]string{"ls", "--finished"}, args...)...)
	}
	live := run(0, "--json", "--project", "p")
	if !strings.Contains(live, "selected") || strings.Contains(live, "other-") || strings.Contains(live, "stale") {
		t.Fatalf("live: %s", live)
	}

	cache, err := hostObservationPath("local")
	if err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(cache)
	if err != nil {
		t.Fatal(err)
	}

	// Keep the destination identity, but make its existing state unavailable.
	offline := stateRoot + "-offline"
	if err = os.Rename(stateRoot, offline); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(stateRoot, nil, 0600); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Hour)
	stale := run(1, "--json", "--all", "--project", "p", "local:p/other-session")
	var row fields
	if err = decodeRows([]byte(stale), &row); err != nil {
		t.Fatalf("cached JSON: %v: %q", err, stale)
	}
	if row["job"] != "other-session" || row["host"] != "local" || row["stale"] != true || row["as_of"] != stamp.Format(time.RFC3339Nano) {
		t.Fatalf("cached JSON: %s", stale)
	}
	table := run(1, "--project", "p")
	if !strings.Contains(table, "selected") || strings.Contains(table, "other-") ||
		!strings.Contains(table, "last successful observation: "+stamp.Format(time.RFC3339Nano)) {
		t.Fatalf("cached table: %s", table)
	}
	after, err := os.ReadFile(cache)
	if err != nil || string(after) != string(before) {
		t.Fatalf("offline listing changed the cache: %v", err)
	}
	if err = os.WriteFile(cache, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if got := run(1, "--json", "--project", "p"); got != "" {
		t.Fatalf("corrupt cache produced rows: %s", got)
	}

	if err = os.Remove(stateRoot); err != nil {
		t.Fatal(err)
	}
	if err = os.Rename(offline, stateRoot); err != nil {
		t.Fatal(err)
	}
	recovered := run(0, "--json", "--project", "p")
	if recovered != live {
		t.Fatalf("recovered: %s; initial: %s", recovered, live)
	}
	var refreshed hostObservation
	data, err := os.ReadFile(cache)
	if err != nil {
		t.Fatal(err)
	}
	if err := decodeRows(data, &refreshed); err != nil || refreshed.Listing == nil || !refreshed.Listing.AsOf.Equal(clock.Now()) {
		t.Fatalf("refreshed snapshot: %s (%v)", data, err)
	}
}

func TestControllerJobSummariesKeepLastTurnOutcome(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	waiting := status{Project: "p", Session: "fixture", Engine: "codex", State: "running", RunID: "failed-run",
		Job: "failed-turn", Turn: "failed-id", TurnStatus: "inProgress"}
	r := waitFixture(t, root, "p/failed-turn", waiting)
	r.s.State, r.s.TurnStatus, r.s.CompletedStatus = "waiting", "failed", "failed"
	r.s.LastCompleted, r.s.Finished = r.s.Turn, 1
	if err := r.save(); err != nil {
		t.Fatal(err)
	}
	waitFixture(t, root, "p/successful-turn", status{Project: "p", Session: "fixture", Engine: "codex",
		State: "waiting", RunID: "successful-run", Job: "successful-turn", Turn: "success-id", TurnStatus: "completed",
		LastCompleted: "success-id", CompletedStatus: "completed", Finished: 1})
	waitFixture(t, root, "p/queued-job", status{Project: "p", Session: "fixture", Engine: "codex",
		State: "queued", RunID: "queued-run", Job: "queued-job"})

	want := map[string]struct{ state, phase, turn, outcome string }{
		"failed-turn":     {"waiting", "idle", "failed-id", "failed"},
		"successful-turn": {"waiting", "idle", "success-id", "completed"},
		"queued-job":      {"queued", "queued", "", ""},
	}
	checkRow := func(row fields, withPhase bool) {
		t.Helper()
		name, _ := row["job"].(string)
		expect, ok := want[name]
		if !ok || row["status"] != expect.state || withPhase && row["phase"] != expect.phase {
			t.Fatalf("current state or phase: %+v", row)
		}
		if expect.turn == "" {
			if _, ok := row["last_completed_turn_id"]; ok {
				t.Fatalf("queued job reports a previous turn: %+v", row)
			}
			if _, ok := row["last_completed_status"]; ok {
				t.Fatalf("queued job reports a previous outcome: %+v", row)
			}
		} else if row["last_completed_turn_id"] != expect.turn || row["last_completed_status"] != expect.outcome {
			t.Fatalf("last finished turn: %+v", row)
		}
	}
	fullStatus := cliOutput(t, 0, nil, f.cx, "status", "local:p/failed-turn", "--json")
	var row fields
	if err := json.Unmarshal(fullStatus, &row); err != nil {
		t.Fatal(err)
	}
	checkRow(row, false)

	list := cliOutput(t, 0, nil, f.cx, "ls", "--brief", "--json")
	lines := strings.Split(strings.TrimSpace(string(list)), "\n")
	if len(lines) != len(want) {
		t.Fatalf("brief list: %s", list)
	}
	for _, line := range lines {
		var briefRow fields
		if err := json.Unmarshal([]byte(line), &briefRow); err != nil {
			t.Fatal(err)
		}
		checkRow(briefRow, true)
	}
	overview := cliOutput(t, 0, nil, f.cx, "overview", "--json")
	var hosts map[string]struct{ Jobs []fields }
	if err := json.Unmarshal(overview, &hosts); err != nil {
		t.Fatal(err)
	}
	if len(hosts["local"].Jobs) != len(want) {
		t.Fatalf("overview: %s", overview)
	}
	for _, job := range hosts["local"].Jobs {
		checkRow(job, true)
	}

	table := cliOutput(t, 0, nil, f.cx, "ls", "--brief")
	lines = strings.Split(strings.TrimSpace(string(table)), "\n")
	column := slices.Index(strings.Split(lines[0], "\t"), "LAST OUTCOME")
	if column < 0 || len(lines) != len(want)+1 {
		t.Fatalf("brief table: %s", table)
	}
	for _, line := range lines[1:] {
		cells := strings.Split(line, "\t")
		expected := want[strings.TrimPrefix(cells[0], "p/")].outcome
		if expected == "" {
			expected = "-"
		}
		if column >= len(cells) || cells[column] != expected {
			t.Fatalf("brief table outcome: %s", line)
		}
	}
	textOverview := string(cliOutput(t, 0, nil, f.cx, "overview"))
	if !strings.Contains(textOverview, "failed-turn worker waiting") || !strings.Contains(textOverview, "last_completed_status=failed") {
		t.Fatalf("text overview: %s", textOverview)
	}
}

func TestControllerShowRetriesSSHHandshake(t *testing.T) {
	f := newControllerFixture(t)
	dir := filepath.Join(os.Getenv("CXRUN_STATE"), "p", "observed")
	if err := writeFixtureStatus(dir, status{Project: "p", Job: "observed", RunID: "fixture", State: "done", Engine: "codex"}); err != nil {
		t.Fatal(err)
	}
	setupPrefetchSSH(t, f, "")
	calls := filepath.Join(f.home, "show-ssh-calls")
	t.Setenv("CX_SHOW_SSH_CALLS", calls)
	t.Setenv("CX_SHOW_SSH_ALWAYS_FAIL", "")
	script := `#!/bin/sh
set -eu
while [ "$1" != -- ]; do shift; done
shift 2
echo show >> "$CX_SHOW_SSH_CALLS"
if [ "$CX_SHOW_SSH_ALWAYS_FAIL" = 1 ] || [ "$(wc -l < "$CX_SHOW_SSH_CALLS")" -eq 1 ]; then
  printf 'kex_exchange_identification: Connection reset by peer\n' >&2
  exit 255
fi
exec /bin/sh -c "$1"
`
	if err := os.WriteFile(filepath.Join(f.home, "ssh"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	want := cliOutput(t, 0, nil, f.cx, "show", "local:p/observed", "--json")
	got, diag := cliStreams(t, 0, nil, f.cx, "show", "remote:p/observed", "--json")
	if string(got) != string(want) ||
		!strings.Contains(diag, "cx show remote:p/observed: transport unavailable, retrying (attempt ") ||
		!strings.Contains(diag, "connecting to node: exit status 255 kex_exchange_identification: Connection reset by peer") ||
		strings.Count(diag, "connection recovered after ") != 1 {
		t.Fatalf("show recovery: stdout=%s, want=%s, stderr=%s", got, want, diag)
	}
	count, err := os.ReadFile(calls)
	if err != nil {
		t.Fatal(err)
	}
	if string(count) != "show\nshow\n" {
		t.Fatalf("expected two read-only invocations, got %q", count)
	}
	if err = os.Remove(calls); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CX_SHOW_SSH_ALWAYS_FAIL", "1")
	got, diag = cliStreams(t, 9, nil, f.cx, "show", "remote:p/observed", "--json")
	count, err = os.ReadFile(calls)
	if err != nil {
		t.Fatal(err)
	}
	if string(count) != strings.Repeat("show\n", 4) || len(got) != 0 ||
		!strings.Contains(diag, "cx show remote:p/observed: transport unavailable after attempt 4") ||
		!strings.Contains(diag, "connecting to node") || strings.Contains(diag, "connection recovered") {
		t.Fatalf("show exhausted retries: calls=%q, stdout=%s, stderr=%s", count, got, diag)
	}
}

func TestObservationFallbackRelay(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("CX_HOSTS", "worker")
	calls := filepath.Join(f.home, "route-calls")
	offline := filepath.Join(f.home, "primary-offline")
	t.Setenv("CX_FIXTURE_ROUTE_CALLS", calls)
	t.Setenv("CX_FIXTURE_PRIMARY_OFFLINE", offline)
	t.Setenv("CX_FIXTURE_STANDBY_OFFLINE", "")
	t.Setenv("CX_FIXTURE_IDENTITY_ERROR", "")
	t.Setenv("CX_FIXTURE_ROUTE", "")
	target, primary, standby := t.TempDir(), t.TempDir(), t.TempDir()
	for _, state := range []string{primary, standby} {
		initFixtureState(t, state)
	}
	config := fmt.Sprintf(`
[hosts.worker]
ssh = "worker-target"
cx = %q
state = %q
via = "primary"
observation_via = "standby"
[hosts.primary]
ssh = "relay-primary"
cx = %q
state = %q
[hosts.standby]
ssh = "relay-standby"
cx = %q
state = %q
`, f.cx, target, f.cx, primary, f.cx, standby)
	configDir := filepath.Join(f.home, ".config", "cx")
	if err := os.MkdirAll(configDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(configDir, "hosts.toml"), []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	script := `#!/bin/sh
set -eu
while [ "$1" != -- ]; do shift; done
shift
alias="$1"
shift
printf '%s:%s\n' "$CX_FIXTURE_ROUTE" "$alias" >> "$CX_FIXTURE_ROUTE_CALLS"
case "$alias" in
  relay-primary)
    if [ -f "$CX_FIXTURE_PRIMARY_OFFLINE" ]; then
      mode="$(cat "$CX_FIXTURE_PRIMARY_OFFLINE")"
      if [ "$mode" = silent ]; then
        printf 'cx-wire: hop-ready\n' >&2
        exec cat >/dev/null
      fi
      if [ "$mode" = late-reset ] && [ "$(wc -l < "$CX_FIXTURE_ROUTE_CALLS")" -lt 4 ]; then
        printf 'unrecognized SSH error\n' >&2
        exit 255
      fi
      printf 'kex_exchange_identification: Connection reset by peer\n' >&2
      exit 255
    fi
    export CX_FIXTURE_ROUTE=primary ;;
  relay-standby)
    if [ "$CX_FIXTURE_STANDBY_OFFLINE" = 1 ]; then
      printf 'standby relay disconnected\n' >&2
      exit 255
    fi
    export CX_FIXTURE_ROUTE=standby ;;
  worker-target)
    [ "$CX_FIXTURE_ROUTE" = primary ] || [ "$CX_FIXTURE_ROUTE" = standby ]
    if [ -n "$CX_FIXTURE_IDENTITY_ERROR" ]; then
      printf '%s\nConnection closed by UNKNOWN port 65535\n' "$CX_FIXTURE_IDENTITY_ERROR" >&2
      exit 255
    fi ;;
  *) exit 2 ;;
esac
exec /bin/sh -c "$1"
`
	if err := os.WriteFile(filepath.Join(f.home, "ssh"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	const addr = "worker:p/failover"
	r := waitFixture(t, target, "p/failover", status{Project: "p", Job: "failover", Session: "fixture",
		RunID: "original", Engine: "cmd", State: "running"})
	runWait := func(code int, limit string) ([]byte, string) {
		t.Helper()
		return cliStreams(t, code, nil, f.cx, "wait", "--any", "--job", addr, "--timeout", limit)
	}
	runWait(124, "2s") // Establish the cursor through the primary before the outage.
	resetCalls := func() {
		t.Helper()
		if err := os.WriteFile(calls, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	requireCalls := func(want string) {
		t.Helper()
		b, err := os.ReadFile(calls)
		if err != nil {
			t.Fatal(err)
		}
		if string(b) != want {
			t.Fatalf("SSH route calls: %q, want %q", b, want)
		}
	}
	resetCalls()
	want := cliOutput(t, 0, nil, f.cx, "show", addr, "--json")
	requireCalls(":relay-primary\nprimary:worker-target\n")
	resetCalls()
	out, diag := cliStreams(t, 11, nil, f.cx, "show", "worker:p/missing", "--json")
	if len(out) != 0 || strings.Contains(diag, "trying relay") {
		t.Fatalf("node error: stdout=%s stderr=%s", out, diag)
	}
	requireCalls(":relay-primary\nprimary:worker-target\n")
	for _, identityErr := range []string{"Host key verification failed.", "WARNING: REMOTE HOST IDENTIFICATION HAS CHANGED!", "Permission denied (publickey)."} {
		t.Setenv("CX_FIXTURE_IDENTITY_ERROR", identityErr)
		resetCalls()
		out, diag = cliStreams(t, 9, nil, f.cx, "show", addr, "--json")
		if len(out) != 0 || strings.Contains(diag, "trying relay") || !strings.Contains(diag, identityErr) {
			t.Fatalf("SSH identity rejection: stdout=%s stderr=%s", out, diag)
		}
		requireCalls(":relay-primary\nprimary:worker-target\n")
	}
	t.Setenv("CX_FIXTURE_IDENTITY_ERROR", "")

	resetCalls()
	if err := os.WriteFile(offline, []byte("late-reset"), 0600); err != nil {
		t.Fatal(err)
	}
	out, diag = cliStreams(t, 9, nil, f.cx, "show", addr, "--json")
	if len(out) != 0 || !strings.Contains(diag, "transport unavailable after attempt 4") ||
		!strings.Contains(diag, "Connection reset by peer") || strings.Contains(diag, "trying relay") {
		t.Fatalf("show retry budget: stdout=%s stderr=%s", out, diag)
	}
	requireCalls(strings.Repeat(":relay-primary\n", 4))

	if err := os.WriteFile(offline, nil, 0600); err != nil {
		t.Fatal(err)
	}
	resetCalls()
	out, diag = cliStreams(t, 0, nil, f.cx, "show", addr, "--json")
	if string(out) != string(want) || !strings.Contains(diag, "trying relay standby") ||
		!strings.Contains(diag, "connecting to node") || !strings.Contains(diag, "connection recovered after") {
		t.Fatalf("show over standby: stdout=%s stderr=%s", out, diag)
	}
	const failoverCalls = ":relay-primary\n:relay-standby\nstandby:worker-target\n"
	requireCalls(failoverCalls)
	resetCalls()
	cliOutput(t, 9, nil, f.cx, "interrupt", addr)
	requireCalls(":relay-primary\n")
	resetCalls()
	r.s.State = "done"
	if err := r.saveTerminal(); err != nil {
		t.Fatal(err)
	}
	// A relay can acknowledge itself without reaching the target. The
	// primary's connection clock must still make room for the standby.
	if err := os.WriteFile(offline, []byte("silent"), 0600); err != nil {
		t.Fatal(err)
	}
	out, diag = runWait(0, "20s")
	var event waitReport
	if err := json.Unmarshal(out, &event); err != nil {
		t.Fatalf("decode terminal event: %v", err)
	}
	if event.Host != "worker" || event.Job != "failover" ||
		event.Event != "terminal" || event.EventID == "" || event.StatusCommand != "cx status "+addr ||
		!strings.Contains(diag, "trying relay standby") || !strings.Contains(diag, "relay ready, waiting for node: wire silence") {
		t.Fatalf("wait over standby: stdout=%s stderr=%s", out, diag)
	}
	requireCalls(failoverCalls)
	if err := os.WriteFile(offline, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if duplicate, _ := runWait(124, "2s"); len(duplicate) > 0 {
		t.Fatalf("terminal event was replayed: %s", duplicate)
	}
	t.Setenv("CX_FIXTURE_STANDBY_OFFLINE", "1")
	out, diag = runWait(9, "2s")
	if len(out) != 0 || !strings.Contains(diag, "standby relay disconnected") ||
		!strings.Contains(diag, "observation failed, retrying (attempt ") || !strings.Contains(diag, "connecting to node") ||
		!strings.Contains(diag, "observation failures on all selected hosts (worker last response ") ||
		strings.Contains(diag, "connection recovered") {
		t.Fatalf("wait with both routes unavailable: stdout=%s stderr=%s", out, diag)
	}
}

func TestLSSnapshotKeepsNewerSample(t *testing.T) {
	t.Setenv("CX_HOME", t.TempDir())
	h := endpoint{SSH: "fixture"}
	newer := time.Date(2026, 11, 28, 4, 0, 0, 0, time.UTC)
	for _, snapshot := range []lsSnapshot{
		{AsOf: newer, Jobs: []fields{{"status": "done"}}},
		{AsOf: newer.Add(-time.Second), Jobs: []fields{{"status": "running"}}},
		{AsOf: newer, Jobs: []fields{{"status": "queued"}}},
	} {
		if err := saveLSSnapshot(t.Context(), h, "worker", snapshot); err != nil {
			t.Fatal(err)
		}
	}
	got, err := loadLSSnapshot(h, "worker")
	if err != nil || !got.AsOf.Equal(newer) || len(got.Jobs) != 1 || got.Jobs[0]["status"] != "done" {
		t.Fatalf("cached snapshot: %+v (%v)", got, err)
	}
}

func TestControllerListRejectsChangedEndpointCache(t *testing.T) {
	f := newControllerFixture(t)
	if err := writeFixtureStatus(filepath.Join(f.home, "state", "p", "old-host"), status{
		Project: "p", Job: "old-host", Session: "fixture", State: "done",
	}); err != nil {
		t.Fatal(err)
	}
	if out := cliOutput(t, 0, nil, f.cx, "ls", "--json"); !strings.Contains(string(out), "old-host") {
		t.Fatalf("live listing: %s", out)
	}
	blocked := filepath.Join(f.home, "different-state")
	snapWriteTest(t, blocked, "")
	snapWriteTest(t, filepath.Join(f.home, ".config", "cx", "hosts.toml"), "[hosts.local]\nstate = "+strconv.Quote(blocked)+"\n")
	if out := cliOutput(t, 1, nil, f.cx, "ls", "--json"); len(out) != 0 {
		t.Fatalf("changed destination reused old rows: %s", out)
	}
}

func TestControllerRouteDiscoveryBindsListingEndpoint(t *testing.T) {
	for _, changed := range []bool{false, true} {
		t.Run(strconv.FormatBool(changed), func(t *testing.T) {
			f := newControllerFixture(t)
			config := filepath.Join(f.home, ".config", "cx", "hosts.toml")
			snapWriteTest(t, config, "[hosts.worker]\nssh = \"original\"\nplatform = \"linux/amd64\"\n")
			calls := filepath.Join(f.home, "remote-called")
			writeCredentialFixture(t, filepath.Join(f.home, "ssh"), "#!/bin/sh\n: > "+shellQuote(calls)+"\nexit 1\n", 0700)
			t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
			hs, err := loadEndpoints()
			if err != nil {
				t.Fatal(err)
			}
			if err = saveLSSnapshot(t.Context(), hs["worker"], "worker", lsSnapshot{
				AsOf: time.Now().UTC(),
				Jobs: []fields{{"project": "p", "job": "discovered", "session": "fixture", "status": "done"}},
			}); err != nil {
				t.Fatal(err)
			}
			if changed {
				snapWriteTest(t, config, "[hosts.worker]\nssh = \"replacement\"\nplatform = \"linux/amd64\"\n")
			}
			wantExit := 1
			if changed {
				wantExit = 0
			}
			out := cliOutput(t, wantExit, nil, f.cx, "ls", "p/discovered", "--json")
			path, err := routePath("p/discovered")
			if err != nil {
				t.Fatal(err)
			}
			if changed {
				if len(out) != 0 {
					t.Fatalf("route discovery reused changed destination: %s", out)
				}
				if _, err = os.Stat(path); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("changed destination cached a discovered route: %v", err)
				}
			} else {
				var row fields
				if err = decodeRows(out, &row); err != nil || row["host"] != "worker" || row["stale"] != true {
					t.Fatalf("same destination lost its offline route: %s (%v)", out, err)
				}
				var host string
				if err = readJSON(path, &host); err != nil || host != "worker" {
					t.Fatalf("discovered route: %q (%v)", host, err)
				}
			}
			if _, err = os.Stat(calls); err != nil {
				t.Fatalf("offline node fixture was not queried: %v", err)
			}
		})
	}
}

func TestLSSnapshotSharesHostObservation(t *testing.T) {
	t.Setenv("CX_HOME", t.TempDir())
	h := endpoint{SSH: "fixture"}
	stamp := time.Date(2026, 11, 28, 4, 0, 0, 0, time.UTC)
	facts := []byte(`{"default_profile":"","engines":{"codex":{"path":"/fixture/codex","login_status":"logged_in"}}}`)
	saveHostFacts(t.Context(), h, "worker", facts, stamp)
	if err := saveLSSnapshot(t.Context(), h, "worker", lsSnapshot{
		AsOf: stamp, Jobs: []fields{{"tokens": json.Number("9007199254740993")}},
	}); err != nil {
		t.Fatal(err)
	}
	first := loadHostObservation(h, "worker")
	fact, ok := first.Facts[observationKey("", "codex")]
	if !ok || !fact.AsOf.Equal(stamp) || first.Listing == nil {
		t.Fatalf("listing replaced facts: %+v", first)
	}
	saveHostFacts(t.Context(), h, "worker", facts, stamp.Add(time.Second))
	got, err := loadLSSnapshot(h, "worker")
	if err != nil || len(got.Jobs) != 1 || got.Jobs[0]["tokens"] != json.Number("9007199254740993") {
		t.Fatalf("facts update lost listing precision: %+v (%v)", got, err)
	}
}

func TestLSSnapshotRejectsInvalidSamples(t *testing.T) {
	t.Setenv("CX_HOME", t.TempDir())
	h := endpoint{SSH: "fixture"}
	stamp := time.Date(2026, 11, 28, 4, 0, 0, 0, time.UTC)
	for _, invalid := range []lsSnapshot{
		{Jobs: []fields{}},
		{AsOf: stamp},
		{AsOf: stamp, Jobs: []fields{nil}},
	} {
		if err := saveLSSnapshot(t.Context(), h, "worker", invalid); !errors.Is(err, errInvalidLSSnapshot) {
			t.Fatalf("saved invalid listing %+v: %v", invalid, err)
		}
		if err := updateHostObservation(t.Context(), h, "worker", func(observation *hostObservation) {
			observation.Listing = &invalid
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := loadLSSnapshot(h, "worker"); !errors.Is(err, errInvalidLSSnapshot) {
			t.Fatalf("loaded invalid listing %+v: %v", invalid, err)
		}
		// Even a newer malformed cache must not prevent a valid empty observation.
		if err := saveLSSnapshot(t.Context(), h, "worker", lsSnapshot{AsOf: stamp.Add(-time.Second), Jobs: []fields{}}); err != nil {
			t.Fatal(err)
		}
		if got, err := loadLSSnapshot(h, "worker"); err != nil || len(got.Jobs) != 0 {
			t.Fatalf("empty listing did not replace invalid cache: %+v (%v)", got, err)
		}
	}
}

func TestDoctorPreinstallDoesNotCacheFacts(t *testing.T) {
	f := newControllerFixture(t)
	snapWriteTest(t, filepath.Join(f.home, ".config", "cx", "hosts.toml"), "[hosts.worker]\nssh = \"fixture\"\nplatform = \"linux/amd64\"\n")
	writeCredentialFixture(t, filepath.Join(f.home, "ssh"), `#!/bin/sh
case "$*" in
  *"sh -s -- "*)
    printf 'root\t/fixture/state\nengine\tcodex\t\t\n'
    exit 0
    ;;
esac
exit 127
`, 0700)
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	hs, err := loadEndpoints()
	if err != nil {
		t.Fatal(err)
	}
	path, err := hostObservationPath("worker")
	if err != nil {
		t.Fatal(err)
	}
	for _, seeded := range []bool{false, true} {
		var before []byte
		if seeded {
			saveHostFacts(t.Context(), hs["worker"], "worker", []byte(`{"default_profile":"","engines":{"codex":{"path":"/fixture/codex","login_status":"logged_in"}}}`), time.Now().Add(-time.Minute))
			before, err = os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
		}
		out := cliOutput(t, 0, nil, f.cx, "doctor", "worker", "--json")
		var reports map[string]fields
		if err = decodeRows(out, &reports); err != nil ||
			reports["worker"]["node_available"] != false || reports["worker"]["state_root"] != "/fixture/state" ||
			reports["worker"]["engines"] == nil {
			t.Fatalf("preinstall diagnostics missing: %s (%v)", out, err)
		}
		after, readErr := os.ReadFile(path)
		if seeded {
			if readErr != nil || string(after) != string(before) {
				t.Fatalf("preinstall doctor replaced node facts: %s (%v)", after, readErr)
			}
		} else if !errors.Is(readErr, os.ErrNotExist) {
			t.Fatalf("preinstall doctor created facts: %s (%v)", after, readErr)
		}
	}
}

func TestHostObservationSamplesBeforeNodeCall(t *testing.T) {
	for _, op := range []string{"doctor", "ls"} {
		t.Run(op, func(t *testing.T) {
			f := newControllerFixture(t)
			snapWriteTest(t, filepath.Join(f.home, ".config", "cx", "hosts.toml"), "[hosts.worker]\nssh = \"fixture\"\nplatform = \"linux/amd64\"\n")
			started, release := filepath.Join(f.home, "started"), filepath.Join(f.home, "release")
			response := `{"default_profile":"","engines":{"codex":{"path":"/fixture/codex","login_status":"logged_in"}}}`
			if op == "ls" {
				response = `[{"project":"p","job":"sample","session":"fixture","status":"done"}]`
			}
			script := "#!/bin/sh\nprintf 'cx-wire: ready\\n' >&2\n: > " + shellQuote(started) + "\n" +
				"while ! test -e " + shellQuote(release) + "; do sleep 0.01; done\nprintf '%s\\n' " + shellQuote(response) + "\n"
			writeCredentialFixture(t, filepath.Join(f.home, "ssh"), script, 0700)
			t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("CX_HOSTS", "worker")
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			stamp := time.Date(2026, 11, 28, 4, 0, 0, 123, time.UTC)
			clock := timeshim.NewFake(stamp)
			ctx = clockContext(ctx, clock)
			advanced := make(chan error, 1)
			go func() {
				err := awaitFixtureFile(ctx, started)
				if err == nil {
					clock.Advance(5 * time.Second)
					err = os.WriteFile(release, nil, 0600)
				}
				advanced <- err
			}()
			observationCLIOutput(t, ctx, 0, op, "--json")
			if err := <-advanced; err != nil {
				t.Fatal(err)
			}
			hs, err := loadEndpoints()
			if err != nil {
				t.Fatal(err)
			}
			cached := loadHostObservation(hs["worker"], "worker")
			var asOf time.Time
			if op == "doctor" {
				asOf = cached.Facts[observationKey("", "codex")].AsOf
			} else if op == "ls" && cached.Listing != nil {
				asOf = cached.Listing.AsOf
			}
			if !asOf.Equal(stamp) || clock.Now().Equal(stamp) {
				t.Fatalf("%s sampled at %s, want call start %s (returned at %s)", op, asOf, stamp, clock.Now())
			}
		})
	}
}

func observationCLIOutput(t *testing.T, ctx context.Context, want ctlExit, args ...string) string {
	t.Helper()
	out, err := os.CreateTemp(t.TempDir(), "stdout")
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(out)
	prior := os.Stdout
	os.Stdout = out
	defer func() { os.Stdout = prior }()
	err = controller(ctx, args)
	if (want == 0 && err != nil) || (want != 0 && !errors.Is(err, want)) {
		t.Fatalf("%v: %v, want exit %d", args, err, want)
	}
	b, err := os.ReadFile(out.Name())
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestListIsolatesApplyLogErrors(t *testing.T) {
	f := newControllerFixture(t)
	for _, s := range []status{
		{Project: "p", Job: "one", RunID: "one", Session: "fixture", State: "done"},
		{Project: "p", Job: "two", RunID: "two", Session: "fixture", State: "done"},
		{Project: "q", Job: "three", RunID: "three", Session: "fixture", State: "done"},
		{Job: "unscoped", RunID: "unscoped", Session: "fixture", State: "done"},
	} {
		if err := writeFixtureStatus(filepath.Join(f.home, "state", s.Project, s.Job), s); err != nil {
			t.Fatal(err)
		}
	}
	for project, log := range map[string]string{
		"p":        "{",
		"q":        `{"host":"local","job":"q/three","run_id":"three","repo":".","turn":2}`,
		"unscoped": "{",
	} {
		dir, err := outputProject(project)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, "apply-log.jsonl"), []byte(log), 0600); err != nil {
			t.Fatal(err)
		}
	}
	out, diag := cliStreams(t, 0, nil, f.cx, "ls", "--all", "--json")
	if strings.Count(diag, "apply log") != 1 || !strings.Contains(diag, "p: apply log") {
		t.Fatalf("diagnostic: %q", diag)
	}
	rows := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(rows) != 4 {
		t.Fatalf("listing: %s", out)
	}
	for _, line := range rows {
		var row fields
		if err := decodeRows([]byte(line), &row); err != nil {
			t.Fatal(err)
		}
		_, applied := row["applied_turn"]
		if applied != (row["job"] == "three") {
			t.Fatalf("listing row: %s", line)
		}
	}
}

func TestListWatchBriefRemovalColumns(t *testing.T) {
	f := newControllerFixture(t)
	root := filepath.Join(f.home, "state")
	job := filepath.Join(root, "p", "watched")
	if err := writeFixtureStatus(job, status{Project: "p", Job: "watched", Session: "fixture", State: "done"}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(reader)
	prior := os.Stdout
	os.Stdout = writer
	defer func() { os.Stdout = prior }()
	done := make(chan error, 1)
	go func() {
		err := displayHosts(ctx, endpoints{"local": {State: root}}, "ls", ctlOptions{brief: true, watch: true, max: 1})
		_ = writer.Close()
		done <- err
	}()
	defer func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("watch: %v", err)
		}
	}()
	scanner := bufio.NewScanner(reader)
	if !scanner.Scan() {
		t.Fatalf("missing header: %v", scanner.Err())
	}
	headings := strings.Split(scanner.Text(), "\t")
	if !scanner.Scan() || !strings.HasPrefix(scanner.Text(), "p/watched\t") {
		t.Fatalf("missing live row: %q (%v)", scanner.Text(), scanner.Err())
	}
	if err := os.Rename(job, filepath.Join(f.home, "removed")); err != nil {
		t.Fatal(err)
	}
	for scanner.Scan() {
		columns := strings.Split(scanner.Text(), "\t")
		if !slices.Contains(columns, "removed") {
			continue
		}
		if len(columns) != len(headings) || headings[2] != "STATUS" || columns[2] != "removed" {
			t.Fatalf("headings %q, removal %q", headings, columns)
		}
		return
	}
	t.Fatalf("missing removal: %v", scanner.Err())
}

func TestListPreviewAndStructuredOutput(t *testing.T) {
	f := newControllerFixture(t)
	temp := t.TempDir()
	t.Setenv("TMPDIR", temp)
	t.Setenv("TMP", temp)
	const count = 36
	const last = "sample-35"
	var applyLog bytes.Buffer
	applied := json.NewEncoder(&applyLog)
	for i := range count {
		job := fmt.Sprintf("sample-%02d", i)
		s := status{Project: "p", Job: job, Session: "fixture", State: "done", RunID: job,
			turnSummary: turnSummary{PlanStep: strings.Repeat("任务 ", 45)}}
		if err := writeFixtureStatus(filepath.Join(f.home, "state", "p", job), s); err != nil {
			t.Fatal(err)
		}
		if err := applied.Encode(fields{"host": "local", "job": "p/" + job, "run_id": job,
			"repo": "app", "turn": 1, "changeset": "batch", "session": "fixture"}); err != nil {
			t.Fatal(err)
		}
	}
	project, projectErr := outputProject("p")
	if projectErr != nil {
		t.Fatal(projectErr)
	}
	if err := os.WriteFile(filepath.Join(project, "apply-log.jsonl"), applyLog.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}

	checkPreview := func(args []string, budget int, full []byte) []byte {
		t.Helper()
		out, diag := cliStreams(t, 0, nil, f.cx, args...)
		if len(out) > budget || len(full) <= budget {
			t.Fatalf("preview %d bytes, full output %d bytes, budget %d", len(out), len(full), budget)
		}
		var preview []byte
		if budget == 1 {
			if len(out) != 0 {
				t.Fatalf("one byte budget produced %q", out)
			}
		} else {
			var footer []byte
			preview, footer, _ = bytes.Cut(out, []byte("# "))
			omitted := bytes.Count(full[len(preview):], []byte("\n"))
			if len(preview) == 0 || preview[len(preview)-1] != '\n' || string(footer) != fmt.Sprintf("%d lines omitted\n", omitted) {
				t.Fatalf("incomplete preview or wrong omission count: %q", out)
			}
		}
		if !bytes.HasPrefix(full, preview) {
			t.Fatal("preview differs from the corresponding complete lines")
		}
		omitted := bytes.Count(full[len(preview):], []byte("\n"))
		path, found := strings.CutPrefix(strings.TrimSuffix(diag, "\n"), fmt.Sprintf("cx: %d lines omitted (--json is never shortened, --max-bytes N raises the limit); full output: ", omitted))
		if !found {
			t.Fatalf("missing continuation: %q", diag)
		}
		if data, err := os.ReadFile(path); err != nil || !bytes.Equal(data, full) {
			t.Fatalf("incorrect full output at %q: %v", path, err)
		}
		return out
	}
	brief := []string{"ls", "--finished", "--session", "fixture", "--brief"}
	full := cliOutput(t, 0, nil, f.cx, append(slices.Clone(brief), "--max-bytes=65536")...)
	if out := checkPreview(brief, 8192, full); bytes.Contains(out, []byte("p/"+last+"\t")) {
		t.Fatalf("expected the last fixture job to fall beyond the default preview")
	}
	checkPreview(append(slices.Clone(brief), "--max-bytes=1"), 1, full)
	if out := cliOutput(t, 0, nil, f.cx, append(slices.Clone(brief), "local:p/"+last)...); !bytes.Contains(out, []byte("p/"+last+"\t")) {
		t.Fatalf("could not select the job omitted from the preview: %s", out)
	}

	changeset := append(slices.Clone(brief), "--changeset=batch")
	full = cliOutput(t, 0, nil, f.cx, changeset...)
	checkPreview(append(slices.Clone(changeset), "--max-bytes=280"), 280, full)
	for _, args := range [][]string{brief, changeset} {
		out, diag := cliStreams(t, 0, nil, f.cx, append(slices.Clone(args), "--json", "--max-bytes=1")...)
		lines := bytes.Split(bytes.TrimSuffix(out, []byte("\n")), []byte("\n"))
		if len(lines) != count || diag != "" {
			t.Fatalf("%v produced %d JSON lines; stderr %q", args, len(lines), diag)
		}
		for _, line := range lines {
			var row fields
			if err := json.Unmarshal(line, &row); err != nil || row["host"] != "local" || row["job"] == nil {
				t.Fatalf("invalid JSON row: %s (%v)", line, err)
			}
		}
	}
	for _, args := range [][]string{{"ls", "--usage"}, {"overview"}} {
		out, diag := cliStreams(t, 0, nil, f.cx, append(args, "--json", "--max-bytes=1")...)
		if !json.Valid(out) || diag != "" {
			t.Fatalf("%v produced invalid JSON %q; stderr %q", args, out, diag)
		}
	}

	ctx, cancel := fixtureContext(t)
	defer cancel()
	cmd := exec.CommandContext(ctx, f.cx, append(slices.Clone(brief), "--watch", "--json", "--max-bytes=1")...)
	stream, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cancel()
		_ = cmd.Wait()
	}()
	seen := map[string]bool{}
	lines := bufio.NewScanner(stream)
	for range count {
		if !lines.Scan() {
			t.Fatalf("watch produced only %d rows: %v", len(seen), lines.Err())
		}
		var row struct{ Job string }
		if err := json.Unmarshal(lines.Bytes(), &row); err != nil || row.Job == "" || seen[row.Job] {
			t.Fatalf("invalid watch row: %q (%v)", lines.Text(), err)
		}
		seen[row.Job] = true
	}
}

func TestListActiveAcrossHostsAndSessions(t *testing.T) {
	f := newControllerFixture(t)
	root := filepath.Join(f.home, "state")
	for _, s := range []status{
		{Project: "p", Job: "local-running", Session: "fixture", State: "running", RunID: "active"},
		{Project: "p", Job: "local-waiting", Session: "other", State: "waiting", RunID: "waiting"},
		{Project: "p", Job: "local-done", Session: "fixture", State: "done", RunID: "finished"},
	} {
		waitFixture(t, root, "p/"+s.Job, s)
	}
	slot, err := submissionDir("local", "p/pending")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.MkdirAll(slot, 0700); err != nil {
		t.Fatal(err)
	}
	if err = writeJSON(filepath.Join(slot, "submission.json"), submissionProgress{State: "submitting", Host: "local", Project: "p", Job: "pending", Session: "other"}); err != nil {
		t.Fatal(err)
	}
	lock, err := lockPath(filepath.Join(slot, "worker.lock"), os.O_CREATE)
	if err != nil || lock == nil {
		t.Fatalf("hold submit worker: %v", err)
	}
	defer closeBestEffort(lock)
	snapWriteTest(t, filepath.Join(f.home, ".config", "cx", "hosts.toml"), "[hosts.worker]\nssh = \"worker\"\nplatform = \"linux/amd64\"\n")
	fake := "#!/bin/sh\nprintf 'cx-wire: ready\\n' >&2\nprintf '%s\\n' '[{\"project\":\"p\",\"job\":\"remote-queued\",\"status\":\"queued\",\"session\":\"remote\"},{\"project\":\"p\",\"job\":\"remote-failed\",\"status\":\"failed\"},{\"project\":\"p\",\"job\":\"remote-approval\",\"status\":\"waiting_approval\"}]'\n"
	if err = os.WriteFile(filepath.Join(f.home, "ssh"), []byte(fake), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	for _, args := range [][]string{{"ls", "--active", "--brief"}, {"ls", "--active", "--json", "--brief"}} {
		out := string(cliOutput(t, 0, nil, f.cx, args...))
		for _, job := range []string{"local-running", "local-waiting", "pending", "remote-queued"} {
			if !strings.Contains(out, job) {
				t.Errorf("%v omitted %s: %s", args, job, out)
			}
		}
		for _, job := range []string{"local-done", "remote-failed", "remote-approval"} {
			if strings.Contains(out, job) {
				t.Errorf("%v included %s: %s", args, job, out)
			}
		}
	}
	// The explicit selection overrides the default scope. A repeated host is
	// contacted once, even when computing the usage board or filtering by job.
	marker := filepath.Join(f.home, "ssh-calls")
	t.Setenv("CX_FIXTURE_SSH_CALLS", marker)
	fake = strings.Replace(fake, "#!/bin/sh\n", "#!/bin/sh\necho call >> \"$CX_FIXTURE_SSH_CALLS\"\n", 1)
	if err = os.WriteFile(filepath.Join(f.home, "ssh"), []byte(fake), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CX_HOSTS", "local")
	out := string(cliOutput(t, 0, nil, f.cx, "ls", "--active", "--brief", "--host", "worker", "--host", "worker"))
	if strings.Count(out, "remote-queued") != 1 || strings.Contains(out, "local-running") {
		t.Fatalf("filtered listing: %s", out)
	}
	cliOutput(t, 0, nil, f.cx, "ls", "--active", "--usage", "--brief", "--host", "local")
	cliOutput(t, 0, nil, f.cx, "ls", "--all", "--host", "local", "p/local-running")
	cliOutput(t, 2, nil, f.cx, "ls", "--host", "worker", "--host", "missing")
	cliOutput(t, 2, nil, f.cx, "ls", "--host", "worker", "local:p/local-running")
	t.Setenv("CX_HOSTS", "local,local")
	out = string(cliOutput(t, 0, nil, f.cx, "ls", "--all", "--brief"))
	if strings.Count(out, "p/local-running") != 1 {
		t.Fatalf("duplicate default host: %s", out)
	}
	t.Setenv("CX_HOSTS", "worker,missing")
	cliOutput(t, 2, nil, f.cx, "ls", "--all")
	if calls, readErr := os.ReadFile(marker); readErr != nil || string(calls) != "call\n" {
		t.Fatalf("selected SSH calls: %q (%v)", calls, readErr)
	}
	// Qualified batch receipts span sessions and override the default host list.
	batchArgs := []string{"ls", "--all", "--json", "--brief", "--job", "local:p/pending",
		"--job", "worker:p/remote-queued", "--job", "worker:p/remote-failed", "--job", "worker:p/remote-queued"}
	rows, _ := cliStreams(t, 0, nil, f.cx, batchArgs...)
	seen := map[string]string{}
	for line := range strings.Lines(string(rows)) {
		var row fields
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatal(err)
		}
		key := fmt.Sprint(row["host"], ":", listingJobID(row))
		if _, ok := seen[key]; ok {
			t.Fatalf("duplicate listing for %s", key)
		}
		seen[key] = fmt.Sprint(row["status"])
	}
	if len(seen) != 3 || seen["local:p/pending"] != "submitting" || seen["worker:p/remote-queued"] != "queued" || seen["worker:p/remote-failed"] != "failed" {
		t.Fatalf("selected batch listing: %v", seen)
	}
	cliOutput(t, 2, nil, f.cx, "ls", "--job", "p/unqualified")
	cliOutput(t, 2, nil, f.cx, "ls", "--job", "unknown:p/missing")
	cliOutput(t, 2, nil, f.cx, "ls", "--host", "local", "--job", "worker:p/remote-queued")
	if calls, readErr := os.ReadFile(marker); readErr != nil || string(calls) != "call\ncall\n" {
		t.Fatalf("batch SSH calls: %q (%v)", calls, readErr)
	}
}

func TestSelectedReceiptWhileNodeUnavailable(t *testing.T) {
	newControllerFixture(t)
	dir, err := submissionDir("worker", "p/registered")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err = writeJSON(filepath.Join(dir, "submission.json"), submissionProgress{State: "submitted", Host: "worker", Project: "p", Job: "registered"}); err != nil {
		t.Fatal(err)
	}
	o := ctlOptions{jobsByHost: map[string][]string{"worker": {"p/registered"}}}
	rows, err := mergeSubmissionRows(t.Context(), "worker", "", o, nil, true)
	if err != nil || len(rows) != 1 || rows[0]["status"] != "submitted" || rows[0]["node_unavailable"] != true {
		t.Fatalf("offline registration: %v, %v", rows, err)
	}
	live := []fields{{"project": "p", "job": "registered", "status": "running"}}
	for _, failed := range []bool{false, true} {
		rows, err = mergeSubmissionRows(t.Context(), "worker", "", o, live, failed)
		if err != nil || len(rows) != 1 || rows[0]["status"] != "running" {
			t.Fatalf("node observation: %v, %v", rows, err)
		}
	}
	rows, err = mergeSubmissionRows(t.Context(), "worker", "", o, nil, false)
	if err != nil || len(rows) != 0 {
		t.Fatalf("registration outlived healthy node: %v, %v", rows, err)
	}
}

func TestBriefListReportsCacheWarningOncePerHost(t *testing.T) {
	f := newControllerFixture(t)
	root := filepath.Join(f.home, "state")
	cliOutput(t, 0, nil, f.cx, "host", "local", "--set", "cache_max_bytes=1")
	guard, err := lockCachePublication(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	closeBestEffort(guard)
	if err = writeJSON(cacheScanPath(root), cacheScanStamp{PinnedBytes: 2}); err != nil {
		t.Fatal(err)
	}
	for _, s := range []status{
		{Project: "p", Job: "one", State: "done", RunID: "one"},
		{Project: "p", Job: "two", State: "done", RunID: "two"},
		{Project: "p", Job: "three", State: "queued", QueueReason: "test slots full", RunID: "three"},
	} {
		waitFixture(t, root, "p/"+s.Job, s)
	}
	snapWriteTest(t, filepath.Join(f.home, ".config", "cx", "hosts.toml"), "[hosts.worker]\nssh = \"worker\"\nplatform = \"linux/amd64\"\n")
	fake := "#!/bin/sh\nprintf 'cx-wire: ready\\n' >&2\nprintf '%s\\n' '[{\"project\":\"p\",\"job\":\"four\",\"status\":\"done\"}]'\n"
	if err = os.WriteFile(filepath.Join(f.home, "ssh"), []byte(fake), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("CX_HOSTS", "local,worker")
	out, diag := cliStreams(t, 0, nil, f.cx, "ls", "--finished", "--brief", "--all")
	if strings.Count(diag, "pinned cache exceeds") != 1 || !strings.Contains(diag, "cx host local --cache") ||
		strings.Contains(diag, "worker") || strings.Contains(string(out), "cache over budget") {
		t.Fatalf("cache diagnostic: stdout=%s stderr=%s", out, diag)
	}
	for _, row := range []string{"p/one\tlocal\tdone\t", "p/two\tlocal\tdone\t", "p/three\tlocal\tqueued (test slots full)\t", "p/four\tworker\tdone\t"} {
		if !strings.Contains(string(out), row) {
			t.Errorf("missing %q: %s", row, out)
		}
	}
	full, diag := cliStreams(t, 0, nil, f.cx, "ls", "--finished", "--all")
	if strings.Contains(string(full), "cache warning") || strings.Count(diag, "pinned cache exceeds") != 1 {
		t.Fatalf("full cache warning: stdout=%s stderr=%s", full, diag)
	}
	jsonRows, diag := cliStreams(t, 0, nil, f.cx, "ls", "--brief", "--all", "--json")
	if strings.Count(string(jsonRows), "\"cache_warning\"") != 3 || strings.Contains(diag, "cx host local --cache") {
		t.Fatalf("structured rows: %s, stderr=%s", jsonRows, diag)
	}
}

func TestRefreshActiveRowsReadsOnlyActiveJobs(t *testing.T) {
	newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	for _, s := range []status{
		{Project: "p", Job: "live", RunID: "live", Session: "fixture", State: "waiting"},
		{Project: "p", Job: "unlisted", RunID: "unlisted", Session: "fixture", State: "waiting"},
	} {
		waitFixture(t, root, s.Project+"/"+s.Job, s)
	}
	hosts, err := loadEndpoints()
	if err != nil {
		t.Fatal(err)
	}
	rows := []fields{
		{"project": "p", "job": "live", "status": "running"},
		{"project": "p", "job": "gone", "status": "running"},
		{"project": "p", "job": "old", "status": "done"},
	}
	got := refreshActiveRows(t.Context(), hosts["local"], "local", rows)
	byJob := map[any]fields{}
	for _, row := range got {
		byJob[row["job"]] = row
	}
	if len(got) != 2 || byJob["live"]["status"] != "waiting" || byJob["live"]["stale"] != false ||
		byJob["old"]["status"] != "done" || byJob["old"]["stale"] != nil {
		t.Fatalf("refreshed rows: %v", got)
	}
}

func TestBriefSessionListing(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	add := func(job, session string) {
		t.Helper()
		s := status{Project: "p", Job: job, Session: session, RunID: job, State: "done", LastEvent: time.Now()}
		if err := writeFixtureStatus(filepath.Join(root, "p", job), s); err != nil {
			t.Fatal(err)
		}
	}
	add("outside", "different")
	cliOutput(t, 0, nil, f.cx, "ls", "--brief", "--all-sessions")
	add("inside", "fixture")
	// Reading unrelated request metadata would break the scoped listing.
	if err := os.WriteFile(filepath.Join(root, "p", "outside", "request.json"), []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	live, diag := cliStreams(t, 0, nil, f.cx, "ls", "--brief")
	if !bytes.Contains(live, []byte("p/inside")) || bytes.Contains(live, []byte("outside")) || !strings.Contains(diag, "1 jobs from other sessions") || strings.Contains(diag, "last successful observation") {
		t.Fatalf("live: %s %s", live, diag)
	}
	hs, err := loadEndpoints()
	if err != nil {
		t.Fatal(err)
	}
	h := hs["local"]
	if reg := cachedCloseRegistration(h, "local", "p/inside"); reg.RunID != "inside" {
		t.Fatalf("scoped registration: %+v", reg)
	}
	full, err := loadLSSnapshot(h, "local")
	if err != nil || len(full.Jobs) != 1 || full.Jobs[0]["job"] != "outside" {
		t.Fatalf("full listing lost: %+v %v", full, err)
	}
	if err = os.Rename(root, root+"-offline"); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(root, nil, 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		flags        []string
		want, absent string
	}{
		{nil, "inside", "outside"}, {[]string{"--all-sessions"}, "outside", "inside"}, {[]string{"--session", "different"}, "outside", "inside"},
	} {
		out := cliOutput(t, 1, nil, f.cx, append([]string{"ls", "--brief", "--json"}, tc.flags...)...)
		var row fields
		if err = json.Unmarshal(out, &row); err != nil || row["job"] != tc.want || row["stale"] != true || bytes.Contains(out, []byte(tc.absent)) {
			t.Fatalf("offline %v: %s %v", tc.flags, out, err)
		}
	}
}

func TestBriefSessionOlderNode(t *testing.T) {
	f := newControllerFixture(t)
	setupPrefetchSSH(t, f, `
case "$request" in
  *'"session-rows","fixture"'*) echo 'cxrun: invalid job id ""' >&2; exit 1 ;;
  *'"rows","",""'*) echo '[{"project":"p","job":"live","session":"fixture","status":"running"},{"project":"q","job":"hidden","session":"other","status":"done"}]' ;;
  *) exit 3 ;;
esac
`)
	out, diag := cliStreams(t, 0, nil, f.cx, "ls", "--host", "remote", "--brief")
	if !bytes.Contains(out, []byte("p/live")) || bytes.Contains(out, []byte("hidden")) || !strings.Contains(diag, "1 jobs from other sessions") || strings.Contains(diag, "invalid job id") {
		t.Fatalf("legacy listing: %s %s", out, diag)
	}
}
