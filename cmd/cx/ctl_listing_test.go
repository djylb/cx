package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// A repeated listing over SSH transfers only rows that differ from the cached
// listing, and still equals a full one.
func TestListTransfersOnlyChangedRows(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	put := func(job, state string) {
		t.Helper()
		waitFixture(t, root, "p/"+job, status{Project: "p", Job: job, RunID: job, Session: "fixture", State: state})
	}
	for i := range 6 {
		put("job-"+strconv.Itoa(i), "done")
	}
	calls := filepath.Join(f.home, "calls")
	snapWriteTest(t, filepath.Join(f.home, ".config", "cx", "hosts.toml"),
		"[hosts.worker]\nssh = \"worker\"\nplatform = \"linux/amd64\"\ncx = "+strconv.Quote(f.cx)+"\nstate = "+strconv.Quote(root)+"\n")
	old := filepath.Join(f.home, "old-node")
	fake := `#!/bin/sh
request=$(cat)
printf '%s\n' "$request" >>` + shellQuote(calls) + `
case "$request" in
  *'"row-digests"'*)
    if test -e ` + shellQuote(old) + `; then
      echo 'cx-wire: ready' >&2
      echo 'invalid job id ""' >&2
      exit 1
    fi;;
esac
printf '%s\n' "$request" | ` + shellQuote(f.cx) + ` node wire
`
	if err := os.WriteFile(filepath.Join(f.home, "ssh"), []byte(fake), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("CX_HOSTS", "worker")
	list := func(wantCalls ...string) []fields {
		t.Helper()
		if err := os.WriteFile(calls, nil, 0600); err != nil {
			t.Fatal(err)
		}
		var rows []fields
		out := cliOutput(t, 0, nil, f.cx, "ls", "--all", "--json")
		for line := range strings.Lines(string(out)) {
			var row fields
			if err := decodeRows([]byte(line), &row); err != nil {
				t.Fatalf("%v: %s", err, line)
			}
			rows = append(rows, row)
		}
		b, err := os.ReadFile(calls)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for line := range strings.Lines(string(b)) {
			var request invocation
			if err := json.Unmarshal([]byte(line), &request); err != nil {
				t.Fatal(err)
			}
			if len(request.Args) > 0 {
				got = append(got, strings.TrimSpace(strings.Join(request.Args, " ")))
			}
		}
		if strings.Join(got, ",") != strings.Join(wantCalls, ",") {
			t.Fatalf("node calls = %q, want %q (%s)", got, wantCalls, b)
		}
		return rows
	}
	if rows := list("rows"); len(rows) != 6 {
		t.Fatalf("first listing: %v", rows)
	}
	if rows := list("row-digests"); len(rows) != 6 {
		t.Fatalf("unchanged listing: %v", rows)
	}
	if err := os.RemoveAll(filepath.Join(root, "p", "job-5")); err != nil {
		t.Fatal(err)
	}
	put("job-6", "failed")
	rows := list("row-digests", "rows   p/job-6")
	if len(rows) != 6 || rows[5]["job"] != "job-6" || rows[5]["status"] != "failed" {
		t.Fatalf("changed listing: %v", rows)
	}
	snapWriteTest(t, old, "")
	if rows = list("row-digests", "rows"); len(rows) != 6 {
		t.Fatalf("listing from an older node: %v", rows)
	}
}

func TestRowDigestMatchesAfterTransfer(t *testing.T) {
	row := fields{"project": "p", "job": "a", "n": 12.5, "nested": struct {
		Z int
		A string
	}{1, "<x>"}, "usage": json.RawMessage(`{"b":1,"a":2}`)}
	want, err := rowDigest(row)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal([]fields{row})
	if err != nil {
		t.Fatal(err)
	}
	var rows []fields
	if err = decodeRows(b, &rows); err != nil {
		t.Fatal(err)
	}
	rows[0]["cache_warning"] = "host value"
	if got, err := rowDigest(rows[0]); err != nil || got != want {
		t.Fatalf("digest after transfer = %s, want %s (%v)", got, want, err)
	}
	rows[0]["job"] = "b"
	if got, err := rowDigest(rows[0]); err != nil || got == want {
		t.Fatalf("digest ignored a change: %s (%v)", got, err)
	}
}
