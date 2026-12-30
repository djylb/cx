package main

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

func TestOutboxAllFilters(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	for _, tag := range []string{"a-ended", "b-idle"} {
		s := status{Project: "p", Job: tag, RunID: tag, Engine: "codex", State: "waiting"}
		r := waitFixture(t, root, "p/"+tag, s)
		id, _, _, err := captureJobIdentity(r.dir)
		if err != nil {
			t.Fatal(err)
		}
		if err = appendMail(t.Context(), r.dir, id, "ask", &agentMail{Type: "ask", To: "parent", Question: tag}); err != nil {
			t.Fatal(err)
		}
		if tag == "a-ended" {
			r.s.State = "failed"
			if err = r.saveTerminal(); err != nil {
				t.Fatal(err)
			}
		}
	}
	list := func(args ...string) string {
		t.Helper()
		var jobs []string
		dec := json.NewDecoder(strings.NewReader(string(cliOutput(t, 0, nil, f.cx, append([]string{"outbox", "--any"}, args...)...))))
		for dec.More() {
			var row outboxRow
			if err := dec.Decode(&row); err != nil {
				t.Fatal(err)
			}
			jobs = append(jobs, row.Source)
		}
		return strings.Join(jobs, " ")
	}
	for _, c := range []struct {
		args string
		want string
	}{
		{"", "local:p/a-ended local:p/b-idle"},
		{"--host local", "local:p/a-ended local:p/b-idle"},
		{"--active", "local:p/b-idle"},
		{"--active --host local --to parent --latest", "local:p/b-idle"},
		{"--active --project other", ""},
	} {
		if got := list(strings.Fields(c.args)...); got != c.want {
			t.Errorf("outbox --any %s: %q, want %q", c.args, got, c.want)
		}
	}
	for _, args := range [][]string{{"--any", "--host", "missing"}, {"p/b-idle", "--active"}, {"p/b-idle", "--host", "local"}} {
		cliOutput(t, 2, nil, f.cx, append([]string{"outbox"}, args...)...)
	}
}
