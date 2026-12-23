package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
)

// A concurrent listing keeps directory order, counts hidden jobs, stops when
// the visitor does and reports a load error.
func TestMapSelectedJobs(t *testing.T) {
	f := newControllerFixture(t)
	const total = 5
	for i := range total {
		cliOutput(t, 0, nil, f.cx, "exec", "local", "--project", "p", "--tag", fmt.Sprintf("job-%d", i),
			"--session", []string{"even", "odd"}[i%2], "--wait", "--", "git", "--version")
	}
	name := func(s status) (string, bool, error) { return s.Job, true, nil }
	list := func(session string, jobs []string, limit int) ([]string, int) {
		t.Helper()
		var got []string
		var hidden int
		err := mapSelectedJobs(t.Context(), os.Getenv("CXRUN_STATE"), "", session, jobs, &hidden, name, func(job string) (bool, error) {
			got = append(got, job)
			return len(got) == limit, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return got, hidden
	}
	if got, hidden := list("", nil, 0); !slices.Equal(got, []string{"job-0", "job-1", "job-2", "job-3", "job-4"}) || hidden != 0 {
		t.Fatalf("all jobs = %v, hidden %d", got, hidden)
	}
	if got, hidden := list("odd", nil, 0); !slices.Equal(got, []string{"job-1", "job-3"}) || hidden != 3 {
		t.Fatalf("one session = %v, hidden %d", got, hidden)
	}
	if got, _ := list("", []string{"p/job-2"}, 0); !slices.Equal(got, []string{"job-2"}) {
		t.Fatalf("selected job = %v", got)
	}
	if got, _ := list("", nil, 2); !slices.Equal(got, []string{"job-0", "job-1"}) {
		t.Fatalf("stopped listing = %v", got)
	}
	broken := errors.New("broken")
	err := mapSelectedJobs(t.Context(), os.Getenv("CXRUN_STATE"), "", "", nil, nil, func(s status) (string, bool, error) {
		if s.Job == "job-3" {
			return "", false, broken
		}
		return s.Job, true, nil
	}, func(string) (bool, error) { return false, nil })
	if !errors.Is(err, broken) {
		t.Fatalf("load error = %v", err)
	}
	out := cliOutput(t, 0, nil, f.cx, "ls", "--all", "--json")
	if got := bytes.Count(out, []byte(`"job":"job-`)); got != total {
		t.Fatalf("listing has %d rows: %s", got, out)
	}
}
