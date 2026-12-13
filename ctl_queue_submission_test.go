package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRegisteredSubmissionReachesNode(t *testing.T) {
	newControllerFixture(t)
	dir, err := submissionDir("local", "p/running")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	worker, err := lockUntil(t.Context(), filepath.Join(dir, "worker.lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(worker)
	for _, tc := range []struct {
		run     string
		handled bool
	}{{"", true}, {"run-1", false}} {
		if err = writeJSON(filepath.Join(dir, "submission.json"), submissionProgress{State: "submitting", Project: "p", Job: "running", Host: "local", RunID: tc.run}); err != nil {
			t.Fatal(err)
		}
		handled, err := observeSubmission(t.Context(), "local", "p/running", "close", 0)
		if handled != tc.handled || (err != nil) != tc.handled {
			t.Fatalf("run %q: handled=%v err=%v", tc.run, handled, err)
		}
	}
}
