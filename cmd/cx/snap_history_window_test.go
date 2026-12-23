package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWeekStart(t *testing.T) {
	for in, want := range map[string]string{
		"2026-12-13T05:00:00Z": "2026-12-07", // Sunday
		"2026-12-07T00:00:00Z": "2026-12-07", // Monday
		"2026-12-09T23:59:59Z": "2026-12-07",
		"2026-12-14T00:00:01Z": "2026-12-14",
	} {
		at, _ := time.Parse(time.RFC3339, in)
		if got := weekStart(at).Format(time.DateOnly); got != want {
			t.Errorf("weekStart(%s) = %s, want %s", in, got, want)
		}
	}
}

// One commit per day; windows resolve per repository and stay put within a week.
func TestHistoryWindowAlignsToWeek(t *testing.T) {
	ctx := snapTestCtx(t)
	src := filepath.Join(t.TempDir(), "src")
	if err := os.MkdirAll(src, 0700); err != nil {
		t.Fatal(err)
	}
	cliOutput(t, 0, nil, "git", "-C", src, "init", "-q")
	commit := func(day string) string {
		t.Helper()
		snapWriteTest(t, filepath.Join(src, "note"), day)
		cliOutput(t, 0, nil, "git", "-C", src, "add", "--all")
		date := day + "T12:00:00Z"
		cmd := []string{"-C", src, "-c", "user.name=fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", day}
		t.Setenv("GIT_AUTHOR_DATE", date)
		t.Setenv("GIT_COMMITTER_DATE", date)
		cliOutput(t, 0, nil, "git", cmd...)
		return string(cliOutput(t, 0, nil, "git", "-C", src, "rev-parse", "HEAD"))[:40]
	}
	var ids []string
	for d := 1; d <= 16; d++ { // 2026-12-01 (Tue) .. 2026-12-16 (Wed)
		ids = append(ids, commit(fmt.Sprintf("2026-12-%02d", d)))
	}
	g := snapGit{ctx: ctx, dir: src}
	head := ids[len(ids)-1]
	// The week of 12-09 starts Monday 12-07; the last commit before it is 12-06.
	for _, history := range []string{"since:2026-12-09", "since:2026-12-07", "since:2026-12-13"} {
		got, err := resolveHistoryWindow(g, history, head)
		if err != nil || got != ids[5]+"..HEAD" {
			t.Fatalf("%s = %q, %v; want the 12-06 commit", history, got, err)
		}
	}
	// Depth 3 lands on 12-13 (Sunday), so the window extends to Monday 12-07 as well.
	if got, err := resolveHistoryWindow(g, "depth:3", head); err != nil || got != ids[5]+"..HEAD" {
		t.Fatalf("depth:3 = %q, %v", got, err)
	}
	// A window older than the repository keeps its whole history.
	if got, err := resolveHistoryWindow(g, "since:2026-01-01", head); err != nil || got != "HEAD" {
		t.Fatalf("old window = %q, %v", got, err)
	}
	if got, err := resolveHistoryWindow(g, "depth:500", head); err != nil || got != "HEAD" {
		t.Fatalf("deep window = %q, %v", got, err)
	}
	// Two snapshots with the same window share one history store, so sends stay incremental.
	first, m1, err := Freeze(ctx, src, FreezeOptions{History: "since:2026-12-09"})
	if err != nil {
		t.Fatal(err)
	}
	commit("2026-12-17")
	second, m2, err := Freeze(ctx, src, FreezeOptions{History: "since:2026-12-09"})
	if err != nil || first == second {
		t.Fatalf("second freeze: %v", err)
	}
	if k1, k2 := m1.Repositories[0].key(), m2.Repositories[0].key(); k1 != k2 {
		t.Fatalf("history store changed for the same window: %s != %s", k1, k2)
	}
	// A depth window keeps its store until its Nth commit crosses into a new week.
	commit("2026-12-18")
	_, m3, err := Freeze(ctx, src, FreezeOptions{History: "depth:2"}) // 2nd back: 12-16, week of 12-14
	if err != nil {
		t.Fatal(err)
	}
	commit("2026-12-19")
	_, m4, err := Freeze(ctx, src, FreezeOptions{History: "depth:2"}) // 2nd back: 12-17, same week
	if err != nil || m3.Repositories[0].key() != m4.Repositories[0].key() {
		t.Fatalf("depth window moved within a week: %v", err)
	}
}

// End to end: the job's checkout carries only the windowed history.
func TestRunWithHistorySince(t *testing.T) {
	f := newControllerFixture(t)
	src := filepath.Join(t.TempDir(), "src")
	if err := os.MkdirAll(src, 0700); err != nil {
		t.Fatal(err)
	}
	cliOutput(t, 0, nil, "git", "-C", src, "init", "-q")
	for d := 1; d <= 16; d++ {
		day := fmt.Sprintf("2026-12-%02d", d)
		snapWriteTest(t, filepath.Join(src, "note"), day)
		cliOutput(t, 0, nil, "git", "-C", src, "add", "--all")
		t.Setenv("GIT_AUTHOR_DATE", day+"T12:00:00Z")
		t.Setenv("GIT_COMMITTER_DATE", day+"T12:00:00Z")
		cliOutput(t, 0, nil, "git", "-C", src, "-c", "user.name=fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", day)
	}
	cliOutput(t, 0, nil, f.cx, "run", "local", src, "window", "--project", "p", "--with-history-since", "2026-12-09",
		"--sync", "--cmd", "--", "git", "rev-list", "--count", "HEAD")
	out := cliOutput(t, 0, nil, f.cx, "result", "local:p/window", "--wait", "--log", "--timeout", "2m")
	// Commits from Monday 12-07 through 12-16 (10), plus the boundary commit 12-06 kept as the shallow root.
	if got := strings.TrimSpace(string(out)); !strings.HasSuffix(got, "10") && !strings.HasSuffix(got, "11") {
		t.Fatalf("job history = %q commits, want the 12-07.. window", got)
	}
	cliStreams(t, 2, nil, f.cx, "run", "local", src, "both", "--project", "p", "--with-history", "--with-history-depth", "3", "--cmd", "--", "true")
}
