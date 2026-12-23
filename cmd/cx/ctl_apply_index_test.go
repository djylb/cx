package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func applyIndexGit(t *testing.T, g snapGit, args ...string) string {
	t.Helper()
	out, err := g.get(args...)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func applyIndexBytes(t *testing.T, index string) []byte {
	t.Helper()
	data, err := os.ReadFile(index)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func applyIndexFixture(t *testing.T, member string) applyPlan {
	t.Helper()
	ctx, cancel := fixtureContext(t)
	t.Cleanup(cancel)
	g := snapGit{ctx: ctx, dir: t.TempDir()}
	applyIndexGit(t, g, "init", "-q")
	for name, text := range map[string]string{"tracked": "original\n", "empty": ""} {
		if err := os.WriteFile(filepath.Join(g.dir, name), []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	applyIndexGit(t, g, "add", "tracked", "empty")
	applyIndexGit(t, g, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "fixture")
	index, _, err := applyTargetIndex(g)
	if err != nil {
		t.Fatal(err)
	}
	original := applyIndexBytes(t, index)
	planned := filepath.Join(t.TempDir(), "index")
	if err = os.WriteFile(planned, original, 0600); err != nil {
		t.Fatal(err)
	}
	work := g
	work.env = []string{"GIT_INDEX_FILE=" + planned}
	applyIndexGit(t, work, "update-index", "--chmod=+x", "tracked")
	return applyPlan{repo: member, git: g, index: index, head: applyIndexGit(t, g, "rev-parse", "HEAD"),
		original: original, final: applyIndexBytes(t, planned)}
}

func TestInstallPlansIndexStatRefresh(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail bool
	}{
		{"install", false},
		{"rollback", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := applyIndexFixture(t, "member")
			older := time.Now().Add(-24 * time.Hour)
			if err := os.Chtimes(filepath.Join(plan.git.dir, "tracked"), older, older); err != nil {
				t.Fatal(err)
			}
			applyIndexGit(t, plan.git, "update-index", "--refresh")
			refreshed := applyIndexBytes(t, plan.index)
			if bytes.Equal(plan.original, refreshed) {
				t.Fatal("Git did not refresh stat cache")
			}
			recordErr := errors.New("record rejected")
			err := installPlans([]applyPlan{plan}, func() error {
				if installed := applyIndexBytes(t, plan.index); !bytes.Equal(installed, plan.final) {
					t.Fatal("record called before index installation")
				}
				if tc.fail {
					return recordErr
				}
				return nil
			})
			want := plan.final
			if tc.fail {
				if !errors.Is(err, recordErr) || errors.Is(err, errApplyRollback) {
					t.Fatalf("unexpected rollback result: %v", err)
				}
				want = refreshed
			} else if err != nil {
				t.Fatal(err)
			}
			if actual := applyIndexBytes(t, plan.index); !bytes.Equal(actual, want) {
				t.Fatal("index differs from expected installation or rollback bytes")
			}
		})
	}
}

func TestInstallPlansRollbackAfterCancellation(t *testing.T) {
	for _, tc := range []struct{ eol, newline string }{{"lf", "\n"}, {"crlf", "\r\n"}} {
		t.Run(tc.eol, func(t *testing.T) {
			testInstallPlansRollback(t, tc.eol, tc.newline)
		})
	}
}

func testInstallPlansRollback(t *testing.T, eol, newline string) {
	t.Helper()
	plan := applyIndexFixture(t, "member")
	snapWriteTest(t, filepath.Join(plan.git.dir, ".git", "info", "attributes"), "tracked text eol="+eol+"\n")
	tracked := filepath.Join(plan.git.dir, "tracked")
	updated := []byte("updated" + newline)
	if err := os.WriteFile(tracked, updated, 0600); err != nil {
		t.Fatal(err)
	}
	applyIndexGit(t, plan.git, "add", "tracked")
	plan.final = applyIndexBytes(t, plan.index)
	delta, err := plan.git.input(nil, "diff", "--cached", "--binary", "--", "tracked")
	if err != nil {
		t.Fatal(err)
	}
	plan.delta = delta
	applyIndexGit(t, plan.git, "restore", "--staged", "--worktree", "tracked")
	original := applyIndexBytes(t, tracked)
	if !bytes.Equal(original, []byte("original"+newline)) {
		t.Fatalf("unexpected checkout before installation: %q", original)
	}
	plan.original = applyIndexBytes(t, plan.index)
	workIndex := filepath.Join(t.TempDir(), "index")
	if err = os.WriteFile(workIndex, plan.original, 0600); err != nil {
		t.Fatal(err)
	}
	plan.work = plan.git
	plan.work.env = []string{"GIT_INDEX_FILE=" + workIndex}
	ctx, cancel := context.WithCancel(plan.git.ctx)
	defer cancel()
	plan.git.ctx, plan.work.ctx = ctx, ctx

	err = installPlans([]applyPlan{plan}, func() error {
		if data := applyIndexBytes(t, tracked); !bytes.Equal(data, updated) {
			return fmt.Errorf("record called with unexpected worktree content %q", data)
		}
		cancel()
		return ctx.Err()
	})
	if !errors.Is(err, context.Canceled) || errors.Is(err, errApplyRollback) {
		t.Fatalf("unexpected rollback result: %v", err)
	}
	if data := applyIndexBytes(t, tracked); !bytes.Equal(data, original) {
		t.Fatalf("rollback left worktree content %q", data)
	}
	if data := applyIndexBytes(t, plan.index); !bytes.Equal(data, plan.original) {
		t.Fatal("rollback left the installed index")
	}
}

func TestWriteApplyLogSyncFailure(t *testing.T) {
	syncErr := errors.New("apply log sync failed")
	for _, tc := range []struct {
		name      string
		directory bool
	}{
		{"before rename", false},
		{"after rename", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.directory && runtime.GOOS == "windows" {
				t.Skip("atomic writes on Windows omit directory sync")
			}
			log := filepath.Join(t.TempDir(), "apply-log.jsonl")
			previous := []byte("{\"operation\":\"previous\"}\n")
			if err := os.WriteFile(log, previous, 0600); err != nil {
				t.Fatal(err)
			}
			next := append(bytes.Clone(previous), []byte("{\"operation\":\"next\"}\n")...)
			err := writeApplyLog(log, next, func(f *os.File) error {
				info, statErr := f.Stat()
				if statErr != nil {
					return statErr
				}
				if info.IsDir() == tc.directory {
					return syncErr
				}
				return f.Sync()
			})
			want := previous
			if tc.directory {
				if err != nil {
					t.Fatalf("published receipt reported failure: %v", err)
				}
				want = next
			} else if !errors.Is(err, syncErr) {
				t.Fatalf("failed publication returned %v", err)
			}
			if got := applyIndexBytes(t, log); !bytes.Equal(got, want) {
				t.Fatalf("unexpected receipt state %q", got)
			}
		})
	}
}

func TestInstallPlansIndexConcurrentChanges(t *testing.T) {
	first := applyIndexFixture(t, "first")
	stageConflict := func(t *testing.T, p applyPlan) {
		t.Helper()
		blob := applyIndexGit(t, p.git, "rev-parse", "HEAD:tracked")
		entries := fmt.Appendf(nil, "0 %s\ttracked\x00100644 %s 2\ttracked\x00", strings.Repeat("0", len(blob)), blob)
		if _, err := p.git.input(entries, "update-index", "-z", "--index-info"); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name   string
		change func(*testing.T, applyPlan)
	}{
		{"content", func(t *testing.T, p applyPlan) {
			blob := applyIndexGit(t, p.git, "rev-parse", "HEAD:empty")
			applyIndexGit(t, p.git, "update-index", "--cacheinfo", "100644,"+blob+",tracked")
		}},
		{"mode", func(t *testing.T, p applyPlan) {
			applyIndexGit(t, p.git, "update-index", "--chmod=+x", "tracked")
		}},
		{"stage", stageConflict},
		{"resolve undo", func(t *testing.T, p applyPlan) {
			stageConflict(t, p)
			applyIndexGit(t, p.git, "add", "tracked")
		}},
		{"assume unchanged", func(t *testing.T, p applyPlan) {
			applyIndexGit(t, p.git, "update-index", "--assume-unchanged", "tracked")
		}},
		{"skip worktree", func(t *testing.T, p applyPlan) {
			applyIndexGit(t, p.git, "update-index", "--skip-worktree", "tracked")
			applyIndexGit(t, p.git, "config", "core.sparseCheckout", "true")
		}},
		{"intent to add", func(t *testing.T, p applyPlan) {
			applyIndexGit(t, p.git, "rm", "--cached", "-q", "empty")
			applyIndexGit(t, p.git, "add", "-N", "empty")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			second := applyIndexFixture(t, "second")
			tc.change(t, second)
			concurrent := applyIndexBytes(t, second.index)
			err := installPlans([]applyPlan{first, second}, func() error {
				t.Fatal("record called after stale preflight")
				return nil
			})
			if err == nil || !strings.Contains(err.Error(), "index changed during preflight") ||
				!strings.Contains(err.Error(), `"second"`) || !strings.Contains(err.Error(), fmt.Sprintf("%q", second.index)) {
				t.Fatalf("missing member/index preflight diagnostic: %v", err)
			}
			if actual := applyIndexBytes(t, first.index); !bytes.Equal(actual, first.original) {
				t.Fatal("failed preflight overwrote first member")
			}
			if actual := applyIndexBytes(t, second.index); !bytes.Equal(actual, concurrent) {
				t.Fatal("failed preflight overwrote concurrent index mutation")
			}
			for _, p := range []applyPlan{first, second} {
				if _, err := os.Stat(p.index + ".lock"); !os.IsNotExist(err) {
					t.Fatalf("index lock left after preflight: %v", err)
				}
			}
		})
	}
}
