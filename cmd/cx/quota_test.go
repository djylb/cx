package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

func quotaRunner(t *testing.T, root, job string, clock timeshim.Clock) *runner {
	t.Helper()
	r := waitFixture(t, root, "p/"+job, status{Project: "p", Job: job, Session: "manager", RunID: "run-" + job, Engine: "codex", State: "running", Turn: "one"})
	r.root, r.clock = root, clock
	log, err := openJobFile(filepath.Join(r.dir, "progress.log"), jobFileAppend)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeBestEffort(log) })
	r.log = log
	return r
}

func quotaReadingOf(percent int, reset int64) rateLimitSnapshot {
	return rateLimitSnapshot{LimitID: "codex", Primary: &rateLimitReading{UsedPercent: percent, ResetsAt: &reset, WindowDurationMins: 10080}}
}

func quotaNotices(t *testing.T, r *runner) []int {
	t.Helper()
	out := []int{}
	err := readMail(r.dir, 0, func(m agentMail) error {
		if m.Type == quotaWarningMail {
			out = append(out, m.QuotaWarning.Threshold)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestQuotaWarnsOncePerWindow(t *testing.T) {
	root := t.TempDir()
	clock := timeshim.NewFake(time.Date(2026, 12, 30, 1, 0, 0, 0, time.UTC))
	reset := clock.Now().Add(100 * time.Hour).Unix()
	a, b := quotaRunner(t, root, "a", clock), quotaRunner(t, root, "b", clock)
	other := quotaRunner(t, root, "other", clock)
	other.s.Session = "second"
	off := quotaRunner(t, root, "off", clock)
	off.s.Session, off.c.QuotaWarn = "third", []int{}
	for _, percent := range []int{79, 80, 81, 96, 97} {
		for _, r := range []*runner{a, b, other, off} {
			r.updateRateLimit(quotaReadingOf(percent, reset+int64(percent%3)))
		}
		clock.Advance(time.Minute)
	}
	a.updateRateLimit(quotaReadingOf(1, reset+7*86400))
	b.updateRateLimit(quotaReadingOf(85, reset+7*86400))
	for _, tc := range []struct {
		r    *runner
		want []int
	}{{a, []int{80, 95}}, {b, []int{80}}, {other, []int{80, 95}}, {off, []int{}}} {
		if got := quotaNotices(t, tc.r); !slices.Equal(got, tc.want) {
			t.Errorf("%s warned at %v, want %v", tc.r.s.Job, got, tc.want)
		}
	}
}

func TestQuotaUsageLogsDeltas(t *testing.T) {
	root := t.TempDir()
	clock := timeshim.NewFake(time.Date(2026, 12, 30, 1, 0, 0, 0, time.UTC))
	r := quotaRunner(t, root, "a", clock)
	use := func(total, last int64) {
		t.Helper()
		data, err := json.Marshal(fields{"total": fields{"totalTokens": total, "inputTokens": total, "cachedInputTokens": 0, "outputTokens": 0}, "last": fields{"totalTokens": last, "inputTokens": last, "cachedInputTokens": 0, "outputTokens": 0}})
		if err != nil {
			t.Fatal(err)
		}
		r.s.Usage = data
		r.trackUsage()
	}
	use(1000, 10) // 990 tokens belong to earlier runners
	use(1050, 50)
	r.flushUsage()
	r.flushUsage()
	clock.Advance(quotaUsageInterval)
	use(1100, 50)
	use(30, 30) // the engine restarted its counter
	r.flushUsage()
	entries, err := readQuota(quotaAccount(root, "codex", ""), clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	var got []int64
	for _, entry := range entries {
		got = append(got, entry.Tokens.Total)
	}
	if !slices.Equal(got, []int64{60, 50, 30}) {
		t.Fatalf("logged %v", got)
	}
	if merged := compactQuota(entries, clock.Now().Add(-time.Hour)); len(merged) != 1 || merged[0].Tokens.Total != 140 || merged[0].Job != "p/a" {
		t.Fatalf("merged %+v", merged)
	}
}

func TestQuotaPeriods(t *testing.T) {
	at := func(day, hour int) time.Time { return time.Date(2026, 12, day, hour, 0, 0, 0, time.UTC) }
	first, second := at(30, 5).Unix(), at(30, 5).Unix()+7*86400
	reading := func(when time.Time, percent int, reset int64) quotaEntry {
		return quotaEntry{Kind: quotaReading, Time: when, UsedPercent: percent, ResetAt: &reset, Minutes: 10080, quotaWindow: quotaWindow{"codex", "primary"}}
	}
	used := func(when time.Time, job string, total int64) quotaEntry {
		return quotaEntry{Kind: quotaUsage, Time: when, Job: job, Tokens: &quotaTokens{Total: total}}
	}
	entries := compactQuota([]quotaEntry{
		reading(at(27, 1), 10, first), reading(at(28, 1), 20, first),
		reading(at(29, 1), 50, first), reading(at(29, 2), 49, first), reading(at(29, 3), 60, first),
		used(at(29, 1), "p/a", 300), used(at(29, 2), "p/b", 600), used(at(29, 3), "p/c", 100),
		reading(at(30, 1), 90, first), reading(at(30, 6), 4, second), reading(at(30, 6), 90, first), reading(at(30, 7), 9, second),
	}, at(29, 0))
	got := quotaPeriods(entries, quotaByDay, at(29, 0), time.UTC, 2)
	if len(got) != 2 {
		t.Fatalf("periods = %+v", got)
	}
	if use := got[0].Limits[0]; use.From != 20 || use.Used != 60 || use.Consumed != 40 {
		t.Fatalf("first day = %+v", use)
	}
	if use := got[1].Limits[0]; use.From != 60 || use.Used != 9 || use.Consumed != 39 || *use.ResetAt != second {
		t.Fatalf("day with a reset = %+v", use)
	}
	jobs := got[0].Jobs
	if len(jobs) != 2 || jobs[0].Job != "p/b" || jobs[0].Share != 60 || got[0].Omitted != 1 {
		t.Fatalf("jobs = %+v, omitted %d", jobs, got[0].Omitted)
	}
	var text strings.Builder
	if err := (quotaReport{Host: "h", Engine: "codex", By: quotaByDay, Periods: got}).write(&text); err != nil || !strings.Contains(text.String(), "codex 7d: 20% -> 60%, consumed 40%") {
		t.Fatalf("%v\n%s", err, text.String())
	}
}

func TestQuotaLogDropsOldMonths(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"2025-11.jsonl", "2025-12.jsonl", "2026-11.jsonl"} {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := appendQuota(dir, time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC), quotaEntry{Kind: quotaReading}); err != nil {
		t.Fatal(err)
	}
	names, err := filepath.Glob(filepath.Join(dir, "*.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	for i := range names {
		names[i] = filepath.Base(names[i])
	}
	if !slices.Equal(names, []string{"2025-12.jsonl", "2026-11.jsonl", "2026-12.jsonl"}) {
		t.Fatal(names)
	}
}

func TestQuotaWarnSetting(t *testing.T) {
	for value, want := range map[string][]int{"": {}, "70": {70}, "80, 95": {80, 95}} {
		if got, err := parseQuotaWarn(value); err != nil || got == nil || !slices.Equal(got, want) {
			t.Errorf("parseQuotaWarn(%q) = %v, %v", value, got, err)
		}
	}
	for _, value := range []string{"0", "101", "x"} {
		if _, err := parseQuotaWarn(value); err == nil {
			t.Errorf("accepted %q", value)
		}
	}
}

func TestWaitAnyReportsQuotaWarning(t *testing.T) {
	ctx, cancel := fixtureContext(t)
	defer cancel()
	root := t.TempDir()
	clock := timeshim.NewFake(time.Unix(100, 0))
	r := quotaRunner(t, root, "a", clock)
	baseline, err := initialWaitBaseline(ctx, root, "", false)
	if err != nil {
		t.Fatal(err)
	}
	r.updateRateLimit(quotaReadingOf(83, 9000))
	if len(quotaNotices(t, r)) != 1 {
		t.Fatal("no warning was sent")
	}
	report, err := pollWaitAny(ctx, root, waitPollRequest{SkipNotices: true}, baseline)
	if err != nil {
		t.Fatal(err)
	}
	if w := report.QuotaWarning; report.Event != "outbox" || report.OutboxType != quotaWarningMail || w == nil || w.UsedPercent != 83 || w.Threshold != 80 || *w.ResetAt != 9000 {
		t.Fatalf("report = %+v", report)
	}
}
