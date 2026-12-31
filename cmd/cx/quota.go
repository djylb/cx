package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/djylb/timeshim"
)

// A node keeps one quota log per engine account under .quota, in monthly files, so the
// history outlives the jobs it came from.
const (
	quotaDir           = ".quota"
	quotaReading       = "reading"
	quotaUsage         = "usage"
	quotaNotice        = "notice"
	quotaWarningMail   = "quota_warning"
	quotaKeepMonths    = 12
	quotaUsageInterval = 10 * time.Minute
	// Resets this close together belong to the same window.
	quotaResetSlack = 600
	// Usage is merged into slots that fit every time zone's hours.
	quotaUsageSlot = 15 * time.Minute
)

type quotaTokens struct {
	Total  int64 `json:"total_tokens"`
	Cached int64 `json:"cached_tokens"`
	Fresh  int64 `json:"fresh_input_tokens"`
	Output int64 `json:"output_tokens"`
}

func (q *quotaTokens) add(o quotaTokens) {
	q.Total += o.Total
	q.Cached += o.Cached
	q.Fresh += o.Fresh
	q.Output += o.Output
}

func (q *quotaTokens) minus(o quotaTokens) quotaTokens {
	return quotaTokens{q.Total - o.Total, q.Cached - o.Cached, q.Fresh - o.Fresh, q.Output - o.Output}
}

func (u *usageCounters) quotaTokens() quotaTokens {
	value := func(n *int64) int64 {
		if n == nil {
			return 0
		}
		return *n
	}
	if u == nil {
		return quotaTokens{}
	}
	return quotaTokens{value(u.Total), value(u.Cached), value(u.Fresh), value(u.Output)}
}

// quotaWindow names one limit of an account. Engines report the same limit from every job.
type quotaWindow struct {
	LimitID string `json:"limit_id,omitempty"`
	Window  string `json:"window,omitempty"`
}

type quotaEntry struct {
	Time    time.Time    `json:"time"`
	ResetAt *int64       `json:"reset_at,omitempty"`
	Tokens  *quotaTokens `json:"tokens,omitempty"`
	Kind    string       `json:"kind"`
	quotaWindow
	Job         string `json:"job,omitempty"`
	Session     string `json:"session,omitempty"`
	Minutes     int    `json:"window_minutes,omitempty"`
	UsedPercent int    `json:"used_percent,omitempty"`
	Threshold   int    `json:"threshold,omitempty"`
}

type quotaWarning struct {
	ResetAt *int64 `json:"reset_at"`
	quotaWindow
	UsedPercent int `json:"used_percent"`
	Threshold   int `json:"threshold"`
}

func (w quotaWarning) text() string {
	reset := ""
	if w.ResetAt != nil {
		reset = ", resets at " + time.Unix(*w.ResetAt, 0).UTC().Format(time.RFC3339)
	}
	return fmt.Sprintf("The account has used %d%% of its %s limit (threshold %d%%%s). Running jobs stop when it reaches 100%%.", w.UsedPercent, w.LimitID, w.Threshold, reset)
}

// quotaTracker is what one runner has already put into the log.
type quotaTracker struct {
	readings map[quotaWindow]quotaEntry
	warned   map[quotaWindow]quotaEntry
	base     *quotaTokens
	flushed  time.Time
	failed   bool
}

func defaultQuotaWarn() []int { return []int{80, 95} }

func parseQuotaWarn(value string) ([]int, error) {
	parts := strings.Split(value, ",")
	out := make([]int, 0, len(parts)) // Empty turns the advisory off; nil would mean the default.
	for _, part := range parts {
		if part = strings.TrimSpace(part); part == "" {
			continue
		}
		n, err := strconv.Atoi(part)
		if err != nil {
			return nil, fmt.Errorf("invalid quota threshold %q", part)
		}
		out = append(out, n)
	}
	return out, checkQuotaWarn(out)
}

func checkQuotaWarn(thresholds []int) error {
	for _, n := range thresholds {
		if n < 1 || n > 100 {
			return fmt.Errorf("invalid quota threshold %d (expected 1–100)", n)
		}
	}
	return nil
}

func sameReset(a, b *int64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a-*b <= quotaResetSlack && *b-*a <= quotaResetSlack
}

func quotaAccount(root, engine, profile string) string {
	name := engine
	if profile != "" {
		name += "@" + profile
	}
	return filepath.Join(root, quotaDir, name)
}

func quotaMonth(t time.Time) string { return t.UTC().Format("2006-01") + ".jsonl" }

// appendQuota adds entries to the account's log. The caller holds its lock.
func appendQuota(dir string, now time.Time, entries ...quotaEntry) error {
	path := filepath.Join(dir, quotaMonth(now))
	if _, err := os.Stat(path); os.IsNotExist(err) {
		oldest := quotaMonth(now.UTC().AddDate(0, 0, 1-now.UTC().Day()).AddDate(0, -quotaKeepMonths, 0))
		names, _ := filepath.Glob(filepath.Join(dir, "*.jsonl"))
		for _, name := range names {
			if filepath.Base(name) < oldest {
				_ = os.Remove(name)
			}
		}
	}
	var data bytes.Buffer
	enc := json.NewEncoder(&data)
	for _, entry := range entries {
		if err := enc.Encode(entry); err != nil {
			return err
		}
	}
	f, err := openJobFile(path, jobFileAppendCreate)
	if err != nil {
		return err
	}
	_, err = f.Write(data.Bytes())
	return errors.Join(err, f.Close())
}

// readQuota returns the account's entries from the month of since on, in log order.
func readQuota(dir string, since time.Time) ([]quotaEntry, error) {
	names, err := filepath.Glob(filepath.Join(dir, "*.jsonl"))
	if err != nil {
		return nil, err
	}
	slices.Sort(names)
	var out []quotaEntry
	for _, name := range names {
		if filepath.Base(name) < quotaMonth(since) {
			continue
		}
		data, err := readSharedFile(name)
		if err != nil {
			return nil, err
		}
		lines := bufio.NewScanner(bytes.NewReader(data))
		for lines.Scan() {
			var entry quotaEntry
			// A crash can leave a partial line behind.
			if json.Unmarshal(lines.Bytes(), &entry) == nil && entry.Kind != "" {
				out = append(out, entry)
			}
		}
		if err = lines.Err(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (r *runner) withQuotaLog(update func(dir string) error) {
	if r.root == "" || r.s.Engine == "" {
		return
	}
	dir := quotaAccount(r.root, r.s.Engine, r.s.Profile)
	err := os.MkdirAll(dir, 0700)
	if err == nil {
		var lock *os.File
		if lock, err = lockUntil(context.WithoutCancel(r.baseContext()), filepath.Join(dir, ".lock")); err == nil {
			err = update(dir)
			closeBestEffort(lock)
		}
	}
	if err != nil && !r.quota.failed {
		r.quota.failed = true
		_ = r.note("quota/log-error", err.Error())
	}
}

func (r *runner) updateRateLimit(snapshot rateLimitSnapshot) {
	r.s.update(snapshot)
	now := timeshim.Or(r.clock).Now()
	var entries []quotaEntry
	for _, w := range []struct {
		reading *rateLimitReading
		name    string
	}{{snapshot.Primary, "primary"}, {snapshot.Secondary, "secondary"}} {
		if w.reading == nil {
			continue
		}
		if w.reading.Window != "" {
			w.name = w.reading.Window
		}
		entry := quotaEntry{Kind: quotaReading, Time: now.UTC(), ResetAt: w.reading.ResetsAt, UsedPercent: w.reading.UsedPercent, Minutes: w.reading.WindowDurationMins,
			quotaWindow: quotaWindow{LimitID: snapshot.LimitID, Window: w.name}}
		last, seen := r.quota.readings[entry.quotaWindow]
		if seen && last.UsedPercent == entry.UsedPercent && sameReset(last.ResetAt, entry.ResetAt) {
			continue
		}
		if r.quota.readings == nil {
			r.quota.readings = map[quotaWindow]quotaEntry{}
		}
		r.quota.readings[entry.quotaWindow] = entry
		entries = append(entries, entry)
	}
	if len(entries) == 0 {
		return
	}
	r.withQuotaLog(func(dir string) error {
		if err := appendQuota(dir, now, entries...); err != nil {
			return err
		}
		for _, entry := range entries {
			if err := r.warnQuota(dir, now, entry); err != nil {
				return err
			}
		}
		return nil
	})
}

// warnQuota tells the job's session once per window and threshold. A session's other jobs see
// the notice in the log. The caller holds the log's lock.
func (r *runner) warnQuota(dir string, now time.Time, reading quotaEntry) error {
	thresholds := r.c.QuotaWarn
	if thresholds == nil {
		thresholds = defaultQuotaWarn()
	}
	notice := reading
	notice.Kind, notice.Session, notice.Minutes = quotaNotice, r.s.Session, 0
	for _, n := range thresholds {
		if n <= reading.UsedPercent {
			notice.Threshold = max(notice.Threshold, n)
		}
	}
	covered := func(old quotaEntry) bool {
		return old.quotaWindow == notice.quotaWindow && old.Session == notice.Session && old.Threshold >= notice.Threshold &&
			sameReset(old.ResetAt, notice.ResetAt) && (notice.ResetAt != nil || now.Sub(old.Time) < 24*time.Hour)
	}
	if notice.Threshold == 0 || covered(r.quota.warned[notice.quotaWindow]) {
		return nil
	}
	past, err := readQuota(dir, now.AddDate(0, -1, 0))
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(past, func(old quotaEntry) bool { return old.Kind == quotaNotice && covered(old) }) {
		identity, _, _, err := captureJobIdentity(r.dir)
		if err != nil {
			return err
		}
		warning := &quotaWarning{quotaWindow: notice.quotaWindow, UsedPercent: notice.UsedPercent, Threshold: notice.Threshold, ResetAt: notice.ResetAt}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.baseContext()), controlCallIdle)
		defer cancel()
		id := fmt.Sprintf("%s-%s-%s-%d-%d", quotaWarningMail, notice.LimitID, notice.Window, notice.Threshold, now.UnixNano())
		if err = appendMail(ctx, r.dir, identity, id, &agentMail{Type: quotaWarningMail, To: "parent", Text: warning.text(), QuotaWarning: warning}); err != nil {
			return err
		}
		if err = appendQuota(dir, now, notice); err != nil {
			return err
		}
	}
	if r.quota.warned == nil {
		r.quota.warned = map[quotaWindow]quotaEntry{}
	}
	r.quota.warned[notice.quotaWindow] = notice
	return nil
}

// trackUsage notes a new token reading and logs what was used since the last entry.
func (r *runner) trackUsage() {
	usage := readUsage(r.s.Usage)
	if usage == nil || usage.Total == nil {
		return
	}
	total := usage.Total.quotaTokens()
	if r.quota.base == nil || total.Total < r.quota.base.Total {
		// Earlier runners or a forked thread's parent own everything before this sample.
		base := total.minus(usage.Turn.quotaTokens())
		r.quota.base, r.quota.flushed = &base, timeshim.Or(r.clock).Now()
	}
	if timeshim.Or(r.clock).Now().Sub(r.quota.flushed) >= quotaUsageInterval {
		r.flushUsage()
	}
}

func (r *runner) flushUsage() {
	usage := readUsage(r.s.Usage)
	if r.quota.base == nil || usage == nil {
		return
	}
	total := usage.Total.quotaTokens()
	used := total.minus(*r.quota.base)
	now := timeshim.Or(r.clock).Now()
	r.quota.flushed = now
	if used.Total <= 0 {
		return
	}
	r.withQuotaLog(func(dir string) error {
		job := r.s.Job
		if r.s.Project != "" {
			job = r.s.Project + "/" + job
		}
		err := appendQuota(dir, now, quotaEntry{Kind: quotaUsage, Time: now.UTC(), Job: job, Tokens: &used})
		if err == nil {
			r.quota.base = &total
		}
		return err
	})
}

type quotaAccountHistory struct {
	Engine  string       `json:"engine"`
	Profile string       `json:"profile"`
	Entries []quotaEntry `json:"entries"`
}

// quotaHistoryCLI prints every account's entries since a time, one account per line. The last
// earlier reading of each limit comes first as the starting point.
func quotaHistoryCLI(fs *flag.FlagSet, root *string, args []string) error {
	since := fs.Int64("since", 0, "oldest entry in Unix seconds")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("quota-history accepts only --since")
	}
	dirs, err := os.ReadDir(filepath.Join(*root, quotaDir))
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	out := json.NewEncoder(os.Stdout)
	for _, dir := range dirs {
		if !dir.IsDir() {
			continue
		}
		start := time.Unix(*since, 0)
		entries, err := readQuota(filepath.Join(*root, quotaDir, dir.Name()), start.AddDate(0, -1, 0))
		if err != nil {
			return err
		}
		account := quotaAccountHistory{Entries: compactQuota(entries, start)}
		account.Engine, account.Profile, _ = strings.Cut(dir.Name(), "@")
		if len(account.Entries) == 0 {
			continue
		}
		if err = out.Encode(account); err != nil {
			return err
		}
	}
	return nil
}

func compactQuota(entries []quotaEntry, since time.Time) []quotaEntry {
	type slot struct {
		job string
		at  int64
	}
	before := map[quotaWindow]quotaEntry{}
	usage := map[slot]int{}
	var out []quotaEntry
	for _, entry := range entries {
		switch entry.Kind {
		case quotaReading:
			if entry.Time.Before(since) {
				before[entry.quotaWindow] = entry
				continue
			}
			out = append(out, entry)
		case quotaUsage:
			if entry.Tokens == nil || entry.Time.Before(since) {
				continue
			}
			entry.Time = entry.Time.Truncate(quotaUsageSlot)
			key := slot{entry.Job, entry.Time.Unix()}
			if i, ok := usage[key]; ok {
				out[i].Tokens.add(*entry.Tokens)
				continue
			}
			usage[key] = len(out)
			out = append(out, entry)
		}
	}
	for _, entry := range before {
		out = append(out, entry)
	}
	slices.SortStableFunc(out, func(a, b quotaEntry) int { return a.Time.Compare(b.Time) })
	return out
}
