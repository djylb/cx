package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"
)

const (
	quotaByDay  = "day"
	quotaByHour = "hour"
)

type quotaLimitUse struct {
	ResetAt *int64 `json:"reset_at"`
	quotaWindow
	Minutes int `json:"window_minutes,omitempty"`
	From    int `json:"from_percent"`
	Used    int `json:"used_percent"`
	// Consumed adds up the increases, so it also covers a period with a reset in it.
	Consumed int `json:"consumed_percent"`
}

type quotaJobUse struct {
	Job string `json:"job"`
	quotaTokens
	// Share is this job's part of the period's recorded tokens, not of the quota.
	Share float64 `json:"token_share_percent"`
}

type quotaPeriod struct {
	Start  time.Time       `json:"start"`
	Limits []quotaLimitUse `json:"limits"`
	Jobs   []quotaJobUse   `json:"jobs"`
	// Omitted counts jobs beyond the listed top consumers.
	Omitted int `json:"omitted_jobs,omitempty"`
}

type quotaReport struct {
	Host    string        `json:"host"`
	Engine  string        `json:"engine"`
	Profile string        `json:"profile"`
	By      string        `json:"by"`
	Periods []quotaPeriod `json:"periods"`
}

func quotaPeriodStart(t time.Time, by string, zone *time.Location) time.Time {
	t = t.In(zone)
	hour := 0
	if by == quotaByHour {
		hour = t.Hour()
	}
	return time.Date(t.Year(), t.Month(), t.Day(), hour, 0, 0, 0, zone)
}

// quotaPeriods groups an account's entries. Entries older than since only set the level that
// later readings are compared with.
func quotaPeriods(entries []quotaEntry, by string, since time.Time, zone *time.Location, top int) []quotaPeriod {
	type totals struct {
		limits map[quotaWindow]*quotaLimitUse
		jobs   map[string]*quotaTokens
	}
	periods := map[int64]*totals{}
	levels := map[quotaWindow]quotaEntry{}
	for _, entry := range entries {
		start := quotaPeriodStart(entry.Time, by, zone).Unix()
		period := periods[start]
		if period == nil && !entry.Time.Before(since) {
			period = &totals{map[quotaWindow]*quotaLimitUse{}, map[string]*quotaTokens{}}
			periods[start] = period
		}
		if entry.Kind == quotaUsage {
			if period == nil || entry.Tokens == nil {
				continue
			}
			if period.jobs[entry.Job] == nil {
				period.jobs[entry.Job] = &quotaTokens{}
			}
			period.jobs[entry.Job].add(*entry.Tokens)
			continue
		}
		level, seen := levels[entry.quotaWindow]
		if laterReset(level.ResetAt, entry.ResetAt) {
			// After a reset, jobs started before it still report the previous window.
			continue
		}
		from, consumed := level.UsedPercent, entry.UsedPercent-level.UsedPercent
		switch {
		case !seen:
			from, consumed = entry.UsedPercent, 0
		case consumed < 0 && (consumed < -5 || laterReset(entry.ResetAt, level.ResetAt)):
			consumed = entry.UsedPercent
		case consumed < 0:
			// Jobs report the shared limit slightly out of order.
			continue
		}
		levels[entry.quotaWindow] = entry
		if period == nil {
			continue
		}
		use := period.limits[entry.quotaWindow]
		if use == nil {
			use = &quotaLimitUse{quotaWindow: entry.quotaWindow, From: from}
			period.limits[entry.quotaWindow] = use
		}
		use.Used, use.ResetAt, use.Minutes = entry.UsedPercent, entry.ResetAt, entry.Minutes
		use.Consumed += consumed
	}
	out := make([]quotaPeriod, 0, len(periods))
	for start, period := range periods {
		if len(period.limits) == 0 && len(period.jobs) == 0 {
			continue
		}
		row := quotaPeriod{Start: time.Unix(start, 0).In(zone), Limits: []quotaLimitUse{}, Jobs: []quotaJobUse{}}
		for _, use := range period.limits {
			row.Limits = append(row.Limits, *use)
		}
		slices.SortFunc(row.Limits, func(a, b quotaLimitUse) int {
			return strings.Compare(a.LimitID+"/"+a.Window, b.LimitID+"/"+b.Window)
		})
		var sum int64
		for job, tokens := range period.jobs {
			sum += tokens.Total
			row.Jobs = append(row.Jobs, quotaJobUse{Job: job, quotaTokens: *tokens})
		}
		for i := range row.Jobs {
			row.Jobs[i].Share = 100 * float64(row.Jobs[i].Total) / float64(max(sum, 1))
		}
		slices.SortFunc(row.Jobs, func(a, b quotaJobUse) int {
			if a.Total != b.Total {
				if a.Total > b.Total {
					return -1
				}
				return 1
			}
			return strings.Compare(a.Job, b.Job)
		})
		if len(row.Jobs) > top {
			row.Omitted = len(row.Jobs) - top
			row.Jobs = row.Jobs[:top]
		}
		out = append(out, row)
	}
	slices.SortFunc(out, func(a, b quotaPeriod) int { return a.Start.Compare(b.Start) })
	return out
}

func wantsQuotaHistory(args []string) bool {
	return slices.ContainsFunc(args, func(arg string) bool {
		name, _, _ := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		return strings.HasPrefix(arg, "-") && name == "history"
	})
}

func laterReset(a, b *int64) bool { return a != nil && b != nil && *a > *b && !sameReset(a, b) }

func ctlQuotaHistory(ctx context.Context, hs endpoints, args []string) error {
	o, err := parseCtl("limits", args)
	if err != nil {
		return ctlUsage("limits", err)
	}
	now := time.Now()
	var since time.Time
	switch o.quotaHistory {
	case quotaByDay:
		since = quotaPeriodStart(now.AddDate(0, 0, -29), quotaByDay, time.Local)
	case quotaByHour:
		since = quotaPeriodStart(now.Add(-47*time.Hour), quotaByHour, time.Local)
	default:
		return ctlUsage("limits", errors.New("--history needs day or hour"))
	}
	names := hs.names()
	if len(o.pos) != 0 {
		names = o.pos
	}
	for _, name := range names {
		if _, err = hs.get(name); err != nil {
			return err
		}
	}
	settings, err := loadUsageSettings()
	if err != nil {
		return err
	}
	type answer struct {
		err     error
		reports []quotaReport
	}
	answers := make([]chan answer, len(names))
	for i, name := range names {
		answers[i] = make(chan answer, 1)
		go func() {
			accounts, queryErr := queryQuotaHistory(ctx, hs[name], since)
			var a answer
			a.err = queryErr
			for _, account := range accounts {
				if o.profile != "" && account.Profile != o.profile {
					continue
				}
				a.reports = append(a.reports, quotaReport{Host: name, Engine: account.Engine, Profile: account.Profile, By: o.quotaHistory,
					Periods: quotaPeriods(account.Entries, o.quotaHistory, since, time.Local, settings.Top)})
			}
			answers[i] <- a
		}()
	}
	var failures []error
	found := false
	for i, name := range names {
		a := <-answers[i]
		if a.err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", name, a.err))
		}
		for _, report := range a.reports {
			if len(report.Periods) == 0 {
				continue
			}
			found = true
			if o.json {
				err = json.NewEncoder(os.Stdout).Encode(report)
			} else {
				err = report.write(os.Stdout)
			}
			if err != nil {
				return err
			}
		}
	}
	if !found && len(failures) == 0 {
		diagnosticf("cx limits: no quota history recorded in this range\n")
	}
	return errors.Join(failures...)
}

func queryQuotaHistory(ctx context.Context, h endpoint, since time.Time) ([]quotaAccountHistory, error) {
	r, err := h.call(ctx, 30*time.Second, "quota-history", "--since", fmt.Sprint(since.Unix()))
	if err != nil {
		return nil, err
	}
	if r.code != 0 {
		return nil, r.output()
	}
	var out []quotaAccountHistory
	dec := json.NewDecoder(bytes.NewReader(r.data))
	for {
		var account quotaAccountHistory
		if err = dec.Decode(&account); errors.Is(err, io.EOF) {
			return out, nil
		} else if err != nil {
			return nil, err
		}
		out = append(out, account)
	}
}

func (r quotaReport) write(out io.Writer) error {
	var b strings.Builder
	b.WriteString(r.Host + " " + r.Engine)
	if r.Profile != "" {
		b.WriteString(" " + r.Profile)
	}
	b.WriteString("\n")
	layout := "2006-01-02"
	if r.By == quotaByHour {
		layout = "2006-01-02 15:04"
	}
	for _, period := range r.Periods {
		b.WriteString("  " + period.Start.Format(layout) + "\n")
		for _, use := range period.Limits {
			_, _ = fmt.Fprintf(&b, "    %s: %d%% -> %d%%, consumed %d%%", use.label(), use.From, use.Used, use.Consumed)
			if use.ResetAt != nil {
				b.WriteString(", resets " + time.Unix(*use.ResetAt, 0).In(period.Start.Location()).Format("2006-01-02 15:04"))
			}
			b.WriteString("\n")
		}
		for _, job := range period.Jobs {
			_, _ = fmt.Fprintf(&b, "    %5.1f%% of tokens  %s  (total %d, cached %d, fresh %d, output %d)\n", job.Share, job.Job, job.Total, job.Cached, job.Fresh, job.Output)
		}
		if period.Omitted > 0 {
			_, _ = fmt.Fprintf(&b, "    and %d more jobs\n", period.Omitted)
		}
	}
	_, err := io.WriteString(out, b.String())
	return err
}

func (u quotaLimitUse) label() string {
	window := u.Window
	switch {
	case u.Minutes > 0 && u.Minutes%(24*60) == 0:
		window = fmt.Sprintf("%dd", u.Minutes/(24*60))
	case u.Minutes > 0 && u.Minutes%60 == 0:
		window = fmt.Sprintf("%dh", u.Minutes/60)
	}
	return strings.TrimSpace(u.LimitID + " " + window)
}
