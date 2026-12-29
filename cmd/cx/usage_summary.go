package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/BurntSushi/toml"
)

const defaultContextWarn = 60

type usageSettings struct {
	// QuotaWarn is nil unless configured. An empty list turns the advisory off.
	QuotaWarn   []int   `toml:"quota_warn"`
	ContextWarn float64 `toml:"context_warn"`
	Top         int     `toml:"usage_top"`
	MinTurns    int     `toml:"usage_turns"`
	MinContext  float64 `toml:"usage_context"`
}

func loadUsageSettings() (usageSettings, error) {
	s := usageSettings{ContextWarn: defaultContextWarn, Top: 10, MinTurns: 4, MinContext: 50}
	dir, err := projectDirectory()
	if err != nil {
		return s, err
	}
	_, err = toml.DecodeFile(filepath.Join(filepath.Dir(dir), "usage.toml"), &s)
	if err != nil && !os.IsNotExist(err) {
		return s, err
	}
	if !validPercent(s.ContextWarn) || !validPercent(s.MinContext) || s.Top < 1 || s.MinTurns < 1 {
		return s, errors.New("invalid usage settings")
	}
	return s, checkQuotaWarn(s.QuotaWarn)
}

func validPercent(v float64) bool { return v >= 0 && v <= 100 }

func usagePercent(value string) (float64, error) {
	v, err := strconv.ParseFloat(value, 64)
	if err != nil || !validPercent(v) {
		return 0, fmt.Errorf("invalid percentage %q (expected 0–100)", value)
	}
	return v, nil
}

type usageCounters struct {
	Total  *int64 `json:"total_tokens"`
	Cached *int64 `json:"cached_tokens"`
	Fresh  *int64 `json:"fresh_input_tokens"`
	Output *int64 `json:"output_tokens"`
	// Cost is the engine-reported cost in US dollars, absent when the engine reports none.
	Cost *float64 `json:"cost_usd,omitempty"`
	// Partial marks counters that are a lower bound of the engine's consumption.
	Partial bool `json:"partial,omitempty"`
}

type rawUsageCounters struct {
	TotalTokens       *int64   `json:"totalTokens,omitempty"`
	InputTokens       *int64   `json:"inputTokens,omitempty"`
	CachedInputTokens *int64   `json:"cachedInputTokens,omitempty"`
	OutputTokens      *int64   `json:"outputTokens,omitempty"`
	CostUSD           *float64 `json:"costUSD,omitempty"`
	Partial           bool     `json:"partial,omitempty"`
}

func (u *rawUsageCounters) counters() *usageCounters {
	if u == nil {
		return nil
	}
	out := &usageCounters{Total: u.TotalTokens, Cached: u.CachedInputTokens, Output: u.OutputTokens, Cost: u.CostUSD, Partial: u.Partial}
	if u.InputTokens != nil && u.CachedInputTokens != nil {
		fresh := max(0, *u.InputTokens-*u.CachedInputTokens)
		out.Fresh = &fresh
	}
	if out.Total == nil && u.InputTokens != nil && out.Output != nil {
		total := *u.InputTokens + *out.Output
		out.Total = &total
	}
	return out
}

type usageSummary struct {
	Total          *usageCounters `json:"total,omitempty"`
	Turn           *usageCounters `json:"turn,omitempty"`
	ContextPercent *float64       `json:"context_percent"`
}

type engineUsage struct {
	Last               *rawUsageCounters `json:"last,omitempty"`
	Total              *rawUsageCounters `json:"total,omitempty"`
	ModelContextWindow float64           `json:"modelContextWindow,omitempty"`
}

func retainEngineUsage(current, previous json.RawMessage, sameTurn bool) (json.RawMessage, bool) {
	var next, prior engineUsage
	if json.Unmarshal(current, &next) != nil || next.Last == nil && next.Total == nil {
		return previous, false
	}
	hasSample := next.Last != nil
	if json.Unmarshal(previous, &prior) == nil {
		if next.Total == nil {
			next.Total = prior.Total
		} else if prior.Total != nil {
			fill := func(field **int64, value *int64) {
				if *field == nil {
					*field = value
				}
			}
			fill(&next.Total.TotalTokens, prior.Total.TotalTokens)
			fill(&next.Total.InputTokens, prior.Total.InputTokens)
			fill(&next.Total.CachedInputTokens, prior.Total.CachedInputTokens)
			fill(&next.Total.OutputTokens, prior.Total.OutputTokens)
			if next.Total.CostUSD == nil {
				next.Total.CostUSD = prior.Total.CostUSD
			}
			next.Total.Partial = next.Total.Partial || prior.Total.Partial
		}
		if sameTurn && next.Last == nil {
			next.Last = prior.Last
			next.ModelContextWindow = prior.ModelContextWindow
		}
	}
	data, err := json.Marshal(next)
	if err != nil {
		return previous, false
	}
	return data, hasSample
}

func readUsage(raw json.RawMessage) *usageSummary {
	var input engineUsage
	if len(raw) == 0 || json.Unmarshal(raw, &input) != nil || input.Last == nil && input.Total == nil {
		return nil
	}
	m := &usageSummary{Total: input.Total.counters(), Turn: input.Last.counters()}
	if input.ModelContextWindow > 0 && m.Turn != nil && m.Turn.Total != nil {
		percent := 100 * float64(*m.Turn.Total) / input.ModelContextWindow
		m.ContextPercent = &percent
	}
	return m
}

func usage(row fields, raw json.RawMessage) {
	row["tokens"], row["context_percent"] = nil, nil
	row["cached_tokens"], row["fresh_input_tokens"], row["output_tokens"], row["cost_usd"] = nil, nil, nil, nil
	m := readUsage(raw)
	if m != nil {
		row["context_percent"] = m.ContextPercent
		if m.Total != nil {
			row["tokens"], row["cached_tokens"], row["fresh_input_tokens"], row["output_tokens"], row["cost_usd"] =
				m.Total.Total, m.Total.Cached, m.Total.Fresh, m.Total.Output, m.Total.Cost
		}
	}
}

type contextWarning struct {
	Turn      int64    `json:"turn"`
	Percent   float64  `json:"context_percent"`
	Threshold float64  `json:"threshold"`
	Actions   []string `json:"actions"`
}

func (r *runner) usageWarning(usage *usageSummary) *contextWarning {
	threshold := float64(defaultContextWarn)
	if r.c.ContextWarn != nil {
		threshold = *r.c.ContextWarn
	}
	if threshold == 0 || usage == nil || usage.ContextPercent == nil || *usage.ContextPercent < threshold {
		return nil
	}
	return &contextWarning{Turn: r.s.Finished + 1, Percent: *usage.ContextPercent, Threshold: threshold, Actions: []string{"continue", "compact", "handoff"}}
}

func (w contextWarning) text() string {
	return fmt.Sprintf("Context is %.1f%% (threshold %g%%). Continue. Compact in place and continue in the same job (recommended to avoid rereading). Write a handoff summary and start a new job only when the task changes.", w.Percent, w.Threshold)
}

func (r *runner) notifyContextWarning(warning *contextWarning) {
	if warning == nil {
		return
	}
	identity, _, _, err := captureJobIdentity(r.dir)
	if err == nil {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.baseContext()), controlCallIdle)
		defer cancel()
		err = publishTurnEvent(ctx, r.dir, identity, warning.Turn, &agentMail{Type: contextWarningMail, To: "parent", Text: warning.text(), ContextWarning: warning})
	}
	if err != nil {
		_ = r.note("usage/context-warning-error", err.Error())
	}
}

func writeUsageCounters(out io.Writer, label string, counters *usageCounters) error {
	if counters == nil {
		return nil
	}
	format := func(v *int64) string {
		if v == nil {
			return "-"
		}
		return strconv.FormatInt(*v, 10)
	}
	cost := ""
	if counters.Cost != nil {
		cost = fmt.Sprintf("  cost $%.4f", *counters.Cost)
	}
	if counters.Partial {
		cost += "  (partial)"
	}
	_, err := fmt.Fprintf(out, "%s  cached %s  fresh input %s  output %s  total %s%s\n",
		strings.TrimSpace(label), format(counters.Cached), format(counters.Fresh), format(counters.Output), format(counters.Total), cost)
	return err
}

// tokenCounts is the engine-neutral token usage shape stored in status.usage. CostUSD is
// present when the engine reports what the tokens cost.
type tokenCounts struct {
	CostUSD *float64 `json:"costUSD,omitempty"`
	// Partial marks counts that cover only part of what the engine consumed.
	Partial           bool  `json:"partial,omitempty"`
	TotalTokens       int64 `json:"totalTokens"`
	InputTokens       int64 `json:"inputTokens"`
	CachedInputTokens int64 `json:"cachedInputTokens"`
	OutputTokens      int64 `json:"outputTokens"`
}

func (u claudeUsage) counts() tokenCounts {
	in := u.Input + u.CacheCreation + u.CacheRead
	return tokenCounts{TotalTokens: in + u.Output, InputTokens: in, CachedInputTokens: u.CacheRead, OutputTokens: u.Output}
}

// addUsage records one per-turn engine turn as last and accumulates it into the previous total.
func addUsage(previous json.RawMessage, turn tokenCounts) (json.RawMessage, error) {
	var u struct{ Total tokenCounts }
	if len(previous) > 0 {
		_ = json.Unmarshal(previous, &u)
	}
	t := u.Total
	t.TotalTokens += turn.TotalTokens
	t.InputTokens += turn.InputTokens
	t.CachedInputTokens += turn.CachedInputTokens
	t.OutputTokens += turn.OutputTokens
	if turn.CostUSD != nil {
		cost := *turn.CostUSD
		if t.CostUSD != nil {
			cost += *t.CostUSD
		}
		t.CostUSD = &cost
	}
	t.Partial = t.Partial || turn.Partial
	return json.Marshal(fields{"total": t, "last": turn})
}

// setUsage records an engine-reported job total and derives the turn as its growth since
// the previous total.
func setUsage(previous json.RawMessage, total tokenCounts) (json.RawMessage, error) {
	var u struct{ Total tokenCounts }
	if len(previous) > 0 {
		_ = json.Unmarshal(previous, &u)
	}
	p := u.Total
	turn := tokenCounts{
		TotalTokens:       max(0, total.TotalTokens-p.TotalTokens),
		InputTokens:       max(0, total.InputTokens-p.InputTokens),
		CachedInputTokens: max(0, total.CachedInputTokens-p.CachedInputTokens),
		OutputTokens:      max(0, total.OutputTokens-p.OutputTokens),
	}
	if total.CostUSD != nil {
		cost := *total.CostUSD
		if p.CostUSD != nil {
			cost = max(0, cost-*p.CostUSD)
		}
		turn.CostUSD = &cost
	}
	return json.Marshal(fields{"total": total, "last": turn})
}

// rateLimitMessage recognises usage and rate limit wording in an engine failure message.
func rateLimitMessage(message string) bool {
	text := strings.ToLower(message)
	for _, marker := range []string{"usage limit", "rate limit", "limit reached", "limit will reset", "resets at", "out of extra usage"} {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}
