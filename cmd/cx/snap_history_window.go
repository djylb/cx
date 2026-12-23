package main

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// A history window ("since:YYYY-MM-DD" or "depth:N") limits --with-history to recent
// commits, resolved separately in each repository. The cut is aligned to the start of
// a UTC week (Monday 00:00): a snapshot's store identity follows its history boundary,
// so a cut that moved with every commit or day would resend the whole window each
// time. With weekly alignment the boundary, and so the incremental base on each
// destination, stays the same for a week; the window then advances by one week.

const (
	historySincePrefix = "since:"
	historyDepthPrefix = "depth:"
)

func historyWindow(history string) bool {
	return strings.HasPrefix(history, historySincePrefix) || strings.HasPrefix(history, historyDepthPrefix)
}

func validateHistoryWindow(history string) error {
	switch {
	case strings.HasPrefix(history, historySincePrefix):
		if _, err := time.Parse(time.DateOnly, strings.TrimPrefix(history, historySincePrefix)); err != nil {
			return fmt.Errorf("--with-history-since needs a date as YYYY-MM-DD: %w", err)
		}
	case strings.HasPrefix(history, historyDepthPrefix):
		n, err := strconv.Atoi(strings.TrimPrefix(history, historyDepthPrefix))
		if err != nil || n < 1 {
			return errors.New("--with-history-depth needs a positive number of commits")
		}
	}
	return nil
}

// weekStart returns Monday 00:00 UTC of the week that contains t.
func weekStart(t time.Time) time.Time {
	t = t.UTC()
	day := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
	return day.AddDate(0, 0, -((int(day.Weekday()) + 6) % 7))
}

// resolveHistoryWindow turns a window into "A..HEAD" for this repository, where A is the
// last first-parent commit before the aligned cut, or "HEAD" when the repository has no
// commit that old (its whole history fits in the window).
func resolveHistoryWindow(g snapGit, history, head string) (string, error) {
	var cut time.Time
	switch {
	case strings.HasPrefix(history, historySincePrefix):
		day, err := time.Parse(time.DateOnly, strings.TrimPrefix(history, historySincePrefix))
		if err != nil {
			return "", err
		}
		cut = weekStart(day)
	case strings.HasPrefix(history, historyDepthPrefix):
		n, err := strconv.Atoi(strings.TrimPrefix(history, historyDepthPrefix))
		if err != nil || n < 1 {
			return "", errors.New("invalid history depth")
		}
		at, err := g.get("rev-list", "-1", "--first-parent", "--skip="+strconv.Itoa(n), "--format=%ct", "--no-commit-header", head)
		if err != nil {
			return "", err
		}
		if at == "" {
			return "HEAD", nil
		}
		seconds, err := strconv.ParseInt(strings.TrimSpace(at), 10, 64)
		if err != nil {
			return "", fmt.Errorf("read commit time: %w", err)
		}
		cut = weekStart(time.Unix(seconds, 0))
	default:
		return history, nil
	}
	base, err := g.get("rev-list", "-1", "--first-parent", "--before="+strconv.FormatInt(cut.Unix(), 10), head)
	if err != nil {
		return "", err
	}
	if base == "" {
		return "HEAD", nil
	}
	return base + "..HEAD", nil
}
