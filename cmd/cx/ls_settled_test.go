package main

import (
	"encoding/json"
	"testing"
	"time"
)

func TestSettledListing(t *testing.T) {
	now := time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
	old, recent := "2026-12-04T00:00:00Z", "2026-12-05T12:00:00Z"
	for _, c := range []struct {
		row  fields
		want bool
	}{
		{fields{"status": "done", "last_event_time": old, "changed_files": json.Number("0")}, true},
		{fields{"status": "done", "last_event_time": recent}, false},
		{fields{"status": "running", "last_event_time": old}, false},
		{fields{"status": "done", "last_event_time": old, "pending_close_since": old}, false},
		{fields{"status": "done", "last_event_time": old, "changed_files": json.Number("3")}, false},
		{fields{"status": "done", "last_event_time": old, "changed_files": json.Number("3"), "applied_turn": map[string]int64{"a": 1}}, true},
		{fields{"status": "done", "last_event_time": old, "changed_files": nil}, false},
		{fields{"status": "done", "last_event_time": "garbage"}, false},
	} {
		if got := settledListing(c.row, now); got != c.want {
			t.Errorf("settledListing(%v) = %v, want %v", c.row, got, c.want)
		}
	}
}
