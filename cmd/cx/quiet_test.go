package main

import (
	"testing"
	"time"
)

func TestQuietFor(t *testing.T) {
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	at := func(d time.Duration) string { return now.Add(-d).Format(time.RFC3339Nano) }
	for _, c := range []struct {
		row  fields
		want string
	}{
		{fields{"status": "running", "last_event_time": at(42 * time.Minute)}, "42m0s"},
		{fields{"status": "running", "last_event_time": at(5 * time.Minute)}, ""},
		{fields{"status": "waiting", "last_event_time": at(time.Hour)}, ""},
		{fields{"status": "running"}, ""},
	} {
		if got := quietFor(c.row, now); got != c.want {
			t.Errorf("quietFor(%v) = %q, want %q", c.row, got, c.want)
		}
	}
}
