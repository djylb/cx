package main

import (
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

// Input queued before a usage-limit failure waits for the reset; a restarted runner, later
// input or a passed reset lets turns start again.
func TestRateLimitHold(t *testing.T) {
	clock := timeshim.NewFake(time.Unix(1_000, 0))
	failed := clock.Now()
	reset := failed.Add(time.Hour).Unix()
	r := &runner{clock: clock, limitedAt: failed}
	r.s.CompletedRateLimited, r.s.CompletedResetAt = true, &reset
	if got := r.rateLimitHold(); !got.Equal(failed) {
		t.Fatalf("hold %v, want %v", got, failed)
	}
	r.s.TurnStatus = "inProgress"
	if !r.rateLimitHold().IsZero() {
		t.Fatal("an active turn has nothing to hold")
	}
	r.s.TurnStatus = "failed"
	clock.Advance(time.Hour)
	if !r.rateLimitHold().IsZero() {
		t.Fatal("hold outlived the reset")
	}
	restarted := &runner{clock: clock}
	restarted.s.CompletedRateLimited = true
	if !restarted.rateLimitHold().IsZero() {
		t.Fatal("a restarted runner must try queued input again")
	}
}
