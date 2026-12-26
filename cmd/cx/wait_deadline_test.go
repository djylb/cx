package main

import (
	"context"
	"errors"
	"testing"
	"time"
)

// lateContext has a passed deadline whose timer has not fired yet.
type lateContext struct {
	context.Context
	deadline time.Time
}

func (c lateContext) Deadline() (time.Time, bool) { return c.deadline, true }

func TestWaitDeadlineIsNotAnOutage(t *testing.T) {
	inner, expire := context.WithCancelCause(t.Context())
	defer expire(nil)
	ctx := lateContext{Context: inner, deadline: time.Now().Add(-time.Millisecond)}
	source := &waitSource{label: "worker", jobHost: true, poll: func(context.Context) (waitDelivery, error) {
		time.AfterFunc(20*time.Millisecond, func() { expire(context.DeadlineExceeded) })
		return waitDelivery{}, waitUnavailable{context.DeadlineExceeded}
	}}
	_, err := source.watch(ctx, func(format string, args ...any) { t.Errorf("unexpected warning: "+format, args...) })
	if !errors.Is(err, context.Canceled) || !source.outage.IsZero() {
		t.Fatalf("err=%v outage=%s", err, source.outage)
	}
}
