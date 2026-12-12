package main

import (
	"context"
	"os"
	"time"
)

// orphanPoll is how often a waiting controller checks that its caller is still alive.
const orphanPoll = 5 * time.Second

// untilCallerExits cancels ctx once the process that started this command exits.
// A cx wait whose caller was killed (an ended agent session or background task)
// would otherwise keep observing for up to its timeout and hold its cursor lock.
func untilCallerExits(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	parent := os.Getppid()
	if parent <= 1 {
		return ctx, cancel // started detached on purpose; nothing to follow
	}
	go func() {
		t := time.NewTicker(orphanPoll)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if os.Getppid() != parent || observerProcessExited(parent) {
					diagnosticf("cx wait: the calling process %d exited; stopping this wait and releasing its cursor\n", parent)
					cancel()
					return
				}
			}
		}
	}()
	return ctx, cancel
}
