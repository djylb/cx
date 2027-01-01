package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/djylb/timeshim"
)

const (
	// A short interruption keeps the ordinary retries.
	transportRetryFailures = 3
	transportRetryFirst    = 5 * time.Second
	transportRetryLimit    = time.Minute
	// A caller that gives up sooner says nothing about the host.
	transportRetryPatience = 10 * time.Second
)

// transportRetry is shared by every cx process of this controller. After
// several connections in a row fail before the node answers, listings and waits
// try the host one at a time and at growing intervals. A half-dead host would
// otherwise collect a login from each of them on every poll.
type transportRetry struct {
	Next     time.Time `json:"next"`
	Failures int       `json:"failures"`
}

type sharedRetryKey struct{}

// withSharedRetry marks polls and listings of all hosts. Submissions, job
// controls and listings that name the host always try it.
func withSharedRetry(ctx context.Context) context.Context {
	return context.WithValue(ctx, sharedRetryKey{}, true)
}

// claimedRetries holds the attempt this process reserved per host, so that its
// parallel queries of one host share it.
var claimedRetries sync.Map

func transportRetryPath(host string) (string, error) {
	path, err := transportLogPath(host)
	return strings.TrimSuffix(path, ".log") + ".retry", err
}

// remaining is the time until the next attempt, or zero if one may start now.
func (r transportRetry) remaining(host string, now time.Time) time.Duration {
	left := r.Next.Sub(now)
	if r.Failures < transportRetryFailures || left <= 0 || left > transportRetryLimit {
		return 0
	}
	if claimed, ok := claimedRetries.Load(host); ok && r.Next.Equal(claimed.(time.Time)) {
		return 0
	}
	return left
}

func updateTransportRetry(path string, update func(*transportRetry) bool) error {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	lock, err := lockUntilFor(context.Background(), path+".lock", time.Second)
	if err != nil {
		return err
	}
	defer closeBestEffort(lock)
	var r transportRetry
	// An unreadable record starts over.
	_ = readJSON(path, &r)
	if !update(&r) {
		return nil
	}
	return writeJSON(path, r)
}

// awaitSharedRetry returns an error while another attempt is not due. When one
// is due, claim reserves it for this process.
func (h endpoint) awaitSharedRetry(ctx context.Context, claim bool) error {
	if h.SSH == "" || h.name == "" || ctx.Value(sharedRetryKey{}) == nil {
		return nil
	}
	path, err := transportRetryPath(h.name)
	if err != nil {
		return nil // The attempt itself reports what is wrong.
	}
	now := timeshim.Or(contextClock(ctx)).Now()
	var r transportRetry
	if readJSON(path, &r) != nil || r.Failures < transportRetryFailures {
		return nil
	}
	left := r.remaining(h.name, now)
	if left == 0 && claim {
		err = updateTransportRetry(path, func(latest *transportRetry) bool {
			r = *latest
			if left = r.remaining(h.name, now); left > 0 || r.Failures < transportRetryFailures || r.Next.After(now) {
				return false
			}
			latest.Next = now.Add(transportRetryLimit).Round(0).UTC()
			claimedRetries.Store(h.name, latest.Next)
			return true
		})
		if err != nil {
			diagnosticf("cx: %s retry record: %v\n", h.name, err)
		}
	}
	if left == 0 {
		return nil
	}
	return fmt.Errorf("%w: host %s failed %d connections in a row; next attempt in %s", ctlExit(9), h.name, r.Failures, left.Round(time.Second))
}

// noteRetry counts connections that never reached the node. An answer clears
// the record.
func (p *transportProcess) noteRetry(ready bool, reason string, err error) error {
	if !p.remote || p.started.IsZero() {
		return nil
	}
	now := timeshim.Or(contextClock(p.ctx)).Now()
	failed := reason != "" || errors.Is(err, context.DeadlineExceeded) && now.Sub(p.started) >= transportRetryPatience
	if !ready && !failed {
		return nil
	}
	path, pathErr := transportRetryPath(p.host)
	if pathErr != nil {
		return pathErr
	}
	if ready {
		var r transportRetry
		if readJSON(path, &r) != nil || r.Failures == 0 {
			return nil
		}
		return updateTransportRetry(path, func(r *transportRetry) bool {
			*r = transportRetry{}
			return true
		})
	}
	return updateTransportRetry(path, func(r *transportRetry) bool {
		r.Failures++
		delay := transportRetryFirst << min(max(0, r.Failures-transportRetryFailures), 4)
		r.Next = now.Add(min(delay, transportRetryLimit)).Round(0).UTC()
		return true
	})
}
