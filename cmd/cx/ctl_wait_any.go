package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/djylb/timeshim"
)

const (
	waitPollInterval      = 30 * time.Second
	waitTransportGrace    = 15 * time.Second
	waitMinTransportGrace = 6 * time.Second
	waitReconnectWindow   = 6 * time.Second
	// How often a wait looks again for selected jobs that are still being submitted.
	registrationPollInterval = 5 * time.Second
)

type waitDelivery struct {
	row    any
	rows   []*waitReport
	before []byte
	cursor []byte
	code   int
}

type waitSource struct {
	poll         func(context.Context) (waitDelivery, error)
	remember     func(context.Context, time.Time)
	outage       time.Time // start of the first failed observation, including cursor initialization
	lastResponse time.Time
	file         string
	label        string
	jobHost      bool
}

// Unavailable observers stay alive and retry. Cursor failures are local
// errors, so retrying a node call cannot resolve them.
type waitUnavailable struct{ error }

func waitJobRPC(ctx context.Context, h endpoint, req waitPollRequest) (reply, error) {
	budget := req.Limit + waitTransportGrace
	if deadline, ok := ctx.Deadline(); ok {
		remaining := deadline.Sub(timeshim.Or(contextClock(ctx)).Now())
		if remaining > 2*waitReconnectWindow {
			budget = min(budget, remaining-waitReconnectWindow)
			// Starting SSH and the node takes time even when the node poll is
			// short. Keep that time inside the attempt's transport budget.
			grace := max(waitMinTransportGrace, budget/3)
			req.Limit = min(req.Limit, max(time.Second, budget-grace))
		} else {
			// Give a reconnect most of the final window, then check for a
			// pending event using the same cursor.
			req.Limit = min(req.Limit, max(time.Millisecond, remaining/3))
		}
	}
	return waitRPC(ctx, h, req.Limit, budget, "wait-poll", req)
}

func waitRPC(ctx context.Context, h endpoint, limit, budget time.Duration, op string, req any) (reply, error) {
	b, err := json.Marshal(req)
	if err != nil {
		return reply{}, err
	}
	attempt, cancel := timeshim.WithTimeout(ctx, timeshim.Or(contextClock(ctx)), budget)
	defer cancel()
	var opts invocationOptions
	if op == "wait-poll" && h.observationRelay != nil {
		opts.observation = "cx wait: " + h.name
	}
	r, err := h.invokeWithOptions(withSharedRetry(attempt), limit+2*time.Second, opts, op, string(b))
	if err != nil {
		return reply{}, waitUnavailable{fmt.Errorf("%s: %w", op, err)}
	}
	if r.code != 0 && r.code != 124 {
		return reply{}, waitUnavailable{fmt.Errorf("%s node response: %w", op, ctlExit(r.code))}
	}
	return r, nil
}

func initializeJobWaitCursor(ctx context.Context, h endpoint, name, file string, req waitPollRequest) error {
	// A host's first successful baseline covers the entire session so later
	// project and job selections share the same starting positions.
	req.Cursor, req.Projects, req.All = nil, nil, false
	r, err := waitJobRPC(ctx, h, req)
	if err != nil {
		return err
	}
	if r.code == 124 {
		// The node responded, but the baseline is still missing. Retry it on
		// the next poll without marking the host unavailable.
		return nil
	}
	var result waitPollResponse
	if err = json.Unmarshal(r.data, &result); err != nil {
		return waitUnavailable{err}
	}
	if err = result.addressError(name); err != nil {
		return err
	}
	if result.Row != nil {
		return waitUnavailable{errors.New("unexpected event during cursor initialization")}
	}
	if len(result.Cursor) == 0 {
		return waitUnavailable{errors.New("missing job cursor")}
	}
	if _, err = decodeWaitBaseline(result.Cursor); err != nil {
		return waitUnavailable{err}
	}
	// Even an empty cursor records that this host reached its initialization
	// boundary. Only subsequent jobs and events are eligible for delivery.
	_, _, err = updateWaitCursor(ctx, file, nil, result.Cursor, nil)
	return err
}

func jobWaitPoll(h endpoint, name, file string, req waitPollRequest) func(context.Context) (waitDelivery, error) {
	return func(ctx context.Context) (waitDelivery, error) {
		req := req
		if err := req.awaitRegistration(ctx, name); err != nil {
			return waitDelivery{}, err
		}
		before, err := readWaitCursorFile(file)
		if err != nil {
			return waitDelivery{}, err
		}
		if before == nil {
			return waitDelivery{}, initializeJobWaitCursor(ctx, h, name, file, req)
		}
		req.Cursor, err = decodeWaitBaseline(before)
		if err != nil {
			return waitDelivery{}, fmt.Errorf("%s: %w", name, err)
		}
		r, err := waitJobRPC(ctx, h, req)
		if err != nil || r.code == 124 {
			return waitDelivery{}, err
		}
		var result waitPollResponse
		if err = json.Unmarshal(r.data, &result); err != nil {
			return waitDelivery{}, waitUnavailable{err}
		}
		if err = result.addressError(name); err != nil {
			return waitDelivery{}, err
		}
		if len(result.Cursor) == 0 {
			return waitDelivery{}, waitUnavailable{errors.New("missing job cursor")}
		}
		next, err := decodeWaitBaseline(result.Cursor)
		if err != nil {
			return waitDelivery{}, waitUnavailable{err}
		}
		if req.All {
			if result.Rows == nil {
				return waitDelivery{}, waitUnavailable{errors.New("node did not return all-job results")}
			}
			for _, row := range *result.Rows {
				if row == nil || row.Event != "terminal" && row.Event != "idle" || row.EventID == "" {
					return waitDelivery{}, waitUnavailable{errors.New("invalid all-job result")}
				}
				row.Host = name
				row.setNext(name)
			}
			return waitDelivery{rows: *result.Rows, before: before, cursor: result.Cursor}, nil
		}
		if result.Row == nil {
			return waitDelivery{}, waitUnavailable{errors.New("missing job event")}
		}
		id := waitJobID(result.Row.Project, result.Row.Job)
		position, ok := next[id]
		if !ok || result.Row.EventID == "" {
			return waitDelivery{}, waitUnavailable{errors.New("missing job event position or identity")}
		}
		last := req.Cursor[id]
		position.EventID = result.Row.EventID
		next[id] = position
		cursor, err := json.Marshal(next)
		if err != nil {
			return waitDelivery{}, err
		}
		if sameDirectoryKey(last.DirKey, position.DirKey) && last.EventID == position.EventID {
			_, _, err = updateWaitCursor(ctx, file, before, cursor, nil)
			return waitDelivery{}, err
		}
		result.Row.Host = name
		result.Row.setNext(name)
		return waitDelivery{row: result.Row, before: before, cursor: cursor, code: result.Row.Code}, nil
	}
}

func (response waitPollResponse) addressError(host string) error {
	if len(response.Suggestions) == 0 {
		return nil
	}
	for _, id := range slices.Sorted(maps.Keys(response.Suggestions)) {
		addresses := response.Suggestions[id]
		for i := range addresses {
			addresses[i] = host + ":" + addresses[i]
		}
		diagnosticf("cx wait: job %s:%s not registered; registered jobs with this tag: %s\n", host, id, strings.Join(addresses, " or "))
	}
	return ctlExit(11)
}

func chatWaitPoll(h endpoint, file, channel string, q channelQuery) func(context.Context) (waitDelivery, error) {
	return func(ctx context.Context) (waitDelivery, error) {
		before, err := readWaitCursorFile(file)
		if err != nil {
			return waitDelivery{}, err
		}
		q.Since = 0
		if before != nil {
			if err = json.Unmarshal(before, &q.Since); err != nil {
				return waitDelivery{}, err
			}
		}
		r, err := waitRPC(ctx, h, q.Wait, q.Wait+waitTransportGrace, "channel", q)
		if err != nil || r.code == 124 {
			return waitDelivery{}, err
		}
		var rows []channelRow
		if err = json.Unmarshal(r.data, &rows); err != nil {
			return waitDelivery{}, waitUnavailable{err}
		}
		if len(rows) == 0 {
			return waitDelivery{}, waitUnavailable{errors.New("missing channel event")}
		}
		row := struct {
			EventID string `json:"event_id"`
			Event   string `json:"event"`
			Channel string `json:"channel"`
			Project string `json:"project"`
			channelRow
			Code int `json:"code"`
		}{channelRow: rows[0], Channel: channel, Project: q.Project, Event: "chat",
			EventID: waitEventID(q.Project, "chat", fmt.Sprintf("%s/%d", q.Channel, rows[0].Seq))}
		return waitDelivery{row: row, before: before, cursor: fmt.Append(nil, rows[0].Seq)}, nil
	}
}

func (s *waitSource) warnOutage(started, ended time.Time, err error, warn func(string, ...any)) {
	if s.outage.IsZero() {
		s.outage = started
		reason := "unavailable"
		if s.jobHost {
			reason = "observation failed"
		}
		warn("cx wait: %s %s, retrying (attempt %s): %s\n", s.label, reason, ended.Sub(started).Round(time.Millisecond), brief(err.Error()))
	}
}

func (s *waitSource) watch(ctx context.Context, warn func(string, ...any)) (waitDelivery, error) {
	clock := timeshim.Or(contextClock(ctx))
	var delay time.Duration
	for ctx.Err() == nil {
		started := clock.Now()
		event, err := s.poll(ctx)
		if deadline, ok := ctx.Deadline(); ok && err != nil && !clock.Now().Before(deadline) && time.Until(deadline) <= 0 {
			// The wait's own time ran out before its timer fired; the host did not
			// fail. A deadline may come from either clock, so both must have passed it.
			<-ctx.Done()
		}
		if ctx.Err() != nil {
			break
		}
		if err == nil {
			s.lastResponse = clock.Now().UTC()
			if s.remember != nil {
				s.remember(ctx, s.lastResponse)
			}
			if !s.outage.IsZero() {
				warn("cx wait: %s recovered after %s\n", s.label, clock.Now().Sub(s.outage).Round(time.Millisecond))
				s.outage = time.Time{}
			}
			delay = 0
			if event.row != nil || event.rows != nil {
				return event, nil
			}
			continue
		}
		if _, ok := errors.AsType[waitUnavailable](err); !ok {
			return waitDelivery{}, err
		}
		s.warnOutage(started, clock.Now(), err, warn)
		delay = min(max(time.Second, 2*delay), waitPollInterval)
		backoff := delay
		if deadline, ok := ctx.Deadline(); s.jobHost && ok {
			backoff = min(backoff, max(time.Second, deadline.Sub(clock.Now())/3))
		}
		if timeshim.Sleep(ctx, clock, backoff) != nil {
			break
		}
	}
	return waitDelivery{}, ctx.Err()
}

func waitForAny(ctx context.Context, sources []*waitSource, out io.Writer, warn func(string, ...any)) error {
	return waitForEvents(ctx, sources, out, warn, "")
}

// waitForEvents returns the first event, or every job's result once all sources
// complete when allObserver names the cursor's observer lock.
func waitForEvents(ctx context.Context, sources []*waitSource, out io.Writer, warn func(string, ...any), allObserver string) error {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	type watched struct {
		err      error
		source   *waitSource
		delivery waitDelivery
	}
	results := make(chan watched, len(sources))
	start := func(s *waitSource) {
		workers.Go(func() {
			delivery, err := s.watch(ctx, warn)
			results <- watched{err: err, source: s, delivery: delivery}
		})
	}
	for _, s := range sources {
		start(s)
	}
	completed := make(map[*waitSource]waitDelivery)
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case result := <-results:
			if ctx.Err() != nil {
				break
			}
			if result.err != nil {
				return result.err
			}
			d := result.delivery
			if allObserver != "" {
				completed[result.source] = d
				if len(completed) == len(sources) {
					return deliverWaitAll(ctx, sources, completed, allObserver, out)
				}
				continue
			}
			_, advanced, err := updateWaitCursor(ctx, result.source.file, d.before, d.cursor, func() error {
				return json.NewEncoder(out).Encode(d.row)
			})
			if err != nil {
				if cause := ctx.Err(); cause != nil && errors.Is(err, cause) {
					break
				}
				return err
			}
			if !advanced {
				start(result.source)
				continue
			}
			if d.code != 0 {
				return ctlExit(d.code)
			}
			return nil
		}
	}
	if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return ctx.Err()
	}
	workers.Wait()
	var failed []string
	for _, s := range sources {
		if s.jobHost {
			if s.outage.IsZero() {
				// Exit codes are easy to lose in pipes; say why wait returned without an event.
				warn("cx wait: timed out with no new event. The jobs may still be running, or be idle with results this cursor already reported; cx ls --active --brief shows which. Run cx wait again to continue.\n")
				return ctlExit(124)
			}
			label := s.label
			if !s.lastResponse.IsZero() {
				label += " last response " + s.lastResponse.Format(time.RFC3339)
			}
			failed = append(failed, label)
		}
	}
	if len(failed) > 0 {
		warn("cx wait: timed out after observation failures on all selected hosts (%s)\n", strings.Join(failed, ", "))
		return ctlExit(9)
	}
	return ctlExit(124)
}

// deliverWaitAll prints the batch, then marks its jobs as reported on the cursor.
// Nothing here consumes an event another waiter needs: while an --any observer
// holds the cursor, the positions stay as they are and it reports the jobs too.
func deliverWaitAll(ctx context.Context, sources []*waitSource, completed map[*waitSource]waitDelivery, observer string, out io.Writer) error {
	rows := make([]*waitReport, 0)
	code := 0
	for _, source := range sources {
		d := completed[source]
		rows = append(rows, d.rows...)
	}
	for _, row := range rows {
		if row.Code != 0 {
			code = row.Code
			break
		}
	}
	if err := json.NewEncoder(out).Encode(rows); err != nil {
		return err
	}
	if err := withIdleWaitCursor(ctx, observer, func() error {
		for _, source := range sources {
			d := completed[source]
			if err := mergeWaitCursor(ctx, source.file, d.before, d.cursor); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if code != 0 {
		return ctlExit(code)
	}
	return nil
}

func ctlWaitAny(ctx context.Context, hs endpoints, o ctlOptions) error {
	if len(o.pos) != 0 {
		return ctlUsage("wait", errors.New("wait --any and --all take no positional job; use --job HOST:PROJECT/TAG"))
	}
	for host := range o.jobsByHost {
		if _, err := hs.get(host); err != nil {
			return ctlUsage("wait", err)
		}
	}
	limit, err := observation(o.timeout)
	if err != nil {
		return err
	}
	ctx, cancel := timeshim.WithTimeout(ctx, timeshim.Or(contextClock(ctx)), limit)
	defer cancel()
	if o.cursor == "" {
		o.cursor = "default"
	}
	parts := []string{"wait", o.cursor}
	if o.session != "" {
		parts = append(parts, "sessions", snapSum([]byte(o.session)))
	}
	path, err := cursorFile(append(parts, "cursor")...)
	if err != nil {
		return err
	}
	if !o.waitAll { // --all reports states instead of consuming events, so it can run beside any waiter.
		release, observerErr := registerWaitObserver(ctx, path+".lock", fmt.Sprintf("cursor %q for session %q", o.cursor, o.session),
			"use --cursor NAME for an independent cursor")
		if observerErr != nil {
			return observerErr
		}
		defer release()
	}
	dir := filepath.Dir(path)
	names := o.hosts
	if len(names) == 0 {
		names = hs.names()
	}
	names, err = hs.selectedNames(names)
	if err != nil {
		return err
	}
	var sources []*waitSource
	for _, name := range names {
		h := hs[name]
		jobs := o.jobsByHost[name]
		if len(o.jobsByHost) > 0 && len(jobs) == 0 {
			continue
		}
		file := filepath.Join(dir, name+".json")
		session := o.session
		if len(jobs) > 0 && !o.explicitSession {
			session = "" // A job named by its address counts whichever session it belongs to.
		}
		req := waitPollRequest{Projects: o.projects, Jobs: jobs, Session: session, Limit: waitPollInterval, FromStart: o.fromStart, All: o.waitAll, SkipNotices: o.skipNotices}
		last := loadHostObservation(h, name).WaitAsOf
		sources = append(sources, &waitSource{
			poll: jobWaitPoll(h, name, file, req), file: file, label: name, jobHost: true, lastResponse: last,
			remember: func(ctx context.Context, at time.Time) {
				cacheCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
				defer cancel()
				_ = updateHostObservation(cacheCtx, h, name, func(observation *hostObservation) {
					if at.After(observation.WaitAsOf) {
						observation.WaitAsOf = at
					}
				})
			},
		})
	}
	if len(o.channels) > 0 {
		h, root, centerErr := channelCenter(hs)
		if centerErr != nil {
			return centerErr
		}
		projects := o.projects
		if len(projects) == 0 {
			p, projectErr := defaultProject(ctx)
			if projectErr != nil {
				return projectErr
			}
			projects = []string{p}
		}
		seen := make(map[string]bool)
		for _, p := range projects {
			for _, channel := range o.channels {
				key := strings.TrimPrefix(channel, "#")
				if _, err = jobDir("", p+"/"+key); err != nil {
					return err
				}
				file := filepath.Join(dir, "chat", p, key+".json")
				if seen[file] {
					continue
				}
				seen[file] = true
				if err = os.MkdirAll(filepath.Dir(file), 0700); err != nil {
					return err
				}
				q := channelQuery{Project: p, Channel: key, Root: root, Wait: waitPollInterval}
				sources = append(sources, &waitSource{poll: chatWaitPoll(h, file, channel, q), file: file, label: p + "/#" + key})
			}
		}
	}
	if o.waitAll {
		if len(sources) == 0 {
			return ctlUsage("wait", errors.New("no hosts match the job filters"))
		}
		return waitForEvents(ctx, sources, os.Stdout, diagnosticf, path+".lock")
	}
	if len(o.jobsByHost) == 0 { // awaitRegistration covers named jobs.
		source, sourceErr := o.submissionSource(hs, names, dir)
		if sourceErr != nil {
			return sourceErr
		}
		sources = append(sources, source)
	}
	return waitForAny(ctx, sources, os.Stdout, diagnosticf)
}

// awaitRegistration holds a poll back while the selected jobs are still being
// submitted, since the node knows nothing about them yet. With --any it polls the
// registered jobs meanwhile. A failed submission never registers, so it ends the wait.
func (req *waitPollRequest) awaitRegistration(ctx context.Context, host string) error {
	for {
		registered, err := registeredJobs(host, req.Jobs)
		if err != nil || len(registered) == len(req.Jobs) {
			return err
		}
		if !req.All && len(registered) > 0 {
			req.Jobs, req.Limit = registered, min(req.Limit, registrationPollInterval)
			return nil
		}
		if err = timeshim.Sleep(ctx, timeshim.Or(contextClock(ctx)), 250*time.Millisecond); err != nil {
			return err
		}
	}
}

// registeredJobs drops the jobs whose submission has not reached the node yet.
func registeredJobs(host string, jobs []string) ([]string, error) {
	var registered []string
	for _, id := range jobs {
		dir, err := submissionDir(host, id)
		if err != nil {
			return nil, err
		}
		s, err := readSubmissionProgress(dir)
		if err != nil && !os.IsNotExist(err) {
			return nil, err
		}
		if s.State == "submit_failed" {
			diagnosticf("cx wait: %s:%s submission failed: %s; see cx status %s:%s\n", host, id, strings.TrimSpace(s.Reason), host, id)
			return nil, ctlExit(1)
		}
		if s.RunID != "" || s.State != "submitting" && s.State != "submit_pending" {
			registered = append(registered, id)
		}
	}
	return registered, nil
}
