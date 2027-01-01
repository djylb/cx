package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/djylb/timeshim"
)

type hostReply struct {
	listingSession string
	pending        map[string]pendingClose
	pendingPath    string
	pendingRows    []fields // Registrations of the pending jobs when r omits other jobs.
	e              error
	name           string
	sampledAt      time.Time
	r              reply
	nodeFacts      bool
	activeOnly     bool // rows hold only active jobs; not a full snapshot
}

// hostListingDeadline bounds one host's listing call; on expiry ls shows the cached snapshot.
const hostListingDeadline = 45 * time.Second

// activeRefreshDeadline bounds the per-job query that refreshes a cached
// snapshot after the full listing timed out.
const activeRefreshDeadline = 20 * time.Second

// refreshActiveRows re-reads only the jobs a cached snapshot shows as active.
// A busy node can answer for a few job directories when scanning all of them
// does not finish. Refreshed rows are marked "stale": false; a job missing from
// the reply is gone and is dropped.
func refreshActiveRows(ctx context.Context, h endpoint, host string, rows []fields) []fields {
	var ids []string
	for _, row := range rows {
		if activeListState(row["status"]) || row["pending_close_since"] != nil {
			ids = append(ids, listingJobID(row))
		}
	}
	if len(ids) == 0 {
		return rows
	}
	callCtx, cancel := context.WithTimeout(ctx, activeRefreshDeadline)
	defer cancel()
	r, err := h.call(callCtx, 15*time.Second, append([]string{"rows", "", ""}, ids...)...)
	var fresh []fields
	if err == nil && r.code == 0 {
		err = decodeRows(r.data, &fresh)
	} else if err == nil {
		err = fmt.Errorf("code %d", r.code)
	}
	if err != nil {
		diagnosticf("%s: active job refresh failed: %v\n", host, err)
		return rows
	}
	byID := make(map[string]fields, len(fresh))
	for _, row := range fresh {
		row["stale"], row["host"] = false, host
		byID[listingJobID(row)] = row
	}
	out := rows[:0]
	for _, row := range rows {
		id := listingJobID(row)
		if !slices.Contains(ids, id) {
			out = append(out, row)
		} else if row, ok := byID[id]; ok {
			out = append(out, row)
		}
	}
	diagnosticf("%s: refreshed %d active jobs individually\n", host, len(byID))
	return out
}

func listingJobID(row fields) string {
	return strings.TrimLeft(fmt.Sprint(row["project"], "/", row["job"]), "/")
}

func (o ctlOptions) selectsJob(host, id string) bool {
	return len(o.jobsByHost) == 0 || slices.Contains(o.jobsByHost[host], id)
}

func mergeSubmissionRows(ctx context.Context, host, filter string, o ctlOptions, rows []fields, nodeFailed bool) ([]fields, error) {
	root, err := submissionRoot(host)
	if err != nil {
		return nil, err
	}
	projects, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return rows, nil
	}
	if err != nil {
		return nil, err
	}
	registered := make(map[string]bool, len(rows))
	for _, row := range rows {
		registered[listingJobID(row)] = true
	}
	for _, project := range projects {
		p := project.Name()
		if !project.IsDir() || o.project != "" && p != o.project {
			continue
		}
		jobs, readErr := os.ReadDir(filepath.Join(root, p))
		if os.IsNotExist(readErr) {
			continue
		}
		if readErr != nil {
			return nil, readErr
		}
		for _, job := range jobs {
			if err = ctx.Err(); err != nil {
				return nil, err
			}
			id := p + "/" + job.Name()
			if !o.selectsJob(host, id) || !job.IsDir() || registered[id] || filter != "" && id != filter {
				continue
			}
			dir, pathErr := jobDir(root, id)
			if pathErr != nil {
				continue
			}
			s, progressErr := readSubmissionProgress(dir)
			if os.IsNotExist(progressErr) {
				continue
			}
			if progressErr != nil {
				return nil, progressErr
			}
			if s.Host != host || s.Project != p || s.Job != job.Name() || o.session != "" && s.Session != o.session {
				continue
			}
			switch s.State {
			case "submitting", "submit_pending", "submit_unverified", "submit_failed":
			case "submitted":
				// A receipt proves registration even if this node has never been observed.
				if !nodeFailed || (filter == "" && len(o.jobsByHost) == 0 && !o.explicitSession) {
					continue
				}
			default:
				continue
			}
			data, marshalErr := json.Marshal(s)
			if marshalErr != nil {
				return nil, marshalErr
			}
			var row fields
			if decodeErr := decodeRows(data, &row); decodeErr != nil {
				return nil, decodeErr
			}
			if nodeFailed {
				row["node_unavailable"] = true
				if s.State == "submitting" && s.Phase == "registering" {
					// The node may have registered and started it; only its reply is missing.
					row["phase"] = "registering (unconfirmed: node listing timed out; the job may already be running)"
				}
			}
			rows = append(rows, row)
		}
	}
	return rows, nil
}

type lsSnapshot struct {
	Session string    `json:"session,omitempty"`
	Hidden  int       `json:"hidden,omitempty"`
	AsOf    time.Time `json:"as_of,omitzero"`
	Jobs    []fields  `json:"jobs"`
}

var errInvalidLSSnapshot = errors.New("invalid listing snapshot")

func (s lsSnapshot) valid() bool {
	if s.AsOf.IsZero() || s.Jobs == nil || s.Hidden < 0 || s.Session == "" && s.Hidden != 0 {
		return false
	}
	return !slices.ContainsFunc(s.Jobs, func(row fields) bool {
		return row == nil || s.Session != "" && row["session"] != s.Session
	})
}

// A scoped listing is authoritative only for jobs it covers. Do not
// resurrect an older registration that disappeared from that session.
func (o hostObservation) listingForJob(id string) (fields, time.Time) {
	find := func(s *lsSnapshot) fields {
		if s != nil && s.valid() {
			for _, row := range s.Jobs {
				if listingJobID(row) == id {
					return row
				}
			}
		}
		return nil
	}
	full := find(o.Listing)
	var stamp time.Time
	if o.Listing != nil {
		stamp = o.Listing.AsOf
	}
	if scoped := o.SessionListing; scoped != nil && scoped.AsOf.After(stamp) && scoped.valid() {
		if row := find(scoped); row != nil || full["session"] == scoped.Session {
			return row, scoped.AsOf
		}
	}
	return full, stamp
}

func loadLSSnapshot(h endpoint, host string) (lsSnapshot, error) {
	return loadSessionListing(h, host, "")
}

func loadSessionListing(h endpoint, host, session string) (lsSnapshot, error) {
	observation := loadHostObservation(h, host)
	snapshot := observation.Listing
	if scoped := observation.SessionListing; session != "" && scoped != nil && scoped.Session == session && scoped.valid() && (snapshot == nil || !snapshot.valid() || scoped.AsOf.After(snapshot.AsOf)) {
		return *scoped, nil
	}
	if snapshot == nil {
		return lsSnapshot{}, os.ErrNotExist
	}
	if snapshot.Session != "" || !snapshot.valid() {
		return lsSnapshot{}, errInvalidLSSnapshot
	}
	return *snapshot, nil
}

func saveLSSnapshot(ctx context.Context, h endpoint, host string, snapshot lsSnapshot) error {
	if !snapshot.valid() {
		return errInvalidLSSnapshot
	}
	return updateHostObservation(ctx, h, host, func(observation *hostObservation) {
		// Bound storage to the most recent session in addition to the complete
		// listing. Only a full observation can retire unrelated registrations.
		if snapshot.Session != "" {
			if full := observation.Listing; full != nil && full.valid() && !snapshot.AsOf.After(full.AsOf) {
				return
			}
			if old := observation.SessionListing; old == nil || !old.valid() || snapshot.AsOf.After(old.AsOf) {
				observation.SessionListing = &snapshot
			}
			return
		}
		if old := observation.SessionListing; old != nil && !old.AsOf.After(snapshot.AsOf) {
			observation.SessionListing = nil
		}
		if current := observation.Listing; current == nil || !current.valid() || snapshot.AsOf.After(current.AsOf) {
			observation.Listing = &snapshot
			maps.DeleteFunc(observation.Registrations, func(_ string, registration observedRegistration) bool {
				return !registration.AsOf.After(snapshot.AsOf)
			})
		}
	})
}

// settledListingAge is how long a finished job stays in the default listing.
const settledListingAge = 24 * time.Hour

// settledListing reports a finished job that no longer needs attention: it ended over
// settledListingAge ago, has no pending close and no unapplied file changes.
func settledListing(row fields, now time.Time) bool {
	if activeListState(row["status"]) || row["pending_close_since"] != nil {
		return false
	}
	if row["applied_turn"] == nil {
		changed, reported := row["changed_files"]
		switch changed := changed.(type) {
		case nil:
			if reported {
				return false
			}
		case json.Number:
			if changed != "" && changed != "0" {
				return false
			}
		case float64:
			if changed != 0 {
				return false
			}
		}
	}
	last, _ := row["last_event_time"].(string)
	at, err := time.Parse(time.RFC3339Nano, last)
	return err == nil && now.Sub(at) > settledListingAge
}

func activeListState(state any) bool {
	switch state {
	case "running", "queued", "submitting", "waiting":
		return true
	default:
		return false
	}
}

func displayHosts(ctx context.Context, hs endpoints, op string, o ctlOptions) error {
	if o.lookup != "" && !executableName(o.lookup) {
		return ctlUsage(op, errors.New("--lookup requires a bare executable name"))
	}
	if err := validateUsageOptions(o); err != nil {
		return err
	}
	var listingSettings usageSettings
	if o.usage {
		var err error
		listingSettings, err = usageListSettings(o)
		if err != nil {
			return err
		}
	}
	names, selectionErr := hs.selectedNames(o.hosts)
	if selectionErr != nil {
		return selectionErr
	}
	if len(o.jobsByHost) > 0 {
		if len(o.pos) > 0 {
			return ctlUsage(op, errors.New("use either a positional job or repeated --job selections"))
		}
		names = slices.Sorted(maps.Keys(o.jobsByHost))
		for _, host := range names {
			if _, err := hs.get(host); err != nil {
				return err
			}
			if len(o.hosts) > 0 && !slices.Contains(o.hosts, host) {
				return fmt.Errorf("job host %q is outside the --host selection", host)
			}
		}
	}
	filter := ""
	if op == "doctor" && len(o.pos) > 0 {
		names = o.pos
	} else if op == "ls" && len(o.pos) == 1 {
		host, id, err := splitJobAddress(ctx, o.pos[0])
		if err != nil {
			return err
		}
		if host == "" && len(o.hosts) == 0 && o.changeset == "" {
			host, err = lookupRoute(ctx, id)
			if err != nil {
				return err
			}
		}
		if host != "" {
			if len(o.hosts) > 0 && !slices.Contains(o.hosts, host) {
				return fmt.Errorf("job host %q is outside the --host selection", host)
			}
			names = []string{host}
		}
		filter = id
		o.project = applyLogProject(id)
	} else if len(o.pos) > 0 {
		return errors.New("unexpected arguments")
	}
	// Applied rows can outlive their configured host. Keep them visible unless
	// the caller supplied a host filter or a qualified job address.
	if o.changeset != "" {
		return displayChangeset(ctx, hs, o, names, filter)
	}
	if len(names) == 0 {
		if o.active {
			names = slices.Sorted(maps.Keys(hs))
		} else {
			names, selectionErr = hs.selectedNames(hs.names())
			if selectionErr != nil {
				return selectionErr
			}
		}
	}
	chatProject := o.project
	if op == "overview" && chatProject == "" {
		// A local project is only a default for channel tips.
		chatProject, _ = defaultProject(ctx)
	}
	listCtx := ctx
	if len(o.hosts) == 0 && len(o.pos) == 0 {
		listCtx = withSharedRetry(ctx)
	}
	prev := map[string]string{}
	reportedCacheWarning := map[string]bool{}
	header := true
	for ctx.Err() == nil {
		hiddenFinished, otherSessions := 0, 0
		listedAt := timeshim.Or(contextClock(ctx)).Now()
		ch := make(chan hostReply, len(names))
		for _, name := range names {
			h, e := hs.get(name)
			if e != nil {
				return e
			}
			go func() {
				if op == "doctor" && h.SSH != "" && h.Platform == "" {
					plat, err := detectPlatform(ctx, h)
					if err != nil {
						ch <- hostReply{name: name, e: err}
						return
					}
					h = h.withPlatform(plat)
				}
				args := []string{"doctor"}
				if op == "doctor" && o.lookup != "" {
					args = append(args, o.lookup)
				}
				if op != "doctor" {
					args = []string{op, o.project, o.session}
					if op == "overview" {
						args = append(args, chatProject)
					}
				}
				var listingSession, pendingPath string
				var activeOnly bool
				var pending map[string]pendingClose
				if op == "ls" {
					pendingPath, pending = loadPendingCloses(h, name)
					if o.brief && o.session != "" && o.project == "" && filter == "" && len(o.jobsByHost) == 0 {
						listingSession = o.session
						args = []string{"session-rows", listingSession}
					} else if o.active && filter == "" && len(o.jobsByHost) == 0 {
						// Active jobs are a small part of a busy node's history.
						activeOnly = true
						args = []string{"active-rows"}
					}
				}
				asOf := observationTime(ctx)
				callCtx, cancel := ctx, context.CancelFunc(func() {})
				if op == "ls" || op == "overview" {
					// A slow host falls back to its cached snapshot instead of holding up every other host.
					callCtx, cancel = context.WithTimeout(listCtx, hostListingDeadline)
				}
				var r reply
				if listingSession != "" {
					r, e = h.invokeWithOptions(callCtx, 30*time.Second, invocationOptions{replay: true}, args...)
					// An older node parses an unknown operation as a direct job command.
					if unknownNodeOperation(r, e) {
						listingSession = ""
						r, e = listHostRows(callCtx, h, name)
					} else if r.diagnostic != "" && r.code != 0 {
						diagnosticf("%s", r.diagnostic)
					}
				} else if op == "ls" && !activeOnly {
					// The full snapshot serves every offline filter.
					r, e = listHostRows(callCtx, h, name)
				} else {
					r, e = h.call(callCtx, 30*time.Second, args...)
					if activeOnly && unknownNodeOperation(r, e) {
						// An older node does not know active-rows.
						activeOnly = false
						r, e = listHostRows(callCtx, h, name)
					}
				}
				var pendingRows []fields
				if len(pending) != 0 && (listingSession != "" || activeOnly) && e == nil && r.code == 0 {
					pendingRows = pendingCloseRows(callCtx, h, name, pending)
				}
				cancel()
				nodeFacts := op == "doctor" && e == nil && r.code == 0
				if op == "doctor" && e == nil && r.code == missingNodeBinary && h.SSH != "" {
					var f fields
					f, e = preinstallDoctor(ctx, h)
					if e == nil {
						r.data, e = json.Marshal(f)
						r.code = 0
					}
				}
				ch <- hostReply{name: name, r: r, e: e, sampledAt: asOf, listingSession: listingSession, activeOnly: activeOnly, nodeFacts: nodeFacts, pendingPath: pendingPath, pending: pending, pendingRows: pendingRows}
			}()
		}
		results := map[string]hostReply{}
		for range names {
			v := <-ch
			results[v.name] = v
		}
		reports := map[string]fields{}
		var output bytes.Buffer // In-memory formatting cannot return a write error.
		enc := json.NewEncoder(&output)
		failed := false
		var board *usageBoard
		if o.usage {
			board = newUsageBoard(listingSettings)
		}
		current := map[string]string{}
		appliedByProject := map[string]map[appliedJob]map[string]appliedRepo{}
		for _, name := range names {
			v := results[name]
			nodeFailed := v.e != nil || v.r.code != 0
			if nodeFailed {
				failed = true
				problem := fmt.Sprintf("node exit %d", v.r.code)
				if v.e != nil {
					problem = v.e.Error()
				}
				reports[name] = fields{"error": problem, "jobs": []fields{}}
				if op != "ls" {
					if op == "doctor" {
						addRecentTransport(name, reports[name])
					}
					continue
				}
			}
			if op != "ls" {
				var obj fields
				if e := decodeRows(v.r.data, &obj); e != nil {
					return e
				}
				if tips, ok := obj["channel_tips"].(map[string]any); ok {
					unread := map[string]int64{}
					for channel, tip := range tips {
						n, e := tip.(json.Number).Int64()
						if e != nil {
							return e
						}
						last, e := chatCursor(chatProject, channel)
						if e != nil {
							return e
						}
						unread[channel] = max(0, n-last)
					}
					obj["unread"] = unread
					delete(obj, "channel_tips")
				}
				if op == "doctor" {
					if v.nodeFacts {
						saveHostFacts(ctx, hs[name], name, v.r.data, v.sampledAt)
					}
					addRecentTransport(name, obj)
				}
				if op == "doctor" && unsupportedMaster.Load() {
					obj["controller_ssh_multiplexing"] = "unsupported; using ordinary connections"
				}
				reports[name] = obj
				continue
			}
			var rows []fields
			var asOf string
			var cacheErr error
			var snapshot lsSnapshot
			if nodeFailed {
				snapshot, cacheErr = loadSessionListing(hs[name], name, v.listingSession)
				if cacheErr == nil {
					rows = snapshot.Jobs
					asOf = snapshot.AsOf.Format(time.RFC3339Nano)
					// Only a slow node gets a second, narrower call; an unreachable one would fail again.
					if op == "ls" && ctx.Err() == nil && errors.Is(v.e, context.DeadlineExceeded) {
						rows = refreshActiveRows(ctx, hs[name], name, rows)
					}
				}
				// A busy node can answer per-job queries while its full listing times out.
				problem := "unreachable"
				if errors.Is(v.e, context.DeadlineExceeded) {
					problem = "listing timed out"
				}
				if asOf != "" {
					diagnosticf("%s: %s (last successful observation: %s; %v)\n", name, problem, asOf, reports[name]["error"])
				} else {
					diagnosticf("%s: %s (%v)\n", name, problem, reports[name]["error"])
				}
			} else {
				if v.listingSession != "" {
					if e := decodeRows(v.r.data, &snapshot); e != nil {
						return e
					}
					snapshot.AsOf = v.sampledAt
					if snapshot.Session != v.listingSession || !snapshot.valid() {
						return errInvalidLSSnapshot
					}
					rows = snapshot.Jobs
				} else {
					if e := decodeRows(v.r.data, &rows); e != nil {
						return e
					}
					snapshot.AsOf, snapshot.Jobs = v.sampledAt, rows
				}
				registrations := rows
				if v.pendingRows != nil {
					registrations = v.pendingRows
				}
				if v.pendingRows != nil || v.listingSession == "" && !v.activeOnly {
					if err := replayPendingCloses(ctx, hs[name], v.pendingPath, v.pending, registrations); err != nil {
						diagnosticf("%s: pending close queue: %v\n", name, err)
					}
				}
				if !v.activeOnly {
					cacheErr = saveLSSnapshot(ctx, hs[name], name, snapshot)
				}
			}
			if !o.explicitSession {
				otherSessions += snapshot.Hidden
			}
			if cacheErr != nil && (!nodeFailed || !errors.Is(cacheErr, os.ErrNotExist)) {
				diagnosticf("%s: ls cache: %v\n", name, cacheErr)
			}
			rows = slices.DeleteFunc(rows, func(row fields) bool {
				if !o.selectsJob(name, listingJobID(row)) || (o.project != "" && row["project"] != o.project) {
					return true
				}
				if o.session != "" && row["session"] != o.session {
					if op == "ls" && !o.explicitSession {
						otherSessions++
					}
					return true
				}
				return false
			})
			if asOf != "" {
				for _, row := range rows {
					if row["stale"] == false {
						continue
					}
					row["stale"] = true
					row["as_of"] = asOf
					row["host"] = name
				}
			}
			rows, e := mergeSubmissionRows(ctx, name, filter, o, rows, nodeFailed)
			if e != nil {
				return e
			}
			if len(v.pending) != 0 {
				rows = markPendingCloseRows(rows, v.pending, nodeFailed, o, name)
			}
			var hostWarning string
			for _, row := range rows {
				id := listingJobID(row)
				if (o.active && !activeListState(row["status"])) || filter != "" && id != filter || !matchesModuleListing(row, o) {
					continue
				}
				if filter == "" && !o.json && !o.watch && !o.active && !o.finished && settledListing(row, listedAt) {
					hiddenFinished++
					continue
				}
				key := name + ":" + id
				role := row["role"]
				if o.role != "" && role != o.role {
					continue
				}
				project, _ := row["project"].(string)
				if board != nil {
					nameRole, _ := role.(string)
					board.add(name, project, id, nameRole, row)
					continue
				}
				runID, _ := row["run_id"].(string)
				delete(row, "run_id")
				delete(row, "restarts")
				delete(row, "engine_restarts")
				delete(row, "module_claims")
				delete(row, "module_repo")
				if project != "" {
					applied, loaded := appliedByProject[project]
					if !loaded {
						applied, e = readAppliedResults(project)
						if e != nil {
							diagnosticf("%s: apply log: %v\n", project, e)
						}
						appliedByProject[project] = applied
					}
					if turns := applied[appliedJob{Host: name, Job: id, RunID: runID}]; runID != "" && len(turns) != 0 {
						number, _ := row["baseline_from_turn"].(json.Number)
						floor, _ := number.Int64()
						addAppliedListing(row, turns, floor)
					}
				}
				delete(row, "role")
				priv := row["privileged"]
				delete(row, "privileged")
				if !o.json { // The cache belongs to the host, so report it once below.
					if warning, ok := row["cache_warning"].(string); ok {
						hostWarning = warning
						delete(row, "cache_warning")
					}
				}
				if o.watch {
					fp, _ := json.Marshal([]any{row, role, priv, runID})
					current[key] = string(fp)
					if prev[key] == current[key] {
						continue
					}
				}
				if o.json {
					row["host"] = name
					if e := enc.Encode(row); e != nil {
						return e
					}
				} else {
					state := fmt.Sprint(row["status"])
					if reason, ok := row["queue_reason"].(string); state == "queued" && ok && reason != "" {
						state += " (" + reason + ")"
					}
					if quiet := quietFor(row, observationTime(ctx)); quiet != "" {
						state += " (no output for " + quiet + ")"
					}
					if raw := row["close_source"]; raw != nil {
						var source closeSource
						if data, err := json.Marshal(raw); err == nil && json.Unmarshal(data, &source) == nil {
							state += " (" + source.text() + ")"
						}
					}
					if since, ok := row["pending_close_since"].(string); ok {
						state += " (" + pendingCloseText(since) + ")"
					}
					if priv == true {
						state += " privileged"
					}
					if row["runner_outdated"] == true {
						state += " (runner predates installed cx: once idle, cx resume JOB --effort LEVEL restarts it in place)"
					}
					if row["stale"] == true {
						state += " (unreachable, last successful observation: " + asOf + ")"
					}
					renderLSRow(&output, &header, o.brief, id, name, role, state, row)
				}
			}
			if hostWarning != "" && !reportedCacheWarning[name] {
				diagnosticf("cx ls: %s: cache warning: %s. Jobs unaffected. See cx host %s --cache\n", name, hostWarning, name)
			}
			reportedCacheWarning[name] = hostWarning != ""
		}
		if otherSessions > 0 && !o.watch && !o.json {
			diagnosticf("cx ls: %d jobs from other sessions are hidden; use --all-sessions to list them\n", otherSessions)
		}
		if hiddenFinished > 0 && !o.watch {
			diagnosticf("cx ls: %d jobs finished more than %s ago are hidden; use --finished to list them\n", hiddenFinished, settledListingAge)
		}
		if board != nil {
			if err := board.write(&output, o.json); err != nil {
				return err
			}
		}
		if o.watch && board == nil {
			for k, old := range prev {
				if _, ok := current[k]; ok {
					continue
				}
				name, id, _ := strings.Cut(k, ":")
				if v := results[name]; v.e != nil || v.r.code != 0 {
					current[k] = old
					continue
				}
				p, j, ok := strings.Cut(id, "/")
				if !ok {
					j = p
					p = ""
				}
				if o.json {
					if e := enc.Encode(fields{"host": name, "project": p, "job": j, "status": "removed"}); e != nil {
						return e
					}
				} else {
					renderLSRow(&output, &header, o.brief, id, name, nil, "removed", nil)
				}
			}
		}
		if op == "overview" {
			nest(reports, names)
		}
		if op != "ls" {
			if o.json {
				if e := enc.Encode(reports); e != nil {
					return e
				}
			} else {
				for _, name := range names {
					obj := reports[name]
					jobs := obj["jobs"]
					delete(obj, "jobs")
					b, _ := json.MarshalIndent(obj, "", "  ")
					_, _ = fmt.Fprintf(&output, "%s %s\n", name, b)
					if rows, ok := jobs.([]fields); ok {
						var previousSession string
						for i, r := range rows {
							session, _ := r["session"].(string)
							if i == 0 || session != previousSession {
								if session == "" {
									output.WriteString("  No session\n")
								} else {
									_, _ = fmt.Fprintf(&output, "  %q\n", session)
								}
								previousSession = session
							}
							_, _ = fmt.Fprintf(&output, "%s%s/%s %s %s %v", strings.Repeat("  ", 2+r["depth"].(int)), r["project"], r["job"], r["role"], r["status"], r["plan_step"])
							if profile, ok := r["profile"].(string); ok {
								_, _ = fmt.Fprintf(&output, " profile=%s", profile)
							}
							if outcome, ok := r["last_completed_status"].(string); ok {
								_, _ = fmt.Fprintf(&output, " last_completed_status=%s", outcome)
							}
							output.WriteByte('\n')
						}
					}
				}
			}
		}
		if op == "doctor" {
			if e := preview(output.Bytes(), o); e != nil {
				return e
			}
		} else if e := previewListing(output.Bytes(), o); e != nil {
			return e
		}
		if !o.watch {
			if failed {
				return ctlExit(1)
			}
			return nil
		}
		prev = current
		if e := pause(ctx, o.interval); e != nil {
			return e
		}
	}
	return ctx.Err()
}

func previewListing(b []byte, o ctlOptions) error {
	budget := o.previewBudget(len(b))
	if budget == len(b) {
		_, err := os.Stdout.Write(b)
		return err
	}
	path, err := saveFullPreview(b)
	if err != nil {
		return err
	}
	end := bytes.LastIndexByte(b[:budget], '\n') + 1
	omitted := bytes.Count(b[end:], []byte("\n"))
	var footer string
	for {
		footer = fmt.Sprintf("# %d lines omitted\n", omitted)
		if len(footer) <= budget-end {
			break
		}
		if end == 0 {
			footer = ""
			break
		}
		end = bytes.LastIndexByte(b[:end-1], '\n') + 1
		omitted++
	}
	diagnosticf("cx: %d lines omitted (--json is never shortened, --max-bytes N raises the limit); full output: %s\n", omitted, path)
	if _, err = os.Stdout.Write(b[:end]); err != nil {
		return err
	}
	_, err = os.Stdout.WriteString(footer)
	return err
}

func renderLSRow(output *bytes.Buffer, header *bool, brief bool, id, name string, role any, state string, row fields) {
	var failure any
	if v, ok := row["failed_command"].(map[string]any); ok {
		failure = fmt.Sprintf("%v (%v)", v["command"], v["exit_code"])
	}
	var rate any
	if row["rate_limit"] != nil {
		b, _ := json.Marshal(row["rate_limit"])
		rate = string(b)
	}
	columns := []struct {
		value any
		name  string
		brief bool
	}{
		{id, "JOB", true},
		{name, "HOST", true},
		{role, "ROLE", false},
		{state, "STATUS", true},
		{row["phase"], "PHASE", true},
		{strings.Join(listingModules(row), ","), "MODULE", true},
		{row["completed_turns"], "TURNS", true},
		{row["last_completed_status"], "LAST OUTCOME", true},
		{appliedTurnColumn(row), appliedTurnHeading, true},
		{baselineColumn(row), "BASELINE", true},
		{row["plan_step"], "PLAN", true},
		{row["changed_files"], "OBSERVED FILES", false},
		{failure, "FAILED COMMAND", false},
		{rate, "RATE LIMIT", true},
		{row["cached_tokens"], "CACHED", false},
		{row["fresh_input_tokens"], "FRESH INPUT", false},
		{row["output_tokens"], "OUTPUT", false},
		{row["tokens"], "TOKENS", false},
		{row["context_percent"], "CONTEXT %", false},
		{row["profile"], "PROFILE", false},
	}
	var headings, values []string
	for _, column := range columns {
		if brief && !column.brief {
			continue
		}
		headings = append(headings, column.name)
		value := "-"
		if column.value != nil {
			value = strings.Join(strings.Fields(fmt.Sprint(column.value)), " ")
		}
		values = append(values, value)
	}
	if *header {
		output.WriteString(strings.Join(headings, "\t") + "\n")
		*header = false
	}
	output.WriteString(strings.Join(values, "\t") + "\n")
}

func nest(reports map[string]fields, names []string) {
	rows := map[string]fields{}
	hosts := map[string]string{}
	var keys []string
	for _, n := range names {
		raw, _ := reports[n]["jobs"].([]any)
		reports[n]["jobs"] = []fields{}
		for _, v := range raw {
			r := v.(map[string]any)
			k := fmt.Sprint(n, ":", r["project"], "/", r["job"])
			keys = append(keys, k)
			rows[k] = r
			hosts[k] = n
		}
	}
	var roots []string
	children := map[string][]string{}
	for _, k := range keys {
		p, _ := rows[k]["parent"].(string)
		if !strings.Contains(p, ":") {
			if !strings.Contains(p, "/") {
				p = fmt.Sprint(rows[k]["project"], "/", p)
			}
			p = hosts[k] + ":" + p
		}
		if rows[p] != nil && rows[p]["session"] == rows[k]["session"] {
			children[p] = append(children[p], k)
		} else {
			roots = append(roots, k)
		}
	}
	var visit func(string, int)
	visit = func(k string, d int) {
		r := rows[k]
		if _, ok := r["depth"]; ok {
			return
		}
		r["depth"] = d
		n := hosts[k]
		reports[n]["jobs"] = append(reports[n]["jobs"].([]fields), r)
		for _, c := range children[k] {
			visit(c, d+1)
		}
	}
	for _, k := range append(roots, keys...) {
		visit(k, 0)
	}
	for _, host := range names {
		jobs := reports[host]["jobs"].([]fields)
		sort.SliceStable(jobs, func(i, j int) bool {
			a, _ := jobs[i]["session"].(string)
			b, _ := jobs[j]["session"].(string)
			return a < b
		})
	}
}
func decodeRows(b []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	return dec.Decode(v)
}

// quietThreshold is how long a running job may go without events before ls flags it.
const quietThreshold = 15 * time.Minute

// quietFor reports how long a running job has produced no events, once that passes quietThreshold.
func quietFor(row fields, now time.Time) string {
	if row["status"] != "running" {
		return ""
	}
	raw, _ := row["last_event_time"].(string)
	last, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil || last.IsZero() {
		return ""
	}
	if d := now.Sub(last); d >= quietThreshold {
		return d.Truncate(time.Minute).String()
	}
	return ""
}
