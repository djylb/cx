package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

type claimAddress struct {
	Host  string `json:"host"`
	Job   string `json:"job"`
	RunID string `json:"run_id,omitempty"`
}

func (a claimAddress) key() string { return a.Host + ":" + a.Job }

func (a claimAddress) project() string {
	p, _, ok := strings.Cut(a.Job, "/")
	if !ok {
		return ""
	}
	return p
}

type claimObservation struct {
	moduleListing
	Project string `json:"project"`
	Job     string `json:"job"`
	State   string `json:"status"`
	RunID   string `json:"run_id"`
}

// A scan is scoped to a single project and submission invocation. The node
// rows are point-in-time observations. Controller submissions are read again
// at admission, including jobs that finished registering after the node scan.
type moduleClaimScan struct {
	admissionVersion string
	nodes, before    map[string]claimObservation
	unchecked        []string
}

const claimObservationLimit = 30 * time.Second

// Shared by overlapping submissions from the same controller cache.
type sharedClaimObservation struct {
	Started, Finished time.Time
	Hosts, Version    string
	Before, Nodes     map[string]claimObservation
	Failures          map[string]string
}

func (o sharedClaimObservation) reusable(ctx context.Context, requested time.Time, hosts, version string) bool {
	const freshness = 2 * time.Second
	return o.Nodes != nil && o.Before != nil && o.Hosts == hosts && o.Version == version &&
		!o.Started.Before(requested.Add(-freshness)) && observationFresh(ctx, o.Finished, freshness) &&
		(len(o.Failures) == 0 || !o.Finished.Before(requested))
}

func (s *moduleClaimScan) useObservation(o sharedClaimObservation) {
	s.before, s.nodes = o.Before, o.Nodes
	s.unchecked = slices.Sorted(maps.Keys(o.Failures))
	for _, host := range s.unchecked {
		diagnosticf("cx: could not check module claims on %s (%s)\n", host, o.Failures[host])
	}
}

func scanClaimObservation(ctx context.Context, hs endpoints, project string) (sharedClaimObservation, error) {
	o := sharedClaimObservation{Started: observationTime(ctx)}
	before, err := controllerClaims(ctx, hs, project)
	if err != nil {
		return o, err
	}
	o.Before = before
	o.Nodes, o.Failures = observeClaims(ctx, hs, project)
	o.Finished = observationTime(ctx)
	return o, ctx.Err()
}

func (s *moduleClaimScan) sample(ctx context.Context, hs endpoints, project string) error {
	if s.nodes != nil {
		return ctx.Err()
	}
	o, err := scanClaimObservation(ctx, hs, project)
	if err == nil {
		s.useObservation(o)
	}
	return err
}

func (s *moduleClaimScan) rows(ctx context.Context, hs endpoints, project string) (map[string][]claimObservation, error) {
	local, err := controllerClaims(ctx, hs, project)
	if err != nil {
		return nil, err
	}
	rows := make(map[string][]claimObservation, len(s.nodes)+len(local))
	for key, row := range s.nodes {
		rows[key] = []claimObservation{row}
	}
	for key, row := range local {
		prior := s.before[key]
		node, registered := s.nodes[key]
		switch row.State {
		case "submitted":
			// Older receipts are historical. The node decides whether those
			// runs are still active, including when they have been cleaned.
			if (prior.State == "submitted" && prior.RunID == row.RunID) ||
				(registered && row.RunID != "" && node.RunID == row.RunID) {
				continue
			}

		}
		// A pending submission can share an address with a registered run.
		// Keep both inputs until the controller confirms the matching run ID.
		rows[key] = append(rows[key], row)
	}
	return rows, nil
}

// Recheck only registered writers that would block a later batch row. A
// fast job may have finished since the project's one full node listing.
func (s *moduleClaimScan) refreshConflicts(ctx context.Context, hs endpoints, target claimAddress, w moduleWork) error {
	rows, err := s.rows(ctx, hs, target.project())
	if err != nil {
		return err
	}
	for key, candidates := range rows {
		if key == target.key() {
			continue
		}
		host, id, _ := strings.Cut(key, ":")
		for _, row := range candidates {
			if !activeClaimState(row.State) || row.RunID == "" {
				continue
			}
			overlap, _ := row.relation(w, hs[host])
			if len(overlap) == 0 {
				continue
			}
			info, readErr := getJobClaimInfo(ctx, hs[host], id)
			if readErr == nil && info.RunID == row.RunID && info.State != "" {
				row.State = info.State
				if info.Work != nil {
					row.moduleListing = info.Work.listing().withoutReleased(info.Released)
				}
				s.nodes[key] = row
			}
			break
		}
	}
	return ctx.Err()
}

// A new writer created by resume or fork has no submission reservation.
// Invalidate controller scans before dispatch, under the same project lock
// held until the node confirms the operation.
func claimVersionPath(lock *os.File) string {
	return filepath.Join(filepath.Dir(lock.Name()), "restart-version")
}
func readClaimVersion(lock *os.File) (string, error) {
	data, err := readSharedFile(claimVersionPath(lock))
	if os.IsNotExist(err) {
		return "", nil
	}
	return string(data), err
}
func (s *moduleClaimScan) sampleForAdmission(ctx context.Context, hs endpoints, project string) (reused bool, err error) {
	requested := observationTime(ctx)
	lock, err := lockClaimAdmission(ctx, project)
	if err != nil {
		return false, err
	}
	// A previous restart may have set the version before the node committed
	// its new claims. Join that critical section before sampling nodes.
	s.admissionVersion, err = readClaimVersion(lock)
	cache := filepath.Join(filepath.Dir(lock.Name()), "observation.json")
	closeBestEffort(lock)
	if err != nil {
		return false, err
	}
	hosts := make(map[string]string, len(hs))
	for name, h := range hs {
		hosts[name] = hostObservationKey(h)
	}
	raw, _ := json.Marshal(hosts)
	key := snapSum(raw)
	observer, err := lockUntilFor(ctx, cache+".lock", claimObservationLimit+5*time.Second)
	if err != nil {
		return false, s.sample(ctx, hs, project)
	}
	defer closeBestEffort(observer)
	var o sharedClaimObservation
	if readJSON(cache, &o) == nil && o.reusable(ctx, requested, key, s.admissionVersion) {
		s.useObservation(o)
		return true, ctx.Err()
	}
	o, err = scanClaimObservation(ctx, hs, project)
	if err != nil {
		return false, err
	}
	o.Hosts, o.Version = key, s.admissionVersion
	// Publication is an optimization. The successful queries from this
	// process are still usable if the cache cannot be updated.
	_ = writeJSON(cache, o)
	s.useObservation(o)
	return false, nil
}
func (s *moduleClaimScan) refreshAfterRestart(ctx context.Context, hs endpoints, project string, lock *os.File) error {
	version, err := readClaimVersion(lock)
	if err != nil || version == s.admissionVersion {
		return err
	}
	s.nodes = nil
	s.admissionVersion = version
	return s.sample(ctx, hs, project)
}

func (r claimObservation) relation(w moduleWork, h endpoint) ([]string, []string) {
	return moduleClaimRelation(w, r.ModuleRepository, r.ModuleClaims, r.FoldPaths || foldTargetPaths(h.Platform))
}

func observeClaims(ctx context.Context, hs endpoints, project string) (map[string]claimObservation, map[string]string) {
	names := slices.Sorted(maps.Keys(hs))
	views := make([][]claimObservation, len(names))
	failed := make([]string, len(names))
	var queries sync.WaitGroup
	for i, host := range names {
		queries.Go(func() {
			bounded, cancel := context.WithTimeout(ctx, claimObservationLimit)
			defer cancel()
			h := hs[host]
			opts := invocationOptions{replay: true, observation: "cx module claims: " + host, connectLimit: 8 * time.Second}
			response, err := h.invokeWithOptions(bounded, claimObservationLimit, opts, "rows", project, "")
			if err == nil {
				if response.code != 0 {
					err = ctlExit(response.code)
				} else {
					err = json.Unmarshal(response.data, &views[i])
					if err == nil && views[i] == nil {
						err = errors.New("expected a job listing")
					}
				}
			}
			if err != nil {
				failed[i] = brief(err.Error())
			}
		})
	}
	queries.Wait()
	failures := make(map[string]string)
	observed := make(map[string]claimObservation)
	for i, host := range names {
		if failed[i] != "" {
			failures[host] = failed[i]
			continue
		}
		for _, row := range views[i] {
			if row.Project == project {
				observed[host+":"+project+"/"+row.Job] = row
			}
		}
	}
	return observed, failures
}

func activeClaimState(state string) bool {
	return state != "" && state != "closed" && state != "submit_failed" && !isTerminal(state)
}

func checkModuleClaims(ctx context.Context, hs endpoints, target claimAddress, source *claimAddress, w moduleWork) ([]string, error) {
	var scan moduleClaimScan
	return scan.checkModuleClaims(ctx, hs, target, source, w)
}

func (s *moduleClaimScan) checkModuleClaims(ctx context.Context, hs endpoints, target claimAddress, source *claimAddress, w moduleWork) ([]string, error) {
	if w.ModuleOverride != "" && strings.TrimSpace(w.ModuleOverride) == "" {
		return nil, errors.New("--module-override requires a reason")
	}
	if target.project() == "" || !w.writableClaim() {
		return nil, nil
	}
	if err := s.sample(ctx, hs, target.project()); err != nil {
		return s.unchecked, err
	}
	rows, err := s.rows(ctx, hs, target.project())
	if err != nil {
		return s.unchecked, err
	}
	conflicts, dependencies := make(map[string]struct{}), make(map[string]struct{})
	for _, key := range slices.Sorted(maps.Keys(rows)) {
		if key == target.key() && (source == nil || source.key() != target.key()) {
			continue
		}
		host, _, _ := strings.Cut(key, ":")
		for _, row := range rows[key] {
			if !activeClaimState(row.State) {
				continue
			}
			if source != nil && key == source.key() && source.RunID != "" && row.RunID == source.RunID {
				// Only the verified source run is exempt.
				if source.key() != target.key() {
					reportActiveSource(*source)
				}
				continue
			}
			overlap, dependency := row.relation(w, hs[host])
			for _, name := range dependency {
				dependencies[fmt.Sprintf("%s (%s)", key, name)] = struct{}{}
			}
			for _, name := range overlap {
				conflicts[fmt.Sprintf("%s (%s)", key, name)] = struct{}{}
			}
		}
	}
	for _, dependency := range slices.Sorted(maps.Keys(dependencies)) {
		diagnosticf("cx: notice: active writer at %s\n", dependency)
	}
	reportUncheckedClaims(s.unchecked)
	return s.unchecked, reportModuleConflicts(w.ModuleOverride, slices.Sorted(maps.Keys(conflicts)))
}

type jobClaimInfo struct {
	Released     []string `json:"released_modules,omitempty"`
	ClaimVersion int      `json:"claim_version,omitempty"`
	TurnID       string   `json:"last_completed_turn_id,omitempty"`
	modelOptions
	RunID      string      `json:"run_id"`
	Engine     string      `json:"engine,omitempty"`
	Profile    string      `json:"profile,omitempty"`
	Sandbox    string      `json:"sandbox,omitempty"`
	Directory  string      `json:"directory"`
	Baseline   string      `json:"baseline"`
	ActiveOnly bool        `json:"active_only,omitempty"`
	Replay     bool        `json:"operation_exists,omitempty"`
	Reacquire  bool        `json:"reacquire,omitempty"`
	Override   string      `json:"override,omitempty"`
	State      string      `json:"status"`
	TurnStatus string      `json:"turn_status,omitempty"`
	Work       *moduleWork `json:"work,omitempty"`
}

func nodeClaimInfo(ctx context.Context, id string, replayID ...string) error {
	root, err := stateRoot()
	if err != nil {
		return err
	}
	dir, err := jobDir(root, id)
	if err != nil {
		return err
	}
	identity, s, _, err := captureJobIdentity(dir)
	if err != nil {
		return err
	}
	if _, err = projectJobStatus(ctx, dir, &s, identity); err != nil {
		return err
	}
	work, err := workDir(dir, s)
	if err != nil {
		return err
	}
	c, base, err := readClaimConfig(dir, work, s.RunID)
	if err != nil {
		return err
	}
	digest, err := claimBaseline(base)
	if err != nil {
		return err
	}
	history, err := readClaimHistory(dir, s.RunID)
	if err != nil {
		return err
	}
	var replay bool
	if len(replayID) != 0 {
		prior, readErr := inboxRecord(dir, replayID[0])
		if readErr != nil {
			return readErr
		}
		replay = prior.Seq != 0
	}
	if err = identity.checkDir(dir); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(jobClaimInfo{Replay: replay,
		Released: history.released(), ClaimVersion: len(history), TurnID: s.LastCompleted,
		RunID: s.RunID, Directory: identity.key, Baseline: digest, State: s.State, TurnStatus: s.TurnStatus, Work: c.Work,
		Engine: s.Engine, modelOptions: modelOptions{Model: c.Model, Effort: c.Effort}, Profile: s.Profile, Sandbox: c.Sandbox,
	})
}

func readClaimConfig(dir, work, run string) (config, jobBaseline, error) {
	var c config
	base, err := readJobBaseline(work)
	if err != nil {
		return c, base, err
	}
	if err = readJobConfig(dir, &c); err != nil {
		return c, base, err
	}
	if c.RunID != run {
		return c, base, errJobReplaced
	}
	if base.Work != nil {
		c.Work = base.Work
	}
	return c, base, nil
}

func getJobClaimInfo(ctx context.Context, h endpoint, id string, replayID ...string) (jobClaimInfo, error) {
	var info jobClaimInfo
	response, err := h.call(ctx, 15*time.Second, append([]string{"claim-info", id}, replayID...)...)
	if err != nil {
		return info, err
	}
	if response.code != 0 {
		return info, response.output()
	}
	err = json.Unmarshal(response.data, &info)
	return info, err
}

func (w moduleWork) writableClaim() bool { return len(w.Modules) != 0 && !w.ReadOnly }

func claimBaseline(base jobBaseline) (string, error) {
	data, err := json.Marshal(base)
	return snapSum(data), err
}

func (info jobClaimInfo) check(dir string, s status) error {
	if err := (jobIdentity{run: info.RunID, key: info.Directory}).check(dir, s); err != nil {
		return err
	}
	work, err := workDir(dir, s)
	if err != nil {
		return err
	}
	base, err := readJobBaseline(work)
	if err != nil {
		return err
	}
	digest, err := claimBaseline(base)
	if err == nil && digest != info.Baseline {
		return errors.New("effective baseline changed before restart; retry the command")
	}
	return err
}

func (info jobClaimInfo) wire() string {
	info.Work = nil
	data, _ := json.Marshal(info)
	return string(data)
}

func withRestartClaim(ctx context.Context, hs endpoints, h endpoint, source, target claimAddress, override, profile string, model modelOptions, dispatch func(jobClaimInfo) (reply, error), replayID ...string) (reply, error) {
	info, err := getJobClaimInfo(ctx, h, source.Job)
	if err != nil {
		return reply{}, err
	}
	if len(info.Released) != 0 && len(replayID) != 0 && replayID[0] != "" {
		// Replaying a published message performs no work and does not reclaim
		// anything. The mailbox still rejects a different body for the same ID.
		observed, readErr := getJobClaimInfo(ctx, h, source.Job, replayID[0])
		if readErr != nil {
			return reply{}, readErr
		}
		if observed.RunID != info.RunID || observed.Directory != info.Directory {
			return reply{}, errJobReplaced
		}
		if observed.Replay {
			return dispatch(observed)
		}
		info = observed
	}
	source.RunID = info.RunID
	info.ActiveOnly = model.empty() && source.key() == target.key() && activeClaimState(info.State)
	if !model.empty() && !canResumeWithModel(info.State, info.TurnStatus) {
		return reply{}, errResumeModelActive
	}
	if !info.ActiveOnly {
		if err = checkRestartEngine(ctx, hs, h, source.Host, info, profile, model); err != nil {
			return reply{}, err
		}
	}
	info.Override = override
	info.Reacquire = len(info.Released) != 0 && source.key() == target.key()
	if info.Reacquire && (info.Work == nil || !info.Work.writableClaim()) {
		return reply{}, errors.New("released job has no writable module contract")
	}
	if info.Work != nil && (!info.ActiveOnly || info.Reacquire) {
		work := *info.Work
		work.ModuleOverride = override
		if work.writableClaim() && target.project() != "" {
			admission, err := lockClaimAdmission(ctx, target.project())
			if err != nil {
				return reply{}, err
			}
			defer closeBestEffort(admission)
			if _, err = checkModuleClaims(ctx, hs, target, &source, work); err != nil {
				return reply{}, err
			}
			if err = atomicWrite(claimVersionPath(admission), []byte(rand.Text())); err != nil {
				return reply{}, err
			}
		}
	}
	return dispatch(info)
}

func reportActiveSource(source claimAddress) {
	diagnosticf("cx: source %s is still active; consider cx close %s before starting its successor\n", source.key(), source.key())
}

func reportUncheckedClaims(unchecked []string) {
	if len(unchecked) != 0 {
		diagnosticf("cx: claims_unchecked: %s\n", strings.Join(unchecked, ", "))
	}
}
