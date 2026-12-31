package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"time"
)

type process struct {
	Command    string `json:"command_line"`
	PID        int    `json:"pid"`
	PPID       int    `json:"ppid"`
	Start      uint64 `json:"start_time"` // platform-native process creation timestamp
	InTree     bool   `json:"in_runner_tree"`
	Unreadable bool   `json:"metadata_unreadable,omitempty"`
	Marked     bool   `json:"run_marked"`
	jobObject  bool
	execing    bool          // exec is replacing the program, so the run marker cannot be read yet
	cpu        time.Duration // user plus system CPU time; zero where the platform does not report it
}
type inventory struct {
	scanErr    error
	Warning    string    `json:"warning,omitempty"`
	Processes  []process `json:"processes"`
	Unreadable int       `json:"unreadable"`
	execing    int
}

func (c *config) mark(cmd *exec.Cmd, dir string) {
	if c.cacheUse != nil {
		inheritCacheLeases(cmd, c.cacheUse.leases)
	}
	// Host defaults (shims, env_file, account settings) come first so a value the
	// job sets explicitly wins: for duplicate keys the last entry is used.
	env := append(cmd.Environ(), c.localEnv...)
	for k, v := range c.Env {
		env = append(env, k+"="+v)
	}
	env = slices.DeleteFunc(env, func(entry string) bool {
		key, _, _ := strings.Cut(entry, "=")
		return strings.EqualFold(key, "CX_CHANGESET") || isSessionEnv(entry)
	})
	if c.Work != nil && c.Work.Changeset != "" {
		env = append(env, "CX_CHANGESET="+c.Work.Changeset)
	}
	host := c.Host
	if host == "" {
		host = "local"
	}
	job := c.Project + "/" + filepath.Base(dir)
	cmd.Env = append(env, "CXRUN_JOB="+job, "CXRUN_RUN="+c.RunID, sessionEnv+"="+host+":"+job)
}
func sameProcess(start, current uint64) bool { return start != 0 && start == current }

func (r *runner) inventory() inventory {
	v := inventory{Processes: []process{}}
	if r.c.RunID == "" {
		v.Warning = "job has no recorded process identity"
		return v
	}
	all := scanProcesses(r.c.RunID, &v)
	root := r.s.PID
	for _, p := range all {
		if p.PID == root && sameProcess(r.s.RunnerStart, p.Start) {
			continue
		}
		if p.execing {
			v.execing++
		}
		// Every link belongs to the same snapshot. Guard against cycles and
		// parent PID reuse while the platform process table was being read.
		for a, depth := p, 0; a.PID > 0 && depth < len(all); depth++ {
			if a.PID == root && sameProcess(r.s.RunnerStart, a.Start) {
				p.InTree = true
				break
			}
			parent, ok := all[a.PPID]
			if !ok || parent.Start > a.Start || parent.PID == a.PID {
				break
			}
			a = parent
		}
		if p.Marked || p.jobObject || p.InTree {
			v.Processes = append(v.Processes, p)
		}
	}
	sort.Slice(v.Processes, func(i, j int) bool { return v.Processes[i].PID < v.Processes[j].PID })
	return v
}
func printProcesses(dir string) error {
	r := runner{dir: dir}
	if _, err := readJobStatus(dir, &r.s); err != nil {
		return err
	}
	if err := readJobConfig(dir, &r.c); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(r.inventory())
}

// Tree-only matches belong in ps, but cannot authorize a signal.
func (r *runner) reclaim() error {
	if r.c.RunID == "" {
		return nil
	}
	var logErr error
	if r.log == nil {
		f, err := openJobFile(filepath.Join(r.dir, "progress.log"), jobFileAppend)
		logErr = err
		if err == nil {
			defer closeBestEffort(f)
			r.log = f
			defer func() { r.log = nil }()
		}
	}
	note := func(message string) error {
		if r.log == nil {
			return nil
		}
		return r.note("process/reap", message)
	}
	return errors.Join(logErr, r.reapMarked(false, note))
}

// descendants lists the job's processes below pid. Call it while pid runs: a process
// started outside pid's group keeps its parent link only until pid exits. Processes are
// identified by PID and start time, so a later signal cannot reach a reused PID.
func (r *runner) descendants(pid int) []process {
	children := map[int][]process{}
	for _, p := range r.inventory().Processes {
		children[p.PPID] = append(children[p.PPID], p)
	}
	var found []process
	seen := map[int]bool{pid: true}
	for queue := []int{pid}; len(queue) > 0; queue = queue[1:] {
		for _, child := range children[queue[0]] {
			if !seen[child.PID] {
				seen[child.PID] = true
				found = append(found, child)
				queue = append(queue, child.PID)
			}
		}
	}
	return found
}

// reapOwned terminates the listed processes that are still the same processes. Immediate
// sends SIGKILL; otherwise SIGTERM comes first, with the same grace as reclaim. Windows
// jobs end their trees through job objects instead.
func (r *runner) reapOwned(owned []process, immediate bool) error {
	if len(owned) == 0 || runtime.GOOS == "windows" {
		return nil
	}
	const termGrace, giveUp = 10 * time.Second, 20 * time.Second
	start := time.Now()
	termed := false
	for {
		var alive []process
		for _, p := range owned {
			if sameProcess(p.Start, processStart(p.PID)) {
				alive = append(alive, p)
			}
		}
		if len(alive) == 0 {
			return nil
		}
		elapsed := time.Since(start)
		if elapsed > giveUp {
			return fmt.Errorf("pid %d still present during reap; retry", alive[0].PID)
		}
		force := immediate || elapsed >= termGrace
		if force || !termed {
			var errs error
			for _, p := range alive {
				errs = errors.Join(errs, signalIdentity(p.PID, p.Start, force))
			}
			if r.log != nil {
				_ = r.note("process/reap", fmt.Sprintf("pids=%d force=%t result=%v", len(alive), force, errs))
			}
			termed = true
		}
		time.Sleep(100 * time.Millisecond)
	}
}

type processIdentity struct {
	pid   int
	start uint64
}

// exiting reports whether a process signalled at the given time is still present. The
// kernel releases a dying process's environment before the process itself, so a missing
// run marker alone does not prove that the process is gone. A process still present
// after the grace replaced its environment and is no longer the job's to wait for.
// Windows keeps the marker readable but also keeps an exited process visible while any
// handle to it is open, so presence proves nothing there.
func (p processIdentity) exiting(signalled time.Time, grace time.Duration) bool {
	return runtime.GOOS != "windows" && time.Since(signalled) <= grace && sameProcess(p.start, processStart(p.pid))
}

func reapManagedProcesses(run string) error {
	r := runner{c: config{RunID: run}}
	return r.reapMarked(true, func(string) error { return nil })
}

func (r *runner) reapMarked(immediate bool, note func(string) error) error {
	var logErr error
	// Escalation is driven by when each signal was sent, never by how often
	// the loop runs: a slow inventory scan must not skip the forced signal.
	const termGrace, killGrace = 10 * time.Second, 10 * time.Second
	// A process hides its environment for a moment while exec replaces its
	// program. Look again before concluding that it does not belong to the run.
	const execGrace = 5 * time.Second
	begun := time.Now()
	sent := map[processIdentity]time.Time{}
	killed := map[processIdentity]time.Time{}
	unsent := map[processIdentity]bool{} // the last signal failed and is due again
	deadline := time.Now().Add(30 * time.Second)
	if err := reclaimTrackedJob(r.c.RunID); err != nil {
		logErr = errors.Join(logErr, err, note(err.Error()))
	}
	for {
		view := r.inventory()
		if view.scanErr != nil {
			return errors.Join(logErr, view.scanErr, note(view.scanErr.Error()))
		}
		active := 0
		listed := map[processIdentity]bool{}
		for _, p := range view.Processes {
			if !p.Marked {
				continue
			}
			active++
			key := processIdentity{p.PID, p.Start}
			listed[key] = true
			now := time.Now()
			if now.After(deadline.Add(killGrace)) {
				return errors.Join(logErr, fmt.Errorf("pid %d still present during reap; retry", p.PID))
			}
			if killedAt, ok := killed[key]; ok {
				if now.Sub(killedAt) > killGrace {
					return errors.Join(logErr, fmt.Errorf("pid %d still present during reap; retry", p.PID))
				}
				if !unsent[key] {
					continue
				}
			}
			termAt, already := sent[key]
			force := immediate || runtime.GOOS == "windows" || now.After(deadline) || (already && now.Sub(termAt) >= termGrace)
			if already && !force && !unsent[key] {
				continue
			}
			if !already {
				sent[key] = now
			}
			if _, ok := killed[key]; force && !ok {
				killed[key] = now
			}
			err := signalMember(p, force, r.c.RunID)
			retry := unsent[key]
			unsent[key] = err != nil && !errors.Is(err, os.ErrProcessDone)
			if !retry || !unsent[key] {
				logErr = errors.Join(logErr, note(fmt.Sprintf("pid=%d force=%t result=%v", p.PID, force, err)))
			}
		}
		for key, at := range sent {
			if killedAt, ok := killed[key]; ok {
				at = killedAt
			}
			if !listed[key] && key.exiting(at, termGrace) {
				active++
			}
		}
		if active == 0 && (view.execing == 0 || time.Since(begun) > execGrace) {
			return errors.Join(logErr, note(fmt.Sprintf("finished signalled=%d unreadable=%d %s", len(sent), view.Unreadable, view.Warning)))
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// executableIdentity names the installed binary by path, size and modification
// time. A runner records it at start; a later install changes it, so listings
// can tell which running jobs still execute an older cx.
func executableIdentity() string {
	exe, err := os.Executable()
	if err != nil {
		return ""
	}
	info, err := os.Stat(exe)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%s:%d:%d", exe, info.Size(), info.ModTime().UnixNano())
}

// cpuSample holds the CPU time of each job process, keyed by PID and start time.
type cpuSample map[[2]uint64]time.Duration

// cpuSample reads the job's process tree. It reports false when the process
// table or the CPU times could not be read.
func (r *runner) cpuSample() (cpuSample, bool) {
	v := r.inventory()
	if v.scanErr != nil || fillCPU(v.Processes) != nil {
		return nil, false
	}
	m := cpuSample{}
	for _, p := range v.Processes {
		m[[2]uint64{uint64(p.PID), p.Start}] = p.cpu
	}
	return m, true
}

// cpuActive reports work between two samples: a new process, or at least a
// second of CPU time in processes present in both. A hung command spends far
// less than that between samples taken minutes apart.
func cpuActive(prev, cur cpuSample) bool {
	var grew time.Duration
	for k, c := range cur {
		p, ok := prev[k]
		if !ok {
			return true
		}
		if c > p {
			grew += c - p
		}
	}
	return grew >= time.Second
}
