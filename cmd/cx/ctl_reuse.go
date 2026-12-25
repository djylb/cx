package main

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"time"
)

type reuseQuery struct {
	RequiredCapability                    commandRequirement `json:"required_capability,omitempty"`
	Env                                   map[string]string
	Profile                               string `json:",omitempty"`
	Host, ID, Key, Dir, ScriptHash, Shell string
	Argv                                  []string
}
type reuseHit struct {
	commandPrivilege
	Job    string `json:"job"`
	Host   string `json:"host"`
	Log    string `json:"log"`
	Exit   int64  `json:"exit_code"`
	Reused bool   `json:"reused"`
}

func lookupReuse(ctx context.Context, h endpoint, q reuseQuery, projectSource string) (bool, error) {
	data, e := json.Marshal(q)
	if e != nil {
		return false, e
	}
	r, e := h.call(ctx, 30*time.Second, "find-reuse", string(data))
	if e != nil {
		return false, e
	}
	if r.code != 0 {
		return false, r.output()
	}
	if len(r.data) == 0 {
		return false, nil
	}
	var hit reuseHit
	if e = json.Unmarshal(r.data, &hit); e != nil {
		return false, e
	}
	if !hit.matchesRequirement(q.RequiredCapability) {
		return false, nil
	}
	if projectSource != "" {
		project, _, _ := strings.Cut(hit.Job, "/")
		e = json.NewEncoder(os.Stdout).Encode(struct {
			reuseHit
			Project string `json:"project"`
			Source  string `json:"project_source"`
		}{hit, project, projectSource})
	} else {
		e = r.output()
	}
	if e != nil {
		return false, e
	}
	if hit.Exit != 0 {
		return true, ctlExit(hit.Exit)
	}
	return true, nil
}
func findReuse(ctx context.Context, raw string) error {
	var q reuseQuery
	if e := json.Unmarshal([]byte(raw), &q); e != nil {
		return e
	}
	root, e := stateRoot()
	if e != nil {
		return e
	}
	dir, e := jobDir(root, q.ID)
	if e != nil {
		return e
	}
	// When the requested tag exists, only that job may satisfy the request.
	_, _, e = loadJobStatus(dir)
	exists := e == nil
	if e != nil && !errors.Is(e, os.ErrNotExist) {
		return e
	}
	p, _, ok := strings.Cut(q.ID, "/")
	if !ok {
		return errors.New("expected qualified job")
	}
	if !exists && q.Dir == "" && q.Key == "" {
		return nil
	}
	profile, _, e := selectedProfile(root, q.Profile, true)
	if e != nil {
		return e
	}
	var hit *reuseHit
	var newest time.Time
	e = scanJobs(ctx, root, p, "", func(s status) (bool, error) {
		if !s.matchesRequirement(q.RequiredCapability) || s.Profile != profile || s.Engine != "cmd" || s.ExitCode == nil || s.State != "done" && s.State != "failed" || s.LastEvent.Before(newest) {
			return false, nil
		}
		id := s.Project + "/" + s.Job
		if exists && id != q.ID {
			return false, nil
		}
		path, sourceErr := jobDir(root, id)
		if sourceErr != nil {
			return false, sourceErr
		}
		work, sourceErr := workDir(path, s)
		if sourceErr != nil {
			return false, sourceErr
		}
		if work != path {
			if q.Key == "" {
				return false, nil
			}
			var req jobSubmission
			if sourceErr = readJSON(filepath.Join(work, "request.json"), &req); sourceErr != nil {
				return false, sourceErr
			}
			if req.ReuseKey != q.Key {
				return false, nil
			}
		} else {
			if q.Key != "" {
				return false, nil
			}
			var c config
			if sourceErr = readJobConfig(path, &c); sourceErr != nil {
				return false, sourceErr
			}
			targetDir := q.Dir
			if targetDir == "" {
				targetDir = filepath.Join(root, ".work", id)
			}
			cwd, absErr := filepath.Abs(targetDir)
			if absErr != nil {
				return false, absErr
			}
			if c.Dir != cwd {
				wanted, wantErr := jobDirectoryKey(cwd)
				recorded, recordedErr := jobDirectoryKey(c.Dir)
				if os.IsNotExist(wantErr) || os.IsNotExist(recordedErr) {
					return false, nil
				}
				if err := errors.Join(wantErr, recordedErr); err != nil {
					return false, err
				}
				if wanted != recorded {
					return false, nil
				}
			}
			if !maps.Equal(c.Env, q.Env) {
				return false, nil
			}
			argv := q.Argv
			if q.ScriptHash != "" {
				sh := defaultShell(q.Shell)
				ext, scriptErr := scriptExtension(sh)
				if scriptErr != nil {
					return false, scriptErr
				}
				argv, scriptErr = scriptArgv(sh, filepath.Join(root, ".scripts", id, q.ScriptHash+ext))
				if scriptErr != nil {
					return false, scriptErr
				}
			}
			if !slices.Equal(argv, c.Argv) {
				return false, nil
			}
		}
		newest = s.LastEvent
		hit = &reuseHit{commandPrivilege: s.commandPrivilege, Job: id, Reused: true, Exit: *s.ExitCode, Host: q.Host, Log: filepath.Join(path, "output.log")}
		return false, nil
	})
	if e != nil {
		return e
	}
	if hit != nil {
		return json.NewEncoder(os.Stdout).Encode(hit)
	}
	return nil
}
func runReuseKey(sid SnapshotID, src string, cmd, env []string) string {
	input := []any{sid, src, cmd}
	if len(env) > 0 {
		input = append(input, env)
	}
	b, _ := json.Marshal(input)
	return snapSum(b)
}

var envName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func parseCommandEnv(entry string) (string, string, error) {
	key, val, ok := strings.Cut(entry, "=")
	if !ok || !envName.MatchString(key) {
		return "", "", errors.New("--env requires NAME=VALUE")
	}
	return key, val, nil
}

func addCommandEnv(env *map[string]string, entry string, windows bool) error {
	key, val, err := parseCommandEnv(entry)
	if err != nil {
		return err
	}
	if *env == nil {
		*env = map[string]string{}
	}
	(*env)[commandEnvKey(key, windows)] = val
	return nil
}

// Keep submission flags in caller order until the execution node parses them.
// Reuse queries compare a map with the node's persisted config instead.
func reuseCommandEnv(ctx context.Context, h endpoint, entries []string) (map[string]string, error) {
	platform := h.Platform
	if h.SSH == "" {
		platform = runtime.GOOS
	}
	var env map[string]string
	for _, entry := range entries {
		key, _, _ := strings.Cut(entry, "=")
		if platform == "" && commandEnvKey(key, true) != key {
			var err error
			platform, err = detectPlatform(ctx, h)
			if err != nil {
				return nil, err
			}
		}
		if err := addCommandEnv(&env, entry, strings.HasPrefix(platform, "windows")); err != nil {
			return nil, err
		}
	}
	return env, nil
}
