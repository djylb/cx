package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
)

func envFileDoctor(root, path string) fields {
	f := fields{"configured": path != ""}
	if path == "" {
		return f
	}
	fi, err := os.Stat(stateRelative(root, path))
	f["exists"] = err == nil
	switch {
	case os.IsNotExist(err):
		f["warning"] = "env_file missing; runner skips it"
	case err != nil:
		f["warning"] = "env_file could not be inspected"
	case !fi.Mode().IsRegular():
		f["warning"] = "env_file is not a regular file"
	case runtime.GOOS != "windows":
		mode := fi.Mode().Perm()
		f["mode"] = fmt.Sprintf("%04o", mode)
		if mode&^0600 != 0 {
			f["warning"] = "env_file permissions are broader than 0600"
		}
	}
	return f
}

type factSelection struct {
	Engine, Profile                      string
	UseDefault, EnginesOnly, AllProfiles bool
}

// All observation commands select accounts through the same host profile contract.
// Ordinary host facts cover base/default; submission probes cover one account and
// engine; doctor requests every profile.
func hostEngineFacts(ctx context.Context, root string, selection factSelection, version bool) fields {
	h, err := readHostConfig(root)
	if err != nil {
		return fields{"engines": nil, "default_profile": nil}
	}
	out := fields{"default_profile": h.DefaultProfile}
	accounts := []string{""}
	if selection.EnginesOnly {
		name := selection.Profile
		if name == "" && selection.UseDefault {
			name = h.DefaultProfile
		}
		accounts = []string{name}
	} else if selection.AllProfiles {
		for name := range h.Profiles {
			if name != "" {
				accounts = append(accounts, name)
			}
		}
	} else if h.DefaultProfile != "" {
		accounts = append(accounts, h.DefaultProfile)
	}
	slices.Sort(accounts)
	type result struct {
		name    string
		engines fields
	}
	results := make(chan result, len(accounts))
	for _, name := range accounts {
		go func() {
			p, err := h.profile(name)
			var facts fields
			if err == nil {
				env, envErr := p.probeEnv(root)
				if envErr == nil {
					facts = engineFacts(ctx, env, version, selection.Engine)
				}
			}
			results <- result{name: name, engines: facts}
		}()
	}
	profiles := fields{}
	for range accounts {
		result := <-results
		if result.name == "" {
			out["engines"] = result.engines
		} else {
			profiles[result.name] = fields{"engines": result.engines}
		}
	}
	out["profiles"] = profiles
	if selection.AllProfiles {
		credentialDoctor(root, h, out)
	}
	return out
}

func credentialDoctor(root string, h *hostConfig, out fields) {
	if abs, err := filepath.Abs(root); err == nil {
		root = abs
	}
	out["env_file"] = envFileDoctor(root, h.EnvFile)
	out["default_profile"] = h.DefaultProfile
	if h.DefaultProfile != "" {
		if _, err := h.profile(h.DefaultProfile); err != nil {
			out["default_profile_warning"] = err.Error()
		}
	}
	profiles, _ := out["profiles"].(fields)
	if profiles == nil {
		profiles = fields{}
	}
	for name := range h.Profiles {
		p, _ := h.profile(name)
		info, _ := profiles[name].(fields)
		if info == nil {
			info = fields{}
		}
		info["env_file"] = envFileDoctor(root, p.EnvFile)
		profiles[name] = info
	}
	out["profiles"] = profiles
}
