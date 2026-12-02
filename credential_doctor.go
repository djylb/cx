package main

import (
	"context"
	"fmt"
	"maps"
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

// Inspect command lookup without running the executable or returning any
// PATH entries, including entries assembled from private env_file values.
func jobPathDoctor(root string, h *hostConfig, lookup string) fields {
	inherited := os.Getenv("PATH")
	shimmed := shimPath(inherited)
	profilePath := func(name string) fields {
		p, err := h.profile(name)
		if err != nil {
			return fields{"source": "unavailable", "warning": "profile is invalid"}
		}
		values, err := p.readEnvFile(root, shimmed)
		if err != nil {
			return fields{"source": "unavailable", "warning": "env_file could not be loaded"}
		}
		path, source := shimmed, "inherited"
		if shimmed != inherited {
			source = "inherited_with_shims"
		}
		if value, ok := values["PATH"]; ok {
			path, source = value, "host_env_file"
			if name != "" && h.Profiles[name].EnvFile != "" {
				source = "profile_env_file"
			}
		}
		row := fields{"source": source, "entries": len(filepath.SplitList(path))}
		if lookup != "" {
			extensions, ok := values["PATHEXT"]
			if !ok {
				extensions = os.Getenv("PATHEXT")
			}
			_, entry := lookupJobPath(lookup, path, extensions)
			row["lookup"] = fields{"name": lookup, "found": entry > 0, "path_entry": entry}
		}
		return row
	}
	profiles := map[string]fields{}
	for name := range h.Profiles {
		if name != "" {
			profiles[name] = profilePath(name)
		}
	}
	base := profilePath("")
	current := base
	if h.DefaultProfile != "" {
		current = profiles[h.DefaultProfile]
		if current == nil {
			current = profilePath(h.DefaultProfile)
		}
	}
	out := maps.Clone(current)
	out["default_profile"] = h.DefaultProfile
	out["base"] = base
	out["profiles"] = profiles
	return out
}
