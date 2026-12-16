package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/djylb/timeshim"
)

const (
	engineFactsTTL  = 5 * time.Minute
	unknownFactsTTL = time.Minute
	modelsTTL       = 15 * time.Minute
)

// These are derived observations, never execution state. All host observations
// share destination binding, locking and atomic publication.
type hostObservation struct {
	Registrations  map[string]observedRegistration `json:"registrations,omitempty"`
	Endpoint       string                          `json:"endpoint"`
	DefaultProfile *profileObservation             `json:"default_profile,omitempty"`
	Facts          map[string]factsObservation     `json:"facts,omitempty"`
	Failures       map[string]probeFailure         `json:"failures,omitempty"`
	Models         map[string]modelsObservation    `json:"models,omitempty"`
	SessionListing *lsSnapshot                     `json:"session_listing,omitempty"`
	Listing        *lsSnapshot                     `json:"listing,omitempty"`
	WaitAsOf       time.Time                       `json:"wait_as_of,omitzero"`
}

type profileObservation struct {
	AsOf time.Time `json:"as_of"`
	Name string    `json:"name"`
}

type factsObservation struct {
	AsOf time.Time            `json:"as_of"`
	Data submissionEngineFact `json:"data"`
}

type probeFailure struct {
	AsOf time.Time `json:"as_of"`
}

type modelsObservation struct {
	AsOf time.Time    `json:"as_of"`
	Data engineModels `json:"data"`
}

func observationTime(ctx context.Context) time.Time {
	return timeshim.Or(contextClock(ctx)).Now().UTC()
}

func observationFresh(ctx context.Context, asOf time.Time, ttl time.Duration) bool {
	age := observationTime(ctx).Sub(asOf)
	return !asOf.IsZero() && age >= 0 && age < ttl
}

func observationKey(parts ...string) string {
	data, _ := json.Marshal(parts)
	return string(data)
}

func hostObservationPath(host string) (string, error) {
	root, err := controllerCacheRoot()
	if err != nil {
		return "", err
	}
	path, err := jobPath(filepath.Join(root, "hosts"), host)
	return path + ".json", err
}

func hostObservationKey(h endpoint) string {
	var route []endpoint
	for next := &h; next != nil; next = next.relay {
		route = append(route, *next)
	}
	var local []string
	if h.SSH == "" {
		local = localObservationEnvironment(os.Environ(), runtime.GOOS == "windows")
	}
	data, _ := json.Marshal([]any{route, local})
	return snapSum(data)
}

func localObservationEnvironment(env []string, foldNames bool) []string {
	// Match the platform's variable-name semantics, including Windows' usual Path.
	values := map[string]string{}
	for _, entry := range env {
		key, value, _ := strings.Cut(entry, "=")
		if foldNames {
			key = strings.ToUpper(key)
		}
		switch key {
		case "HOME", "USERPROFILE", "LOCALAPPDATA", "CXRUN_STATE", "PATH", "PATHEXT",
			"CODEX_HOME", "CLAUDE_CONFIG_DIR", "OPENCODE_DB",
			"XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME",
			"MISE_DATA_DIR", "ASDF_DATA_DIR", "ASDF_DIR", "PYENV_ROOT", "RBENV_ROOT":
			values[key] = value
		default:
			if sensitiveKey(key) || strings.HasPrefix(key, "OPENCODE_CONFIG") {
				values[key] = value
			}
		}
	}
	local := make([]string, 0, len(values))
	for key, value := range values {
		local = append(local, key+"="+value)
	}
	slices.Sort(local)
	return local
}

func loadHostObservation(h endpoint, host string) hostObservation {
	path, err := hostObservationPath(host)
	key := hostObservationKey(h)
	var observation hostObservation
	if err != nil {
		return hostObservation{Endpoint: key}
	}
	data, err := readSharedFile(path)
	if err != nil || decodeRows(data, &observation) != nil || observation.Endpoint != key {
		return hostObservation{Endpoint: key}
	}
	return observation
}

func updateHostObservation(ctx context.Context, h endpoint, host string, update func(*hostObservation)) error {
	path, err := hostObservationPath(host)
	if err != nil {
		return err
	}
	if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	lock, err := lockUntil(ctx, path+".lock")
	if err != nil {
		return err
	}
	defer closeBestEffort(lock)
	observation := loadHostObservation(h, host)
	update(&observation)
	return writeJSON(path, observation)
}

func invalidateHostObservation(ctx context.Context, h endpoint, host string) {
	if err := updateHostObservation(ctx, h, host, func(o *hostObservation) {
		*o = hostObservation{Endpoint: o.Endpoint}
	}); err != nil {
		diagnosticf("cx: notice: %s observation cache: %v\n", host, err)
	}
}

func saveHostFacts(ctx context.Context, h endpoint, host string, data []byte, asOf time.Time) {
	var facts submissionHostFacts
	if json.Unmarshal(data, &facts) == nil {
		storeHostFacts(ctx, h, host, facts, asOf)
	}
}

func storeHostFacts(ctx context.Context, h endpoint, host string, facts submissionHostFacts, asOf time.Time) {
	if facts.NodeAvailable != nil && !*facts.NodeAvailable {
		return // Preinstall shell diagnostics are not node engine facts.
	}
	err := updateHostObservation(ctx, h, host, func(o *hostObservation) {
		if facts.DefaultProfile != nil && (o.DefaultProfile == nil || asOf.After(o.DefaultProfile.AsOf)) {
			o.DefaultProfile = &profileObservation{AsOf: asOf, Name: *facts.DefaultProfile}
		}
		if o.Facts == nil {
			o.Facts = map[string]factsObservation{}
		}
		save := func(profile string, engines map[string]nodeEngineFact) {
			for engine, fact := range engines {
				key := observationKey(profile, engine)
				if asOf.After(o.Facts[key].AsOf) {
					o.Facts[key] = factsObservation{AsOf: asOf, Data: fact.normalized()}
				}
			}
		}
		save("", facts.Engines)
		for profile, info := range facts.Profiles {
			save(profile, info.Engines)
		}
	})
	if err != nil {
		diagnosticf("cx: notice: %s facts cache: %v\n", host, err)
	}
}

func saveHostModels(ctx context.Context, h endpoint, host string, result hostModels, asOf time.Time, selectedDefault ...bool) {
	err := updateHostObservation(ctx, h, host, func(o *hostObservation) {
		if len(selectedDefault) > 0 && selectedDefault[0] && (o.DefaultProfile == nil || asOf.After(o.DefaultProfile.AsOf)) {
			o.DefaultProfile = &profileObservation{AsOf: asOf, Name: result.Profile}
		}
		if o.Models == nil {
			o.Models = map[string]modelsObservation{}
		}
		for engine, models := range result.Engines {
			key := observationKey(result.Profile, result.ConfigMode, engine)
			if asOf.After(o.Models[key].AsOf) {
				o.Models[key] = modelsObservation{AsOf: asOf, Data: models}
			}
		}
	})
	if err != nil {
		diagnosticf("cx: notice: %s models cache: %v\n", host, err)
	}
}

type observedRegistration struct {
	AsOf           time.Time `json:"as_of,omitzero"`
	RunID          string    `json:"run_id"`
	Session        string    `json:"session"`
	Restarts       int64     `json:"restarts,omitempty"`
	EngineRestarts int64     `json:"engine_restarts,omitempty"`
}

func rememberObservedRegistration(ctx context.Context, h endpoint, host, job string, registration observedRegistration) {
	current := cachedCloseRegistration(h, host, job)
	if registration.RunID == "" || registration.RunID == current.RunID && registration.Session == current.Session &&
		registration.Restarts == current.Restarts && registration.EngineRestarts == current.EngineRestarts {
		return
	}
	registration.AsOf = observationTime(ctx)
	if err := updateHostObservation(ctx, h, host, func(o *hostObservation) {
		if o.Registrations == nil {
			o.Registrations = map[string]observedRegistration{}
		}
		o.Registrations[job] = registration
	}); err != nil {
		diagnosticf("cx: notice: %s registration cache: %v\n", host, err)
	}
}
