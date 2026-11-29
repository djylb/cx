package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

// Node facts retain paths for diagnostics. The controller keeps only the
// installation fact, never paths or credential/environment diagnostics.
type submissionEngineFact struct {
	Installed     *bool   `json:"installed"`
	LoginStatus   *string `json:"login_status"`
	LoginRequired *bool   `json:"login_required,omitempty"`
}

func (f *submissionEngineFact) UnmarshalJSON(data []byte) error {
	type fact submissionEngineFact
	var wire struct {
		fact
		Path json.RawMessage `json:"path"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	*f = submissionEngineFact(wire.fact)
	if f.Installed == nil && wire.Path != nil {
		var path *string
		if err := json.Unmarshal(wire.Path, &path); err == nil {
			installed := path != nil && *path != ""
			f.Installed = &installed
		}
	}
	return nil
}

type submissionHostFacts struct {
	DefaultProfile *string                         `json:"default_profile"`
	NodeAvailable  *bool                           `json:"node_available"`
	Engines        map[string]submissionEngineFact `json:"engines"`
	Profiles       map[string]struct {
		Engines map[string]submissionEngineFact `json:"engines"`
	} `json:"profiles"`
}

func (f submissionHostFacts) engine(engine, profile string, useDefault bool) (submissionEngineFact, string, bool) {
	if profile == "" && useDefault {
		if f.DefaultProfile == nil {
			return submissionEngineFact{}, "", false
		}
		profile = *f.DefaultProfile
	}
	if profile != "" {
		return f.Profiles[profile].Engines[engine], profile, true
	}
	return f.Engines[engine], "", true
}

func (f submissionEngineFact) state() string {
	if f.Installed == nil {
		return "unknown"
	}
	if !*f.Installed {
		return "not_installed"
	}
	if f.LoginStatus != nil {
		switch *f.LoginStatus {
		case "logged_in", "not_required", "logged_out":
			return *f.LoginStatus
		}
	}
	return "unknown"
}

type selectedEngineFact struct {
	Fact                 submissionEngineFact
	Profile              string
	AccountKnown, Cached bool
}

func submissionFacts(ctx context.Context, h endpoint, host, engine, profile string, useDefault, force bool) (selectedEngineFact, error) {
	observation := loadHostObservation(h, host)
	selected := selectedEngineFact{Profile: profile, AccountKnown: profile != "" || !useDefault}
	if !selected.AccountKnown && observation.DefaultProfile != nil &&
		observationFresh(ctx, observation.DefaultProfile.AsOf, engineFactsTTL) {
		selected.Profile, selected.AccountKnown = observation.DefaultProfile.Name, true
	}
	key := observationKey(profile, engine, fmt.Sprint(useDefault))
	if !force {
		fact, hasFact := observation.Facts[observationKey(selected.Profile, engine)]
		if failed, ok := observation.Failures[key]; ok && observationFresh(ctx, failed.AsOf, unknownFactsTTL) &&
			(!selected.AccountKnown || !hasFact || !failed.AsOf.Before(fact.AsOf)) {
			// A failed/default-account-unknown refresh supersedes older denials.
			selected.AccountKnown = profile != "" || !useDefault
			return selected, errors.New("recent facts probe unavailable")
		}
		if selected.AccountKnown {
			ttl := engineFactsTTL
			if fact.Data.state() == "unknown" {
				ttl = unknownFactsTTL
			}
			if hasFact && observationFresh(ctx, fact.AsOf, ttl) {
				selected.Fact, selected.Cached = fact.Data, true
				return selected, nil
			}
		}
	}
	bounded, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	asOf := observationTime(ctx)
	args := []string{"facts", "--engine", engine}
	if profile != "" {
		args = append(args, "--profile", profile)
	} else if !useDefault {
		args = append(args, "--base")
	}
	response, err := h.call(bounded, 15*time.Second, args...)
	if err == nil && response.code != 0 {
		err = fmt.Errorf("facts exited %d", response.code)
	}
	var facts submissionHostFacts
	if err == nil {
		err = json.Unmarshal(response.data, &facts)
	}
	if err == nil {
		selected.Fact, selected.Profile, selected.AccountKnown = facts.engine(engine, profile, useDefault)
		selected.Cached = false
		saveHostFacts(ctx, h, host, response.data, asOf)
	}
	if err != nil || selected.Fact.state() == "unknown" {
		cacheErr := updateHostObservation(ctx, h, host, func(o *hostObservation) {
			if o.Failures == nil {
				o.Failures = map[string]probeFailure{}
			}
			if asOf.After(o.Failures[key].AsOf) {
				o.Failures[key] = probeFailure{AsOf: asOf}
			}
			// A failed refresh must replace an older denial with unknown.
			if selected.AccountKnown {
				if o.Facts == nil {
					o.Facts = map[string]factsObservation{}
				}
				factKey := observationKey(selected.Profile, engine)
				if !asOf.Before(o.Facts[factKey].AsOf) {
					o.Facts[factKey] = factsObservation{AsOf: asOf}
				}
			}
		})
		if cacheErr != nil && ctx.Err() == nil {
			diagnosticf("cx: notice: %s facts cache: %v\n", host, cacheErr)
		}
	}
	if err != nil {
		selected.Fact = submissionEngineFact{}
	}
	return selected, err
}

func cachedModels(ctx context.Context, h endpoint, host, engine, profile, mode string) (engineModels, bool) {
	catalog, ok := loadHostObservation(h, host).Models[observationKey(profile, mode, engine)]
	return catalog.Data, ok && observationFresh(ctx, catalog.AsOf, modelsTTL) &&
		catalog.Data.Status == "available" && catalog.Data.Models != nil
}

func cachedEngineHosts(ctx context.Context, hs endpoints, spec engineSpec, model, mode string) []string {
	var available []string
	for _, host := range slices.Sorted(maps.Keys(hs)) {
		o := loadHostObservation(hs[host], host)
		for _, key := range slices.Sorted(maps.Keys(o.Facts)) {
			fact := o.Facts[key]
			var identity []string
			if json.Unmarshal([]byte(key), &identity) != nil || len(identity) != 2 ||
				identity[1] != spec.name || !observationFresh(ctx, fact.AsOf, engineFactsTTL) {
				continue
			}
			profile := identity[0]
			ready := fact.Data.state() == "logged_in" || fact.Data.state() == "not_required"
			if spec.modelLogin {
				catalog, ok := cachedModels(ctx, hs[host], host, spec.name, profile, mode)
				ready = ok && fact.Data.Installed != nil && *fact.Data.Installed &&
					slices.ContainsFunc(catalog.Models, func(m modelInfo) bool { return m.ID == model })
			}
			if !ready {
				continue
			}
			if o.DefaultProfile != nil && observationFresh(ctx, o.DefaultProfile.AsOf, engineFactsTTL) &&
				profile == o.DefaultProfile.Name {
				available = append(available, host)
			} else if profile != "" {
				available = append(available, host+" (--profile "+profile+")")
			}
		}
	}
	return available
}

func checkSubmissionEngine(ctx context.Context, hs endpoints, h endpoint, host, engine, profile, model, effort, sandbox string, useDefault bool) error {
	if engine == "cmd" {
		return nil
	}
	spec, err := lookupEngine(engine)
	if err != nil {
		return err
	}
	selected, probeErr := submissionFacts(ctx, h, host, spec.name, profile, useDefault, false)
	denied := func() bool {
		state := selected.Fact.state()
		return state == "not_installed" || state == "logged_out" && !spec.modelLogin
	}
	// Cached negatives are observations of the past, never sufficient to refuse.
	if selected.Cached && denied() {
		selected, probeErr = submissionFacts(ctx, h, host, spec.name, profile, useDefault, true)
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	mode := modelConfigMode(sandbox)
	if denied() {
		alternatives := cachedEngineHosts(ctx, hs, spec, model, mode)
		available := "none known"
		if len(alternatives) > 0 {
			available = strings.Join(alternatives, ", ")
		}
		return fmt.Errorf("%s: engine %s is %s; ready hosts (cached within %s): %s",
			host, spec.name, selected.Fact.state(), engineFactsTTL, available)
	}
	if selected.Fact.state() == "unknown" || probeErr != nil {
		diagnosticf("cx: notice: %s engine %s facts unavailable or unknown; continuing without installation/login validation\n", host, spec.name)
	}
	if !selected.AccountKnown {
		return nil
	}
	if spec.modelLogin {
		if _, known := cachedModels(ctx, h, host, spec.name, selected.Profile, mode); !known || model == "" {
			diagnosticf("cx: notice: %s engine %s provider readiness unknown for %q; engine-wide login does not establish model access\n", host, spec.name, model)
		}
	}
	return checkCachedModel(ctx, h, host, spec.name, selected.Profile, mode, model, effort)
}

func checkCachedModel(ctx context.Context, h endpoint, host, engine, profile, mode, model, effort string) error {
	if model == "" {
		return nil
	}
	catalog, ok := cachedModels(ctx, h, host, engine, profile, mode)
	if !ok {
		return nil
	}
	for _, candidate := range catalog.Models {
		if candidate.ID != model {
			continue
		}
		if effort != "" && candidate.Efforts != nil && !slices.Contains(candidate.Efforts, effort) {
			return fmt.Errorf("%s: engine %s model %q does not support effort %q (cached models for profile %q, %s configuration)", host, engine, model, effort, profile, mode)
		}
		return nil
	}
	return fmt.Errorf("%s: engine %s model %q is not in the cached model list for profile %q (%s configuration); refresh with cx models %s --engine %s", host, engine, model, profile, mode, host, engine)
}

func (o ctlOptions) effectiveEffort() string {
	if o.hard && o.effort == "" {
		return "high"
	}
	return o.effort
}

func checkSubmissionOptions(ctx context.Context, hs endpoints, host string, args []string, profile *string) error {
	o, err := parseCtl("run", slices.DeleteFunc(slices.Clone(args), func(v string) bool { return v == "--job-tools" }))
	if err != nil {
		return err
	}
	if profile != nil {
		o.profile = *profile
	}
	h, err := hs.get(host)
	if err != nil {
		return err
	}
	return checkSubmissionEngine(ctx, hs, h, host, o.engine, o.profile, o.model, o.effectiveEffort(), o.sandbox, true)
}

func checkRestartEngine(ctx context.Context, hs endpoints, h endpoint, host string, info jobClaimInfo, profile string) error {
	if info.Engine == "" {
		diagnosticf("cx: notice: %s job engine unavailable; continuing without engine validation\n", host)
		return nil
	}
	if profile == "" {
		profile = info.Profile
	}
	return checkSubmissionEngine(ctx, hs, h, host, info.Engine, profile, info.Model, info.Effort, info.Sandbox, false)
}

// Snapshot preparation and the independent node observation overlap. The caller
// joins before any upload and always joins cancellation/managed process cleanup.
func startEngineCheck(ctx context.Context, check func(context.Context) error) (wait func() error, stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	var result error
	go func() {
		defer close(done)
		result = check(ctx)
	}()
	return func() error { <-done; return result }, func() { cancel(); <-done }
}
