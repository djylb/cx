package main

import (
	"slices"
	"strings"
)

type moduleClaim struct {
	Name         string   `json:"name"`
	Paths        []string `json:"paths,omitempty"`
	ExcludePaths []string `json:"exclude_paths,omitempty"`
}

type moduleListing struct {
	Released         []string      `json:"released_modules,omitempty"`
	FoldPaths        bool          `json:"module_fold_paths,omitempty"`
	Modules          []string      `json:"modules,omitempty"`
	ModuleClaims     []moduleClaim `json:"module_claims,omitempty"`
	ModuleRepository string        `json:"module_repo,omitempty"`
	ModuleOverride   string        `json:"module_override,omitempty"`
	Changeset        string        `json:"changeset,omitempty"`
}

func (w moduleWork) listing() moduleListing {
	m := moduleListing{Modules: w.Modules, ModuleOverride: w.ModuleOverride, Changeset: w.Changeset}
	if !w.ReadOnly && len(w.Modules) != 0 {
		m.ModuleRepository = w.claimRepository()
		m.FoldPaths = w.FoldPaths
		m.ModuleClaims = make([]moduleClaim, 0, len(w.Definitions))
		for _, d := range w.Definitions {
			m.ModuleClaims = append(m.ModuleClaims, d.claim())
		}
	}
	return m
}

func (d moduleDefinition) claim() moduleClaim {
	return moduleClaim{Name: d.Name, Paths: d.Paths, ExcludePaths: d.ExcludePaths}
}

func (m moduleListing) withoutReleased(names []string) moduleListing {
	m.Released = names
	m.ModuleClaims = slices.DeleteFunc(m.ModuleClaims, func(c moduleClaim) bool { return slices.Contains(names, c.Name) })
	return m
}

func (m moduleListing) addModuleListing(row fields) {
	if len(m.Released) != 0 {
		row["released_modules"] = m.Released
	}
	if len(m.Modules) != 0 {
		row["modules"] = m.Modules
	}
	if len(m.ModuleClaims) != 0 {
		row["module_claims"] = m.ModuleClaims
		row["module_repo"] = m.ModuleRepository
		row["module_fold_paths"] = m.FoldPaths
	}
	if m.Changeset != "" {
		row["changeset"] = m.Changeset
	}
	if m.ModuleOverride != "" {
		row["module_override"] = m.ModuleOverride
	}
}

func listingModules(row fields) []string {
	switch names := row["modules"].(type) {
	case []string:
		return names
	case []any:
		var modules []string
		for _, name := range names {
			if value, ok := name.(string); ok {
				modules = append(modules, value)
			}
		}
		return modules
	default:
		return nil
	}
}

func matchesModuleListing(row fields, o ctlOptions) bool {
	names := listingModules(row)
	return (o.changeset == "" || row["changeset"] == o.changeset) &&
		(len(o.modules) == 0 || slices.ContainsFunc(o.modules, func(name string) bool { return slices.Contains(names, name) }))
}

func moduleClaimRelation(w moduleWork, repo string, old []moduleClaim, peerFolds bool) (overlap, dependency []string) {
	ignoreCase := w.FoldPaths || peerFolds
	currentRepo := w.claimRepository()
	// An unknown repository identity is treated as the same repository: the check stays conservative.
	equalRepo := repo == "" || currentRepo == "" || repo == currentRepo || ignoreCase && strings.EqualFold(repo, currentRepo)
	for _, current := range w.Definitions {
		for _, other := range old {
			if current.Name == other.Name {
				overlap = append(overlap, current.Name)
			}
			if slices.Contains(current.Deps, other.Name) {
				dependency = append(dependency, current.Name+" -> "+other.Name)
			}
			if current.Name == other.Name || !equalRepo {
				continue
			}
			if confirmed, possible := modulePathsOverlap(current.claim(), other, w.FoldPaths, peerFolds); confirmed {
				overlap = append(overlap, current.Name+" / "+other.Name)
			} else if possible {
				dependency = append(dependency, current.Name+" ~ "+other.Name+" (patterns may overlap)")
			}
		}
	}
	return overlap, dependency
}

// modulePathsOverlap reports overlaps it can confirm, and glob pairs that only
// may overlap (for example src/*.go and src/*.md): the latter are notices.
func modulePathsOverlap(a, b moduleClaim, aFolds, bFolds bool) (confirmed, possible bool) {
	fold := aFolds || bFolds
	for _, leftPattern := range a.Paths {
		for _, rightPattern := range b.Paths {
			left, right := leftPattern, rightPattern
			if fold {
				left, right = strings.ToLower(left), strings.ToLower(right)
			}
			l, r := modulePatternPrefix(left), modulePatternPrefix(right)
			if !modulePrefixesOverlap(l, r) {
				continue
			}
			intersection := r
			if modulePathPrefix(r, l) {
				intersection = l
			}
			if a.excludesIntersection(leftPattern, intersection, aFolds, bFolds) || b.excludesIntersection(rightPattern, intersection, bFolds, aFolds) {
				continue
			}
			lGlob, rGlob := strings.ContainsAny(left, "*?["), strings.ContainsAny(right, "*?[")
			switch {
			case left == right,
				!lGlob && modulePathPrefix(left, r),
				!rGlob && modulePathPrefix(right, l),
				!lGlob && rGlob && matchesModulePattern(right, left),
				!rGlob && lGlob && matchesModulePattern(left, right),
				!lGlob && !rGlob:
				return true, false
			default:
				possible = true
			}
		}
	}
	return false, possible
}

func (m moduleClaim) excludesIntersection(pattern, intersection string, ownFolds, peerFolds bool) bool {
	if peerFolds && !ownFolds {
		// The other writer may claim different spellings of its prefix. A
		// case-sensitive exclusion can only rely on its own pattern's casing.
		return moduleExcludesPath(m.ExcludePaths, modulePatternPrefix(pattern), false)
	}
	return moduleExcludesPath(m.ExcludePaths, intersection, ownFolds)
}

func reportModuleConflicts(override string, conflicts []string) error {
	if len(conflicts) == 0 {
		return nil
	}
	if override != "" {
		diagnosticf("cx: overriding module claims held by %s (%q)\n", strings.Join(conflicts, ", "), override)
		return nil
	}
	diagnosticf("STATUS: BLOCKED\nModule claims held by %s. Use --module-override REASON to continue.\n", strings.Join(conflicts, ", "))
	return exitModuleConflict
}
