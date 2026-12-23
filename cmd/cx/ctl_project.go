package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/BurntSushi/toml"
)

type projectRepository struct {
	Path       string   `toml:"path"`
	Branch     *string  `toml:"integration_branch,omitempty"`
	Visibility string   `toml:"visibility"`
	Include    []string `toml:"include,omitempty"`
	Publish    *bool    `toml:"publish,omitempty"`
	Readonly   bool     `toml:"readonly,omitempty"`
}

type projectDefinition struct {
	ModulesFile        string              `toml:"modules_file,omitempty"`
	ModulesOutputBytes int64               `toml:"modules_output_bytes,omitzero"`
	ContextOutputBytes int64               `toml:"context_output_bytes,omitzero"`
	ModulesCmd         []string            `toml:"modules_cmd,omitempty"`
	ModulesRepo        string              `toml:"modules_repo,omitempty"`
	Host               string              `toml:"default_host"`
	Repositories       []projectRepository `toml:"repositories"`
}

func projectDirectory() (string, error) {
	config := os.Getenv("XDG_CONFIG_HOME")
	if config == "" {
		home, e := os.UserHomeDir()
		if e != nil {
			return "", e
		}
		config = filepath.Join(home, ".config")
	}
	return filepath.Join(config, "cx", "projects"), nil
}

func projectRepoIdentity(ctx context.Context, dir string) (string, error) {
	g := snapGit{ctx: ctx, dir: dir}
	identity, e := g.get("rev-parse", "--path-format=absolute", "--git-common-dir")
	if e != nil {
		return "", e
	}
	return filepath.EvalSymlinks(identity)
}

// projectMemberPath identifies a project member by its working tree, so other
// worktrees of the same repository are not taken for that member.
func projectMemberPath(ctx context.Context, dir string) (string, error) {
	top, e := (snapGit{ctx: ctx, dir: dir}).get("rev-parse", "--show-toplevel")
	if e != nil {
		return "", e
	}
	return filepath.EvalSymlinks(top)
}

// insideDirectory reports whether path is top or below it, whatever its spelling.
func insideDirectory(top os.FileInfo, path string) bool {
	path, err := filepath.Abs(path)
	if err != nil {
		return false
	}
	if path, err = filepath.EvalSymlinks(path); err != nil {
		return false
	}
	for {
		if info, statErr := os.Stat(path); statErr == nil && os.SameFile(info, top) {
			return true
		}
		parent := filepath.Dir(path)
		if parent == path {
			return false
		}
		path = parent
	}
}

// memberPath canonicalizes the checkout or plain directory named in a project.
func (r projectRepository) memberPath(ctx context.Context) (string, error) {
	if !r.Readonly {
		return projectMemberPath(ctx, r.Path)
	}
	path, err := filepath.Abs(r.Path)
	if err != nil {
		return "", err
	}
	path, err = filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%s is not a directory", path)
	}
	if bare, err := (snapGit{ctx: ctx, dir: path}).get("rev-parse", "--is-bare-repository"); err == nil && bare == "true" {
		return "", fmt.Errorf("%s is a bare Git repository", path)
	}
	return path, nil
}

func validateProjectRepositories(repos []projectRepository) error {
	for _, repo := range repos {
		if repo.Readonly && (repo.Branch != nil || repo.Publish != nil || repo.Include != nil) {
			return fmt.Errorf("read-only project member %s cannot set integration_branch, publish, or include", repo.Path)
		}
	}
	return nil
}

func decodeProject(path string) (projectDefinition, error) {
	var def projectDefinition
	if _, err := toml.DecodeFile(path, &def); err != nil {
		return def, err
	}
	return def, validateProjectRepositories(def.Repositories)
}

func readProject(name string) (projectDefinition, error) {
	var def projectDefinition
	if _, e := jobDir("", name+"/project"); e != nil {
		return def, e
	}
	dir, e := projectDirectory()
	if e != nil {
		return def, e
	}
	return decodeProject(filepath.Join(dir, name+".toml"))
}

// undefinedProjects keeps the missing-definition notice to once per project and command.
var undefinedProjects sync.Map

func resolveProject(ctx context.Context, dir, name string) (string, projectDefinition, error) {
	name, def, _, err := resolveProjectSource(ctx, dir, name)
	return name, def, err
}

func resolveProjectSource(ctx context.Context, dir, name string) (string, projectDefinition, string, error) {
	explicit := name != ""
	if name == "" {
		name = os.Getenv("CX_PROJECT")
	}
	if name != "" {
		def, e := readProject(name)
		if os.IsNotExist(e) {
			e = nil
			if _, seen := undefinedProjects.LoadOrStore(name, true); explicit && !seen {
				diagnosticf("cx: notice: project %s has no definition; submitting %s as a single repository (see cx project init)\n", name, dir)
			}
		}
		source := "CX_PROJECT"
		if explicit {
			source = "--project"
		}
		return name, def, source, e
	}
	var matched, single []string
	var member string
	var def, singleDef projectDefinition
	if identity, e := projectMemberPath(ctx, dir); e == nil {
		top, e := os.Stat(identity)
		if e != nil {
			return "", def, "", e
		}
		directory, e := projectDirectory()
		if e != nil {
			return "", def, "", e
		}
		files, e := filepath.Glob(filepath.Join(directory, "*.toml"))
		if e != nil {
			return "", def, "", e
		}
		members := make(map[string]string)
		for _, path := range files {
			candidate, e := decodeProject(path)
			if e != nil {
				return "", def, "", e
			}
			for _, repo := range candidate.Repositories {
				// Git runs only for members inside this checkout: the directory can
				// define hundreds of projects.
				if repo.Readonly || !insideDirectory(top, repo.Path) {
					continue
				}
				repoID, known := members[repo.Path]
				if !known {
					repoID, _ = repo.memberPath(ctx)
					members[repo.Path] = repoID
				}
				if repoID != identity {
					continue
				}
				member = identity
				matched = append(matched, projectName(path))
				def = candidate
				if len(candidate.Repositories) == 1 {
					single, singleDef = append(single, projectName(path)), candidate
				}
				break
			}
		}
	}
	if len(matched) > 1 && len(single) == 1 {
		// A project made of this repository alone is its default; multi-repository
		// projects that also contain it are chosen with --project.
		return single[0], singleDef, "single-repository project for " + member, nil
	}
	if len(matched) > 1 {
		return "", def, "", fmt.Errorf("repository belongs to multiple projects (%s); use --project or set CX_PROJECT. "+
			"To make one the default here, give this repository a single-repository project (cx project init NAME --repo DIR). "+
			"cx project prune lists definitions whose members no longer exist", strings.Join(matched, ", "))
	}
	if len(matched) == 1 {
		return matched[0], def, "project definition containing " + member, nil
	}
	p := probe(ctx, "git", "-C", dir, "rev-parse", "--show-toplevel")
	if p == "" {
		p, _ = filepath.Abs(dir)
	}
	source := "directory name of " + p
	p = regexp.MustCompile("[^A-Za-z0-9_.-]").ReplaceAllString(filepath.Base(p), "-")
	p = strings.TrimLeft(p, "._-")
	if p == "" {
		return "project", def, source, nil
	}
	return p[:min(48, len(p))], def, source, nil
}

func ctlProject(ctx context.Context, a []string) error {
	if len(a) == 0 {
		return ctlUsage("project", errors.New("project requires an action"))
	}
	action := a[0]
	if action == "list" {
		action = "ls"
	}
	op := "project-" + action
	if _, ok := ctlCommands[op]; !ok {
		return ctlUsage("project", fmt.Errorf("unknown project action %q", a[0]))
	}
	if len(a) > 1 && isHelp(a[1]) {
		return ctlUsage(op, flag.ErrHelp)
	}
	if action == "prune" {
		apply := len(a) == 2 && a[1] == "--apply"
		if len(a) != 1 && !apply {
			return ctlUsage(op, errors.New("expected only --apply"))
		}
		return pruneProjects(ctx, apply)
	}
	if action == "ls" {
		if len(a) != 1 {
			return ctlUsage(op, errors.New("unexpected project arguments"))
		}
		dir, e := projectDirectory()
		if e != nil {
			return e
		}
		files, e := filepath.Glob(filepath.Join(dir, "*.toml"))
		if e != nil {
			return e
		}
		for _, p := range files {
			fmt.Println(projectName(p))
		}
		return nil
	}
	if len(a) < 2 {
		return ctlUsage(op, errors.New("project name required"))
	}
	if strings.HasPrefix(a[1], "-") {
		return ctlUsage(op, errors.New("unexpected project arguments"))
	}
	if action == "show" && len(a) == 3 && isHelp(a[2]) {
		return ctlUsage(op, flag.ErrHelp)
	}
	name := a[1]
	if _, e := jobDir("", name+"/project"); e != nil {
		return e
	}
	if action == "show" {
		if len(a) != 2 {
			return ctlUsage(op, errors.New("unexpected project arguments"))
		}
		dir, e := projectDirectory()
		if e != nil {
			return e
		}
		path := filepath.Join(dir, name+".toml")
		var d map[string]any
		if _, e := toml.DecodeFile(path, &d); e != nil {
			return e
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(d)
	}
	host := defaultSubmitHost()
	var repos, contexts, includes []string
	for i := 2; i < len(a); {
		switch a[i] {
		case "-h", "--help":
			return ctlUsage(op, flag.ErrHelp)
		case "--repo":
			start := i + 1
			i = start
			for i < len(a) && !strings.HasPrefix(a[i], "-") {
				repos = append(repos, a[i])
				i++
			}
			if i == start {
				return ctlUsage(op, errors.New("--repo requires DIR"))
			}
		case "--context":
			if i+1 >= len(a) || strings.HasPrefix(a[i+1], "-") {
				return ctlUsage(op, errors.New("--context requires DIR"))
			}
			contexts = append(contexts, a[i+1])
			i += 2
		case "--default-host":
			if i+1 >= len(a) {
				return ctlUsage(op, errors.New("missing default host"))
			}
			host = a[i+1]
			i += 2
		case "--include":
			if i+1 >= len(a) {
				return ctlUsage(op, errors.New("--include requires REPO:PATH"))
			}
			includes = append(includes, a[i+1])
			i += 2
		default:
			return ctlUsage(op, fmt.Errorf("unexpected option %q", a[i]))
		}
	}
	if len(repos) == 0 {
		return ctlUsage(op, errors.New("project init requires --repo"))
	}
	dir, e := projectDirectory()
	if e != nil {
		return e
	}
	path := filepath.Join(dir, name+".toml")
	if _, validateErr := jobPath("", host); validateErr != nil {
		return validateErr
	}
	def := projectDefinition{Host: host}
	seen := map[string]bool{}
	publish := false
	for _, repo := range repos {
		// A member is the checkout given, so a linked worktree keeps its own branch and files.
		top, memberErr := projectMemberPath(ctx, repo)
		if memberErr != nil {
			return fmt.Errorf("invalid Git checkout: %s", repo)
		}
		if seen[top] {
			continue
		}
		seen[top] = true
		branch := probe(ctx, "git", "-C", top, "symbolic-ref", "--short", "-q", "HEAD")
		if branch == "" {
			return fmt.Errorf("project checkout needs an integration branch (detached HEAD): %s", top)
		}
		def.Repositories = append(def.Repositories, projectRepository{Path: top, Branch: &branch, Visibility: "private", Publish: &publish})
	}
	for _, path := range contexts {
		member := projectRepository{Path: path, Readonly: true, Visibility: "private"}
		root, err := member.memberPath(ctx)
		if err != nil {
			return ctlUsage(op, fmt.Errorf("--context %s: %w", path, err))
		}
		for _, repo := range def.Repositories {
			if root == repo.Path && repo.Readonly {
				break
			}
			if snapWithin(repo.Path, root) || snapWithin(root, repo.Path) {
				return ctlUsage(op, fmt.Errorf("--context %s overlaps project member %s", root, repo.Path))
			}
		}
		if seen[root] {
			continue
		}
		seen[root] = true
		member.Path = root
		def.Repositories = append(def.Repositories, member)
	}
	for _, include := range includes {
		if e = addProjectInclude(ctx, def.Repositories, include); e != nil {
			return ctlUsage(op, e)
		}
	}
	if e = validateProjectRepositories(def.Repositories); e != nil {
		return ctlUsage(op, e)
	}
	var data bytes.Buffer
	if e = toml.NewEncoder(&data).Encode(def); e != nil {
		return e
	}
	if e = os.MkdirAll(dir, 0700); e != nil {
		return e
	}

	lock, e := lockUntil(ctx, filepath.Join(dir, ".init.lock"))
	if e != nil {
		return e
	}
	defer closeBestEffort(lock)
	if _, e = os.Lstat(path); e == nil {
		return fmt.Errorf("project already exists: %s", name)
	} else if !os.IsNotExist(e) {
		return e
	}
	if e = atomicWrite(path, data.Bytes()); e != nil {
		return e
	}
	fmt.Println(name)
	return nil
}

func addProjectInclude(ctx context.Context, repos []projectRepository, spec string) error {
	// Look after the volume name so an absolute Windows path can name REPO.
	volume := filepath.VolumeName(spec)
	repo, pattern, ok := strings.Cut(spec[len(volume):], ":")
	if !ok || repo == "" || !snapIncludePattern(pattern) {
		return fmt.Errorf("invalid --include %q; expected REPO:PATH with a repository-relative path or glob", spec)
	}
	repo = volume + repo
	identity, _ := projectMemberPath(ctx, repo)
	match := -1
	for i, r := range repos {
		repoID, e := r.memberPath(ctx)
		if e != nil {
			return e
		}
		candidate := identity
		if r.Readonly {
			candidate, _ = (projectRepository{Path: repo, Readonly: true}).memberPath(ctx)
		}
		if candidate == repoID || repo == filepath.Base(r.Path) {
			if match >= 0 {
				return fmt.Errorf("ambiguous --include repository %q; use its path", repo)
			}
			match = i
		}
	}
	if match < 0 {
		return fmt.Errorf("--include repository %q does not match --repo", repo)
	}
	repos[match].Include = append(repos[match].Include, pattern)
	return nil
}

func projectName(path string) string {
	return strings.TrimSuffix(filepath.Base(path), ".toml")
}

func projectMemberMissing(path string) bool {
	_, err := os.Stat(path)
	return errors.Is(err, os.ErrNotExist)
}

func pruneProjects(ctx context.Context, apply bool) error {
	dir, err := projectDirectory()
	if err != nil {
		return err
	}
	if apply {
		if _, err = os.Stat(dir); errors.Is(err, os.ErrNotExist) {
			return nil
		} else if err != nil {
			return err
		}
		lock, lockErr := lockUntil(ctx, filepath.Join(dir, ".init.lock"))
		if lockErr != nil {
			return lockErr
		}
		defer closeBestEffort(lock)
	}
	files, err := filepath.Glob(filepath.Join(dir, "*.toml"))
	if err != nil {
		return err
	}
	for _, path := range files {
		if err = ctx.Err(); err != nil {
			return err
		}
		if err = pruneProject(path, apply); err != nil {
			return fmt.Errorf("prune project %q: %w", projectName(path), err)
		}
	}
	return nil
}

func pruneProject(path string, apply bool) error {
	// Keep every TOML setting, including keys this version does not interpret.
	var raw map[string]any
	if _, err := toml.DecodeFile(path, &raw); err != nil {
		return err
	}
	repos, _ := raw["repositories"].([]map[string]any)
	remaining := make([]map[string]any, 0, len(repos))
	var missing []string
	hasWritable := false
	for _, member := range repos {
		memberPath, ok := member["path"].(string)
		if ok && projectMemberMissing(memberPath) {
			missing = append(missing, memberPath)
			continue
		}
		remaining = append(remaining, member)
		hasWritable = hasWritable || member["readonly"] != true
	}
	if len(missing) == 0 {
		return nil
	}
	name := projectName(path)
	for _, member := range missing {
		fmt.Printf("%s: missing member %q\n", name, member)
	}
	if len(remaining) == 0 {
		fmt.Printf("%s: all members are missing\n", name)
		if !apply {
			return nil
		}
		return archivePrunedProject(path)
	}
	if apply {
		raw["repositories"] = remaining
		var data bytes.Buffer
		if err := toml.NewEncoder(&data).Encode(raw); err != nil {
			return err
		}
		if err := atomicWrite(path, data.Bytes()); err != nil {
			return err
		}
	}
	if !hasWritable {
		message := "would remain"
		if apply {
			message = "remain"
		}
		fmt.Printf("%s: only read-only context members %s\n", name, message)
	}
	return nil
}

func archivePrunedProject(path string) error {
	root := filepath.Join(filepath.Dir(path), ".pruned")
	if err := os.MkdirAll(root, 0700); err != nil {
		return err
	}
	dir, err := os.MkdirTemp(root, time.Now().UTC().Format("20060102T150405Z")+"-")
	if err != nil {
		return err
	}
	dest := filepath.Join(dir, filepath.Base(path))
	if err = os.Rename(path, dest); err != nil {
		_ = os.Remove(dir)
		return err
	}
	fmt.Printf("%s: archived at %s\n", projectName(path), dest)
	return nil
}
