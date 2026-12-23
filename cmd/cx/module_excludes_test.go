package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestModuleExclusionsFromSnapshot(t *testing.T) {
	ctx := snapTestCtx(t)
	src := filepath.Join(t.TempDir(), "app")
	file := filepath.Join(src, "modules.json")
	snapWriteTest(t, file, `{"modules":[{"name":"parent","paths":["src/**"],"exclude_paths":["src/child","src/child with spaces"]}]}`)
	id, _, err := Freeze(ctx, src, FreezeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	snapWriteTest(t, file, `{"modules":[{"name":"parent","paths":["other"],"exclude_paths":["other"]}]}`)
	for _, def := range []projectDefinition{
		{ModulesFile: "modules.json"},
		{ModulesCmd: []string{"git", "show", "HEAD:modules.json"}},
	} {
		req := jobSubmission{Snapshot: id}
		req.FoldPaths = true
		if err = prepareModuleWork(ctx, &req, def, ctlOptions{modules: []string{"parent"}}); err != nil {
			t.Fatal(err)
		}
		contract, marshalErr := json.Marshal(req)
		if marshalErr != nil {
			t.Fatal(marshalErr)
		}
		var node jobSubmission
		if err = json.Unmarshal(contract, &node); err != nil {
			t.Fatal(err)
		}
		row := fields{}
		node.listing().addModuleListing(row)
		report, marshalErr := json.Marshal(row)
		if marshalErr != nil {
			t.Fatal(marshalErr)
		}
		var active moduleListing
		if err = json.Unmarshal(report, &active); err != nil {
			t.Fatal(err)
		}
		if len(active.ModuleClaims) != 1 {
			t.Fatalf("missing active module claim in %s", report)
		}
		claim := active.ModuleClaims[0]
		if !active.FoldPaths || !slices.Equal(claim.Paths, []string{"src/**"}) ||
			!slices.Equal(claim.ExcludePaths, []string{"src/child", "src/child with spaces"}) {
			t.Fatalf("frozen claim projection: %+v", claim)
		}
		child := reviewWork("child", "SRC/CHILD")
		if conflict, notice := moduleClaimRelation(child, active.ModuleRepository, active.ModuleClaims, active.FoldPaths); len(conflict)+len(notice) != 0 {
			t.Fatalf("projected exclusion gave conflict %v or notice %v", conflict, notice)
		}
		node.ReadOnly = true
		if len(node.listing().ModuleClaims) != 0 {
			t.Fatal("read-only job published writable claims")
		}
	}
	for _, invalid := range []string{"", "/src", "../src", "src/../child", "src//child", "src/child/", "src/*.go", "src/?", "src/[a-z]", "src/.Git", `src\child`, "src\nchild"} {
		t.Run(invalid, func(t *testing.T) {
			exclude, marshalErr := json.Marshal([]string{invalid})
			if marshalErr != nil {
				t.Fatal(marshalErr)
			}
			if _, decodeErr := decodeModuleTable(strings.NewReader(`{"modules":[{"name":"parent","paths":["."],"exclude_paths":`+string(exclude)+`}]}`), 4096); decodeErr == nil || !strings.Contains(decodeErr.Error(), "exclude_paths") {
				t.Fatalf("invalid exclusion accepted: %v", decodeErr)
			}
		})
	}
	snapWriteTest(t, file, `{"modules":[{"name":"parent","paths":["."],"exclude_paths":["src/*"]}]}`)
	badID, _, err := Freeze(ctx, src, FreezeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err = prepareModuleWork(ctx, &jobSubmission{Snapshot: badID}, projectDefinition{ModulesFile: "modules.json"}, ctlOptions{modules: []string{"parent"}}); err == nil || !strings.Contains(err.Error(), "exclude_paths") {
		t.Fatalf("invalid frozen exclusion: %v", err)
	}
}

func TestModuleExclusionClaimRelation(t *testing.T) {
	for _, tc := range []struct {
		name, parent        string
		exclusions, child   []string
		fold, parentFold    bool
		confirmed, possible bool
	}{
		{name: "child subtree", parent: "src", exclusions: []string{"src/child"}, child: []string{"src/child"}},
		{name: "literal segment boundary", parent: "src", exclusions: []string{"src/child"}, child: []string{"src/childish"}, confirmed: true},
		{name: "partly excluded subtree", parent: "src", exclusions: []string{"src/child/detail"}, child: []string{"src/child"}, confirmed: true},
		{name: "partly excluded write set", parent: "src", exclusions: []string{"src/child"}, child: []string{"src/child", "src/other"}, confirmed: true},
		{name: "multiple excluded branches", parent: "src", exclusions: []string{"src/child", "src/other"}, child: []string{"src/child", "src/other"}},
		{name: "bounded glob", parent: "src/**", exclusions: []string{"src/child"}, child: []string{"src/child/**/file.*"}},
		{name: "uncertain glob", parent: "src/*/file.go", exclusions: []string{"src/child"}, child: []string{"src/*/file.*"}, possible: true},
		{name: "uncertain glob with excluded prefix", parent: "src/*/file.go", exclusions: []string{"src/child"}, child: []string{"src/child/file.*"}},
		{name: "invalid remote glob exclusion", parent: "src", exclusions: []string{"src/[c]hild"}, child: []string{"src/child"}, confirmed: true},
		{name: "legacy peer", parent: "src", child: []string{"src/child"}, confirmed: true},
		{name: "Linux case mismatch", parent: "src", exclusions: []string{"src/Child"}, child: []string{"src/child"}, confirmed: true},
		{name: "case folded parent", parent: "SRC", exclusions: []string{"SRC/CHILD"}, child: []string{"src/child"}, fold: true, parentFold: true},
		{name: "mixed platform sensitive parent", parent: "src", exclusions: []string{"src/child"}, child: []string{"src/child"}, fold: true, confirmed: true},
		{name: "own sensitive prefix fully excluded", parent: "src/Child/**", exclusions: []string{"src/Child"}, child: []string{"SRC/CHILD"}, fold: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := reviewWork("parent", tc.parent)
			parent.Definitions[0].ExcludePaths = tc.exclusions
			parent.FoldPaths = tc.parentFold
			child := reviewWork("child", "")
			child.Definitions[0].Paths = tc.child
			child.FoldPaths = tc.fold
			for _, pair := range [][2]moduleWork{{parent, child}, {child, parent}} {
				conflicts, notices := moduleClaimRelation(pair[0], "", pair[1].listing().ModuleClaims, pair[1].FoldPaths)
				if (len(conflicts) > 0) != tc.confirmed || (len(notices) > 0) != tc.possible {
					t.Fatalf("request %v: conflicts %v, notices %v", pair[0].Modules, conflicts, notices)
				}
			}
		})
	}
}

func TestModuleExclusionsSealedAcceptanceCLI(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(f.home, "config"))
	t.Setenv("FIXMODE", "sealed-patches")
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("CX_POLICY_DIR", f.home)
	snapWriteTest(t, filepath.Join(f.home, "preamble.md"), "")
	if err := os.Symlink(f.cx, filepath.Join(f.home, "codex")); err != nil {
		t.Fatal(err)
	}
	repo := filepath.Join(f.home, "repo")
	snapWriteTest(t, filepath.Join(repo, "a"), "base\n")
	snapWriteTest(t, filepath.Join(repo, "undo"), "base\n")
	snapWriteTest(t, filepath.Join(repo, "modules.json"), `{"modules":[{"name":"parent","paths":["."],"exclude_paths":["undo"]},{"name":"child","paths":["undo"]}]}`)
	snapWriteTest(t, filepath.Join(f.home, "config", "cx", "projects", "p.toml"), "modules_file = \"modules.json\"\n")
	prompt := filepath.Join(f.home, "prompt")
	snapWriteTest(t, prompt, "task")
	for _, tc := range []struct {
		job, status, modules, childPaths string
		options                          []string
		checks                           int
	}{
		{"excluded", "failed", "parent", "", []string{"--accept", "printf 'explicit passed'"}, 2},
		{"combined", "passed", "parent, child", "Paths for child (relative to its repository root): [\"undo\"]. Excluded paths: [].\n", []string{"--module", "child"}, 1},
	} {
		t.Run(tc.job, func(t *testing.T) {
			t.Setenv("FIXPROMPT", "Declared modules: "+tc.modules+". Explain in your report why you read any files outside the declared module scope.\n"+
				"Paths for parent (relative to its repository root): [\".\"]. Excluded paths: [\"undo\"].\n"+tc.childPaths+
				"Keep writes within the combined declared module paths. Each exclusion removes the path and its descendants from that module's scope. Another selected module can declare those paths. "+
				"The module declaration is an advisory write scope. --own independently sets the operating-system write boundary.\n\ntask")
			args := []string{"run", "local", repo, tc.job, prompt, "--sync", "--no-tools", "--context", "none", "--module", "parent"}
			cliOutput(t, 0, nil, f.cx, append(args, tc.options...)...)
			job := "local:p/" + tc.job
			defer cliOutput(t, 0, nil, f.cx, "close", job)
			ctx, cancel := context.WithTimeout(t.Context(), 18*time.Second)
			defer cancel()
			receipt := filepath.Join(f.home, "state", ".work", "p", tc.job, "result", "turn-1", acceptanceFilename)
			cliOutput(t, 0, nil, f.cx, "result", job, "--wait", "--turn", "1", "--timeout", "12s", "--json")
			if err := awaitFixtureFile(ctx, receipt); err != nil {
				t.Fatal(err)
			}
			out := cliOutput(t, 0, nil, f.cx, "result", job, "--wait", "--turn", "1", "--json")
			var result resultOutput
			if err := json.Unmarshal(out, &result); err != nil || result.AcceptanceStatus != tc.status || len(result.Acceptance) != tc.checks {
				t.Fatalf("acceptance report %s (%v)", out, err)
			}
			check := result.Acceptance[0]
			if !slices.Equal(check.Cmd, []string{"module-write-scope"}) || (check.Exit != 0) != (tc.status == "failed") ||
				strings.Contains(check.Tail, `"undo"`) != (tc.status == "failed") {
				t.Fatalf("scope check: %+v", check)
			}
			if tc.checks == 2 && (result.Acceptance[1].Exit != 0 || result.Acceptance[1].Tail != "explicit passed") {
				t.Fatalf("explicit acceptance did not run: %+v", result.Acceptance[1])
			}
		})
	}
}
