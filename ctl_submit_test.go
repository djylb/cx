package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

func TestRunRegistrationReplaysThroughRelay(t *testing.T) {
	f := newControllerFixture(t)
	cfg := fmt.Sprintf(`
[hosts.target]
ssh = "target"
via = "relay"
platform = %[1]q
cx = %[2]q
[hosts.relay]
ssh = "relay"
platform = %[1]q
cx = %[2]q
`, runtime.GOOS+"/"+runtime.GOARCH, f.cx)
	snapWriteTest(t, filepath.Join(f.home, ".config", "cx", "hosts.toml"), cfg)
	shim := filepath.Join(f.home, "registration-ssh.py")
	snapWriteTest(t, shim, `
import json, os, pathlib, subprocess, sys
host, shell = sys.argv[sys.argv.index("--") + 1:]
if host != "target" or not shell.endswith(" node wire"):
    os.execl("/bin/sh", "sh", "-c", shell)
data = sys.stdin.buffer.read()
req = json.loads(data)
if req["Args"][0] != "start-installed-task":
    result = subprocess.run(["/bin/sh", "-c", shell], input=data)
    sys.exit(result.returncode)
root = pathlib.Path(os.environ["CX_REGISTRATION_FIXTURE"])
calls = root / "registrations"
attempt = len(calls.read_text().splitlines()) if calls.exists() else 0
with calls.open("a") as log:
    log.write(json.dumps(req["Args"]) + "\n")
if attempt == 0:
    req["Budget"] = 1
    result = subprocess.run(["/bin/sh", "-c", shell], input=json.dumps(req).encode())
    sys.exit(result.returncode if result.returncode != 0 else 99)
if attempt == 1:
    result = subprocess.run(["/bin/sh", "-c", shell], input=data, stdout=subprocess.PIPE)
    if result.returncode != 0:
        sys.exit(result.returncode)
    (root / "lost-receipt").write_bytes(result.stdout)
    print("Connection reset by peer", file=sys.stderr)
    sys.exit(255)
result = subprocess.run(["/bin/sh", "-c", shell], input=data)
sys.exit(result.returncode)
`)
	writeCredentialFixture(t, filepath.Join(f.home, "ssh"), "#!/bin/sh\nexec "+shellQuote(pythonExe)+" "+shellQuote(shim)+" \"$@\"\n", 0700)
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("CX_REGISTRATION_FIXTURE", f.home)
	t.Setenv("CX_PUBLISH_RETRY_WINDOW", "60")
	source, counter := filepath.Join(f.home, "source"), filepath.Join(f.home, "executions")
	snapWriteTest(t, filepath.Join(source, "input"), "fixture")
	out := cliOutput(t, 0, nil, f.cx, "run", "target", source, "replay", "--sync", "--cmd", "--",
		"/bin/sh", "-c", "echo executed >> \"$1\"", "sh", counter)
	if strings.TrimSpace(string(out)) != "p/replay" {
		t.Fatalf("unexpected submission ID: %s", out)
	}
	cliOutput(t, 0, nil, f.cx, "wait", "target:p/replay", "--timeout", "30s")
	executions, err := os.ReadFile(counter)
	if err != nil || string(executions) != "executed\n" {
		t.Fatalf("command executions: %q (%v)", executions, err)
	}
	calls, err := os.ReadFile(filepath.Join(f.home, "registrations"))
	if err != nil {
		t.Fatal(err)
	}
	if lines := bytes.Split(bytes.TrimSpace(calls), []byte("\n")); len(lines) != 3 ||
		!bytes.Equal(lines[0], lines[1]) || !bytes.Equal(lines[0], lines[2]) {
		t.Fatalf("registration did not replay the same packet three times: %s", calls)
	}
	lost, err := os.ReadFile(filepath.Join(f.home, "lost-receipt"))
	if err != nil {
		t.Fatal(err)
	}
	var original status
	if err = json.Unmarshal(lost, &original); err != nil || original.RunID == "" {
		t.Fatalf("original receipt: %s (%v)", lost, err)
	}
	progress := cliOutput(t, 0, nil, f.cx, "show", "target:p/replay", "--submission")
	var submitted submissionProgress
	if err = json.Unmarshal(progress, &submitted); err != nil || submitted.State != "submitted" || submitted.RunID != original.RunID {
		t.Fatalf("submission progress: %s (%v), want run %s", progress, err, original.RunID)
	}
}

func TestSnapshotOwnership(t *testing.T) {
	ctx := snapTestCtx(t)
	src := filepath.Join(t.TempDir(), "repo")
	snapWriteTest(t, filepath.Join(src, "owned-dir", "keep"), "data")
	snapWriteTest(t, filepath.Join(src, "owned file"), "data")
	snapWriteTest(t, filepath.Join(src, "other"), "data")
	linkErr := os.Symlink("owned-dir", filepath.Join(src, "link"))
	sid, manifest, freezeErr := Freeze(ctx, src, FreezeOptions{})
	if freezeErr != nil {
		t.Fatal(freezeErr)
	}
	paths := []string{"owned-dir", "owned file"}
	mac := endpoint{Platform: "darwin/arm64"}
	if validateErr := validateSnapshotOwnership(ctx, sid, paths, "codex", mac); validateErr != nil {
		t.Fatal(validateErr)
	}
	linux := endpoint{Platform: "linux/amd64"}
	if validateErr := validateSnapshotOwnership(ctx, sid, paths[:1], "codex", linux); validateErr != nil {
		t.Fatal(validateErr)
	}
	if validateErr := validateSnapshotOwnership(ctx, sid, paths, "claude", linux); validateErr != nil {
		t.Fatal(validateErr)
	}
	invalid := []string{"../outside", src, "", "missing"}
	if linkErr == nil {
		invalid = append(invalid, "link", "link/keep")
	}
	for _, path := range invalid {
		if validateErr := validateSnapshotOwnership(ctx, sid, []string{path}, "codex", mac); validateErr == nil {
			t.Errorf("accepted --own %q", path)
		}
	}
	index, path, memberErr := ownedMember("top/app/subdir", []string{"top/app", "top/lib"}, "../lib/file")
	if memberErr != nil || index != 1 || path != "file" {
		t.Fatalf("sibling lookup = %d, %q, %v", index, path, memberErr)
	}

	root := t.TempDir()
	store, storeErr := snapStore()
	if storeErr != nil {
		t.Fatal(storeErr)
	}
	prep, prepErr := Materialize(ctx, filepath.Join(root, ".work", "p", "job"), manifest, store)
	if prepErr != nil {
		t.Fatal(prepErr)
	}
	tmp := t.TempDir()
	r := runner{root: root, c: config{Dir: prep.Source, Engine: "codex", Sandbox: "workspace-write", Own: paths, Roots: []string{tmp}}}
	dir, file := filepath.Join(prep.Source, paths[0]), filepath.Join(prep.Source, paths[1])
	filesystem := fields{":root": "read", canonicalPath(dir): "write", canonicalPath(tmp): "write"}
	if runtime.GOOS == "linux" {
		if params, paramsErr := r.codexThreadParams(); params != nil || paramsErr == nil ||
			!strings.Contains(paramsErr.Error(), `single-file --own "owned file" is unavailable with Codex on Linux`) {
			t.Fatalf("Linux runner accepted the file scope: %v (%v)", params, paramsErr)
		}
		r.c.Own = paths[:1]
	} else {
		filesystem[canonicalPath(file)] = "write"
	}
	params, paramsErr := r.codexThreadParams()
	if paramsErr != nil {
		t.Fatal(paramsErr)
	}
	profile := params["config"].(fields)["permissions."+ownedPermissions].(fields)
	got := fields{}
	if fs, ok := profile["filesystem"].(fields); ok {
		for k, v := range fs {
			if k != ":root" {
				k = canonicalPath(k)
			}
			got[k] = v
		}
	}
	if params["permissions"] != ownedPermissions || params["sandbox"] != nil || !reflect.DeepEqual(got, filesystem) {
		t.Fatalf("unexpected Codex policy: %v", params)
	}
	claude := r.c
	claude.Engine, claude.Own = "claude", paths
	checkout, rootsErr := findSnapshotCheckout(root, claude.Dir)
	if rootsErr != nil {
		t.Fatal(rootsErr)
	}
	roots, rootsErr := claude.checkoutWriteRoots(checkout)
	if rootsErr != nil {
		t.Fatal(rootsErr)
	}
	args := claude.claudeArgs("", "", true, roots...)
	var settings struct {
		Sandbox struct {
			Filesystem                                           struct{ AllowWrite []string }
			Enabled, FailIfUnavailable, AllowUnsandboxedCommands bool
		}
	}
	if jsonErr := json.Unmarshal([]byte(flagValue(args, "--settings")), &settings); jsonErr != nil {
		t.Fatal(jsonErr)
	}
	if flagValue(args, "--add-dir") != canonicalPath(dir) || !settings.Sandbox.Enabled || !settings.Sandbox.FailIfUnavailable ||
		settings.Sandbox.AllowUnsandboxedCommands || !reflect.DeepEqual(settings.Sandbox.Filesystem.AllowWrite, []string{canonicalPath(dir), canonicalPath(file), tmp}) {
		t.Fatalf("unexpected Claude policy: %v", args)
	}
}

func TestLinuxCodexFileOwnershipFailsBeforeSubmission(t *testing.T) {
	f, hs, _ := engineObservationFixture(t, `{"default_profile":"","engines":{"codex":{"path":"/fixture/codex","login_status":"logged_in"}}}`)
	seedEngineFacts(t, hs, "target", "codex", "/fixture/codex", "logged_in", observationTime(t.Context()))
	src, prompt := filepath.Join(f.home, "src"), filepath.Join(f.home, "prompt")
	snapWriteTest(t, filepath.Join(src, "test", "owned.txt"), "allowed")
	snapWriteTest(t, filepath.Join(src, "test", "neighbor.txt"), "readable")
	snapWriteTest(t, prompt, "fixture")
	batch := filepath.Join(f.home, "batch.tsv")
	snapWriteTest(t, batch, "owned-batch\t"+prompt+"\n")
	for _, args := range [][]string{
		{"run", "target", src, "owned-single", prompt},
		{"run", "target", src, "--batch", batch},
	} {
		out, diag := cliStreams(t, 2, nil, f.cx, append(args, "--own", "test/owned.txt")...)
		if len(out) != 0 || !strings.Contains(diag, `single-file --own "test/owned.txt" is unavailable with Codex on Linux`) ||
			!strings.Contains(diag, `Use --own "test" if the job may write that entire directory`) {
			t.Fatalf("%v: %s %s", args, out, diag)
		}
	}
	if requests := observationCalls(t, f); len(requests) != 0 {
		t.Fatalf("unsupported file scope reached the target: %v", requests)
	}
	dir, err := submissionRoot("target")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("unsupported file scope created a submission: %v", err)
	}
}

// canonicalPath resolves symlinks and short names so tests compare paths the
// way the code under test records them.
func canonicalPath(p string) string {
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		p = resolved
	}
	if abs, err := filepath.Abs(p); err == nil {
		p = abs
	}
	return p
}
