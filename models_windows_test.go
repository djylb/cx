//go:build windows

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/windows"
)

const windowsModelsHelperEnv = "CX_TEST_MODELS_WINDOWS_HELPER"

// A native test-executable helper: no shell, Python, installed engine or account.
// Descendants deliberately drop cx's markers, so only Job Object ownership can
// reclaim the whole tree.
func TestWindowsModelsHelper(t *testing.T) {
	mode := os.Getenv(windowsModelsHelperEnv)
	if mode == "" {
		return
	}
	if err := windowsModelsHelper(mode, os.Getenv("CX_TEST_MODELS_WINDOWS_RECORD")); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(3)
	}
	os.Exit(0) // Do not put the testing package's PASS line on the protocol pipe.
}

func windowsModelsHelperCommand(mode, dir string) *exec.Cmd {
	cmd := exec.Command(os.Args[0], "-test.run=^TestWindowsModelsHelper$")
	cmd.Env = overrideEnv(os.Environ(), []string{
		windowsModelsHelperEnv + "=" + mode, "CX_TEST_MODELS_WINDOWS_RECORD=" + dir,
	})
	cmd.Dir = dir
	return cmd
}

func windowsModelsHelper(mode, dir string) error {
	record := func(name string) error {
		return writeJSON(filepath.Join(dir, name+".json"), process{PID: os.Getpid(), Start: processStart(os.Getpid())})
	}
	if mode == "grandchild" {
		if err := record(mode); err != nil {
			return err
		}
		time.Sleep(2 * time.Minute)
		return nil
	}
	childMode := "child"
	if mode == "child" {
		childMode = "grandchild"
	}
	child := windowsModelsHelperCommand(childMode, dir)
	child.Env = overrideEnv(child.Env, []string{"CXRUN_PROCESS_SCOPE", "CXRUN_RUN", "CXRUN_JOB"})
	if err := child.Start(); err != nil {
		return err
	}
	defer func() {
		_ = child.Process.Kill()
		_ = child.Wait()
	}()
	if mode == "child" {
		if err := record(mode); err != nil {
			return err
		}
		time.Sleep(2 * time.Minute)
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, name := range []string{"child", "grandchild"} {
		if err := awaitFixtureFile(ctx, filepath.Join(dir, name+".json")); err != nil {
			return err
		}
	}
	ready := func() error { return os.WriteFile(filepath.Join(dir, "ready"), nil, 0600) }
	emit := func(v any) error { return json.NewEncoder(os.Stdout).Encode(v) }
	if strings.HasPrefix(mode, "serve") {
		if mode == "serve-cancel" {
			if err := ready(); err != nil {
				return err
			}
			time.Sleep(2 * time.Minute) // No first URL frame: cancel during startup.
			return nil
		}
		if err := emit(fields{"url": "http://127.0.0.1:12345"}); err != nil {
			return err
		}
		if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
			return err
		}
	} else {
		scan := bufio.NewScanner(os.Stdin)
		for scan.Scan() {
			var request struct {
				ID     int
				Method string
				Params struct{ IncludeHidden bool }
			}
			if err := json.Unmarshal(scan.Bytes(), &request); err != nil {
				return err
			}
			switch request.Method {
			case "initialize":
				if err := emit(fields{"id": request.ID, "result": fields{}}); err != nil {
					return err
				}
			case "initialized":
			case "model/list":
				if !request.Params.IncludeHidden {
					return errors.New("model/list omitted includeHidden")
				}
				if mode == "query-cancel" {
					if err := ready(); err != nil {
						return err
					}
					time.Sleep(2 * time.Minute)
					return nil
				}
				if err := emit(fields{"id": request.ID, "result": fields{"data": []fields{
					{"id": "fixture-hidden", "hidden": true, "supportedReasoningEfforts": []fields{{"reasoningEffort": "fixture-effort"}}},
				}}}); err != nil {
					return err
				}
			default:
				return fmt.Errorf("unexpected metadata operation: %s", request.Method)
			}
		}
		if err := scan.Err(); err != nil {
			return err
		}
	}
	time.Sleep(100 * time.Millisecond)
	return os.WriteFile(filepath.Join(dir, "graceful"), nil, 0600)
}

func TestWindowsModelsQueryCancellationReapsJobTree(t *testing.T) {
	for _, mode := range []string{"query-cancel", "serve-cancel"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			s, finish, err := startModelServer(config{Dir: dir}, windowsModelsHelperCommand(mode, dir))
			if err != nil {
				t.Fatal(err)
			}
			finished := false
			done := make(chan error, 1)
			defer func() {
				if !finished {
					cancel()
					_ = finish(<-done)
				}
			}()
			go func() {
				if mode == "serve-cancel" {
					_, qerr := firstFrameURL(ctx, s.frames)
					done <- qerr
					return
				}
				if qerr := s.query(ctx, "initialize", initializeParams(), nil); qerr != nil {
					done <- qerr
					return
				}
				if qerr := s.sendContext(ctx, fields{"method": "initialized"}); qerr != nil {
					done <- qerr
					return
				}
				_, qerr := readCodexModels(ctx, s.query)
				done <- qerr
			}()
			if err = awaitFixtureFile(ctx, filepath.Join(dir, "ready")); err != nil {
				t.Fatal(err)
			}
			var handles []windows.Handle
			for _, name := range []string{"child", "grandchild"} {
				var p process
				if err = readJSON(filepath.Join(dir, name+".json"), &p); err != nil {
					t.Fatal(err)
				}
				h := fixtureProcessHandle(t, p, windows.PROCESS_QUERY_INFORMATION|windows.SYNCHRONIZE)
				if !inJob(h, s.managed.tree.job) {
					t.Fatalf("%s escaped the query's Job Object", name)
				}
				handles = append(handles, h)
			}
			cancel()
			err = finish(<-done)
			finished = true
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("query cancellation lost: %v", err)
			}
			for _, h := range handles {
				if state, err := windows.WaitForSingleObject(h, 0); state != windows.WAIT_OBJECT_0 || err != nil {
					t.Fatalf("query returned with live descendant: %d %v", state, err)
				}
			}
		})
	}
}

func TestWindowsModelsGracefulExit(t *testing.T) {
	for _, mode := range []string{"query", "serve"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			s, finish, err := startModelServer(config{Dir: dir}, windowsModelsHelperCommand(mode, dir))
			if err != nil {
				t.Fatal(err)
			}
			if mode == "serve" {
				_, err = firstFrameURL(ctx, s.frames)
			} else {
				err = s.query(ctx, "initialize", initializeParams(), nil)
				if err == nil {
					err = s.sendContext(ctx, fields{"method": "initialized"})
				}
				if err == nil {
					var models []modelInfo
					models, err = readCodexModels(ctx, s.query)
					if err == nil && (len(models) != 1 || models[0].Hidden == nil || !*models[0].Hidden ||
						!slices.Equal(models[0].Efforts, []string{"fixture-effort"})) {
						err = fmt.Errorf("unexpected native fixture models: %+v", models)
					}
				}
			}
			if err = finish(err); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(filepath.Join(dir, "graceful")); err != nil {
				t.Fatalf("EOF flush was interrupted: %v", err)
			}
		})
	}
}

func TestWindowsEngineQueryControllerWaitDelay(t *testing.T) {
	for _, args := range [][]string{{"models"}, {"forward", "fixture-target", "models"}, {"account-limits"}, {"forward", "fixture-target", "account-limits"}} {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		h := endpoint{name: "local", State: t.TempDir()}
		cmd, err := h.transportCommand(ctx, args, time.Second)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		cancel()
		_ = cmd.Cancel()
		if input, ok := cmd.Stdin.(io.Closer); ok {
			closeBestEffort(input)
		}
		if cmd.WaitDelay != modelsCleanupTimeout || cmd.WaitDelay < time.Minute ||
			!slices.Contains(cmd.Args, "watch-wire") {
			t.Fatalf("models cleanup budget or watch-wire lost: %v wait=%s", cmd.Args, cmd.WaitDelay)
		}
	}
}
