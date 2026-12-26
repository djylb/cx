package main

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestHostsCommand(t *testing.T) {
	f := newControllerFixture(t)
	answer := filepath.Join(t.TempDir(), "answer.toml")
	argv := []string{"cat", answer}
	if runtime.GOOS == "windows" {
		argv = []string{"cmd.exe", "/d", "/c", "type", answer}
	}
	quoted := make([]string, len(argv))
	for i, arg := range argv {
		quoted[i] = strconv.Quote(arg)
	}
	config := filepath.Join(f.home, ".config", "cx", "hosts.toml")
	snapWriteTest(t, config, fmt.Sprintf("hosts_cmd = [%s]\n[hosts.fixed]\nssh = \"fixed\"\n", strings.Join(quoted, ", ")))
	list, err := hostListPath()
	if err != nil {
		t.Fatal(err)
	}
	expire := func() {
		t.Helper()
		var last hostList
		if readErr := readJSON(list, &last); readErr != nil {
			t.Fatal(readErr)
		}
		last.Checked = last.Checked.Add(-2 * hostsCommandInterval)
		if writeErr := writeJSON(list, last); writeErr != nil {
			t.Fatal(writeErr)
		}
	}
	load := func(want ...string) endpoints {
		t.Helper()
		hs, loadErr := loadEndpoints()
		if loadErr != nil {
			t.Fatal(loadErr)
		}
		if len(hs) != len(want) {
			t.Fatalf("hosts %v, want %v", hs.names(), want)
		}
		for _, name := range want {
			if _, loadErr = hs.get(name); loadErr != nil {
				t.Fatal(loadErr)
			}
		}
		return hs
	}

	snapWriteTest(t, answer, "[hosts.one]\nssh = \"device-1\"\n[hosts.fixed]\nssh = \"other\"\n")
	if hs := load("local", "fixed", "one"); hs["fixed"].SSH != "fixed" || hs["one"].SSH != "device-1" {
		t.Fatalf("fixed=%q one=%q", hs["fixed"].SSH, hs["one"].SSH)
	}

	// Setup records a detected platform for a listed host and leaves the file alone.
	before, err := os.ReadFile(config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = configRelease(t.Context(), "one", "windows/amd64"); err != nil {
		t.Fatal(err)
	}
	if after, readErr := os.ReadFile(config); readErr != nil || string(after) != string(before) {
		t.Fatalf("hosts.toml changed: %q, %v", after, readErr)
	}
	if h := load("local", "fixed", "one")["one"]; h.Platform != "windows/amd64" || h.CX != ".local/bin/cx.exe" {
		t.Fatalf("platform=%q cx=%q", h.Platform, h.CX)
	}

	// A new answer is read after the interval and keeps the platform.
	snapWriteTest(t, answer, "[hosts.one]\nssh = \"device-1\"\n[hosts.two]\nssh = \"device-2\"\n")
	load("local", "fixed", "one")
	expire()
	if h := load("local", "fixed", "one", "two")["one"]; h.Platform != "windows/amd64" {
		t.Fatalf("platform=%q", h.Platform)
	}

	// Failures and malformed answers keep the previous hosts.
	for _, bad := range []string{"[hosts.one", "[hosts.one]\nshh = \"x\"\n"} {
		snapWriteTest(t, answer, bad)
		expire()
		load("local", "fixed", "one", "two")
	}
	if err = os.Remove(answer); err != nil {
		t.Fatal(err)
	}
	expire()
	load("local", "fixed", "one", "two")

	// An entry that cannot be used does not disable the hosts in the file.
	snapWriteTest(t, answer, "[hosts.one]\nssh = \"-oProxyCommand=x\"\n")
	expire()
	load("local", "fixed")

	snapWriteTest(t, answer, "")
	expire()
	load("local", "fixed")
}

func TestHostListFresh(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		age  time.Duration
		want bool
	}{{0, true}, {hostsCommandInterval - 1, true}, {hostsCommandInterval, false}, {-time.Second, false}} {
		if got := (hostList{Checked: now.Add(-tc.age)}).fresh(now); got != tc.want {
			t.Errorf("age %s: %t", tc.age, got)
		}
	}
}
