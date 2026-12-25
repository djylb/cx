package main

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestHostsTable(t *testing.T) {
	facts := func(raw string) fields {
		var f fields
		if err := decodeRows([]byte(raw), &f); err != nil {
			t.Fatal(err)
		}
		return f
	}
	win := facts(`{"os":"windows","arch":"amd64","hostname":"BOX","cpu_cores":24,"cpu_usage_percent":12,"load1":null,"memory_available_bytes":22548578304,"shells":{"pwsh":"p","bash":"b"}}`)
	wsl := facts(`{"os":"linux","arch":"amd64","hostname":"box","cpu_cores":24,"load1":12,"wsl":true,"shells":{"sh":"s"}}`)
	wsl["jobs"] = &jobCounts{Running: 2, Queued: 1}
	namesake := facts(`{"os":"linux","arch":"amd64","hostname":"box"}`)
	var b strings.Builder
	if err := printHosts(&b, []hostRow{{name: "win", facts: win}, {name: "wsl", facts: wsl}, {name: "gone", err: errors.New("no\nroute")}, {name: "namesake", facts: namesake}}); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(b.String()), "\n")
	if len(lines) != 5 {
		t.Fatal(b.String())
	}
	if got := strings.Join(strings.Fields(lines[1]), " "); got != "win windows/amd64 24 - 12% 21 GB - - - - bash,pwsh same machine as wsl, which this load leaves out" {
		t.Error(got)
	}
	if got := strings.Join(strings.Fields(lines[2]), " "); got != "wsl linux/amd64 (WSL) 24 0.50 - - - 2 1 0 sh same machine as win, which this load leaves out" {
		t.Error(got)
	}
	if got := strings.Join(strings.Fields(lines[3]), " "); got != "gone unavailable: no route" {
		t.Error(got)
	}
	if strings.Contains(lines[4], "same machine") {
		t.Error(lines[4])
	}
}

func TestHostsReportsLoadAndJobs(t *testing.T) {
	f := newControllerFixture(t)
	table := string(cliOutput(t, 0, nil, f.cx, "hosts"))
	if !strings.HasPrefix(table, "HOST") || !strings.Contains(table, "\nlocal ") || !strings.Contains(table, "sh") {
		t.Fatal(table)
	}
	var row struct {
		Jobs    *jobCounts        `json:"jobs"`
		Shells  map[string]string `json:"shells"`
		Engines map[string]any    `json:"engines"`
	}
	if err := json.Unmarshal(cliOutput(t, 0, nil, f.cx, "hosts", "local", "--json"), &row); err != nil {
		t.Fatal(err)
	}
	if row.Jobs == nil || *row.Jobs != (jobCounts{}) || row.Shells["sh"] == "" || len(row.Engines) == 0 {
		t.Fatalf("%+v", row)
	}
	cliOutput(t, 2, nil, f.cx, "hosts", "local", "other")
}

func TestCountJobs(t *testing.T) {
	rows := []fields{{"status": "running"}, {"status": "queued"}, {"status": "idle"}, {"status": "waiting_input"}, {"status": "running"}}
	if got := countJobs(rows); got != (jobCounts{Running: 2, Queued: 1, Idle: 2}) {
		t.Fatal(got)
	}
}

func TestParseCPUTimes(t *testing.T) {
	busy, total, ok := parseCPUTimes("cpu  10 1 5 80 4 0 0 0 7 0")
	if !ok || busy != 16 || total != 100 {
		t.Fatal(busy, total, ok)
	}
	for _, line := range []string{"", "cpu 1 2", "cpu a b c d e"} {
		if _, _, ok = parseCPUTimes(line); ok {
			t.Fatal(line)
		}
	}
}

func TestScriptShell(t *testing.T) {
	for _, tc := range []struct{ requested, script, want string }{
		{"", "echo", ""},
		{"", "#!/bin/bash -e\necho", "bash"},
		{"", "#!/usr/bin/env -S zsh\n", "zsh"},
		{"sh", "#!/usr/bin/env python3\n", "sh"},
		{"", "#!/usr/bin/env python3\n", "error"},
		{"fish", "echo", "error"},
		{"", "", "error"},
	} {
		got, err := scriptShell(tc.requested, []byte(tc.script))
		if err != nil {
			got = "error"
		}
		if got != tc.want {
			t.Errorf("%q %q: %q (%v)", tc.requested, tc.script, got, err)
		}
	}
}

func TestCommandNotices(t *testing.T) {
	path := t.TempDir()
	remote := endpoint{SSH: "fixture"}
	for _, tc := range []struct {
		h      endpoint
		text   string
		notice int
	}{
		{remote, "cat " + path + "/", 1},
		{endpoint{}, "cat " + path + "/", 0},
		{remote, "cat /etc/hosts", 0},
		{remote, "go test ./... 2>&1 | tail -5", 1},
		{remote, "go test ./... > out.log 2>&1", 1},
		{remote, "go test ./... &> out.log", 1},
		{remote, "command -v go > /dev/null 2>&1 && go test ./... 2>&1", 0},
		{remote, "make && echo ok || exit 1", 0},
	} {
		if got := commandNotices(tc.h, "far", nil, []byte(tc.text)); len(got) != tc.notice {
			t.Errorf("%q: %q", tc.text, got)
		}
	}
	if got := commandNotices(remote, "far", slices.Concat([]string{"sh", "-c"}, []string{"cat " + path + "/"}), nil); len(got) != 1 {
		t.Error(got)
	}
}
