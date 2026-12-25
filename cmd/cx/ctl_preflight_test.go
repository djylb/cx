package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunScript(t *testing.T) {
	f := newControllerFixture(t)
	src := filepath.Join(f.home, "source")
	snapWriteTest(t, filepath.Join(src, "value"), "from the source\n")
	script := filepath.Join(f.home, "step.sh")
	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(script, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	run := func(tag string, extra ...string) string {
		t.Helper()
		args := append([]string{"run", "local", src, tag, "--script", script, "--reuse"}, extra...)
		out := string(cliOutput(t, 0, nil, f.cx, args...))
		cliOutput(t, 0, nil, f.cx, "wait", "--job", "local:p/"+tag, "--timeout", "2m")
		return out
	}
	write("cat value\nprintf '%s\\n' \"$0 'literal' $((1+1))\"\n")
	run("first")
	got := string(cliOutput(t, 0, nil, f.cx, "tail", "local:p/first", "--raw"))
	if !strings.HasPrefix(got, "from the source\n") || !strings.HasSuffix(got, " 'literal' 2\n") {
		t.Fatal(got)
	}
	if out := string(cliOutput(t, 0, nil, f.cx, "run", "local", src, "again", "--script", script, "--reuse")); !strings.Contains(out, "p/first") {
		t.Fatalf("unchanged script ran again: %s", out)
	}
	write("echo changed\n")
	run("changed")
	if got = string(cliOutput(t, 0, nil, f.cx, "tail", "local:p/changed", "--raw")); got != "changed\n" {
		t.Fatal(got)
	}
	cliOutput(t, 2, nil, f.cx, "run", "local", src, "both", "--script", script, "--", "true")
	cliOutput(t, 2, nil, f.cx, "run", "local", src, "bad", "--script", script, "--shell", "fish")
}

func TestRunRejectsCommandsThatCannotStart(t *testing.T) {
	f := newControllerFixture(t)
	src := filepath.Join(f.home, "source")
	snapWriteTest(t, filepath.Join(src, "inside.sh"), "echo inside\n")
	snapWriteTest(t, filepath.Join(f.home, "outside.sh"), "echo outside\n")
	for _, tc := range []struct {
		want string
		code int
		argv []string
	}{
		{"command cx-fixture-missing not found on local", 1, []string{"cx-fixture-missing"}},
		{"command /nowhere/tool not found on local", 1, []string{"/nowhere/tool"}},
		{"absent.sh does not exist in", 2, []string{"bash", "absent.sh"}},
		{"outside.sh is outside", 2, []string{"sh", "../outside.sh"}},
	} {
		args := append([]string{"run", "local", src, "rejected", "--cmd", "--"}, tc.argv...)
		if _, diag := cliStreams(t, tc.code, nil, f.cx, args...); !strings.Contains(diag, tc.want) {
			t.Errorf("%v: %s", tc.argv, diag)
		}
	}
	cliOutput(t, 0, nil, f.cx, "run", "local", src, "inside", "--cmd", "--", "sh", "inside.sh")
	cliOutput(t, 0, nil, f.cx, "wait", "--job", "local:p/inside", "--timeout", "2m")
}
