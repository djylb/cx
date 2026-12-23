package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMemberNameFromDirectory(t *testing.T) {
	dir := t.TempDir()
	member := filepath.Join(dir, "mac-ov")
	if err := os.Mkdir(member, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Chdir(member)
	for in, want := range map[string]string{".": "mac-ov", "../mac-ov": "../mac-ov", "mac-ov": "mac-ov", "other": "other"} {
		if got := memberName(in); got != want {
			t.Errorf("memberName(%q) = %q, want %q", in, got, want)
		}
	}
}
