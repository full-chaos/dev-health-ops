package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// runCaptured is run(args) with os.Stdout/os.Stderr sent to files: the exit code and both streams.
func runCaptured(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	dir := t.TempDir()
	so, err := os.Create(filepath.Join(dir, "stdout"))
	if err != nil {
		t.Fatal(err)
	}
	se, err := os.Create(filepath.Join(dir, "stderr"))
	if err != nil {
		t.Fatal(err)
	}
	oldOut, oldErr := os.Stdout, os.Stderr
	os.Stdout, os.Stderr = so, se
	code := run(args)
	os.Stdout, os.Stderr = oldOut, oldErr
	_ = so.Close()
	_ = se.Close()
	out, _ := os.ReadFile(so.Name())
	errOut, _ := os.ReadFile(se.Name())
	return code, string(out), string(errOut)
}

func write(t *testing.T, dir, name, text string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

// No subcommand and an unknown subcommand exit 2 with the usage or the error on stderr and nothing on stdout.
func TestUnknownOrMissingSubcommandExits2(t *testing.T) {
	for _, args := range [][]string{{}, {"plane-split"}, {"route_coverage"}} {
		code, out, errOut := runCaptured(t, args...)
		if code != 2 || out != "" || errOut == "" {
			t.Errorf("%v: exit %d stdout %q stderr %q", args, code, out, errOut)
		}
	}
}

func TestScopeVerdictSubcommand(t *testing.T) {
	dir := t.TempDir()
	gated := write(t, dir, "gated", "m/internal/auth/keys\n")
	sources := write(t, dir, "sources", "m/internal/auth/keys\tsegment\nm/internal/api/sso\ttestimport\n")
	exempt := write(t, dir, "exempt", "m/internal/api/sso\ttest-only\tan integration test\n")
	code, out, errOut := runCaptured(t, "scope-verdict", "--gated", gated, "--sources", sources, "--exempt", exempt)
	if code != 0 || !strings.Contains(out, "auth scope: 2 candidate packages, all gated or exempt") {
		t.Fatalf("code=%d out=%q err=%q", code, out, errOut)
	}
	for _, args := range [][]string{
		{"scope-verdict"},
		{"scope-verdict", "--gated", gated, "--sources", sources},
		{"scope-verdict", "--gated", gated, "--gated", gated, "--exempt", exempt},
		{"scope-verdict", "--gated", gated, "--sources", sources, "--other", exempt},
		{"scope-candidates", "-x", "m"},
	} {
		if code, _, errOut := runCaptured(t, args...); code != 2 || !strings.Contains(errOut, "usage:") {
			t.Fatalf("%v: code=%d err=%q", args, code, errOut)
		}
	}
	if code, _, errOut := runCaptured(t, "scope-verdict", "--gated", filepath.Join(dir, "absent"), "--sources", sources, "--exempt", exempt); code != 2 || !strings.Contains(errOut, "auth scope:") {
		t.Fatalf("absent file: code=%d err=%q", code, errOut)
	}
}
