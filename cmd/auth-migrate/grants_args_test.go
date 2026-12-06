package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

// -check with grants is refused as an argument error before any configuration or database is read.
func TestGrantsRefusesCheckBeforeTouchingTheDatabase(t *testing.T) {
	var stdout, stderr bytes.Buffer
	lookup := func(string) (string, bool) { return "", false }
	if code := execute(context.Background(), []string{"grants", "-check"}, lookup, &stdout, &stderr); code != 2 {
		t.Fatalf("exit = %d, want 2; stderr: %s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "-check does not apply to grants") {
		t.Errorf("stderr = %q", stderr.String())
	}
}

// The grants pass has no deferral: -defer-narrowing is a removed Job flag, an unknown flag in both forms, refused as
// an argument error (exit 2) before any configuration or database is read. After any -h, help wins (flag.ErrHelp,
// exit 0) and the flag is not reached. The chart never renders it (deploy/helm/dev-health
// TestNoAuthJobDefersTheGrantNarrowing); this is no configuration refusal of a service.
func TestDeferNarrowingIsRefusedByBothForms(t *testing.T) {
	lookup := func(string) (string, bool) { return "", false }
	for _, args := range [][]string{
		{"-defer-narrowing", "-ack-grant-narrowing=df0950bc72ed8889"},
		{"grants", "-defer-narrowing", "-ack-grant-narrowing=df0950bc72ed8889"},
	} {
		var stdout, stderr bytes.Buffer
		if code := execute(context.Background(), args, lookup, &stdout, &stderr); code != 2 {
			t.Errorf("%v: exit = %d, want 2 (argument error); stderr: %s", args, code, stderr.String())
		}
		if !strings.Contains(stderr.String(), "flag provided but not defined: -defer-narrowing") {
			t.Errorf("%v: stderr does not name the unknown flag: %s", args, stderr.String())
		}
	}
}
