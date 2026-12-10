package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/gqlgenguard"
)

// The tests here drive the real binary as a real process, because that is the
// only way to test the thing they are about: what a signal does. An in-process
// context cancellation is a different mechanism and is covered separately in
// internal/gqlgenguard.

const fixtureConfig = `
schema: [schema.graphql]
exec: {filename: gen/generated.go, package: gen}
model: {filename: gen/model/models_gen.go, package: model}
resolver: {layout: follow-schema, dir: gen, package: gen}
`

const fixtureSchema = `type Query {
  hello(name: String): String!
  item: Item
}

type Item {
  key: String!
  value: Float
}
`

func repoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatalf("resolve repository root: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("expected a go.mod at %s: %v", root, err)
	}
	return root
}

// buildGuard compiles the binary once for the whole package, into a directory
// TestMain removes when the package's tests finish.
var (
	guardOnce sync.Once
	guardDir  string
	guardPath string
	guardErr  error
)

// TestMain exists only to remove the binary's build directory. The build is
// shared by several tests, so no single test's t.TempDir can own it -- and an
// os.MkdirTemp with no removal left one gqlgen-guard-bin-* directory behind in
// TMPDIR per run (fourteen had piled up on the lane host before it was seen).
func TestMain(m *testing.M) {
	code := m.Run()
	if guardDir != "" {
		if err := os.RemoveAll(guardDir); err != nil {
			fmt.Fprintf(os.Stderr, "remove the guard's build directory %s: %v\n", guardDir, err)
			if code == 0 {
				code = 1
			}
		}
	}
	os.Exit(code)
}

func buildGuard(t *testing.T) string {
	t.Helper()
	guardOnce.Do(func() {
		dir, err := os.MkdirTemp("", "gqlgen-guard-bin-")
		if err != nil {
			guardErr = err
			return
		}
		guardDir = dir
		guardPath = filepath.Join(dir, "gqlgen-guard")
		trackRepoHere(t)
		cmd := exec.Command("go", "build", "-o", guardPath, "./cmd/gqlgen-guard")
		cmd.Dir = repoRoot(t)
		out, err := cmd.CombinedOutput()
		if err != nil {
			guardErr = fmt.Errorf("build the guard: %v\n%s", err, out)
		}
	})
	if guardErr != nil {
		t.Fatalf("%v", guardErr)
	}
	return guardPath
}

// newGeneratableFixture builds a module the real gqlgen CLI can generate in:
// this repository's go.mod, go.sum and tools.go plus a small schema and config.
func newGeneratableFixture(t *testing.T) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("resolve temp dir: %v", err)
	}
	root := repoRoot(t)
	for _, name := range []string{"go.mod", "go.sum", "tools.go"} {
		data, err := os.ReadFile(filepath.Join(root, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		write(t, dir, name, withoutVendoredAtlassian(name, string(data)))
	}
	write(t, dir, "gqlgen.yml", fixtureConfig)
	write(t, dir, "schema.graphql", fixtureSchema)
	return dir
}

func write(t *testing.T, dir, rel, body string) {
	t.Helper()
	full := filepath.Join(dir, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatalf("create directory for %s: %v", rel, err)
	}
	if err := os.WriteFile(full, []byte(body), 0o644); err != nil {
		t.Fatalf("write %s: %v", rel, err)
	}
}

// treeDigests digests every file under dir, which is how "the tree is
// untouched" is asserted here.
func treeDigests(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		info, err := os.Lstat(p)
		if err != nil {
			return err
		}
		if info.Mode()&fs.ModeSymlink != 0 {
			target, err := os.Readlink(p)
			if err != nil {
				return err
			}
			out[filepath.ToSlash(rel)] = "symlink:" + target
			return nil
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(data)
		out[filepath.ToSlash(rel)] = hex.EncodeToString(sum[:])
		return nil
	})
	if err != nil {
		t.Fatalf("digest the tree: %v", err)
	}
	return out
}

func assertTreeUnchanged(t *testing.T, before, after map[string]string, context string) {
	t.Helper()
	var problems []string
	for rel, b := range before {
		a, ok := after[rel]
		if !ok {
			problems = append(problems, rel+" was deleted")
			continue
		}
		if a != b {
			problems = append(problems, fmt.Sprintf("%s changed: %s -> %s", rel, b, a))
		}
	}
	for rel := range after {
		if _, ok := before[rel]; !ok {
			problems = append(problems, rel+" was created")
		}
	}
	if len(problems) > 0 {
		t.Fatalf("%s: the tree was modified:\n  %s", context, strings.Join(problems, "\n  "))
	}
}

// TestInterruptingTheBinaryLeavesTheTreeUntouched sends each signal the guard
// catches to a real process running the real generator, at a point where
// generation has provably started, and asserts the working tree is byte for
// byte what it was.
//
// The signal is sent only after the guard's own report shows it reached the
// generator, so a passing row cannot be a signal that arrived before any work
// began -- which would prove nothing.
func TestInterruptingTheBinaryLeavesTheTreeUntouched(t *testing.T) {
	signals := []struct {
		name string
		sig  syscall.Signal
	}{
		{"SIGINT", syscall.SIGINT},
		{"SIGTERM", syscall.SIGTERM},
		{"SIGHUP", syscall.SIGHUP},
		{"SIGPIPE", syscall.SIGPIPE},
	}

	bin := buildGuard(t)

	for _, s := range signals {
		t.Run(s.name, func(t *testing.T) {
			dir := newGeneratableFixture(t)
			before := treeDigests(t, dir)

			// The guard makes its private copy under TMPDIR. Pointing that at
			// a directory this test owns is what lets the assertion below say
			// the copy was removed without racing anything else on the host.
			tmp := t.TempDir()
			cmd := exec.Command(bin, "generate", "-module", dir, "-config", "gqlgen.yml",
				"-record", "contracts/expected-drift.record")
			cmd.Dir = dir
			cmd.Env = append(os.Environ(), "TMPDIR="+tmp)
			stdout, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatalf("stdout pipe: %v", err)
			}
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			// The guard must be in its own process group, or a signal sent to
			// it could reach the generator by a route the guard does not
			// control and the test would be measuring the wrong thing.
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

			if err := cmd.Start(); err != nil {
				t.Fatalf("start the guard: %v", err)
			}

			// Read until the guard reports that it is running the generator.
			// A mutex guards the buffer because the reader runs in its own
			// goroutine and the test reads it concurrently.
			reached := make(chan struct{})
			var (
				mu   sync.Mutex
				seen bytes.Buffer
			)
			snapshot := func() string {
				mu.Lock()
				defer mu.Unlock()
				return seen.String()
			}
			go func() {
				buf := make([]byte, 512)
				closed := false
				for {
					n, err := stdout.Read(buf)
					if n > 0 {
						mu.Lock()
						seen.Write(buf[:n])
						hit := strings.Contains(seen.String(), "generator:")
						mu.Unlock()
						if !closed && hit {
							closed = true
							close(reached)
						}
					}
					if err != nil {
						if !closed {
							close(reached)
						}
						return
					}
				}
			}()

			select {
			case <-reached:
			case <-time.After(60 * time.Second):
				_ = cmd.Process.Kill()
				t.Fatalf("the guard never reached the generator; output so far:\n%s\n%s", snapshot(), stderr.String())
			}
			if !strings.Contains(snapshot(), "generator:") {
				_ = cmd.Process.Kill()
				t.Fatalf("the guard exited before generating, so this row proves nothing:\n%s\n%s", snapshot(), stderr.String())
			}
			// Let the generator get properly under way. The assertion on the
			// refusal text below is what actually proves it was running; this
			// only makes that assertion the common case rather than a race.
			time.Sleep(250 * time.Millisecond)

			if err := cmd.Process.Signal(s.sig); err != nil {
				t.Fatalf("signal the guard: %v", err)
			}

			waitErr := cmd.Wait()
			if waitErr == nil {
				t.Fatalf("the guard exited 0 after %s; it should refuse:\n%s", s.name, snapshot())
			}
			if got := exitCodeOf(t, waitErr); got != exitRefused {
				t.Fatalf("exit status %d after %s, want %d\n%s", got, s.name, exitRefused, stderr.String())
			}
			// The refusal must be the one that comes from cancelling a RUNNING
			// generator. "cancelled before generating" is a different, weaker
			// outcome, and a row that produced it would prove nothing about
			// interrupting mid-generation.
			if !strings.Contains(stderr.String(), "the generator failed") ||
				!strings.Contains(stderr.String(), "cancelled") {
				t.Fatalf("%s did not interrupt a RUNNING generator; the guard said:\n%s", s.name, stderr.String())
			}

			assertTreeUnchanged(t, before, treeDigests(t, dir), s.name+" during generation")

			// The private copy is removed on the way out, so an interrupted run
			// leaves nothing behind either.
			leftovers, err := os.ReadDir(tmp)
			if err != nil {
				t.Fatalf("read the guard's temporary directory: %v", err)
			}
			for _, l := range leftovers {
				t.Errorf("an interrupted run left its private copy behind: %s", l.Name())
			}
		})
	}
}

// TestTheBinaryReportsItsRefusalsAndExitCodes pins the command-line surface:
// what each verb and flag does, and which exit status each outcome produces.
func TestTheBinaryReportsItsRefusalsAndExitCodes(t *testing.T) {
	bin := buildGuard(t)
	dir := newGeneratableFixture(t)

	cases := []struct {
		name     string
		args     []string
		wantExit int
		wantText string
	}{
		{name: "no arguments prints usage", args: nil, wantExit: exitUsage, wantText: "gqlgen-guard runs gqlgen"},
		{name: "an unknown verb is refused", args: []string{"regenerate"}, wantExit: exitUsage, wantText: "unknown verb"},
		{name: "an unexpected positional argument is refused",
			args: []string{"check-drift", "extra"}, wantExit: exitUsage, wantText: "unexpected argument"},
		{name: "-update on generate is refused",
			args: []string{"generate", "-update"}, wantExit: exitUsage, wantText: "applies to check-drift"},
		{name: "-revert-recorded on check-drift is refused",
			args: []string{"check-drift", "-revert-recorded"}, wantExit: exitUsage, wantText: "applies to generate, not check-drift"},
		{name: "an unknown flag is refused", args: []string{"check-drift", "-nope"}, wantExit: exitUsage, wantText: "flag provided but not defined"},
		{name: "a missing config is refused",
			args:     []string{"check-drift", "-module", dir, "-config", "absent.yml"},
			wantExit: exitRefused, wantText: "load gqlgen config"},
		{name: "a missing module is refused",
			args:     []string{"check-drift", "-module", filepath.Join(dir, "no-such-directory")},
			wantExit: exitRefused, wantText: "open module root"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command(bin, tc.args...)
			cmd.Dir = dir
			var out bytes.Buffer
			cmd.Stdout = &out
			cmd.Stderr = &out
			err := cmd.Run()

			got := exitCodeOf(t, err)
			if got != tc.wantExit {
				t.Fatalf("exit status %d, want %d\noutput:\n%s", got, tc.wantExit, out.String())
			}
			if !strings.Contains(out.String(), tc.wantText) {
				t.Fatalf("output does not contain %q:\n%s", tc.wantText, out.String())
			}
		})
	}
}

// TestTheModuleRootIsTheOneContainingTheWorkingDirectoryInAWorkspace is the
// pairwise cell for the two inputs that name the module: the working
// directory and GOWORK. In workspace mode `go list -m` prints one directory per
// module; before the fix the guard used the whole multi-line answer as a path
// and refused with it garbled. The module containing the working directory is
// the one the user is standing in.
func TestTheModuleRootIsTheOneContainingTheWorkingDirectoryInAWorkspace(t *testing.T) {
	bin := buildGuard(t)
	dir := newGeneratableFixture(t)
	other, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	write(t, other, "go.mod", "module example.com/other\n\ngo 1.25\n")
	work := filepath.Join(t.TempDir(), "go.work")
	if err := os.WriteFile(work, []byte("go 1.27.5\n\nuse (\n\t"+other+"\n\t"+dir+"\n)\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(bin, "check-drift", "-config", "gqlgen.yml", "-update")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK="+work, "TMPDIR="+t.TempDir())
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err = cmd.Run()
	if !strings.Contains(out.String(), "module: "+dir+"\n") {
		t.Fatalf("the guard did not resolve the module containing the working directory (%s); exit %v\noutput:\n%s", dir, err, out.String())
	}
}

// TestTheModuleQueryRunsOnlyAVettedGoCommand: locating the module is the FIRST
// thing the binary does, and it does it by running `go list -m`. A `go` shim
// committed in the working tree must therefore be refused before that query,
// not after it has already answered -- otherwise the one binary the guard
// refuses is the one it has already executed.
func TestTheModuleQueryRunsOnlyAVettedGoCommand(t *testing.T) {
	bin := buildGuard(t)
	dir := newGeneratableFixture(t)
	realGo, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	ran := filepath.Join(t.TempDir(), "ran.log")
	shimDir := filepath.Join(dir, "bin")
	if err := os.MkdirAll(shimDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(shimDir, "go"),
		[]byte("#!/bin/sh\necho \"$@\" >> "+ran+"\nexec "+realGo+" \"$@\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(bin, "check-drift", "-config", "gqlgen.yml")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"PATH="+shimDir+string(os.PathListSeparator)+os.Getenv("PATH"),
		"TMPDIR="+t.TempDir())
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err = cmd.Run()

	if got := exitCodeOf(t, err); got != 1 {
		t.Fatalf("want exit 1, got %d\noutput:\n%s", got, out.String())
	}
	if !strings.Contains(out.String(), "inside the module") {
		t.Fatalf("want a refusal naming the in-module go command\noutput:\n%s", out.String())
	}
	if b, rerr := os.ReadFile(ran); rerr == nil && len(b) > 0 {
		t.Fatalf("the shim ran before the refusal: %q\noutput:\n%s", b, out.String())
	}
}

// TestTheModuleQueryUsesTheRunsOwnGoCommand: the module query is an ordinary
// command of the run, not an exception to it. A PATH that changes between the
// one resolution and this query must stop it, the way it stops every other
// command -- resolving `go` again here would compare a lookup with itself.
func TestTheModuleQueryUsesTheRunsOwnGoCommand(t *testing.T) {
	realGo, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	tool, err := gqlgenguard.ResolveGoTool("")
	if err != nil {
		t.Fatal(err)
	}

	ran := filepath.Join(t.TempDir(), "ran.log")
	shimDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(shimDir, "go"),
		[]byte("#!/bin/sh\necho \"$@\" >> "+ran+"\nexec "+realGo+" \"$@\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	// After the resolution, never before it.
	t.Setenv("PATH", shimDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	root, err := discoverModuleRoot(context.Background(), tool)
	if err == nil || !strings.Contains(err.Error(), "not the go binary this run vetted") {
		t.Fatalf("the module query accepted an unvetted go command: root=%q err=%v", root, err)
	}
	if b, rerr := os.ReadFile(ran); rerr == nil && len(b) > 0 {
		t.Fatalf("the shim ran: %q", b)
	}
}

func exitCodeOf(t *testing.T, err error) int {
	t.Helper()
	if err == nil {
		return 0
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	t.Fatalf("not an exit error: %v", err)
	return -1
}

// TestAHomeInsideTheModuleReceivesNothing runs the real binary with HOME inside
// the module (the cache locations set explicitly, outside it): every go
// command the guard runs -- its own `go list -m` and `go env` queries, and the
// generator child -- must leave the tree byte-identical. Before GuardQueryEnv
// the guard's own queries wrote the go command's telemetry counters under
// <module>/.home/.config/go/telemetry.
func TestAHomeInsideTheModuleReceivesNothing(t *testing.T) {
	bin := buildGuard(t)
	dir := newGeneratableFixture(t)
	q := exec.Command("go", "env", "GOCACHE", "GOMODCACHE", "GOPATH")
	locs, err := q.Output()
	if err != nil {
		t.Fatal(err)
	}
	l := strings.Split(strings.TrimSpace(string(locs)), "\n")
	if len(l) != 3 {
		t.Fatalf("go env printed %d lines, want 3", len(l))
	}
	before := treeDigests(t, dir)
	cmd := exec.Command(bin, "check-drift", "-config", "gqlgen.yml")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "HOME="+filepath.Join(dir, ".home"), "GOCACHE="+l[0], "GOMODCACHE="+l[1], "GOPATH="+l[2], "TMPDIR="+t.TempDir())
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err = cmd.Run()
	t.Logf("CELL-OUTPUT: exit %d; %s", exitCodeOf(t, err), lastLine(out.String()))
	if !strings.Contains(out.String(), "generator env (allowlist") {
		t.Fatalf("the generator was never reached, so the cell proves nothing:\n%s", out.String())
	}
	assertTreeUnchanged(t, before, treeDigests(t, dir), "check-drift with HOME inside the module")
}

func lastLine(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	return lines[len(lines)-1]
}

// TestTheWorkspaceModuleIsTheDeepestContainingTheWorkingDirectory: a
// workspace holding the root module AND a module nested inside it, with the
// working directory in the nested one. Both listed directories contain the
// working directory; the module is the DEEPEST (picking the root instead
// generates the wrong module).
func TestTheWorkspaceModuleIsTheDeepestContainingTheWorkingDirectory(t *testing.T) {
	bin := buildGuard(t)
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	write(t, dir, "go.mod", "module example.com/root\n\ngo 1.22\n")
	write(t, dir, "nested/go.mod", "module example.com/nested\n\ngo 1.22\n")
	write(t, dir, "nested/sub/keep.txt", "x\n")
	write(t, dir, "go.work", "go 1.22\n\nuse (\n\t.\n\t./nested\n)\n")
	cmd := exec.Command(bin, "check-drift")
	cmd.Dir = filepath.Join(dir, "nested", "sub")
	cmd.Env = append(os.Environ(), "GOWORK=", "TMPDIR="+t.TempDir())
	out, _ := cmd.CombinedOutput()
	t.Logf("CELL-OUTPUT: %s", firstLineWith(string(out), "module: "))
	if !strings.Contains(string(out), "module: "+filepath.Join(dir, "nested")+"\n") {
		t.Fatalf("the guard did not pick the deepest workspace module containing the working directory:\n%s", out)
	}
}

// TestTheWorkingDirectoryIsResolvedThroughLinksInAWorkspace: the working
// directory reached through a symbolic link to the workspace. go lists the
// modules by their real paths; the working directory must be resolved the
// same way before it is compared, or no listed module contains it.
func TestTheWorkingDirectoryIsResolvedThroughLinksInAWorkspace(t *testing.T) {
	bin := buildGuard(t)
	real, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	write(t, real, "a/go.mod", "module example.com/a\n\ngo 1.22\n")
	write(t, real, "a/sub/keep.txt", "x\n")
	write(t, real, "b/go.mod", "module example.com/b\n\ngo 1.22\n")
	write(t, real, "go.work", "go 1.22\n\nuse (\n\t./a\n\t./b\n)\n")
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(real, alias); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin, "check-drift")
	cmd.Dir = filepath.Join(alias, "a", "sub")
	cmd.Env = append(os.Environ(), "GOWORK=", "TMPDIR="+t.TempDir(), "PWD="+cmd.Dir)
	out, _ := cmd.CombinedOutput()
	t.Logf("CELL-OUTPUT: %s", firstLineWith(string(out), "module: "))
	// go lists the module by the path it was reached through (PWD); either
	// spelling names module a -- a refusal ("inside none of them") does not.
	if !strings.Contains(string(out), "module: "+filepath.Join(real, "a")+"\n") && !strings.Contains(string(out), "module: "+filepath.Join(alias, "a")+"\n") {
		t.Fatalf("the guard did not resolve the working directory through the link before choosing the module:\n%s", out)
	}
}

func firstLineWith(s, prefix string) string {
	for _, l := range strings.Split(s, "\n") {
		if strings.HasPrefix(l, prefix) || strings.Contains(l, "gqlgen-guard:") {
			return l
		}
	}
	return ""
}

// TestAWorkspaceWhoseModulesDoNotContainTheWorkingDirectoryIsRefusedByName:
// two workspace modules, neither containing the working directory. The
// refusal must name the actual reason (a workspace of N modules, none of them
// the working directory's) rather than falling through to whatever later
// check happens to catch an empty module root next.
func TestAWorkspaceWhoseModulesDoNotContainTheWorkingDirectoryIsRefusedByName(t *testing.T) {
	bin := buildGuard(t)
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	write(t, dir, "a/go.mod", "module example.com/a\n\ngo 1.22\n")
	write(t, dir, "b/go.mod", "module example.com/b\n\ngo 1.22\n")
	write(t, dir, "outside/keep.txt", "x\n")
	write(t, dir, "go.work", "go 1.22\n\nuse (\n\t./a\n\t./b\n)\n")

	cmd := exec.Command(bin, "check-drift")
	cmd.Dir = filepath.Join(dir, "outside")
	cmd.Env = append(os.Environ(), "GOWORK=", "TMPDIR="+t.TempDir())
	out, err := cmd.CombinedOutput()
	t.Logf("CELL-OUTPUT: exit %d; %s", exitCodeOf(t, err), firstLineWith(string(out), "gqlgen-guard: "))
	if got := exitCodeOf(t, err); got != exitRefused {
		t.Fatalf("exit status %d, want %d\noutput:\n%s", got, exitRefused, out)
	}
	if !strings.Contains(string(out), "workspace mode lists 2 modules and the working directory is inside none of them") {
		t.Fatalf("the refusal does not name the actual reason:\n%s", out)
	}
}

// recordedHandEditFixture builds a real, generatable module, runs a first
// generation and captures the record it produces, then hand-edits one output
// and refreshes the record with -update so it describes that edit as a
// deliberate, recorded hand-edit -- the state the -revert-recorded flag and
// the writing verbs' dispatch exist to protect. Returns the module directory,
// a private TMPDIR for the guard's own private copies, and the exact bytes
// the fresh generator would produce for the hand-edited file (so a caller can
// tell "reverted" from "left alone" without re-running the generator itself).
func recordedHandEditFixture(t *testing.T, bin string) (dir, tmp, freshGenerated string) {
	t.Helper()
	dir = newGeneratableFixture(t)
	tmp = t.TempDir()
	const record = "contracts/expected-drift.record"

	run := func(args ...string) (string, int) {
		cmd := exec.Command(bin, args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "TMPDIR="+tmp)
		var out bytes.Buffer
		cmd.Stdout = &out
		cmd.Stderr = &out
		err := cmd.Run()
		return out.String(), exitCodeOf(t, err)
	}

	if out, exit := run("generate", "-config", "gqlgen.yml", "-record", record, "-revert-recorded"); exit != exitOK {
		t.Fatalf("setup: the first generation failed (exit %d):\n%s", exit, out)
	}
	freshGenerated = readFile(t, filepath.Join(dir, "gen", "generated.go"))

	if out, exit := run("check-drift", "-config", "gqlgen.yml", "-record", record, "-update"); exit != exitOK {
		t.Fatalf("setup: recording the initial (no-drift) baseline failed (exit %d):\n%s", exit, out)
	}

	handEdited := freshGenerated + "\n// a person edited this file after it was generated\n"
	if err := os.WriteFile(filepath.Join(dir, "gen", "generated.go"), []byte(handEdited), 0o644); err != nil {
		t.Fatalf("setup: hand-edit gen/generated.go: %v", err)
	}

	if out, exit := run("check-drift", "-config", "gqlgen.yml", "-record", record, "-update"); exit != exitOK {
		t.Fatalf("setup: recording the hand-edit as deliberate failed (exit %d):\n%s", exit, out)
	}
	recorded := readFile(t, filepath.Join(dir, record))
	if !strings.Contains(recorded, "drift gen/generated.go ") {
		t.Fatalf("setup: the record does not describe gen/generated.go as drift:\n%s", recorded)
	}
	return dir, tmp, freshGenerated
}

func readFile(t *testing.T, p string) string {
	t.Helper()
	data, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	return string(data)
}

// TestCheckDriftUpdateActuallyRewritesTheRecordFromTheCurrentTree: -update is
// the one path that writes the expected-drift record. A stale record -- the
// tree changed since it was last written -- must come out matching the
// CURRENT tree, not the tree -update was pointed at the last time it ran.
func TestCheckDriftUpdateActuallyRewritesTheRecordFromTheCurrentTree(t *testing.T) {
	bin := buildGuard(t)
	// recordedHandEditFixture already exercises -update twice: once against a
	// clean tree (baseline) and once after a hand-edit (drift). Its own
	// assertion on the second call's output is this property; a build that
	// wires -update to the read-only verb instead of UpdateDriftRecord fails
	// inside the helper itself, at "the record does not describe
	// gen/generated.go as drift" -- because the file on disk would never have
	// changed from the clean baseline.
	dir, tmp, _ := recordedHandEditFixture(t, bin)

	// The record now describes the hand-edit. A plain check-drift (no
	// -update) must find NO further drift against it: the record -update just
	// wrote is exactly what this tree, and a fresh generation, produce.
	cmd := exec.Command(bin, "check-drift", "-config", "gqlgen.yml", "-record", "contracts/expected-drift.record")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "TMPDIR="+tmp)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err := cmd.Run()
	t.Logf("CELL-OUTPUT: exit %d; %s", exitCodeOf(t, err), lastLine(out.String()))
	if got := exitCodeOf(t, err); got != exitOK {
		t.Fatalf("check-drift against the record -update just wrote refused (exit %d):\n%s", got, out.String())
	}
	if !strings.Contains(out.String(), "gqlgen drift matches") {
		t.Fatalf("the record -update wrote does not match a fresh check-drift:\n%s", out.String())
	}
}

// TestGenerateVerbAndItsFlagAreWiredToWhatTheyDocument: the writing verb's
// dispatch and its one flag, exercised through the real binary rather than
// the library API directly -- every cell that drives the library API sets
// RevertRecorded itself, so nothing else proves the COMMAND LINE actually
// connects "generate" to the function that writes, or "-revert-recorded" to
// the field that permits overwriting a recorded hand-edit.
func TestGenerateVerbAndItsFlagAreWiredToWhatTheyDocument(t *testing.T) {
	bin := buildGuard(t)
	dir, tmp, freshGenerated := recordedHandEditFixture(t, bin)

	run := func(args ...string) (string, int) {
		cmd := exec.Command(bin, args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "TMPDIR="+tmp)
		var out bytes.Buffer
		cmd.Stdout = &out
		cmd.Stderr = &out
		err := cmd.Run()
		return out.String(), exitCodeOf(t, err)
	}

	t.Run("without -revert-recorded, generate refuses to revert a recorded hand-edit", func(t *testing.T) {
		before := readFile(t, filepath.Join(dir, "gen", "generated.go"))
		out, exit := run("generate", "-config", "gqlgen.yml", "-record", "contracts/expected-drift.record")
		t.Logf("CELL-OUTPUT: exit %d; %s", exit, lastLine(out))
		if exit != exitRefused {
			t.Fatalf("generate did not refuse (exit %d); the hand-edit is unprotected:\n%s", exit, out)
		}
		if !strings.Contains(out, "revert") || !strings.Contains(out, "hand-edit") {
			t.Fatalf("the refusal does not name a recorded hand-edit:\n%s", out)
		}
		after := readFile(t, filepath.Join(dir, "gen", "generated.go"))
		if after != before {
			t.Fatalf("generate refused but still wrote the file:\nbefore:\n%s\nafter:\n%s", before, after)
		}
	})

	t.Run("with -revert-recorded, generate overwrites the hand-edit with a fresh generation", func(t *testing.T) {
		out, exit := run("generate", "-config", "gqlgen.yml", "-record", "contracts/expected-drift.record", "-revert-recorded")
		t.Logf("CELL-OUTPUT: exit %d; %s", exit, lastLine(out))
		if exit != exitOK {
			t.Fatalf("generate -revert-recorded refused (exit %d):\n%s", exit, out)
		}
		got := readFile(t, filepath.Join(dir, "gen", "generated.go"))
		if got != freshGenerated {
			t.Fatalf("generate -revert-recorded did not write a fresh generation:\n got:\n%s\nwant:\n%s", got, freshGenerated)
		}
	})
}

// withoutVendoredAtlassian drops the require and replace of the vendored
// atlassian client (third_party/vendor/atlassian, a nested module the fixture
// does not carry) from a copy of the repository's go.mod: the fixture imports
// nothing from it, and the guard refuses a replace it cannot resolve inside
// the copy.
func withoutVendoredAtlassian(name, content string) string {
	if name != "go.mod" {
		return content
	}
	var kept []string
	for _, line := range strings.Split(content, "\n") {
		if strings.Contains(line, "atlassian") {
			continue
		}
		kept = append(kept, line)
	}
	return strings.Join(kept, "\n")
}
