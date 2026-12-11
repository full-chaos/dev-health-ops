package workersctl

import (
	"bytes"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/cli"
)

// orgStdinUsage is the shared help text of the `--org-stdin` flag
// (CHAOS-8892).
const orgStdinUsage = "read the organization id (uuid) from ONE line of stdin instead of --org, so it is on no command line (kubectl exec -i ... < the value); exclusive with --org. Empty stdin, more than one line, a line over 128 bytes, no end of input within 10 seconds, or a malformed id is a usage error that never prints the value. The answer already_covered (daily-start) is a normal answer, not a fault"

// orgStdinMaxBytes bounds the one line --org-stdin reads (a canonical uuid is
// 36 bytes; the longest form uuid.Parse accepts is 45).
const orgStdinMaxBytes = 128

// orgStdinTimeout bounds the wait for the stdin line, so a terminal or a pipe
// that never closes ends in a clear refusal and not a hang. A var so a test
// can shorten it.
var orgStdinTimeout = 10 * time.Second

// parseOrgStdin reads the whole stdin (bounded) and returns the canonical id,
// the bytes it consumed, and, on refusal, a fixed reason. It never returns the
// value in the reason.
func parseOrgStdin(stdin io.Reader) (canonical string, consumed []byte, reason string) {
	if stdin == nil {
		return "", nil, "empty"
	}
	type readResult struct {
		data []byte
		err  error
	}
	done := make(chan readResult, 1)
	go func() {
		data, err := io.ReadAll(io.LimitReader(stdin, orgStdinMaxBytes+1))
		done <- readResult{data, err}
	}()
	var result readResult
	select {
	case result = <-done:
	case <-time.After(orgStdinTimeout):
		return "", nil, "timeout"
	}
	data := result.data
	if result.err != nil {
		return "", data, "read_failed"
	}
	if len(data) > orgStdinMaxBytes {
		return "", data, "too_long"
	}
	line := bytes.TrimSuffix(data, []byte("\n"))
	line = bytes.TrimSuffix(line, []byte("\r"))
	if len(line) == 0 {
		return "", data, "empty"
	}
	if bytes.ContainsAny(line, "\r\n") {
		return "", data, "not_one_line"
	}
	canonical, err := canonicalUUID(string(line))
	if err != nil {
		return "", data, "malformed"
	}
	return canonical, data, ""
}

// orgStdinVerbNames are the verbs (group and name) that take --org-stdin.
var orgStdinVerbNames = map[string]bool{
	"metrics daily-start":                      true,
	"metrics partition-recompute":              true,
	"metrics testops-slot-recompute":           true,
	"providersync retire-jira-project-as-team": true,
	"providersync carry-team-ids":              true,
	"providersync compact-ownership-intervals": true,
	"providersync drain-removed-dependencies":  true,
	"sync-runs cancel":                         true,
}

// orgStdinVerb reports whether args (after the optional leading "workers")
// name a verb that takes --org-stdin and carry that flag.
func orgStdinVerb(args []string) (hasFlag, hasOrg bool) {
	if len(args) < 3 || !orgStdinVerbNames[args[0]+" "+args[1]] {
		return false, false
	}
	for _, arg := range args[2:] {
		switch {
		case arg == "--":
			return hasFlag, hasOrg
		case arg == "--org-stdin" || arg == "-org-stdin":
			hasFlag = true
		case strings.HasPrefix(arg, "--org-stdin=") || strings.HasPrefix(arg, "-org-stdin="):
			value, _ := strconv.ParseBool(arg[strings.IndexByte(arg, '=')+1:])
			hasFlag = value
		case arg == "--org" || arg == "-org" || strings.HasPrefix(arg, "--org=") || strings.HasPrefix(arg, "-org="):
			hasOrg = true
		}
	}
	return hasFlag, hasOrg
}

// preflightOrgStdin reads and validates the stdin organization BEFORE any
// runtime (and so any database) is built: a refusal must not need a database.
// On success it returns a reader that replays the consumed bytes for the verb.
func preflightOrgStdin(args []string, stdin io.Reader, stderr io.Writer) (io.Reader, int) {
	hasFlag, hasOrg := orgStdinVerb(args)
	if !hasFlag {
		return stdin, 0
	}
	if hasOrg {
		return nil, writeError(stderr, "invalid_request")
	}
	_, consumed, reason := parseOrgStdin(stdin)
	if reason != "" {
		return nil, writeOrgStdinError(stderr, reason, len(consumed))
	}
	return bytes.NewReader(consumed), 0
}

// resolveOrgFlag returns the canonical organization id from --org, or from
// stdin when --org-stdin is set. It returns a non-zero exit code after
// writing a quiet error. No error text holds the value: the stdin path names
// a fixed reason and a byte length only.
func resolveOrgFlag(runtime *operatorRuntime, org string, fromStdin bool, stderr io.Writer) (string, int) {
	if !fromStdin {
		canonical, err := canonicalUUID(org)
		if err != nil {
			return "", writeError(stderr, "invalid_request")
		}
		return canonical, 0
	}
	if org != "" {
		return "", writeError(stderr, "invalid_request")
	}
	canonical, consumed, reason := parseOrgStdin(runtime.stdin)
	if reason != "" {
		return "", writeOrgStdinError(stderr, reason, len(consumed))
	}
	return canonical, 0
}

// writeOrgStdinError is a usage error (exit 2) that carries a fixed reason
// and a byte length, never the stdin bytes.
func writeOrgStdinError(stderr io.Writer, reason string, length int) int {
	_, _ = fmt.Fprintf(stderr, "{\"error\":{\"code\":\"invalid_request\",\"detail\":\"org_stdin_%s\",\"length\":%d}}\n", reason, length)
	return cli.ExitUsage
}
