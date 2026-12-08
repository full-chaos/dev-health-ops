package jobruntime

import (
	"strconv"
	"strings"
	"testing"
)

const (
	childOutputMaxLines = 200
	childOutputMaxBytes = 64 << 10
)

// childOutputTail is the end of a child test process's output for a failure message: its last 200 lines and at most 64 KiB,
// with a marker when anything was cut.
func childOutputTail(output string) string {
	tail, truncated := output, false
	if len(tail) > childOutputMaxBytes {
		tail, truncated = tail[len(tail)-childOutputMaxBytes:], true
	}
	lines := strings.SplitAfter(tail, "\n")
	if lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	if len(lines) > childOutputMaxLines {
		tail, truncated = strings.Join(lines[len(lines)-childOutputMaxLines:], ""), true
	}
	if truncated {
		return "[child output truncated: the last 200 lines, at most 64 KiB]\n" + tail
	}
	return tail
}

func TestChildOutputTailKeepsTheLast200LinesAndAtMost64KiB(t *testing.T) {
	if got := childOutputTail("one\ntwo\n"); got != "one\ntwo\n" {
		t.Fatalf("short output: %q, want it whole with no marker", got)
	}
	var lines strings.Builder
	for n := 1; n <= 300; n++ {
		lines.WriteString("line " + strconv.Itoa(n) + "\n")
	}
	got := childOutputTail(lines.String())
	if !strings.HasPrefix(got, "[child output truncated") || !strings.Contains(got, "\nline 101\n") ||
		strings.Contains(got, "line 100\n") || !strings.HasSuffix(got, "line 300\n") {
		t.Fatalf("300 lines: want the marker and lines 101 to 300, got %d bytes starting %q", len(got), got[:min(len(got), 80)])
	}
	long := strings.Repeat("x", 100<<10) + "\nend\n"
	got = childOutputTail(long)
	body := strings.TrimPrefix(got, "[child output truncated: the last 200 lines, at most 64 KiB]\n")
	if body == got || len(body) != childOutputMaxBytes || !strings.HasSuffix(body, "\nend\n") {
		t.Fatalf("one long line: want the marker and the last %d bytes, got %d bytes", childOutputMaxBytes, len(body))
	}
}
