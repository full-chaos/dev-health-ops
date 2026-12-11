package main

import "testing"

// The search checks read their JSON with the one reader of the docs checks (encoding/json, CHAOS-15213 slice C2): a lone
// surrogate escape in the index reads as U+FFFD and the check goes on (Python kept the surrogate; the check refused it
// before this change).
func TestDocsSearchReadsALoneSurrogateEscape(t *testing.T) {
	dcRunRow(t, dcRow{
		name:  "search index lone surrogate escape",
		files: dcSearchFiles(`{"docs": [{"location": "a/", "title": "\ud800", "text": "alpha"}]}`, dcOKQuery),
		args:  dcSearchArgs,
		rc:    0,
		out:   "Search acceptance passed",
	})
}
