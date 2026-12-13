package venueplan

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"regexp"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

// The regexps of the jq program venue_oracle_skips of ci/check_go.sh ran; nonFinite is a NaN or Infinity literal, which
// jq reads as a number and encoding/json refuses.
var (
	knownMessage = regexp.MustCompile(`^ +[^ ]+\.go:[0-9]+: KNOWN-DIVERGENCE `)
	knownTicket  = regexp.MustCompile(`^ +[^ ]+\.go:[0-9]+: KNOWN-DIVERGENCE (CHAOS-[0-9]+)`)
	pythonAnswer = regexp.MustCompile(` python=([^ :\n]+)`)
	goAnswer     = regexp.MustCompile(` go=([^ :\n]+)`)
	nonFinite    = regexp.MustCompile(`(?i)^[+-]?(nan|inf|infinity)$`)
)

// event is one go test -json event: its Test, Action and Output as jq saw them.
type event struct {
	test, action, output string
	outputIsString       bool
}

// readEvents keeps every line of log that is a JSON object (jq's fromjson? | objects), after one leading UTF-8 BOM,
// which jq skips. bad is true when an object has a Test that jq's startswith refused (neither a string, null nor
// false), or when a line is an object only with a NaN or Infinity literal: the whole log is then unreadable.
func readEvents(log []byte) (events []event, bad bool) {
	for _, line := range bytes.Split(log, []byte("\n")) {
		var fields map[string]json.RawMessage
		line = bytes.TrimPrefix(line, []byte("\xef\xbb\xbf"))
		if trimmed := bytes.TrimLeft(line, " \t\r\n"); len(trimmed) == 0 || trimmed[0] != '{' {
			continue
		}
		if json.Unmarshal(line, &fields) != nil {
			bad = bad || objectWithNonFinite(line)
			continue
		}
		var e event
		if raw, ok := fields["Test"]; ok && string(raw) != "null" && string(raw) != "false" {
			if json.Unmarshal(raw, &e.test) != nil {
				bad = true
			}
		}
		_ = json.Unmarshal(fields["Action"], &e.action)
		if raw, ok := fields["Output"]; ok {
			e.outputIsString = json.Unmarshal(raw, &e.output) == nil && raw[0] == '"'
		}
		events = append(events, e)
	}
	return events, bad
}

// objectWithNonFinite reports whether line is a JSON object once each NaN or Infinity literal outside its strings is 0.
func objectWithNonFinite(line []byte) bool {
	var out []byte
	found, inString, escaped := false, false, false
	for i := 0; i < len(line); i++ {
		c := line[i]
		if inString {
			inString = escaped || c != '"'
			escaped = !escaped && c == '\\'
			out = append(out, c)
			continue
		}
		j := i
		for j < len(line) && isLiteralByte(line[j]) {
			j++
		}
		switch {
		case j == i:
			inString = c == '"'
			out = append(out, c)
		case nonFinite.Match(line[i:j]):
			out = append(out, '0')
			found = true
			i = j - 1
		default:
			out = append(out, line[i:j]...)
			i = j - 1
		}
	}
	var fields map[string]json.RawMessage
	return found && json.Unmarshal(out, &fields) == nil
}

func isLiteralByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '+' || c == '-' || c == '.'
}

// skipRow is jq's @tsv row of one skipped test, split again by the shell's IFS=$'\t' read: test, ticket, python, go.
// A tab is IFS white space, so an empty field moves the next one left.
func skipRow(fields ...string) [4]string {
	var row [4]string
	n := 0
	for _, f := range fields {
		if f = tsvEscape(f); f != "" {
			row[n] = f
			n++
		}
	}
	return row
}

func tsvEscape(s string) string {
	return strings.NewReplacer("\\", "\\\\", "\t", "\\t", "\n", "\\n", "\r", "\\r", "\x00", "\\0").Replace(s)
}

// awkValue is the value awk -v gives an @tsv field: its escapes undone.
func awkValue(s string) string {
	return strings.NewReplacer("\\\\", "\\", "\\t", "\t", "\\n", "\n", "\\r", "\r", "\\0", "\x00").Replace(s)
}

// isWord is a word character of jq's regex engine (Oniguruma, UTF-8): the \b after CHAOS-<n> needs a non-word next.
func isWord(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsMark(r) || unicode.In(r, unicode.Nd, unicode.Nl, unicode.Pc, unicode.Other_Alphabetic) ||
		r == 0x200c || r == 0x200d
}

func ticketOf(line string) string {
	m := knownTicket.FindStringSubmatchIndex(line)
	if m == nil {
		return ""
	}
	if r, size := utf8.DecodeRuneInString(line[m[1]:]); size > 0 && isWord(r) {
		return ""
	}
	return line[m[2]:m[3]]
}

func answerOf(re *regexp.Regexp, line string) string {
	if m := re.FindStringSubmatch(line); m != nil {
		return m[1]
	}
	return ""
}

// skipRows is the jq program venue_oracle_skips ran for one NAME: a row per skipped test of NAME or a subtest of it, in
// sorted order, from the first output line of that test that carries the known-divergence message. ok is false where
// jq failed (a Test it could not compare, an Output it could not match).
func skipRows(events []event, name string) (rows [][4]string, ok bool) {
	var named []event
	skipped := map[string]bool{}
	for _, e := range events {
		if e.test == name || strings.HasPrefix(e.test, name+"/") {
			named = append(named, e)
			if e.action == "skip" {
				skipped[e.test] = true
			}
		}
	}
	tests := make([]string, 0, len(skipped))
	for test := range skipped {
		tests = append(tests, test)
	}
	sort.Strings(tests)
	for _, test := range tests {
		line, found := "", false
		for _, e := range named {
			if e.action != "output" || e.test != test {
				continue
			}
			if !e.outputIsString {
				return nil, false
			}
			if !found && knownMessage.MatchString(e.output) {
				line, found = e.output, true
			}
		}
		rows = append(rows, skipRow(test, ticketOf(line), answerOf(pythonAnswer, line), answerOf(goAnswer, line)))
	}
	return rows, true
}

// ledgerHolds is the awk match venue_oracle_skips ran: a row that is not a # line with the ticket, the test and a
// non-empty row.
func ledgerHolds(ledger []byte, ticket, top, row string) bool {
	if row == "" {
		return false
	}
	for _, line := range strings.Split(strings.TrimSuffix(string(ledger), "\n"), "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		f := append(strings.Split(line, "\t"), "", "")
		if awkCompare(f[0], ticket) == 0 && awkCompare(f[1], top) == 0 && awkCompare(f[2], row) == 0 {
			return true
		}
	}
	return false
}

// Skips judges every skip each venue oracle test NAME (or one of its subtests) reported in the go test -json log at
// logPath, as venue_oracle_skips of ci/check_go.sh did. A skip passes only as a known divergence of product rule 1:
// its message starts "KNOWN-DIVERGENCE CHAOS-<n>", carries python=<answer> and go=<answer>, and the ledger (ticket,
// test, row, reason) holds that ticket, test and row. It returns one "KNOWN" line per passing skip and one ERROR line
// per refused skip, each without its newline.
func Skips(logPath, ledgerPath string, names []string) (known, refusals []string) {
	log, logErr := os.ReadFile(logPath)
	events, bad := readEvents(log)
	var ledger []byte
	ledgerOpen, ledgerRead := false, false
	for _, name := range names {
		rows, ok := skipRows(events, name)
		if logErr != nil || bad || !ok {
			refusals = append(refusals, fmt.Sprintf("ERROR: venue oracle %s: cannot read the skips of %s", name, logPath))
			continue
		}
		for _, r := range rows {
			test, ticket, py, goAns := r[0], r[1], r[2], r[3]
			switch {
			case ticket == "":
				refusals = append(refusals, fmt.Sprintf("ERROR: venue oracle %s reported SKIP without a KNOWN-DIVERGENCE CHAOS-<n> message -- a discovered venue oracle test must never skip under this verb; no real comparison ran", test))
				continue
			case py == "" || goAns == "":
				refusals = append(refusals, fmt.Sprintf("ERROR: venue oracle %s reported a KNOWN-DIVERGENCE %s skip without python=<answer> go=<answer>: no proof that both planes ran", test, ticket))
				continue
			}
			if !ledgerRead {
				ledgerRead = true
				if f, err := os.Open(ledgerPath); err == nil {
					ledgerOpen = true
					ledger, err = io.ReadAll(f)
					if err != nil {
						ledger = nil
					}
					_ = f.Close()
				}
			}
			if !ledgerOpen {
				refusals = append(refusals, fmt.Sprintf("ERROR: venue oracle %s reported a KNOWN-DIVERGENCE %s skip, but the ledger %s is missing or unreadable", test, ticket, ledgerPath))
				continue
			}
			top, row, _ := strings.Cut(test, "/")
			if !ledgerHolds(ledger, awkValue(ticket), awkValue(top), awkValue(row)) {
				refusals = append(refusals, fmt.Sprintf("ERROR: venue oracle %s reported a KNOWN-DIVERGENCE %s skip that the ledger %s does not hold (ticket, test, row)", test, ticket, ledgerPath))
				continue
			}
			known = append(known, fmt.Sprintf("KNOWN %s %s python=%s go=%s", ticket, test, py, goAns))
		}
	}
	return known, refusals
}

// KnownSummary is what venue_oracle_known_summary of ci/check_go.sh printed with awk, sort and paste over its input:
// how many "KNOWN" lines (by awk's first field) and their tickets (second field), sorted and unique.
func KnownSummary(text string) string {
	count, seen := 0, map[string]bool{}
	for _, line := range strings.Split(text, "\n") {
		f := strings.FieldsFunc(line, func(r rune) bool { return r == ' ' || r == '\t' })
		if len(f) == 0 || f[0] != "KNOWN" {
			continue
		}
		count++
		if len(f) > 1 {
			seen[f[1]] = true
		} else {
			seen[""] = true
		}
	}
	tickets := make([]string, 0, len(seen))
	for t := range seen {
		tickets = append(tickets, t)
	}
	sort.Strings(tickets)
	list := strings.Join(tickets, " ")
	if list == "" {
		list = "none"
	}
	return fmt.Sprintf("KNOWN-DIVERGENCE skips: %d (tickets %s)", count, list)
}
