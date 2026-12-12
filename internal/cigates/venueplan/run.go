package venueplan

import (
	"fmt"
	"io"
	"slices"
	"strconv"
)

const usage = "usage: venueplan plan --weights PATH COUNT | venueplan slice --weights PATH SHARD COUNT (rows \"<package dir>\\t<test>\" on stdin) | venueplan registry|rows|triggers --root DIR | venueplan skips --json LOG --ledger FILE NAME... | venueplan known-summary (KNOWN lines on stdin)"

// registryVerbs are the verbs over the venue-oracles registry of the tree at --root.
var registryVerbs = map[string]func(root string, stdout, stderr io.Writer) int{
	"registry": CheckRegistry,
	"rows":     WriteRegistryRows,
	"triggers": WriteTriggerRows,
}

// Run is the venueplan command: "plan" prints the whole plan of COUNT legs, "slice" the rows of leg SHARD of COUNT (the
// rows come on stdin); "registry" checks the venue-oracles registry against the tree, "rows" prints its rows and
// "triggers" its trigger rows; "skips" judges the skips of venue oracle tests in a go test -json log and "known-summary"
// sums the KNOWN lines on stdin. It returns the exit code: 0 done, 1 a refusal or the rows could not be read or
// written, 2 a usage error.
func Run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	switch firstArg(args) {
	case "skips":
		return runSkips(args[1:], stdout, stderr)
	case "known-summary":
		if len(args) != 1 {
			fmt.Fprintln(stderr, usage)
			return 2
		}
		in, err := io.ReadAll(stdin)
		if err != nil {
			fmt.Fprintf(stderr, "ERROR: venueplan: cannot read the KNOWN lines: %v\n", err)
			return 1
		}
		fmt.Fprintln(stdout, KnownSummary(string(in)))
		return 0
	}
	if verb := registryVerbs[firstArg(args)]; verb != nil {
		if len(args) != 3 || args[1] != "--root" || args[2] == "" {
			fmt.Fprintln(stderr, usage)
			return 2
		}
		return verb(args[2], stdout, stderr)
	}
	if len(args) < 3 || args[1] != "--weights" {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	verb, weightsPath, pos := args[0], args[2], args[3:]
	shard, count := 0, 0
	switch {
	case verb == "plan" && len(pos) == 1:
		// The shell verb refused "", a non-digit and "0", so "00" plans every row on leg 1 and no leg.
		n, ok := digits(pos[0])
		if !ok || pos[0] == "0" {
			fmt.Fprintf(stderr, "ERROR: venue-oracle-plan COUNT must be a positive integer, got '%s'\n", pos[0])
			return 2
		}
		count = n
	case verb == "slice" && len(pos) == 2:
		k, ok := digits(pos[0])
		if !ok {
			fmt.Fprintf(stderr, "ERROR: venue-oracles SHARD must be a positive integer, got '%s'\n", pos[0])
			return 2
		}
		n, ok := digits(pos[1])
		if !ok {
			fmt.Fprintf(stderr, "ERROR: venue-oracles COUNT must be a positive integer, got '%s'\n", pos[1])
			return 2
		}
		if k < 1 || k > n {
			fmt.Fprintf(stderr, "ERROR: venue-oracles shard %d is outside 1..%d\n", k, n)
			return 2
		}
		shard, count = k, n
	default:
		fmt.Fprintln(stderr, usage)
		return 2
	}
	rows, err := ReadRows(stdin)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: venueplan: cannot read the rows: %v\n", err)
		return 1
	}
	weights, warnings := ReadWeights(weightsPath)
	for _, w := range warnings {
		fmt.Fprintln(stderr, w)
	}
	p := Assign(rows, weights, count)
	if verb == "plan" {
		err = p.WritePlan(stdout)
	} else {
		err = p.WriteSlice(stdout, shard)
	}
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: venueplan: %v\n", err)
		return 1
	}
	return 0
}

// runSkips is "skips --json LOG --ledger FILE NAME...": KNOWN lines on stdout, ERROR lines on stderr, 1 when any skip
// is refused.
func runSkips(args []string, stdout, stderr io.Writer) int {
	if len(args) < 5 || args[0] != "--json" || args[2] != "--ledger" || slices.Contains(args[4:], "") {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	known, refusals := Skips(args[1], args[3], args[4:])
	for _, line := range known {
		fmt.Fprintln(stdout, line)
	}
	for _, line := range refusals {
		fmt.Fprintln(stderr, line)
	}
	if len(refusals) != 0 {
		return 1
	}
	return 0
}

// digits reads a non-empty run of ASCII digits, the bash verbs' own check.
func digits(s string) (int, bool) {
	for _, c := range s {
		if c < '0' || c > '9' {
			return 0, false
		}
	}
	n, err := strconv.Atoi(s)
	return n, err == nil
}

func firstArg(args []string) string {
	if len(args) == 0 {
		return ""
	}
	return args[0]
}
