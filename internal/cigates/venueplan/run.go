package venueplan

import (
	"fmt"
	"io"
	"strconv"
)

const usage = "usage: venueplan plan --weights PATH COUNT | venueplan slice --weights PATH SHARD COUNT (rows \"<package dir>\\t<test>\" on stdin)"

// Run is the venueplan command: "plan" prints the whole plan of COUNT legs, "slice" the rows of leg SHARD of COUNT. The
// rows come on stdin. It returns the exit code: 0 done, 1 the rows could not be read or written, 2 a usage error.
func Run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) < 3 || args[1] != "--weights" {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	verb, weightsPath, pos := args[0], args[2], args[3:]
	shard, count := 0, 0
	switch {
	case verb == "plan" && len(pos) == 1:
		n, ok := positive(pos[0])
		if !ok {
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

func positive(s string) (int, bool) {
	n, ok := digits(s)
	return n, ok && n > 0
}
