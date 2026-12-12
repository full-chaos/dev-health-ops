package shardplan

// G2Receipt is the receipt file of one test leg: the leg name and the text of the file.
type G2Receipt struct {
	Leg  string
	Text string
}

// G2Compare compares the G2 receipts of the test legs of one run (CHAOS-15424).
func G2Compare(want []string, receipts []G2Receipt) Result {
	return Result{Stderr: "shardplan g2-compare: not written\n", Code: 2}
}
