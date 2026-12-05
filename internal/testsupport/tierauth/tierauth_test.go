package tierauth

import "testing"

func TestSortedIsAscendingOnly(t *testing.T) {
	for _, c := range []struct {
		seqs []int64
		want bool
	}{{nil, true}, {[]int64{1, 2, 2, 3}, true}, {[]int64{2, 1}, false}} {
		if got := Sorted(c.seqs); got != c.want {
			t.Errorf("Sorted(%v) = %v, want %v", c.seqs, got, c.want)
		}
	}
}
