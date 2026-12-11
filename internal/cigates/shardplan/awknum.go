package shardplan

import (
	"math"
	"strconv"
)

// isSpace is awk's [[:space:]] in the C locale.
func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\v' || c == '\f' || c == '\r'
}

// numPrefix is the end of the decimal number that starts at i in s (sign, digits, point, exponent), or i when none does.
func numPrefix(s string, i int) int {
	j := i
	if j < len(s) && (s[j] == '+' || s[j] == '-') {
		j++
	}
	digits := 0
	for j < len(s) && s[j] >= '0' && s[j] <= '9' {
		j++
		digits++
	}
	if j < len(s) && s[j] == '.' {
		j++
		for j < len(s) && s[j] >= '0' && s[j] <= '9' {
			j++
			digits++
		}
	}
	if digits == 0 {
		return i
	}
	if j < len(s) && (s[j] == 'e' || s[j] == 'E') {
		k := j + 1
		if k < len(s) && (s[k] == '+' || s[k] == '-') {
			k++
		}
		start := k
		for k < len(s) && s[k] >= '0' && s[k] <= '9' {
			k++
		}
		if k > start {
			j = k
		}
	}
	return j
}

// Num is awk's value of s as a number: the longest decimal prefix after leading white space, 0 when there is none.
// Hexadecimal, inf and nan are not numbers here (awks differ on them; no table holds one).
func Num(s string) float64 {
	i := 0
	for i < len(s) && isSpace(s[i]) {
		i++
	}
	end := numPrefix(s, i)
	if end == i {
		return 0
	}
	f, _ := strconv.ParseFloat(s[i:end], 64)
	return f
}

// looksNumeric reports whether awk reads s (a -v value) as a number: a decimal number with only white space around it.
func looksNumeric(s string) bool {
	i := 0
	for i < len(s) && isSpace(s[i]) {
		i++
	}
	end := numPrefix(s, i)
	if end == i {
		return false
	}
	for end < len(s) && isSpace(s[end]) {
		end++
	}
	return end == len(s)
}

// truth is awk's truth of a -v value: a number that is not 0, or a string that is not empty.
func truth(s string) bool {
	if looksNumeric(s) {
		return Num(s) != 0
	}
	return s != ""
}

// NumString is awk's text of a number: an integer value as an integer, any other as CONVFMT %.6g.
func NumString(f float64) string {
	if f == math.Trunc(f) && math.Abs(f) < 1e18 {
		return strconv.FormatInt(int64(f), 10)
	}
	return strconv.FormatFloat(f, 'g', 6, 64)
}
