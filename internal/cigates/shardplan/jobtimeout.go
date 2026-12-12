package shardplan

import (
	"errors"
	"io"
	"strconv"
	"strings"
)

// JobTimeout is job_go_test_timeout of ci/check_go.sh: the go test -timeout ("<n>s") of a call whose constant is constMin
// minutes, never past the job cap capMin (CHECK_GO_JOB_CAP_MIN) less the seconds since start and a 3 min margin; now is the
// clock in epoch seconds. No cap keeps the constant outside CI and refuses in CI. A refusal is an error whose text is the
// stderr line of the shell. The clock is checked after the minutes, the cap and the start.
func JobTimeout(constMin, capMin, start, now string, inCI bool) (string, error) {
	if !wholeMinutes(constMin) {
		return "", errors.New("check_go.sh: job_go_test_timeout needs a whole number of minutes")
	}
	if capMin == "" && inCI {
		return "", errors.New("check_go.sh: CHECK_GO_JOB_CAP_MIN is not set for a guarded step; the job must carry its own timeout-minutes as that env value, so the go test is not started")
	}
	if capMin != "" && !wholeMinutes(capMin) {
		return "", errors.New("check_go.sh: CHECK_GO_JOB_CAP_MIN must be a whole number of minutes, got '" + capMin + "'")
	}
	if capMin != "" && !allDigits(start) {
		return "", errors.New("check_go.sh: CHECK_GO_JOB_START is not a whole number of seconds ('" + start + "'); the go test is not started")
	}
	nowSecs, err := strconv.ParseInt(now, 10, 64)
	if !allDigits(now) || err != nil {
		return "", errors.New("check_go.sh: the clock now is not a whole number of seconds ('" + now + "'); the go test is not started")
	}
	secs := wholeNumber(constMin) * 60
	if capMin == "" {
		return strconv.FormatInt(secs, 10) + "s", nil
	}
	budget := wholeNumber(capMin)*60 - 180
	remaining := budget - (nowSecs - wholeNumber(start))
	if remaining <= 0 {
		return "", errors.New("check_go.sh: job time budget exhausted before this go test call (its limit is " + constMin + "m): cap " +
			capMin + "m, elapsed " + strconv.FormatInt(budget-remaining, 10) + "s, 3 min kept back; the call is not started")
	}
	return strconv.FormatInt(min(secs, remaining), 10) + "s", nil
}

// AuthRaceTimeoutMin is auth_race_timeout_min of ci/check_go.sh: the per-package go test -timeout of the auth race leg in
// whole minutes, the heaviest race weight row (key<TAB>seconds, whole seconds only) of a package under packages times 1.5,
// rounded up, never under 10. A "dir/..." entry covers dir and every package below it, any other entry its one package. No
// such row refuses with the die message of the shell.
func AuthRaceTimeoutMin(rows io.Reader, packages []string) (int, error) {
	b, err := io.ReadAll(rows)
	if err != nil {
		return 0, err
	}
	var heaviest int64
	for _, line := range strings.Split(string(b), "\n") {
		f := strings.Split(line, "\t")
		if len(f) < 2 || !allDigits(f[1]) {
			continue
		}
		w := wholeNumber(f[1])
		for _, entry := range packages {
			if underAuthEntry(f[0], entry) && w > heaviest {
				heaviest = w
			}
		}
	}
	if heaviest <= 0 {
		return 0, errors.New("auth race: no race weight row under AUTH_PACKAGES in ci/go_race_weights.d; the go test -timeout has no source")
	}
	return max(int((heaviest*3+119)/120), 10), nil
}

// underAuthEntry reports whether the weights key is the package of an AUTH_PACKAGES entry or, for a "dir/..." entry, dir or
// a package below it.
func underAuthEntry(key, entry string) bool {
	entry = strings.TrimPrefix(entry, "./")
	if dir, ok := strings.CutSuffix(entry, "/..."); ok {
		return strings.HasPrefix(key+"/", dir+"/")
	}
	return key == entry
}

// wholeMinutes reports whether s is a minutes value: decimal digits with no leading zero ("0" alone is one) that fit an int64.
func wholeMinutes(s string) bool {
	if !allDigits(s) || (len(s) > 1 && s[0] == '0') {
		return false
	}
	_, err := strconv.ParseInt(s, 10, 64)
	return err == nil
}

// wholeNumber is the value of a string of decimal digits.
func wholeNumber(s string) int64 {
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}
