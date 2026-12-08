package audit_test

import (
	"strings"
	"testing"
)

func passwordTries(kinds ...string) []drillPasswordOutcome {
	out := make([]drillPasswordOutcome, len(drillPasswordTryNames))
	for i, name := range drillPasswordTryNames {
		out[i] = drillPasswordOutcome{Name: name}
		if i < len(kinds) {
			out[i].Kind = kinds[i]
		}
	}
	return out
}

const (
	pwOK  = drillKindSuccess
	pwBad = drillKindInvalid
	pwNA  = drillKindPasswordUnavailable
)

// Fenced: every try (the old and the new password of the auth-service user) is refused as password_unavailable.
func TestPasswordAttemptsFencedRequiresEveryTryRefusedAsPasswordUnavailable(t *testing.T) {
	for _, expect := range []string{"T", "F"} {
		if err := checkPasswordAttempts(expect, true, passwordTries(pwNA, pwNA)); err != nil {
			t.Fatalf("expect %s: %v", expect, err)
		}
	}
}

// invalid_credentials means a hash is still on the row: not a pass.
func TestPasswordAttemptsFencedRefusesInvalidCredentialsAsNotAPass(t *testing.T) {
	for _, i := range []int{0, 1} {
		kinds := []string{pwNA, pwNA}
		kinds[i] = pwBad
		if err := checkPasswordAttempts("T", true, passwordTries(kinds...)); err == nil || !strings.Contains(err.Error(), drillPasswordTryNames[i]) {
			t.Errorf("try %s: err = %v, want it to name the try", drillPasswordTryNames[i], err)
		}
	}
	if err := checkPasswordAttempts("T", true, passwordTries("store_error", pwNA)); err == nil {
		t.Error("a store error passed")
	}
}

// The new password is refused too (reset required): an accepted new password on a fenced copy fails.
func TestPasswordAttemptsFencedRefusesTheNewPasswordAcceptedToo(t *testing.T) {
	for _, i := range []int{1} {
		kinds := []string{pwNA, pwNA}
		kinds[i] = pwOK
		if err := checkPasswordAttempts("T", true, passwordTries(kinds...)); err == nil {
			t.Errorf("try %s accepted on a fenced copy: no error", drillPasswordTryNames[i])
		}
	}
}

// The unfenced PITR copy is the measured gap: the old password accepted, the new refused.
func TestPasswordAttemptsUnfencedMustAcceptTheOldPasswordTheGap(t *testing.T) {
	if err := checkPasswordAttempts("T", false, passwordTries(pwOK, pwBad)); err != nil {
		t.Fatalf("the gap: %v", err)
	}
	for name, kinds := range map[string][]string{
		"old refused":   {pwBad, pwBad},
		"none accepted": {pwBad, pwBad},
		"unavailable":   {pwNA, pwNA},
	} {
		err := checkPasswordAttempts("T", false, passwordTries(kinds...))
		if err == nil || !strings.Contains(err.Error(), "gap") {
			t.Errorf("%s: err = %v, want it to say the gap was not reproduced", name, err)
		}
	}
}

func TestPasswordAttemptsUnfencedMustRefuseTheNewPassword(t *testing.T) {
	for _, i := range []int{1} {
		kinds := []string{pwOK, pwBad}
		kinds[i] = pwOK
		if err := checkPasswordAttempts("T", false, passwordTries(kinds...)); err == nil {
			t.Errorf("new password %s accepted on the unfenced PITR copy: no error", drillPasswordTryNames[i])
		}
	}
}

// The end-of-WAL copy holds the new hash: new accepted, old refused.
func TestPasswordAttemptsEndOfWALAcceptsNewRefusesOld(t *testing.T) {
	if err := checkPasswordAttempts("F", false, passwordTries(pwBad, pwOK)); err != nil {
		t.Fatalf("end of WAL: %v", err)
	}
	for name, kinds := range map[string][]string{
		"old accepted": {pwOK, pwOK},
		"new refused":  {pwBad, pwBad},
		"unavailable":  {pwNA, pwNA},
	} {
		if err := checkPasswordAttempts("F", false, passwordTries(kinds...)); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestPasswordAttemptsRejectsAWrongTrySetOrOrder(t *testing.T) {
	good := passwordTries(pwOK, pwBad)
	swapped := append([]drillPasswordOutcome(nil), good...)
	swapped[0], swapped[1] = swapped[1], swapped[0]
	renamed := append([]drillPasswordOutcome(nil), good...)
	renamed[1].Name = "x"
	for name, bad := range map[string][]drillPasswordOutcome{"none": nil, "one": good[:1], "five": append(append([]drillPasswordOutcome(nil), good...), good[0]), "swapped": swapped, "renamed": renamed} {
		if err := checkPasswordAttempts("T", false, bad); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

// Messages carry labels and kinds, never a password or a hash.
func TestPasswordAttemptMessagesNameLabelsNeverValues(t *testing.T) {
	tries := passwordTries(pwOK, pwBad)
	tries[0].Kind = "$2b$12$secretlookingvalue"
	err := checkPasswordAttempts("T", true, tries)
	if err == nil {
		t.Fatal("no error")
	}
	if !strings.Contains(err.Error(), drillPasswordTryNames[0]) {
		t.Errorf("the message does not name the try: %v", err)
	}
	if strings.Contains(err.Error(), "secretlookingvalue") {
		t.Errorf("the message carries a value: %v", err)
	}
}

// The expect tag is T or F only (CHAOS-12338): any other tag, the empty one included, is refused before the attempts are
// read, even with tries that would pass as a T copy, and the message never prints the tag.
func TestPasswordAttemptsRefuseAnExpectTagThatIsNotTOrF(t *testing.T) {
	for _, expect := range []string{"Q", "", "t", " T", "TF"} {
		for _, fenced := range []bool{false, true} {
			for _, kinds := range [][]string{{pwOK, pwBad}, {pwNA, pwNA}} {
				err := checkPasswordAttempts(expect, fenced, passwordTries(kinds...))
				if err == nil {
					t.Fatalf("expect %q fenced=%v kinds %v: accepted", expect, fenced, kinds)
				}
				if err.Error() != "the expect tag is not T or F" {
					t.Fatalf("expect %q: message %q, want the fixed text that never prints the tag", expect, err)
				}
			}
		}
	}
}
