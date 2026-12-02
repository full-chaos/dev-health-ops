package workerservice

import (
	"errors"
	"strings"
	"testing"
)

// Every value is made up and low entropy.
func TestLegCredentialValuesCoverTheRightTrimmedSpelling(t *testing.T) {
	t.Logf("cell: TestLegCredentialValuesCoverTheRightTrimmedSpelling")
	for name, stored := range map[string]struct{ token, email, echoed string }{
		"token with a line feed": {token: "synthetic-token-abc\n", email: "sync@example.test", echoed: "synthetic-token-abc"},
		"token with spaces":      {token: "synthetic-token-abc  ", email: "sync@example.test", echoed: "synthetic-token-abc"},
		"email with a tab":       {token: "synthetic-token-abc", email: "sync@example.test\t", echoed: "sync@example.test"},
	} {
		err := redactLegError(errors.New("gateway rejected "+stored.echoed+" for the site"), legCredentialValues(stored.token, stored.email)...)
		if strings.Contains(err.Error(), stored.echoed) {
			t.Errorf("%s: the right-trimmed credential leaked: %q", name, err.Error())
		}
	}
}
