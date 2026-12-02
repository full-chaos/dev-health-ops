package goapiproof

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestGoServedLedgerCheckAncestryNamesEveryNonAncestor(t *testing.T) {
	good := strings.Repeat("a", 40)
	bad := strings.Repeat("b", 40)
	broken := strings.Repeat("c", 40)
	raw := `{"deletion_error_message":"{operation} moved","entries":[` +
		entryJSONForAncestry("opA", good) + `,` + entryJSONForAncestry("opB", bad) + `,` + entryJSONForAncestry("opC", broken) + `]}`
	ledger, err := ParseGoServedLedger([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	failures := ledger.CheckAncestry(func(sha string) (bool, error) {
		switch sha {
		case good:
			return true, nil
		case bad:
			return false, nil
		}
		return false, errors.New("unknown object")
	})
	if len(failures) != 2 {
		t.Fatalf("want 2 failures (opB not an ancestor, opC unknown), got %v", failures)
	}
	if len(ledger.CheckAncestry(func(string) (bool, error) { return true, nil })) != 0 {
		t.Fatal("an all-ancestor ledger reported a failure")
	}
}

func entryJSONForAncestry(op, sha string) string {
	return `{"operation":"` + op + `","two_plane_ops_sha":"` + sha + `","guards":[{"file":"internal/goapiproof/goonly_test.go","test":"TestX"}]}`
}

func TestEveryLedgerTwoPlaneSHAIsAnAncestorOfTheBuild(t *testing.T) {
	root := repoRootFromTest(t)
	if _, err := os.Stat(filepath.Join(root, ".git")); err != nil {
		t.Skip("no git history beside the source tree")
	}
	for _, failure := range defaultLedgerForTest(t).CheckAncestry(func(sha string) (bool, error) {
		cmd := exec.Command("git", "-C", root, "merge-base", "--is-ancestor", sha, "HEAD")
		err := cmd.Run()
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ExitCode() == 1 {
			return false, nil
		}
		return err == nil, err
	}) {
		t.Error(failure)
	}
}
