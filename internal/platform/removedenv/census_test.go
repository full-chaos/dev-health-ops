package removedenv

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// The removed switch has one reader, ObserveOrgsOwned. This census holds every other non-test Go file clear of the
// key and of the names its readers had. The OrganizationWriteGrant names are not in it: they name the grant of
// AUTH_ORG_WRITES_OWNED (CHAOS-14763), a switch of its own, and authschema's tests pin that grant's columns.
var removedNames = regexp.MustCompile(`AUTH_ORGS_OWNED|\bOrgsOwned|\bOwnsOrgs|\bownsOrgs|\bOrgsOn\b|\bOrgsEnv|\bEnvOrgsOwned|\borgsOwned`)

// prefilter keeps the regular expression off the thousands of files that hold none of the stems.
var prefilter = [][]byte{[]byte("ORGS_OWNED"), []byte("rgsOwned"), []byte("OwnsOrgs"), []byte("ownsOrgs"), []byte("OrgsOn"), []byte("OrgsEnv")}

func mayName(body []byte) bool {
	for _, stem := range prefilter {
		if bytes.Contains(body, stem) {
			return true
		}
	}
	return false
}

func TestNoOtherFileReadsTheRemovedOrgsOwnedKey(t *testing.T) {
	_, here, _, _ := moduleroot.Caller(0)
	root := filepath.Join(filepath.Dir(here), "..", "..", "..")
	own := filepath.Join(filepath.Dir(here), "removedenv.go")
	var found []string
	for _, top := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, top), func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") || path == own {
				return nil
			}
			body, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			if !mayName(body) {
				return nil
			}
			if match := removedNames.Find(body); match != nil {
				rel, _ := filepath.Rel(root, path)
				found = append(found, rel+" "+string(match))
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(found) > 0 {
		t.Fatalf("%d file(s) still name the removed switch or its grant:\n%s", len(found), strings.Join(found, "\n"))
	}
}
