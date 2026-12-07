package aclguard_test

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// The projection reader's one grant (CHAOS-11199, CHAOS-10897): column SELECT on exactly these columns of
// auth.credential_projection, for the worker login that runs the acr and the External Push reconcile. A widened, narrowed or reordered list fails here first.
func TestTheProjectionReaderGrantIsPinnedToTheReadColumns(t *testing.T) {
	want := []string{"domain_owner", "organization_id", "external_reference", "revision", "status", "expires_at", "scopes", "source_id"}
	reads := authschema.ProjectionReaderReads()
	if len(reads) != 1 || reads[0].Table != "credential_projection" || !slices.Equal(reads[0].Columns, want) {
		t.Fatalf("ProjectionReaderReads = %+v, want credential_projection %v", reads, want)
	}
}

// Among the auth schema grant sources only the runtime posture and the projection reader declaration name
// credential_projection; the reader pass grants only column SELECT and revokes only inside the reader's own statements.
func TestOnlyTheKnownPassesGrantOnCredentialProjection(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "internal", "storage", "postgres", "authschema")
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no authschema sources (err=%v)", err)
	}
	var naming []string
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(raw), `"credential_projection"`) {
			naming = append(naming, filepath.Base(f))
		}
		if filepath.Base(f) == "session_readers.go" {
			for _, word := range sessionReaderGrantWords(string(raw)) {
				t.Errorf("session_readers.go grants %s", word)
			}
		}
	}
	if !slices.Equal(naming, []string{"grants.go", "publicreads.go"}) {
		t.Fatalf("authschema sources naming credential_projection: %v, want grants.go and publicreads.go", naming)
	}
}

// sessionReaderGrantWords names each privilege a GRANT in the session reader source gives other than SELECT and USAGE,
// every privilege of a comma list. "REVOKE GRANT OPTION FOR <privilege>" takes a grant option away, so it is a revoke
// and is not named; a GRANT OPTION without the REVOKE, and WITH GRANT OPTION, are named OPTION.
func sessionReaderGrantWords(src string) []string {
	var words []string
	grant := regexp.MustCompile(`\bWITH\s+GRANT\s+OPTION\b|\b(REVOKE\s+)?GRANT\s+(OPTION\s+FOR\s+)?(?:([^\n;"\x60]*?)\s+(?:ON|TO)\b|(\w+))`)
	columns := regexp.MustCompile(`\([^)]*\)`)
	for _, m := range grant.FindAllStringSubmatch(src, -1) {
		switch {
		case strings.HasPrefix(m[0], "WITH"):
			words = append(words, "OPTION")
			continue
		case m[2] != "" && m[1] != "":
			continue
		case m[2] != "":
			words = append(words, "OPTION")
			continue
		}
		list := m[3]
		if list == "" {
			list = m[4]
		}
		for _, part := range strings.Split(columns.ReplaceAllString(list, ""), ",") {
			fields := strings.Fields(part)
			if len(fields) > 0 && fields[0] != "SELECT" && fields[0] != "USAGE" {
				words = append(words, fields[0])
			}
		}
	}
	return words
}

// The census over planted text: a revoke of the grant option passes, a real GRANT of another privilege beside it and a
// GRANT OPTION without the REVOKE are named, so the census cannot go blind to a grant hidden next to the revoke.
func TestSessionReaderGrantCensusTellsARevokeOfTheGrantOptionFromAGrant(t *testing.T) {
	planted := strings.Join([]string{
		"REVOKE ALL ON SCHEMA %s FROM %s",
		"REVOKE GRANT OPTION FOR USAGE ON SCHEMA %s FROM %s",
		"GRANT USAGE ON SCHEMA %s TO %s",
		"GRANT SELECT (%s) ON %s.%s TO %s",
		"GRANT INSERT ON %s.%s TO %s",
		"GRANT OPTION FOR USAGE ON SCHEMA %s TO %s",
	}, "\n")
	if got, want := sessionReaderGrantWords(planted), []string{"INSERT", "OPTION"}; !slices.Equal(got, want) {
		t.Fatalf("sessionReaderGrantWords = %v, want %v", got, want)
	}
	if got := sessionReaderGrantWords("REVOKE GRANT OPTION FOR USAGE ON SCHEMA %s FROM %s"); len(got) != 0 {
		t.Fatalf("a revoke of the grant option alone is named: %v", got)
	}
}

// Every privilege of a comma list is named, a GRANT OPTION given by WITH GRANT OPTION is named OPTION, and a revoke of
// the grant option stays allowed.
func TestSessionReaderGrantCensusNamesEveryPrivilegeInTheList(t *testing.T) {
	for _, c := range []struct {
		src  string
		want []string
	}{
		{"GRANT SELECT (principal_id), UPDATE (principal_id) ON auth.workloads TO go_api", []string{"UPDATE"}},
		{"GRANT SELECT, INSERT ON auth.workloads TO go_api", []string{"INSERT"}},
		{"GRANT USAGE ON SCHEMA auth TO go_api WITH GRANT OPTION", []string{"OPTION"}},
		{"REVOKE GRANT OPTION FOR USAGE ON SCHEMA auth FROM go_api", nil},
	} {
		if got := sessionReaderGrantWords(c.src); !slices.Equal(got, c.want) {
			t.Errorf("sessionReaderGrantWords(%q) = %v, want %v", c.src, got, c.want)
		}
	}
}
