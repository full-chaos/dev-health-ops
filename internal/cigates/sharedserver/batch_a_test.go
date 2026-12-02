package sharedserver_test

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// batchA lists the packages that moved to one shared server per test binary
// together (batch A of the adoption). A package that drops out of this list
// has to say why, so a TestMain edit cannot quietly turn the mode off.
var batchA = []string{
	"internal/fixturescli",
	"internal/jobs/metrics/remaining",
	"internal/queryapi/analytics",
	"internal/syncdispatchruntime",
	"internal/workerservice",
}

// batchB lists the packages of the second batch of the adoption, under the
// same rule as batchA.
var batchB = []string{
	"internal/chmigrate",
	"internal/jobs/metrics/daily/benchmarking",
	"internal/jobs/metrics/daily/icfinalize",
	"internal/jobs/report",
	"internal/queryapi/workgraph",
	"internal/teamattribution",
	"internal/teamownership",
}

// batchC lists the packages of the third batch of the adoption (small packages,
// one to six start sites each), under the same rule as batchA.
var batchC = []string{
	"internal/aicli",
	"internal/api/audit",
	"internal/api/licensing",
	"internal/api/policy",
	"internal/api/teamsidentity",
	"internal/atlassianteams",
	"internal/goapicli/routing",
	"internal/goapiproof/writeproof",
	"internal/jobrescue",
	"internal/jobs/investment/categorize",
	"internal/jobs/investment/chquery",
	"internal/jobs/investment/chwrite",
	"internal/jobs/metrics/changefailure",
	"internal/jobs/metrics/daily/repouser",
	"internal/jobs/pagerduty",
	"internal/jobs/repair",
	"internal/jobs/system",
	"internal/jobs/workgraph",
	"internal/jobs/workgraph/edges",
	"internal/jobs/workgraph/issuecommitedges",
	"internal/jobs/workgraph/issuepredges",
	"internal/jobs/workgraph/issueprlinks",
	"internal/jobs/workgraph/operationaledges",
	"internal/jobs/workgraph/prcommit",
	"internal/llmorgsettings",
	"internal/metricscli",
	"internal/operationalbackfill",
	"internal/orgactivity/refresh",
	"internal/platform/selfprobe",
	"internal/queryapi/aianalytics",
	"internal/queryapi/busfactor",
	"internal/queryapi/capacityforecast",
	"internal/queryapi/cognitiveload",
	"internal/queryapi/complexitytimeseries",
	"internal/queryapi/datahealth",
	"internal/queryapi/explain",
	"internal/queryapi/featureflags",
	"internal/queryapi/filteroptions",
	"internal/queryapi/hotspots",
	"internal/queryapi/investmentexplain",
	"internal/queryapi/operatingreview",
	"internal/queryapi/producttelemetry",
	"internal/queryapi/quadrant",
	"internal/queryapi/reviewedges",
	"internal/queryapi/rowview",
	"internal/queryapi/sankey",
	"internal/queryapi/scopelabel",
	"internal/queryapi/security",
	"internal/queryapi/testopsrisk",
	"internal/queryapi/testopswindow",
	"internal/queryapi/throughputforecast",
	"internal/queryapiservice",
	"internal/scheduler/fixed",
	"internal/schedulerservice",
	"internal/storage/clickhouse/liverow",
	"internal/storedversion",
	"internal/streamhandlers",
	"internal/syncbudget",
	"internal/synccoverage",
	"internal/teamprovider",
}

// repoScan walks the module's internal tree once for every test of this
// package that needs the real tree; the walk is most of the package's run time.
var (
	repoScanOnce     sync.Once
	repoScanOptedIn  []string
	repoScanFindings []finding
)

func repoScan(t *testing.T) ([]string, []finding) {
	t.Helper()
	repoScanOnce.Do(func() {
		root, err := moduleroot.Root()
		if err != nil {
			t.Fatal(err)
		}
		repoScanOptedIn, repoScanFindings = scan(t, filepath.Join(root, "internal"))
	})
	return repoScanOptedIn, repoScanFindings
}

func TestBatchAPackagesRunOnSharedServers(t *testing.T) {
	optedIn, _ := repoScan(t)
	for _, pkg := range missingFromBatch(optedIn, batchA) {
		t.Errorf("%s: no TestMain calls %s; wrap its run in containers.RunWithSharedServers", pkg, optInCall)
	}
}

func TestBatchBPackagesRunOnSharedServers(t *testing.T) {
	optedIn, _ := repoScan(t)
	for _, pkg := range missingFromBatch(optedIn, batchB) {
		t.Errorf("%s: no TestMain calls %s; wrap its run in containers.RunWithSharedServers", pkg, optInCall)
	}
}

func TestBatchCPackagesRunOnSharedServers(t *testing.T) {
	optedIn, _ := repoScan(t)
	for _, pkg := range missingFromBatch(optedIn, batchC) {
		t.Errorf("%s: no TestMain calls %s; wrap its run in containers.RunWithSharedServers", pkg, optInCall)
	}
}

const activityTable = "FROM pg_stat_activity"

// activityPollsWithoutDatabase returns file:line of every pg_stat_activity
// query in a test file of an opted-in package that never names datname. On a
// shared server that view lists the sessions of every test database, so a
// poll that matches on wait_event or query text alone can be satisfied by a
// session of another test.
func activityPollsWithoutDatabase(t *testing.T, root string, optedIn []string) []string {
	t.Helper()
	var found []string
	for _, dir := range optedIn {
		entries, err := os.ReadDir(filepath.Join(root, dir))
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), "_test.go") {
				continue
			}
			path := filepath.Join(root, dir, entry.Name())
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			lines := strings.Split(string(data), "\n")
			for number, line := range lines {
				if strings.HasPrefix(strings.TrimSpace(line), "//") || !strings.Contains(line, activityTable) {
					continue
				}
				statement := line
				for next := number + 1; next < len(lines) && next < number+16; next++ {
					statement += "\n" + lines[next]
					if strings.Contains(lines[next], "`") {
						break
					}
				}
				if !strings.Contains(statement, "datname") {
					rel, _ := filepath.Rel(root, path)
					found = append(found, filepath.ToSlash(rel)+":"+strconv.Itoa(number+1))
				}
			}
		}
	}
	return found
}

func TestSharedServerPackagesPollActivityByDatabase(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	optedIn, _ := repoScan(t)
	dirs := make([]string, 0, len(optedIn))
	for _, dir := range optedIn {
		if dir != "cigates/sharedserver" {
			dirs = append(dirs, filepath.Join("internal", dir))
		}
	}
	for _, where := range activityPollsWithoutDatabase(t, root, dirs) {
		t.Errorf("%s: pg_stat_activity query without datname in a package that runs on a shared server; "+
			"add `AND datname = current_database()` or use containers.StartPostgresIsolated in this file", where)
	}
}

func TestActivityGuardFlagsPlantedPoll(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "internal", "opted")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	body := "package opted\n" +
		"var bad = `\n\tSELECT count(*) FROM pg_stat_activity\n\tWHERE wait_event_type = 'Lock'`\n" +
		"var good = `\n\tSELECT count(*) FROM pg_stat_activity\n\tWHERE datname = current_database()`\n" +
		"// SELECT count(*) FROM pg_stat_activity in a comment\n"
	if err := os.WriteFile(filepath.Join(dir, "poll_test.go"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	got := activityPollsWithoutDatabase(t, root, []string{"internal/opted"})
	if strings.Join(got, ",") != "internal/opted/poll_test.go:3" {
		t.Errorf("planted poll findings = %v, want [internal/opted/poll_test.go:3]", got)
	}
}
