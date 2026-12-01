package providersync

import (
	"archive/zip"
	"bytes"
	"testing"
	"time"
)

// CHAOS-14084: a suite row carries the path of the report file it was read from, so two suites of one artifact tell apart.
func TestGitHubTestsSuiteRowCarriesItsReportMemberPath(t *testing.T) {
	var buffer bytes.Buffer
	writer := zip.NewWriter(&buffer)
	for _, member := range []struct{ path, suite string }{{"results/unit/junit.xml", "alpha"}, {"results/e2e/junit.xml", "beta"}} {
		file, err := writer.Create(member.path)
		if err != nil {
			t.Fatal(err)
		}
		report := "<testsuite name=\"" + member.suite + "\" tests=\"1\"><testcase name=\"case\"/></testsuite>"
		if _, err := file.Write([]byte(report)); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	rows, err := parseGitHubTestsArchive(buffer.Bytes(), "artifact-1", "artifact-1", nil, "repo", "run", "org", nil, nil, time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, suite := range rows.Suites {
		got[suite.SuiteName] = suite.ReportMemberPath
	}
	want := map[string]string{"alpha": "results/unit/junit.xml", "beta": "results/e2e/junit.xml"}
	if len(got) != len(want) || got["alpha"] != want["alpha"] || got["beta"] != want["beta"] {
		t.Fatalf("report member paths = %v, want %v", got, want)
	}
}

// The path is per artifact by construction: it must not make two copies of one report differ in content.
func TestGitHubTestsReportContentIgnoresTheReportMemberPath(t *testing.T) {
	report := func(path string) githubTestsParsedReport {
		return githubTestsParsedReport{Suites: []testSuiteResultRow{{SuiteID: "s", SuiteName: "alpha", TotalCount: 1, ReportMemberPath: path}}}
	}
	one, err := githubTestsReportContent(report("a/junit.xml"))
	if err != nil {
		t.Fatal(err)
	}
	two, err := githubTestsReportContent(report("b/junit.xml"))
	if err != nil {
		t.Fatal(err)
	}
	if len(one) != 1 || len(two) != 1 {
		t.Fatalf("content sizes = %d, %d, want 1, 1", len(one), len(two))
	}
	for key := range one {
		if two[key] != one[key] {
			t.Fatalf("report content differs by member path: %v vs %v", one, two)
		}
	}
}
