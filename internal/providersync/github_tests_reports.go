package providersync

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

const (
	githubTestsMaxReportsPerRun    = 200
	githubTestsMaxArchiveEntries   = 2_000
	githubTestsMaxReportBytes      = 64 << 20
	githubTestsMaxArchiveBytes     = 256 << 20
	githubTestsMaxCompressionRatio = 200
)

var ErrGitHubTestsReportInvalid = errors.New("github tests report invalid")

// ErrGitHubTestsUnsafeDoctype narrows ErrGitHubTestsReportInvalid to a report
// member that declares an entity or a DOCTYPE internal subset (CHAOS-13985).
// A plain external DOCTYPE (SYSTEM or PUBLIC id, no "[") is accepted:
// encoding/xml returns it as a Directive token and never fetches the DTD.
var ErrGitHubTestsUnsafeDoctype = errors.New("github tests report unsafe doctype")

// githubTestsUTF8BOM is stripped before any XML report is inspected or decoded.
var githubTestsUTF8BOM = []byte{0xEF, 0xBB, 0xBF}

// githubTestsDirectiveUnsafe reports whether the text of one XML directive (the
// bytes between "<!" and ">", as encoding/xml returns them) is an ENTITY
// declaration or carries an internal subset: a "[" outside quotes, which covers
// an empty subset "[]" too. Every other directive is tolerated, exactly as the
// decoder ignores it.
func githubTestsDirectiveUnsafe(text []byte) bool {
	if len(text) >= 6 && strings.EqualFold(string(text[:6]), "ENTITY") &&
		(len(text) == 6 || text[6] == ' ' || text[6] == '\t' || text[6] == '\r' || text[6] == '\n') {
		return true
	}
	var quote byte
	for _, char := range text {
		if quote != 0 {
			if char == quote {
				quote = 0
			}
			continue
		}
		if char == '"' || char == '\'' {
			quote = char
		} else if char == '[' {
			return true
		}
	}
	return false
}

// githubTestsInspectXMLReport is the ONE pre-pass every XML report member goes
// through before row decoding (CHAOS-13985). Contract: refuse ONLY what is
// unsafe (an ENTITY directive or a DOCTYPE internal subset, cause
// unsafe_doctype) and what would silently lose report data (a second root
// element, any element after the root, or markup that does not tokenize, cause
// malformed). Every other form is tolerated exactly as the row decoder reads it:
// text before the root, duplicate or misplaced XML declarations, odd DOCTYPE
// names, comments in a DOCTYPE, a lowercase doctype, processing instructions
// anywhere and any text after the root.
//
// It strips a UTF-8 BOM and walks the member with encoding/xml raw tokens, which
// never fetch a DTD and never expand an entity. Comments, CDATA, processing
// instructions and character data are never scanned for markers.
//
// root is "coverage", "junit" (testsuite or testsuites), "other" (any other root
// element) or "" (no root element: LCOV and plain text). textOnly marks a member
// known to be LCOV text (an .info file that does not start with '<').
func githubTestsInspectXMLReport(body []byte, textOnly bool) (clean []byte, root string, err error) {
	clean = bytes.TrimPrefix(body, githubTestsUTF8BOM)
	lead := bytes.TrimLeft(clean, " \t\r\n")
	if textOnly || len(lead) == 0 {
		return clean, "", nil
	}
	if len(lead) >= 3 {
		if prefix := strings.ToLower(string(lead[:3])); prefix == "tn:" || prefix == "sf:" {
			return clean, "", nil
		}
	}
	invalid := func(detail string) error {
		return fmt.Errorf("%w: xml: %s", ErrGitHubTestsReportInvalid, detail)
	}
	decoder := xml.NewDecoder(bytes.NewReader(clean))
	depth := 0
	rootSeen, rootClosed := false, false
	for {
		token, tokenErr := decoder.RawToken()
		if tokenErr != nil {
			if tokenErr == io.EOF {
				if rootSeen && !rootClosed {
					return clean, root, invalid("unexpected end of document")
				}
				return clean, root, nil
			}
			return clean, root, fmt.Errorf("%w: %w", ErrGitHubTestsReportInvalid, tokenErr)
		}
		switch value := token.(type) {
		case xml.Directive:
			if githubTestsDirectiveUnsafe(value) {
				return clean, root, fmt.Errorf("%w: %w", ErrGitHubTestsReportInvalid, ErrGitHubTestsUnsafeDoctype)
			}
		case xml.StartElement:
			if rootClosed {
				return clean, root, invalid("element after the root element")
			}
			if !rootSeen {
				rootSeen = true
				switch value.Name.Local {
				case "coverage":
					root = "coverage"
				case "testsuite", "testsuites":
					root = "junit"
				default:
					root = "other"
				}
			}
			depth++
		case xml.EndElement:
			depth--
			if depth < 0 {
				return clean, root, invalid("unbalanced end element")
			}
			if depth == 0 {
				rootClosed = true
			}
		}
	}
}

// githubTestsIsLCOVName reports an .info member whose first non-space byte is not
// '<': plain LCOV text that must never be tokenized as XML.
func githubTestsIsLCOVName(name string, body []byte) bool {
	if !strings.HasSuffix(strings.ToLower(name), ".info") {
		return false
	}
	lead := bytes.TrimLeft(bytes.TrimPrefix(body, githubTestsUTF8BOM), " \t\r\n")
	return len(lead) == 0 || lead[0] != '<'
}

// githubTestsXMLLooksLikeReport is a cheap guess used ONLY for a member the
// pre-pass already refused before its root element: does it mention a report
// root at all. It never decides a document is valid.
func githubTestsXMLLooksLikeReport(body []byte) bool {
	return bytes.Contains(body, []byte("<testsuite")) || bytes.Contains(body, []byte("<coverage"))
}

// ErrGitHubTestsArchiveUnreadable narrows ErrGitHubTestsReportInvalid to the
// one case that is a property of the DOWNLOADED BYTES rather than of the
// caller: the archive container itself could not be opened.
//
// It exists so the routes can tell an unreadable artifact apart from a
// programming error (an empty repo/org id, a zero normalizedAt) that also
// reports ErrGitHubTestsReportInvalid. The first is provider data and must be
// skipped like an expired or empty artifact; the second is a bug and must stay
// fatal. Errors returned for it satisfy errors.Is for BOTH sentinels, so
// callers that only knew the wider one are unaffected (CHAOS-4177).
var ErrGitHubTestsArchiveUnreadable = errors.New("github tests archive unreadable")

type testSuiteResultRow struct {
	RepoID           string     `json:"repo_id"`
	RunID            string     `json:"run_id"`
	SuiteID          string     `json:"suite_id"`
	SuiteName        string     `json:"suite_name"`
	Framework        *string    `json:"framework"`
	Environment      *string    `json:"environment"`
	TotalCount       int64      `json:"total_count"`
	PassedCount      int64      `json:"passed_count"`
	FailedCount      int64      `json:"failed_count"`
	SkippedCount     int64      `json:"skipped_count"`
	ErrorCount       int64      `json:"error_count"`
	QuarantinedCount int64      `json:"quarantined_count"`
	RetriedCount     int64      `json:"retried_count"`
	DurationSeconds  *float64   `json:"duration_seconds"`
	StartedAt        *time.Time `json:"started_at"`
	FinishedAt       *time.Time `json:"finished_at"`
	TeamID           *string    `json:"team_id"`
	ServiceID        *string    `json:"service_id"`
	OrgID            string     `json:"org_id"`
	LastSynced       time.Time  `json:"last_synced"`
	// ReportSlot and RunAttempt name the report a suite row came from (CHAOS-13873 GitHub, CHAOS-13875 GitLab); empty and 0 for rows written before migration 151.
	ReportSlot string `json:"report_slot,omitempty"`
	RunAttempt int64  `json:"run_attempt,omitempty"`
	// LegacySuiteIDs are the keys the pre-slot writer gives this suite (CHAOS-13925): one per artifact it replaces.
	LegacySuiteIDs []string `json:"legacy_suite_ids,omitempty"`
	// Retracted marks a zero-measure row that retires its report slot (CHAOS-14259, githubTestsRetractionRows); a live row omits it,
	// so its JSON and effect digest are unchanged.
	Retracted bool `json:"retracted,omitempty"`
	// ReportMemberPath is the path of the report file inside the artifact zip that this suite came from; provenance only, read by no
	// reader (CHAOS-14084). Empty for a row written before migration 173, a GitLab row and a minimal retraction row.
	ReportMemberPath string `json:"report_member_path,omitempty"`
}

type testCaseResultRow struct {
	RepoID          string    `json:"repo_id"`
	RunID           string    `json:"run_id"`
	SuiteID         string    `json:"suite_id"`
	CaseID          string    `json:"case_id"`
	CaseName        string    `json:"case_name"`
	ClassName       *string   `json:"class_name"`
	Status          string    `json:"status"`
	DurationSeconds *float64  `json:"duration_seconds"`
	RetryAttempt    int64     `json:"retry_attempt"`
	FailureMessage  *string   `json:"failure_message"`
	FailureType     *string   `json:"failure_type"`
	StackTrace      *string   `json:"stack_trace"`
	IsQuarantined   bool      `json:"is_quarantined"`
	OrgID           string    `json:"org_id"`
	LastSynced      time.Time `json:"last_synced"`
	// Retracted marks a row with no name or status that neutralises a dropped report's stored case (CHAOS-14259,
	// githubTestsCaseRetractionRows); a live row omits it, so its JSON and effect digest are unchanged.
	Retracted bool `json:"retracted,omitempty"`
}

type coverageSnapshotRow struct {
	RepoID            string    `json:"repo_id"`
	RunID             string    `json:"run_id"`
	SnapshotID        string    `json:"snapshot_id"`
	ReportFormat      *string   `json:"report_format"`
	LinesTotal        *int64    `json:"lines_total"`
	LinesCovered      *int64    `json:"lines_covered"`
	LineCoveragePct   *float64  `json:"line_coverage_pct"`
	BranchesTotal     *int64    `json:"branches_total"`
	BranchesCovered   *int64    `json:"branches_covered"`
	BranchCoveragePct *float64  `json:"branch_coverage_pct"`
	FunctionsTotal    *int64    `json:"functions_total"`
	FunctionsCovered  *int64    `json:"functions_covered"`
	CommitHash        *string   `json:"commit_hash"`
	Branch            *string   `json:"branch"`
	PRNumber          *int64    `json:"pr_number"`
	TeamID            *string   `json:"team_id"`
	ServiceID         *string   `json:"service_id"`
	OrgID             string    `json:"org_id"`
	LastSynced        time.Time `json:"last_synced"`
	ReportSlot        string    `json:"report_slot,omitempty"`
	RunAttempt        int64     `json:"run_attempt,omitempty"`
	// LegacySnapshotIDs are the keys the pre-slot writer gives this snapshot (CHAOS-13925): one per artifact it replaces.
	LegacySnapshotIDs []string `json:"legacy_snapshot_ids,omitempty"`
}

type githubTestsReportRows struct {
	Suites   []testSuiteResultRow
	Cases    []testCaseResultRow
	Coverage []coverageSnapshotRow
	Skipped  int
	// GuardDropped counts members the shared archive parse dropped at a size guard (compression_ratio, archive_entry_cap) that the
	// caller took out of Skipped, issues and SkippedArtifacts because its route has no vocabulary for them (GitLab, CHAOS-14030).
	GuardDropped int
	// GuardCauses are the distinct causes of the GuardDropped members, sorted.
	GuardCauses []string
	// ReportsParsed is the number of members read as reports. NonReportJSON and
	// NonReportOther count members that are not .xml/.info (CHAOS-13193): they
	// are observability only -- never an incomplete cause, so reports_complete
	// and the watermark do not see them.
	ReportsParsed int
	// ReportsRead is the number of members parsed whole as a report; a report with no test or no line counts.
	ReportsRead    int
	NonReportJSON  int
	NonReportOther int
	// SkippedArtifacts carries a durable GitHubTestsSkippedArtifact marker for
	// every malformed/unreadable report member this artifact skipped
	// (CHAOS-4592). The caller (github_tests_chunked_route.go,
	// github_tests_route.go) bounds and merges this into the unit-wide
	// cursor.SkippedArtifacts via appendGitHubTestsSkippedArtifact, exactly as
	// it already does for the three whole-artifact causes -- without a
	// marker, githubTestsReportMemberSkippedWithoutDurableMarker refuses to
	// let these two causes advance the watermark even though
	// githubTestsWatermarkAdvancingPairs now allows them.
	SkippedArtifacts []GitHubTestsSkippedArtifact
	// DuplicateCases counts within-suite test-case natural-key collisions
	// this parse disambiguated with an ordinal suffix (CHAOS-4392) -- see
	// newJUnitCaseRow. Purely observational: the rows themselves are already
	// unique by construction, this is only the telemetry input for
	// dev_health_cicd_duplicate_test_case_total.
	DuplicateCases int
	// DuplicateSuites counts sibling suite-OBJECT natural-key collisions this
	// parse disambiguated with an ordinal suffix (CHAOS-4508) -- see
	// parseJUnitRows' suiteOccurrence. Purely observational: the rows
	// themselves are already unique by construction, this is only the
	// telemetry input for dev_health_cicd_duplicate_test_suite_total. Scoped
	// to the WHOLE artifact (every report member combined), matching the
	// occurrence counter's own scope, so it is set once after all members are
	// parsed rather than accumulated per member like DuplicateCases.
	DuplicateSuites int
	// NonFiniteTimes counts suite and case times (NaN, an infinity or past float64 range) stored as NULL
	// (CHAOS-13888); the telemetry input for dev_health_cicd_nonfinite_test_time_total.
	NonFiniteTimes int
	issues         []githubTestsReportIssue
}

// GitHubTestsIncomplete is the bounded, provider-specific evidence retained
// when one report member cannot be parsed but other members remain valid. It
// deliberately records a stable local cause and count, never the untrusted
// archive member name or parser text.
type GitHubTestsIncomplete struct {
	Component string `json:"component"`
	Cause     string `json:"cause"`
	Count     int    `json:"count"`
}

// GitHubTestsSkippedArtifact is a durable per-artifact marker for ONE
// report_member artifact skip: enough for an operator to find the exact
// GitHub artifact behind a GitHubTestsIncomplete count, which -- unlike
// GitHubTestsIncomplete's closed Component/Cause vocabulary -- deliberately
// carries no provider-supplied identifiers at all. RunID and ArtifactID ARE
// provider-supplied and unbounded, which is exactly why this type is
// separate and why the number of records is capped
// (githubTestsMaxSkippedArtifactRecords) rather than growing with every
// skip: the chunk cursor that carries it between resumes has its own hard
// byte budget (maxChunkCursorBytes), and an unbounded per-artifact list
// would risk making the cursor itself unencodable on a source with heavy,
// sustained skip volume.
//
// Originally scoped to artifact_oversized skips only (CHAOS-4315). CHAOS-4394
// extended it to every report_member cause, once the watermark started
// advancing past all three: an operator retrying artifact_unavailable or
// unreadable_archive needs the same run id/artifact id an oversized retry
// needed. SizeBytes/CapBytes stay zero for the two causes that never had a
// size bound to report; Cause disambiguates the record without an operator
// having to cross-reference the count on GitHubTestsIncomplete.
type GitHubTestsSkippedArtifact struct {
	RunID      string `json:"run_id"`
	ArtifactID string `json:"artifact_id"`
	// Name is the provider-supplied artifact name (CHAOS-4588/CHAOS-4591):
	// additive, optional -- a legacy marker written before this field existed
	// decodes it as "", which callers must treat as "unknown", never as a
	// real empty name.
	Name      string `json:"name,omitempty"`
	Cause     string `json:"cause"`
	SizeBytes int64  `json:"size_bytes,omitempty"`
	CapBytes  int64  `json:"cap_bytes,omitempty"`
}

// githubTestsMaxSkippedArtifactRecords bounds how many GitHubTestsSkippedArtifact
// records one unit's cursor carries. Chosen against maxChunkCursorBytes
// (4KiB, chunked_persistence.go): a cap sized for the SkippedArtifacts bytes
// alone, ignoring the rest of githubTestsChunkCursor's fields, could push an
// otherwise-healthy cursor over budget and fail ErrChunkCheckpointConflict
// on encode -- turning a documented, harmless truncation (records beyond
// the cap collapse into SkippedArtifactsOverflow) into an undocumented,
// harmful one (the WHOLE cursor becomes unencodable, and unrelated
// committed progress is lost).
//
// CHAOS-4592 codex review (P1, on merged CHAOS-4588/CHAOS-4591 code): the
// value this replaced (20) was set BEFORE GitHubTestsSkippedArtifact.Name
// existed and never revisited when CHAOS-4588/4591 added it -- computed with
// Name at its old 48-byte cap, one record actually serializes to ~206 bytes,
// so 20 records alone encoded to ~4.1KB, already exceeding the ENTIRE
// cursor's 4KiB budget before Repo/NextURL/Incomplete/ExcludedArtifactSample/
// everything else is added: a heavy-skip-volume unit's checkpoint write
// could fail outright. 5 here (8 until CHAOS-13985 added unsafe_doctype, then 6 until CHAOS-14030 added compression_ratio and archive_entry_cap; each time one fewer per-artifact sample record is kept and the bytes go to the new cause, per-cause counts stay exact), alongside githubTestsMaxArtifactNameBytes's
// 24, keeps a full worst-case cursor (every field at a realistic maximum) at
// ~3.3KB -- verified, not assumed, by
// TestGitHubTestsChunkCursorWorstCaseStaysWithinBudget, which encodes
// exactly that shape and fails if a future field addition erodes the
// margin again.
//
// Occurrences beyond this cap are still fully reflected in the closed
// GitHubTestsIncomplete Count and the RecordArtifactSkipped metric; only the
// per-artifact SAMPLE used to locate a specific artifact is bounded.
const githubTestsMaxSkippedArtifactRecords = 5

// githubTestsMaxExcludedArtifactSampleRecords bounds
// githubTestsChunkCursor.ExcludedArtifactSample, kept well under
// githubTestsMaxSkippedArtifactRecords for the same cursor-byte-budget reason
// (CHAOS-4588/CHAOS-4591): exclusion volume can be much higher than skip
// volume on a docker-build-heavy repository, and the sample only needs to be
// large enough to identify the PATTERN, not every occurrence -- the total
// count already lives on ExcludedNonReportSuffix/Prefix. 4 since CHAOS-14316: its fifth record paid for the resume anchor
// (AnchorID) of an artifacts-phase cursor. 3 since CHAOS-14385: its fourth record pays for the re-seek state (ReseekPages,
// RecordCredit) and the deep range's record count (LateRecords) an artifacts-phase cursor carries. The summary log's
// skipped-artifact sample (githubTestsSkippedArtifactLogSample) uses the same cap.
const githubTestsMaxExcludedArtifactSampleRecords = 3

const (
	// githubTestsReportMemberComponent is the original vocabulary: one member
	// of a test-report archive that could not be parsed.
	githubTestsReportMemberComponent = "report_member"
	// githubTestsRunInventoryComponent and githubTestsArtifactInventoryComponent
	// record that an inventory phase stopped at its cumulative page budget
	// before the provider ran out of pages (CHAOS-4130). They are units of
	// COVERAGE incompleteness rather than parse failures, which is why they
	// share the slice.
	githubTestsRunInventoryComponent      = "run_inventory"
	githubTestsArtifactInventoryComponent = "artifact_inventory"
	githubTestsPageBudgetCause            = "page_budget_exhausted"
	// githubTestsRunInventorySaturatedComponent and its artifacts twin record a
	// range whose listing could not be walked past GitHub's cap of 1,000
	// results per created search: more than 1,000 runs share one second, so
	// the next range makes no progress. The old end of the window stays
	// unobserved, so the unit withholds its watermark (not an advancing pair).
	githubTestsRunInventorySaturatedComponent      = "run_inventory_saturated"
	githubTestsArtifactInventorySaturatedComponent = "artifact_inventory_saturated"
	githubTestsListingSaturatedCause               = "listing_saturated"
	// githubTestsLateRerunRunsComponent records that the deep range of the
	// runs phase (the daily late re-run relist) stopped at its page budget or a
	// saturated second: cicd pipeline rows of older re-runs keep their stored
	// attempt. It advances the watermark (the window itself was walked).
	githubTestsLateRerunRunsComponent = "late_rerun_runs"
	// The per-run components record that ONE workflow run held more items than
	// its cap allows, so that run was committed with only the first cap-worth
	// (CHAOS-4142). Count is the number of RUNS truncated in that category,
	// never the number of items dropped, which keeps the evidence bounded on a
	// repository of any size. The truncated run's id goes to the structured
	// warning log, not here: GitHubTestsIncomplete deliberately carries no
	// provider-supplied subject string.
	githubTestsRunJobsComponent      = "run_jobs"
	githubTestsRunArtifactsComponent = "run_artifacts"
	githubTestsRunReportsComponent   = "run_reports"
	// githubTestsPerRunCapCause is the POSITIVELY OBSERVED item cap: the
	// provider handed back more items than the cap allows, so the boundary was
	// seen and the remainder is known to be beyond it.
	githubTestsPerRunCapCause = "per_run_cap"
	// githubTestsAggregateOfPartsCause marks a report artifact dropped because its cases equal those of other artifacts of the run
	// (CHAOS-13794): the parts carry the same rows, so nothing is lost and the watermark advances. githubTestsAggregateMismatchCause
	// marks an aggregate whose cases match its parts but whose outcomes differ: every artifact is kept, so the disagreement stays
	// visible instead of one side being dropped, and nothing is lost, so the watermark advances too (CHAOS-14927).
	githubTestsAggregateOfPartsCause  = "aggregate_of_parts"
	githubTestsAggregateMismatchCause = "aggregate_mismatch"
	// githubTestsPerRunPageBudgetCause is the nested paginator running out of
	// page allowance INSIDE one run. It and the item cap above mean opposite
	// things about what was seen: a page-budget stop leaves an UNKNOWN
	// remainder, so it must not advance the watermark; the item cap leaves a
	// known one, so it may.
	//
	// They now arrive on SEPARATE paginator fields. They used to arrive on one
	// CapReached boolean -- which, contrary to how this comment first described
	// it, never carried both meanings: every write site was the page budget,
	// and the MaxItems stop set nothing at all. That silence is what let a
	// consumer read a page-budget stop as an item cap.
	githubTestsPerRunPageBudgetCause = "per_run_page_budget"
	// githubTestsUnreadableArchiveCause records that ONE artifact's archive
	// could not be opened, so none of its reports could be read and the
	// artifact was skipped. It joins the report_member vocabulary alongside
	// unreadable, malformed, archive_bounds and report_cap (CHAOS-4177). It
	// ADVANCES the watermark as of CHAOS-4394 -- see
	// githubTestsWatermarkAdvancingPairs for why.
	githubTestsUnreadableArchiveCause = "unreadable_archive"
	// githubTestsArtifactUnavailableCause records that ONE artifact could
	// never be fetched at all: the provider answered the artifact-download
	// redirect with no Location header, so there was nothing to follow. It
	// joins the report_member vocabulary alongside unreadable_archive but
	// names a DIFFERENT fact -- unreadable_archive means the bytes were
	// obtained and the container just would not open, this means the bytes
	// were never obtained -- so the two must not be conflated in the durable
	// evidence or an operator reading the cause could not tell which failure
	// actually happened (CHAOS-4191). It ADVANCES the watermark as of
	// CHAOS-4394 -- see githubTestsWatermarkAdvancingPairs for why.
	githubTestsArtifactUnavailableCause = "artifact_unavailable"
	// githubTestsArtifactOversizedCause records that ONE artifact's download
	// exceeded the configured per-artifact cap (githubTestsMaxDownloadSize by
	// default, overridable), so its bytes were never fully read
	// and the artifact was skipped. It joins the report_member vocabulary
	// alongside unreadable_archive and artifact_unavailable but names a
	// DIFFERENT fact -- the other two mean the bytes could not be obtained or
	// opened, this means a known safety bound was hit -- so the three must
	// not be conflated in the durable evidence or an operator reading the
	// cause could not tell which failure actually happened (CHAOS-4315,
	// reversing the prior UNIT-level-failure disposition for this bound).
	githubTestsArtifactOversizedCause = "artifact_oversized"
	// githubTestsArtifactExpiredCause records that ONE report artifact was
	// listed by GitHub as expired: its bytes are gone for good, so the report
	// it held can never be read. It names a DIFFERENT fact than the causes
	// above (no download was attempted; the provider already said the bytes
	// were deleted), and it ADVANCES the watermark -- the loss is permanent
	// provider data, so withholding would pin since_at forever (CHAOS-4315).
	// CHAOS-13980: the skip used to be silent and the unit read
	// reports_complete=true.
	githubTestsArtifactExpiredCause = "artifact_expired"
	// githubTestsMalformedCause records that ONE report member inside an
	// otherwise-opened archive could not be parsed as its detected report kind
	// (JUnit XML or LCOV) -- readZipReport succeeded, parseJUnitRows or
	// parseGitHubCoverageRow did not. It ADVANCES the watermark as of
	// CHAOS-4592 -- see githubTestsWatermarkAdvancingPairs for why.
	githubTestsMalformedCause = "malformed"
	// githubTestsUnreadableCause records that ONE report member's bytes could
	// not even be read out of an otherwise-opened archive (readZipReport
	// itself failed). It ADVANCES the watermark as of CHAOS-4592 -- see
	// githubTestsWatermarkAdvancingPairs for why.
	githubTestsUnreadableCause = "unreadable"
	// githubTestsUnsafeDoctypeCause records a report member refused for an
	// entity declaration or a DOCTYPE internal subset (CHAOS-13985). Like
	// malformed it is deterministic, so it ADVANCES the watermark.
	githubTestsUnsafeDoctypeCause = "unsafe_doctype"
	// githubTestsCompressionRatioCause records a report member the archive
	// parse refused to inflate because its uncompressed size exceeds
	// githubTestsMaxCompressionRatio times its compressed size (CHAOS-14030).
	// The member was dropped with no marker, so the run read complete. Unlike
	// archive_bounds it is non-blocking and carries a durable marker: the
	// archive's bytes are the same on every walk, so it ADVANCES the watermark
	// like malformed.
	githubTestsCompressionRatioCause = "compression_ratio"
	// githubTestsArchiveEntryCapCause records report-candidate members (.xml or
	// .info) past githubTestsMaxArchiveEntries that the archive parse never
	// looked at (CHAOS-14030). One marker and one count per cut report member;
	// cut members that are not report candidates record nothing. Deterministic,
	// so it ADVANCES the watermark.
	githubTestsArchiveEntryCapCause = "archive_entry_cap"
)

// githubTestsParseRefusalCause names the report_member cause of a report parse
// error: unsafe_doctype for the XML directive guard, malformed otherwise.
func githubTestsParseRefusalCause(err error) string {
	if errors.Is(err, ErrGitHubTestsUnsafeDoctype) {
		return githubTestsUnsafeDoctypeCause
	}
	return githubTestsMalformedCause
}

// githubTestsLegacyReportOverflowSentinel is a reserved
// SkippedArtifactCauseOverflow key -- never a real report_member cause, so it
// can never collide with one -- marking that a cursor already carried
// aggregate SkippedArtifactsOverflow before per-cause tracking existed
// (CHAOS-4592 codex review round 3, P2). decodeGitHubTestsChunkCursor sets
// it exactly once, from the RAW decoded shape, before this attempt's own
// marker-writing has touched the map at all, and it survives every
// subsequent copy-then-add in markGitHubTestsSkippedArtifactCauseOverflow.
// Without it, a walk that starts on a pre-CHAOS-4592 binary and then, mid-
// flight, resumes on this one loses the earlier un-attributed overflow
// evidence the moment this attempt's OWN marker-writing first touches an
// UNRELATED cause: causeOverflow stops being empty, the plain
// "len(causeOverflow)==0" fallback this ticket's earlier rounds used
// disables itself, and an earlier original-cause skip that was only ever
// covered by the legacy aggregate count incorrectly withholds the
// watermark -- not a permanent stall (the very next attempt's OWN full walk
// would cover it), but an avoidable re-run this sentinel exists to skip.
//
// The value is plain ASCII, not a NUL byte (codex review round 4, P1): this
// map round-trips through githubTestsFinalMetadataBatch's Result and is
// persisted via repository_postgres.go's completeUnitSQL, which casts the
// encoded JSON to ::jsonb. encoding/json renders a NUL byte as a "u0000"
// Unicode escape, which PostgreSQL's jsonb input function rejects outright
// ("unsupported Unicode escape sequence") -- exactly the legacy/rolling-
// upgrade unit this sentinel exists to rescue would then fail to finalize
// at all, a strictly worse outcome than the withhold-and-retry it was
// meant to avoid. The double-underscore wrapping keeps it visually and
// lexically distinct from
// any real snake_case report_member cause (malformed, unreadable,
// artifact_oversized, artifact_unavailable, unreadable_archive) without
// relying on a byte no valid cause could ever contain.
const githubTestsLegacyReportOverflowSentinel = "__legacy__"

// githubTestsWatermarkAdvancingPairs is the CLOSED set of (component, cause)
// pairs that may advance the watermark. It is an allowlist rather than a
// blocklist on purpose: anything not named here withholds, so a future
// observation added to the vocabulary and forgotten here fails SAFE -- it
// stalls loudly instead of silently advancing over data nobody looked at.
//
// The rule: **a page budget stop of the window withholds the watermark; a positively observed item cap advances it; a fixed
// per-run bound advances too** (CHAOS-4142: commit what was fetched, record the truncation, advance). The run_artifacts page
// budget is such a fixed per-run bound: the route lists one page of 100 per run, so the same run gives the same page on every walk
// and withholding recovers nothing. It advances, and the run still reports it (reports_complete false, the observation, the
// run's completeness reason); the artifacts past the first page are never read. The run_jobs page budget still withholds.
//
// A page budget stop -- whether it is the runs LISTING hitting its cumulative
// budget (CHAOS-4130) or a nested per-run paginator running out of pages --
// leaves an UNKNOWN remainder. GitHub serves newest-first, so advancing over
// an unobserved remainder is the permanent lower-bound hole CHAOS-2587
// describes, and it is the same hole one level down when the unobserved part
// is the tail of one run's jobs.
//
// A positively observed item cap is different in kind: the provider handed
// back more items than the cap allows, the walk over the window completed, and
// re-fetching returns exactly the same items. Withholding there recovers
// nothing and pins since_at forever, which is the CHAOS-4142 outage.
//
// report_member's three whole-artifact skip causes (artifact_oversized,
// artifact_unavailable, unreadable_archive) all advance, and so do its two
// report-parse-time causes (malformed, unreadable) as of CHAOS-4592 -- see
// below.
//
// CHAOS-4315 first carved out ONLY githubTestsArtifactOversizedCause, on the
// theory that the other two causes are properties of ONE download ATTEMPT --
// a redirect with no Location, a connection that dropped -- so a later
// re-walk might genuinely observe that same artifact differently, and
// withholding buys a real chance at full coverage. That theory does not
// survive its own prod evidence: CHAOS-4394 (2026-08-28, 9 days after
// CHAOS-4315 shipped) found sync_watermarks for ops/acr/web STILL pinned at
// 2026-08-19, with the SAME artifacts recurring as artifact_unavailable and
// unreadable_archive on every hourly attempt -- identically, not
// intermittently. Whatever theoretical transience the redirect/connection
// mechanism has, these particular failures behave exactly like the
// oversized case in practice: the provider answers the same way every time,
// so withholding recovers nothing and pins since_at forever. All three
// report_member causes are therefore treated alike: skip the one artifact,
// keep walking, record a durable per-artifact marker (GitHubTestsSkippedArtifact,
// extended in CHAOS-4394 to cover all three) for a targeted backfill, and
// advance. reports_complete stays false regardless, so coverage honesty is
// unaffected -- only the permanent-stall consequence of withholding is
// removed. The totality gate (githubTestsCheckAllArtifactsUnreadable) is the
// real backstop against a systematically broken repository: it fails the
// unit outright, before any of this, when EVERY observed artifact was
// unreadable.
//
// CHAOS-4592 carries the identical reasoning one level DEEPER, into the two
// report-parse-time causes (malformed, unreadable) that CHAOS-4394 explicitly
// left withholding. Those two are properties of ONE report member's bytes
// inside an artifact GitHub already returned successfully -- not a download
// attempt at all, so CHAOS-4394's "maybe a retry observes it differently"
// theory never applied to them in the first place. Evidence (local, real
// data, 2026-08-30, org 70d529e0, full-chaos/dev-health-ops, via the shared
// local compose stack's postgres -- NOT prod, no oci access): sync_watermarks for
// dataset_key=cicd/tests pinned at last_synced_at=2026-08-08 for three weeks
// while dozens of hourly units completed a full run-listing walk
// (job_runs_synced=6219, stable) and reported reports_complete=false with the
// SAME {cause: "malformed", component: "report_member", count: 77} on every
// single one -- an immutable historical CI artifact's bytes parse the same
// way every time, so withholding recovered nothing and pinned since_at
// forever, exactly the CHAOS-4394 outage one cause short of being fully
// fixed. A durable GitHubTestsSkippedArtifact marker is required for these
// two now too, same as the three whole-artifact causes, so
// githubTestsReportMemberSkippedWithoutDurableMarker still refuses an advance
// with no targeted-backfill evidence behind it. parseGitHubTestsArtifact
// (below) builds the marker at the one call site both the chunked route and
// the non-chunked oracle share; the oracle never forwards it into a
// GitHubTestsSkippedArtifact list at all (github_tests_route.go), an
// existing, documented, intentional divergence predating this change (see
// that route's own comment) -- the oracle stays conservative for
// malformed/unreadable exactly as it already was for the three whole-artifact
// causes.
//
// run_reports' aggregate_mismatch advances for the same reason (CHAOS-14927): from the same admission inputs (the same
// unexpired artifacts, the newest per name, the same row sizes) a later walk computes the same mismatch, so withholding
// recovered nothing and walked the same window on every cycle. The keep decision is per group of related reports: a report is
// dropped only when it is a proven lossless copy or partition of reports whose rows survive admission. Reports can be refused
// before that decision (githubTestsMaxArtifacts per run, recorded as run_artifacts per_run_cap with a per_run_cap marker per
// refused artifact, beside run_artifacts per_run_page_budget when the run also has a second artifact page;
// githubTestsMaxHeldReportRowsPerRun parsed rows held) and after it (githubTestsMaxReportRowsPerRun rows and
// githubTestsMaxReportPayloadBytesPerDestination bytes per destination); the run_reports refusals are recorded as run_reports
// per_run_cap, which advances too (CHAOS-14952). A refusal marker is independent of the mismatch marker (a refused report can
// be a part, not the marked aggregate), and the markers share the bounded sample: one past it increments
// skipped_artifacts_overflow and sets its cause flag in skipped_artifact_cause_overflow. The unit's observations merge by
// component and cause, so they
// can come from different runs; the stored per-run completeness row is the retained verdict for that attempt, not proof that a
// later walk passed. These pairs permit an advance only when no observation of the unit blocks it (githubTestsBlocksWatermark);
// reports_complete stays false either way.
var githubTestsWatermarkAdvancingPairs = map[string]map[string]struct{}{
	githubTestsRunJobsComponent:      {githubTestsPerRunCapCause: {}},
	githubTestsRunArtifactsComponent: {githubTestsPerRunCapCause: {}, githubTestsPerRunPageBudgetCause: {}},
	githubTestsRunReportsComponent:   {githubTestsPerRunCapCause: {}, githubTestsAggregateOfPartsCause: {}, githubTestsAggregateMismatchCause: {}},
	// The deep range is a second look at runs older than the window; a stop
	// there leaves no part of the window unread.
	githubTestsLateRerunRunsComponent: {githubTestsPageBudgetCause: {}, githubTestsListingSaturatedCause: {}},
	// The late re-run re-list stops before its oldest runs: the regular range was walked whole, so the gap is the deep range's
	// oldest part only. Holding the watermark would hold a busy repository for ever; reports_complete stays false.
	githubTestsLateRerunReportsComponent: {githubTestsPageBudgetCause: {}, githubTestsListingSaturatedCause: {}},
	githubTestsReportMemberComponent: {
		githubTestsArtifactOversizedCause:   {},
		githubTestsArtifactExpiredCause:     {},
		githubTestsArtifactUnavailableCause: {},
		githubTestsUnreadableArchiveCause:   {},
		githubTestsMalformedCause:           {},
		githubTestsUnreadableCause:          {},
		githubTestsUnsafeDoctypeCause:       {},
		githubTestsCompressionRatioCause:    {},
		githubTestsArchiveEntryCapCause:     {},
	},
}

// githubTestsBlocksWatermark reports whether these observations leave any part
// of the requested window, or of a run inside it, UNOBSERVED. Coverage honesty
// is a SEPARATE claim: reports_complete stays false for any observation,
// withholding or not.
//
// skippedArtifacts and overflow feed the upgrade-boundary guard folded in
// here (codex review round 3, P1, CHAOS-4394): this function is the SINGLE
// source of truth for the blocking decision, called identically from
// githubTestsFinalMetadataBatch (which computes Watermark) and
// validateGitHubTestsCompletion (which validates it). Round 1 first wrote
// the guard as a SEPARATE check the Watermark closure applied on top of this
// function's result -- but validateGitHubTestsCompletion still called only
// the narrower, unaware function, so a legacy cursor that correctly withheld
// (nil Watermark) failed comparator validation instead of completing safely:
// the comparator's bidirectional invariant (githubTestsBlocksWatermark
// false => Watermark MUST equal BeforeAt, see
// TestGitHubTestsCompletionWatermarkInvariantIsBidirectional) rejected the
// batch outright, turning an intended safe fallback into a hard failure.
// Folding the guard in here, so both callers see the identical verdict, is
// what makes the invariant hold again.
func githubTestsBlocksWatermark(
	incomplete []GitHubTestsIncomplete, skippedArtifacts []GitHubTestsSkippedArtifact,
	overflow int, causeOverflow map[string]bool, causeCount map[string]int,
) bool {
	for _, observation := range incomplete {
		causes, advancing := githubTestsWatermarkAdvancingPairs[observation.Component]
		if !advancing {
			return true
		}
		if _, ok := causes[observation.Cause]; !ok {
			return true
		}
	}
	return githubTestsReportMemberSkippedWithoutDurableMarker(incomplete, skippedArtifacts, overflow, causeOverflow, causeCount)
}

// githubTestsSkippedArtifactCause returns a marker's cause, recognizing a
// PRE-CHAOS-4394 marker as artifact_oversized even though it decodes with
// Cause == "" (codex review round 3, P2): that field did not exist before
// this change, and oversized was the ONLY cause CHAOS-4315 ever wrote a
// marker for, so an old marker's absence-of-Cause has exactly one possible
// meaning. SizeBytes disambiguates it from a genuinely malformed/empty
// marker: only the oversized branch (github_tests_chunked_route.go) ever
// sets it, so its presence is unambiguous corroborating evidence, not a
// guess. Treating a legacy oversized marker as unmarked would needlessly
// withhold a unit whose oversized skip was ALWAYS durably identified, just
// under a schema one field narrower.
func githubTestsSkippedArtifactCause(marker GitHubTestsSkippedArtifact) string {
	if marker.Cause != "" {
		return marker.Cause
	}
	if marker.SizeBytes > 0 {
		return githubTestsArtifactOversizedCause
	}
	return ""
}

// githubTestsReportMemberSkippedWithoutDurableMarker guards a narrow
// upgrade-boundary gap (codex review round 1, P1, CHAOS-4394): a chunk
// cursor checkpointed by the PRE-CHAOS-4394 binary can already carry
// artifact_unavailable/unreadable_archive counts on Incomplete with NO
// GitHubTestsSkippedArtifact marker, because the old binary only ever wrote
// markers for artifact_oversized. If such a cursor resumes under THIS binary
// and reaches "done", the plain per-(component,cause) allowlist alone would
// let it advance on report_member evidence that has no run/artifact identity
// behind it -- exactly the backfill-targeting promise this change makes,
// broken for the one unit that straddled the deploy.
//
// The check is PER CAUSE, not aggregate presence (codex review round 2, P1
// -- round 1's first version checked only "does SkippedArtifacts have ANY
// entry", which a legacy cursor mixing a marked artifact_oversized skip with
// an unmarked artifact_unavailable one would satisfy vacuously, advancing on
// the unmarked cause anyway).
//
// overflow/causeOverflow together replace what used to be a single aggregate
// SkippedArtifactsOverflow shortcut, itself found unsound one level deeper
// (CHAOS-4592 codex review round 2, P1): when the shared 20-record
// GitHubTestsSkippedArtifact sample is full, EVERY cause's dropped marker
// bumped the SAME aggregate int, so "overflow>0 anywhere" could not prove
// which cause it actually came from. Depending on skip ordering that let one
// cause's overflow wrongly excuse an unrelated unmarked cause (over-
// permissive), or let a heavy run of the three original causes permanently
// starve a later malformed/unreadable skip out of ever counting as covered
// (over-restrictive -- recreating the exact permanent-stall class this
// ticket exists to close). causeOverflow now tracks, per cause, whether THAT
// cause specifically had a marker dropped by the cap -- see
// githubTestsChunkCursor.SkippedArtifactCauseOverflow and
// appendGitHubTestsSkippedArtifact.
//
// The bare overflow int survives ONLY as a narrow backward-compat fallback,
// gated on githubTestsLegacyReportOverflowSentinel rather than on
// causeOverflow being empty (CHAOS-4592 codex review round 3, P2 -- round
// 2's version gated on len(causeOverflow)==0, which a walk straddling THIS
// deploy would silently disable the moment its own post-upgrade marker-
// writing touched even one unrelated cause, incorrectly withholding on an
// earlier legacy-only-covered one). The sentinel is stamped once, at
// decode, from the cursor's RAW shape (decodeGitHubTestsChunkCursor), so it
// reflects what the cursor looked like BEFORE this attempt, and persists
// through every later copy-then-add.
//
// The sentinel covers artifact_oversized ONLY, not artifact_unavailable or
// unreadable_archive too (codex review round 7, P1 -- round 3's version
// covered all three original CHAOS-4394 causes, on the assumption that any
// raw overflow with no per-cause ledger could only have come from the
// CHAOS-4394 binary that shared one aggregate counter across all three).
// That assumption misses an EARLIER era: CHAOS-4315 gave artifact_oversized
// ITS OWN marker-and-overflow tracking before CHAOS-4394 extended the same
// mechanism to artifact_unavailable/unreadable_archive -- a cursor written
// in that CHAOS-4315-to-pre-CHAOS-4394 window can carry real
// SkippedArtifactsOverflow (from oversized markers alone) while
// artifact_unavailable/unreadable_archive had NO overflow tracking
// whatsoever, not even in aggregate. A decoded cursor's raw shape cannot
// distinguish that era from the later CHAOS-4394-through-pre-CHAOS-4592 one
// where the counter was genuinely shared -- so the fallback trusts only
// what is true in EVERY era that could have produced this shape:
// artifact_oversized is the one cause whose overflow-tracking predates all
// the others, the other two are trusted only through a literal marker or
// normalizeLegacyGitHubTestsSkippedArtifacts's precise per-cause
// attribution, never through this blanket fallback.
//
// This can fire at most once per unit -- the checkpoint this guards against
// is deleted the moment the unit terminalizes (repository_postgres.go's
// deletePreparedChunkStateTx, inside the same transaction as Complete), so
// the unit simply retries next window: today's status quo, no data lost, no
// permanent stall, not a new outage class.
//
// THE INVARIANT (codex review gate round 5): the watermark may advance past
// a report_member observation ONLY when some signal proves the FULL
// observation.Count -- a MAGNITUDE, not a boolean -- is durably evidenced.
// No boolean "this cause was touched somehow" signal may ever excuse a
// magnitude on its own. Three rounds each found the identical defect at a
// different layer because each fix patched the layer found instead of this
// invariant:
//   - round 2, P1: marker PRESENCE (any marker for a cause exists) was
//     trusted as covering the whole Count. A cursor resumed from a binary
//     that predates ANY marker-writing for a cause (true of
//     malformed/unreadable before this ticket) can carry
//     Incomplete{malformed, Count:5} with zero markers; the moment THIS
//     binary appends ONE new marker, presence alone would excuse all 5.
//   - round 3, P2 (a regression IN round 2's fix): the fix above added
//     causeCount but made it authoritative the MOMENT it was tracked at
//     all, still a presence check just moved one layer over -- causeCount
//     merely being non-nil for a cause was trusted, abandoning the
//     magnitude comparison for that cause entirely if causeCount fell
//     short. 3 old, fully-retained markers plus causeCount={cause:1} from
//     ONE new skip after resume wrongly withheld, because 1 was compared
//     against nothing once causeCount was "tracked", instead of against
//     Count.
//   - round 5, P1 found in round 4 (a regression IN round 3's fix): the
//     remaining causeOverflow[cause] fallback was STILL a boolean --
//     "did this cause ever overflow" -- with no magnitude behind it, the
//     exact round-2 defect recurring one layer further out. It is now
//     PROVABLY REDUNDANT for every legitimate case: causeCount is
//     incremented UNCONDITIONALLY by appendGitHubTestsSkippedArtifact on
//     every call, including ones that overflow the bounded sample, so any
//     cause THIS binary genuinely overflowed already has an exact
//     causeCount that independently proves coverage via the FIRST check
//     below. The only case causeOverflow[cause] could still fire in is
//     exactly the unsafe one: a boolean inherited from a binary that
//     tracked overflow without tracking count (the round 4-7 era, which had
//     SkippedArtifactCauseOverflow but not yet SkippedArtifactCauseCount).
//     Removed entirely rather than patched again.
//
// The two signals that remain besides causeCount are still magnitude-based,
// not boolean, and stay:
//   - sampleCount: an exact count of markers literally retained in
//     skippedArtifacts for a cause -- every entry is one concrete,
//     identified skip event, so comparing it against observation.Count is
//     a real magnitude check, never a presence shortcut.
//   - the legacy sentinel (round 7, P1): the ONE exception, and not a
//     magnitude check either, but proven safe for a different reason --
//     era analysis, not counting. It fires only for artifact_oversized,
//     the one cause whose overflow-tracking (CHAOS-4315) predates every
//     other cause's in EVERY possible binary era that could produce a raw
//     "overflow>0, no per-cause ledger" cursor shape. See
//     githubTestsLegacyReportOverflowSentinel's stamping in
//     decodeGitHubTestsChunkCursor.
func githubTestsReportMemberSkippedWithoutDurableMarker(
	incomplete []GitHubTestsIncomplete, skippedArtifacts []GitHubTestsSkippedArtifact,
	overflow int, causeOverflow map[string]bool, causeCount map[string]int,
) bool {
	sampleCount := make(map[string]int, len(skippedArtifacts))
	for _, marker := range skippedArtifacts {
		if cause := githubTestsSkippedArtifactCause(marker); cause != "" {
			sampleCount[cause]++
		}
	}
	for _, observation := range incomplete {
		if observation.Component != githubTestsReportMemberComponent || observation.Count == 0 {
			continue
		}
		if causeCount[observation.Cause] >= observation.Count {
			continue
		}
		if sampleCount[observation.Cause] >= observation.Count {
			continue
		}
		if causeOverflow[githubTestsLegacyReportOverflowSentinel] && overflow > 0 &&
			observation.Cause == githubTestsArtifactOversizedCause {
			continue
		}
		return true
	}
	return false
}

// GitHubTestsCicdPartialSuccessReason collapses a unit's incomplete
// observations into the bounded reason label RecordCicdPartialSuccess takes.
// Callers only reach this once githubTestsBlocksWatermark has already
// returned false for the same slice, so every cause present is, by
// construction, one that advances the watermark. A single distinct cause
// reports itself; more than one collapses to "mixed" rather than growing an
// unbounded combination label -- MetricCicdPartialSuccessReasonLabel bounds
// it again defensively on the write side. Exported: the telemetry call site
// lives in internal/jobs/providerunit, at the durable-completion boundary
// (codex review round 1, P2), not in this route.
func GitHubTestsCicdPartialSuccessReason(incomplete []GitHubTestsIncomplete) string {
	reason := ""
	for _, observation := range incomplete {
		if reason == "" {
			reason = observation.Cause
			continue
		}
		if reason != observation.Cause {
			return "mixed"
		}
	}
	return reason
}

// DecodeGitHubTestsIncomplete accepts both the live typed value a chunked
// route emits AND the generic []any/map[string]any shape produced when a
// prepared chunk is reloaded from its JSONB sidecar (codex review round 2,
// P1) -- the exact same dual-shape problem
// applyGitHubWorkItemsIncompletePolicy and decodeCompletionValue already
// solve for their own callers, applied here because
// internal/jobs/providerunit's completion path (loadChunkedFinalResult ->
// PostgresRepository.LoadPreparedChunk -> json.Unmarshal into
// map[string]any) means EVERY real chunked completion reaches its caller
// with "incomplete" as []any, never the typed slice -- a plain type
// assertion there always misses, silently disabling the reader. The
// marshal/unmarshal round-trip is a no-op on an already-typed value and a
// real decode on the generic one, so one function correctly serves both.
func DecodeGitHubTestsIncomplete(value any) ([]GitHubTestsIncomplete, bool) {
	if value == nil {
		return nil, false
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, false
	}
	var incomplete []GitHubTestsIncomplete
	if json.Unmarshal(encoded, &incomplete) != nil {
		return nil, false
	}
	return incomplete, true
}

// DecodeGitHubTestsSkippedArtifactCauseOverflow is DecodeGitHubTestsIncomplete's
// twin for payload["skipped_artifact_cause_overflow"] (codex review gate
// round 5, P3): the identical dual-shape problem, for the identical reason
// -- internal/jobs/providerunit's completion path reloads a chunked unit's
// final Result through JSONB, so this key too arrives as the generic
// map[string]any shape, never the live typed map. A nil/absent value
// (a unit with no overflow at all) is NOT an error -- returns (nil, true).
func DecodeGitHubTestsSkippedArtifactCauseOverflow(value any) (map[string]bool, bool) {
	if value == nil {
		return nil, true
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, false
	}
	var causeOverflow map[string]bool
	if json.Unmarshal(encoded, &causeOverflow) != nil {
		return nil, false
	}
	return causeOverflow, true
}

// validatePerRunPageBudget refuses a configuration in which a per-run PAGE
// BUDGET would bind before the per-run ITEM CAP. It serves both the github and
// gitlab tests routes, because both had the same exposure.
//
// Why this is a configuration error and not a runtime disposition
// (CHAOS-4142, codex round 2, challenge 3):
//
// The watermark doctrine above says a page budget stop withholds the watermark
// because its remainder was never observed. That is the right rule when the
// budget is a property of the WINDOW -- a bigger window walk really can reach
// the remainder next time. It is the WRONG outcome when the budget is a fixed
// config value applied INSIDE one run: the same run exceeds the same budget on
// every future window, the watermark is withheld every time, and since_at is
// pinned forever. That is the identical four-day outage this route was changed
// to fix, re-entered through the other branch.
//
// Rather than teach the per-run page budget to advance -- which would make one
// rule mean two different things at two levels, the exact confusion that caused
// the original defect -- the branch is made UNREACHABLE by construction. The
// item cap binds first whenever the walk can hold strictly more items than the
// cap.
//
// The inequality is read off the OPERATORS, not off prose. Both providers need
// strictly more than cap items in hand before their item cap fires: github
// passes MaxItems = cap+1 against pagination.go's `len(Items) >= MaxItems`, and
// gitlab has no MaxItems and tests `len(items) > cap` in the route. The walk can
// hold at most budget*perPage items, since pagination.go checks
// `Pages >= MaxPages` at the top of its loop. So the budget is sufficient
// exactly when budget*perPage EXCEEDS cap -- equality is NOT enough, and
// budget*perPage == cap is the precise boundary that must be rejected.
//
// HONEST LIMIT: this closes the CONFIG-reachable path, which is the one that
// bites. It does not make the branch impossible against a provider that
// advertises a further page while returning SHORT pages, since then the walk
// holds fewer than budget*perPage items. That residual is exactly why the
// per-run page-budget branches STAY (the jobs branch keeps withholding).
//
// The artifacts listing has no knob to validate: one page of 100 is fixed. The selection seam drops non-report artifacts before
// the item cap, so a run of more than 100 artifacts with at most 25 report candidates reaches the page budget with the cap not
// reached. That branch advances (githubTestsWatermarkAdvancingPairs) and says so in the run's completeness reason.
func validatePerRunPageBudget(setting string, budget, perPage, itemCap int) error {
	if budget*perPage > itemCap {
		return nil
	}
	return fmt.Errorf(
		"%w: %s=%d x per_page=%d = %d does not exceed the %d-item per-run cap, so a "+
			"per-run page budget stop would withhold the watermark on every future "+
			"window and stall the source permanently; set %s to at least %d",
		ErrInvalidConfiguration, setting, budget, perPage, budget*perPage, itemCap,
		setting, itemCap/perPage+1,
	)
}

// githubTestsIncompleteVocabulary is the CLOSED set of (component, cause)
// pairs a github tests/cicd unit may publish. The completion comparator fails
// closed against it, so a route cannot invent an observation that downstream
// coverage readers have no meaning for.
var githubTestsIncompleteVocabulary = map[string]map[string]struct{}{
	githubTestsReportMemberComponent: {
		"malformed": {}, "unreadable": {}, githubTestsUnsafeDoctypeCause: {}, githubTestsUnreadableArchiveCause: {},
		githubTestsArtifactUnavailableCause: {}, githubTestsArtifactOversizedCause: {},
		githubTestsArtifactExpiredCause: {}, githubTestsCompressionRatioCause: {}, githubTestsArchiveEntryCapCause: {},
	},
	githubTestsRunInventoryComponent:      {githubTestsPageBudgetCause: {}},
	githubTestsArtifactInventoryComponent: {githubTestsPageBudgetCause: {}},
	githubTestsRunJobsComponent: {
		githubTestsPerRunCapCause: {}, githubTestsPerRunPageBudgetCause: {},
	},
	githubTestsRunArtifactsComponent: {
		githubTestsPerRunCapCause: {}, githubTestsPerRunPageBudgetCause: {},
	},
	// run_reports aggregates rows already parsed out of downloaded archives.
	// Nothing paginates there, so it has no page-budget cause.
	githubTestsRunReportsComponent: {
		githubTestsPerRunCapCause: {}, githubTestsAggregateOfPartsCause: {}, githubTestsAggregateMismatchCause: {},
	},
}

// githubTestsDerivedIncompleteVocabulary holds the pairs a unit result derives
// from compact cursor flags at completion. They are kept out of
// githubTestsIncompleteVocabulary, whose every pair a cursor can carry in long
// form (the worst-case cursor budget cell adds them all): the cursor stores a
// flag, the result the long observation.
var githubTestsDerivedIncompleteVocabulary = map[string]map[string]struct{}{
	githubTestsRunInventorySaturatedComponent:      {githubTestsListingSaturatedCause: {}},
	githubTestsArtifactInventorySaturatedComponent: {githubTestsListingSaturatedCause: {}},
	githubTestsLateRerunRunsComponent:              {githubTestsPageBudgetCause: {}, githubTestsListingSaturatedCause: {}},
	githubTestsLateRerunReportsComponent:           {githubTestsPageBudgetCause: {}, githubTestsListingSaturatedCause: {}},
}

func githubTestsIncompleteInVocabulary(observation GitHubTestsIncomplete) bool {
	causes, known := githubTestsIncompleteVocabulary[observation.Component]
	if !known {
		causes, known = githubTestsDerivedIncompleteVocabulary[observation.Component]
	}
	if !known {
		return false
	}
	_, ok := causes[observation.Cause]
	return ok
}

type githubTestsReportIssue struct {
	evidence GitHubTestsIncomplete
	blocking bool
}

func (rows *githubTestsReportRows) recordSkipped(cause string, blocking bool) {
	rows.Skipped++
	for index := range rows.issues {
		issue := &rows.issues[index]
		if issue.evidence.Cause == cause && issue.blocking == blocking {
			issue.evidence.Count++
			return
		}
	}
	rows.issues = append(rows.issues, githubTestsReportIssue{
		evidence: GitHubTestsIncomplete{
			Component: githubTestsReportMemberComponent, Cause: cause, Count: 1,
		},
		blocking: blocking,
	})
}

func (rows githubTestsReportRows) optionalIncomplete() ([]GitHubTestsIncomplete, bool) {
	result := make([]GitHubTestsIncomplete, 0, len(rows.issues))
	for _, issue := range rows.issues {
		if issue.blocking {
			return nil, false
		}
		result = append(result, issue.evidence)
	}
	return result, true
}

type lcovFileMetrics struct {
	path               string
	linesTotal         *int64
	linesCovered       *int64
	branchesTotal      *int64
	branchesCovered    *int64
	functionsTotal     *int64
	functionsCovered   *int64
	lineNumbers        map[int64]struct{}
	coveredLineNumbers map[int64]struct{}
	hitLineNumbers     map[int64]struct{}
	branchRecords      map[string]int64
	functionDecls      map[string]lcovFunctionDecl
	functionHits       map[string][]int64
}

// lcovFunctionDecl is one FN record: name is the text after the first comma, alt the same text without a leading numeric end
// line (the "FN:start,end,name" form); an FNDA record names a function by one of the two.
type lcovFunctionDecl struct{ name, alt string }

// coverageCountEvidence is what a report holds about one counted measure (branches or functions) of one file. The total and the
// covered count are known apart; a record holds a hit count (hits true) or only names the item.
type coverageCountEvidence struct {
	summaryTotal, summaryCovered      *int64
	detail, detailHits, detailCovered int64
}

// resolve gives the total and the covered count a report really holds, else nil. The total is the summary, else the number of
// detail records. The covered count is the summary, else 0 for a known zero total, else the detail hits when every counted item
// holds a hit record and the detail count equals the total; a total without such evidence leaves it NULL, never 0.
func (evidence coverageCountEvidence) resolve() (total, covered *int64) {
	total = evidence.summaryTotal
	if total == nil && evidence.detail > 0 {
		value := evidence.detail
		total = &value
	}
	switch {
	case evidence.summaryCovered != nil:
		covered = evidence.summaryCovered
	case total != nil && *total == 0:
		zero := int64(0)
		covered = &zero
	case total != nil && evidence.detail > 0 && evidence.detailHits == evidence.detail && *total == evidence.detail:
		value := evidence.detailCovered
		covered = &value
	}
	return total, covered
}

// lcovCountAggregate sums the per-file resolved counts of one measure. The total is unknown as soon as one file has a covered
// count and no total, the covered count as soon as one file has a total and no covered count. A file whose covered count exceeds
// its own total (bad evidence) leaves the covered count of the report unknown; branch and function evidence never refuses a report.
type lcovCountAggregate struct {
	total, covered               int64
	hasTotal, hasCovered         bool
	totalUnknown, coveredUnknown bool
}

func (aggregate *lcovCountAggregate) add(total, covered *int64) {
	if total != nil {
		aggregate.hasTotal = true
		aggregate.total += *total
		if covered == nil {
			aggregate.coveredUnknown = true
		}
	}
	if covered != nil {
		aggregate.hasCovered = true
		aggregate.covered += *covered
		if total == nil {
			aggregate.totalUnknown = true
		}
	}
	if total != nil && covered != nil && *covered > *total {
		aggregate.coveredUnknown = true
	}
}

func (aggregate lcovCountAggregate) totalValue() *int64 {
	return presentIf(aggregate.hasTotal && !aggregate.totalUnknown, aggregate.total)
}

func (aggregate lcovCountAggregate) coveredValue() *int64 {
	return presentIf(aggregate.hasCovered && !aggregate.coveredUnknown, aggregate.covered)
}

func (file lcovFileMetrics) branchEvidence() coverageCountEvidence {
	evidence := coverageCountEvidence{summaryTotal: file.branchesTotal, summaryCovered: file.branchesCovered, detail: int64(len(file.branchRecords))}
	for _, hits := range file.branchRecords {
		if hits >= 0 {
			evidence.detailHits++
		}
		if hits > 0 {
			evidence.detailCovered++
		}
	}
	return evidence
}

// functionEvidence groups the FN declarations of a file by the name their FNDA records use. A group has hit evidence when it holds
// exactly as many FNDA records as declarations; its covered count is then the number of positive records. Two functions of one
// name keep their own declaration, so a name is never counted once for two functions.
func (file lcovFileMetrics) functionEvidence() coverageCountEvidence {
	evidence := coverageCountEvidence{summaryTotal: file.functionsTotal, summaryCovered: file.functionsCovered, detail: int64(len(file.functionDecls))}
	declarations := map[string]int64{}
	for _, decl := range file.functionDecls {
		key := decl.name
		if _, ok := file.functionHits[key]; !ok {
			if _, altOK := file.functionHits[decl.alt]; altOK {
				key = decl.alt
			}
		}
		declarations[key]++
	}
	for key, count := range declarations {
		records := file.functionHits[key]
		if int64(len(records)) != count {
			continue
		}
		evidence.detailHits += count
		for _, hits := range records {
			if hits > 0 {
				evidence.detailCovered++
			}
		}
	}
	return evidence
}

// lcovFunctionDeclOf reads the value of an FN record ("line,name" or "start,end,name").
func lcovFunctionDeclOf(value string) (lcovFunctionDecl, bool) {
	_, name, found := strings.Cut(value, ",")
	name = strings.TrimSpace(name)
	if !found || name == "" {
		return lcovFunctionDecl{}, false
	}
	decl := lcovFunctionDecl{name: name, alt: name}
	if head, rest, again := strings.Cut(name, ","); again {
		if _, err := strconv.ParseUint(strings.TrimSpace(head), 10, 64); err == nil && strings.TrimSpace(rest) != "" {
			decl.alt = strings.TrimSpace(rest)
		}
	}
	return decl, true
}

type junitDocument struct {
	XMLName xml.Name
	Suites  []junitSuite `xml:"testsuite"`
	Cases   []junitCase  `xml:"testcase"`
}

type junitSuite struct {
	Name      string       `xml:"name,attr"`
	Framework string       `xml:"framework,attr"`
	Runner    string       `xml:"runner,attr"`
	Hostname  string       `xml:"hostname,attr"`
	File      string       `xml:"file,attr"`
	Timestamp string       `xml:"timestamp,attr"`
	Time      string       `xml:"time,attr"`
	Suites    []junitSuite `xml:"testsuite"`
	Cases     []junitCase  `xml:"testcase"`
}

type junitCase struct {
	Name      string       `xml:"name,attr"`
	ClassName string       `xml:"classname,attr"`
	File      string       `xml:"file,attr"`
	Time      string       `xml:"time,attr"`
	Failure   *junitDetail `xml:"failure"`
	Error     *junitDetail `xml:"error"`
	Skipped   *junitDetail `xml:"skipped"`
	SystemOut string       `xml:"system-out"`
	SystemErr string       `xml:"system-err"`
}

type junitDetail struct {
	Message string `xml:"message,attr"`
	Type    string `xml:"type,attr"`
	Text    string `xml:",chardata"`
}

// artifactID scopes every SuiteID/CaseID/SnapshotID this parse produces to
// the ONE artifact (GitHub) or job (GitLab) the archive was downloaded from.
// Without it, two distinct artifacts of the same run that carry a suite/case
// with the same name -- the ordinary shape of a matrix build, where every
// leg uploads an identically-named JUnit report -- hash to the SAME natural
// key. Both legs then land in the same run's EffectBatch, and
// TestOpsClickHouseEffects.WriteEffect's recordGitHubTestsKey rejects the
// second leg as a duplicate, returning the bare ErrInvalidConfiguration the
// unit terminalizes on after 5 attempts (CHAOS-4190). Callers must pass a
// value unique per download within the run: GitHub's artifact ID or GitLab's
// job ID, both already validated non-empty before the download that
// produced `archive`.
func parseGitHubTestsArtifact(
	archive []byte,
	artifactID, repoID, runID, orgID string,
	startedAt, finishedAt *time.Time,
	normalizedAt time.Time,
) (githubTestsReportRows, error) {
	return parseGitHubTestsArchive(archive, artifactID, artifactID, nil, repoID, runID, orgID, startedAt, finishedAt, normalizedAt)
}

// parseGitHubTestsReportArtifact parses one artifact of a GitHub run under its report slot (CHAOS-13873): the natural keys hash the
// slot (the artifact name) and the run attempt that made it instead of the artifact id, so the same report read again in the same
// attempt keeps its keys and a re-run attempt writes its own rows next to the earlier attempt's. The skip markers keep the artifact id.
// Every suite and coverage row also lists the keys the pre-slot writer gives it under the artifact id and under each id in
// superseded, the older artifacts of the same name the listing passed over (CHAOS-13925).
func parseGitHubTestsReportArtifact(
	archive []byte,
	artifactID string, slot githubTestsReportSlot, superseded []string,
	repoID, runID, orgID string,
	startedAt, finishedAt *time.Time,
	normalizedAt time.Time,
) (githubTestsReportRows, error) {
	legacyScopes := append([]string{artifactID}, superseded...)
	rows, err := parseGitHubTestsArchive(archive, artifactID, slot.scope(), legacyScopes, repoID, runID, orgID, startedAt, finishedAt, normalizedAt)
	if err != nil {
		return rows, err
	}
	for index := range rows.Suites {
		rows.Suites[index].ReportSlot, rows.Suites[index].RunAttempt = slot.Name, slot.Attempt
	}
	for index := range rows.Coverage {
		rows.Coverage[index].ReportSlot, rows.Coverage[index].RunAttempt = slot.Name, slot.Attempt
	}
	return rows, nil
}

// parseGitHubTestsArchive is the parse behind both: markerID goes on the skip markers, scopeID into every natural key, and each of
// legacyScopes into one entry of a row's legacy keys.
func parseGitHubTestsArchive(
	archive []byte,
	markerID, scopeID string, legacyScopes []string, repoID, runID, orgID string,
	startedAt, finishedAt *time.Time,
	normalizedAt time.Time,
) (githubTestsReportRows, error) {
	if len(archive) == 0 || len(archive) > githubTestsMaxArchiveBytes || repoID == "" || runID == "" || orgID == "" || normalizedAt.IsZero() {
		return githubTestsReportRows{}, ErrGitHubTestsReportInvalid
	}
	normalizedAt = normalizedAt.UTC().Truncate(time.Millisecond)
	reader, err := zip.NewReader(bytes.NewReader(archive), int64(len(archive)))
	if err != nil {
		return githubTestsReportRows{}, fmt.Errorf(
			"%w: %w: zip: %v", ErrGitHubTestsReportInvalid, ErrGitHubTestsArchiveUnreadable, err,
		)
	}
	result := githubTestsReportRows{}
	processed := 0
	var expanded uint64
	// suiteOccurrence is scoped to the WHOLE artifact (every report member
	// combined), not to one parseJUnitRows call, so it disambiguates BOTH
	// sibling <testsuite> elements sharing a name inside one report file AND
	// same-named root suites produced by two separate report files bundled
	// into the same artifact zip (CHAOS-4508) -- see parseJUnitRows.
	suiteOccurrence := map[string]int{}
	members := reader.File
	if len(members) > githubTestsMaxArchiveEntries {
		for _, cut := range members[githubTestsMaxArchiveEntries:] {
			if !isSafeGitHubTestsArchiveMemberName(cut.Name) || cut.FileInfo().IsDir() {
				continue
			}
			lowerCut := strings.ToLower(cut.Name)
			if !strings.HasSuffix(lowerCut, ".xml") && !strings.HasSuffix(lowerCut, ".info") {
				continue
			}
			result.recordSkipped(githubTestsArchiveEntryCapCause, false)
			result.SkippedArtifacts = append(result.SkippedArtifacts, GitHubTestsSkippedArtifact{
				RunID: runID, ArtifactID: markerID, Cause: githubTestsArchiveEntryCapCause,
			})
		}
		members = members[:githubTestsMaxArchiveEntries]
	}
	for _, member := range members {
		name := member.Name
		lower := strings.ToLower(name)
		if !githubTestsReportCandidateMember(member) {
			if isSafeGitHubTestsArchiveMemberName(name) && !member.FileInfo().IsDir() && strings.HasSuffix(lower, ".json") {
				result.NonReportJSON++
			} else {
				result.NonReportOther++
			}
			continue
		}
		if processed >= githubTestsMaxReportsPerRun {
			result.recordSkipped("report_cap", true)
			continue
		}
		if member.UncompressedSize64 > githubTestsMaxReportBytes || expanded+member.UncompressedSize64 > githubTestsMaxArchiveBytes {
			result.recordSkipped("archive_bounds", true)
			continue
		}
		compressed := member.CompressedSize64
		if compressed == 0 {
			compressed = 1
		}
		if member.UncompressedSize64 > compressed*githubTestsMaxCompressionRatio {
			result.recordSkipped(githubTestsCompressionRatioCause, false)
			result.SkippedArtifacts = append(result.SkippedArtifacts, GitHubTestsSkippedArtifact{
				RunID: runID, ArtifactID: markerID, Cause: githubTestsCompressionRatioCause,
			})
			continue
		}
		body, err := readZipReport(member)
		if err != nil {
			result.recordSkipped(githubTestsUnreadableCause, false)
			result.SkippedArtifacts = append(result.SkippedArtifacts, GitHubTestsSkippedArtifact{
				RunID: runID, ArtifactID: markerID, Cause: githubTestsUnreadableCause,
			})
			continue
		}
		expanded += uint64(len(body))
		_, root, inspectErr := githubTestsInspectXMLReport(body, githubTestsIsLCOVName(lower, body))
		kind := ""
		switch {
		case inspectErr != nil:
			// A refusal or a broken document is a lost report when it is one:
			// the root is a report root, or the member mentions a report root
			// or is an lcov-named file.
			if root == "coverage" || root == "junit" || githubTestsXMLLooksLikeReport(body) || strings.HasSuffix(lower, ".info") {
				kind = "refused"
			}
		case root == "coverage":
			kind = "coverage"
		case root == "junit":
			kind = "junit"
		default:
			kind = classifyGitHubTestReport(lower, body)
		}
		if kind == "" {
			continue
		}
		processed++
		result.ReportsParsed++
		switch kind {
		case "refused":
			cause := githubTestsParseRefusalCause(inspectErr)
			result.recordSkipped(cause, false)
			result.SkippedArtifacts = append(result.SkippedArtifacts, GitHubTestsSkippedArtifact{
				RunID: runID, ArtifactID: markerID, Cause: cause,
			})
		case "junit":
			suites, cases, nonFinite, err := parseJUnitRows(body, scopeID, repoID, runID, orgID, startedAt, finishedAt, normalizedAt, suiteOccurrence)
			if err != nil {
				cause := githubTestsParseRefusalCause(err)
				result.recordSkipped(cause, false)
				result.SkippedArtifacts = append(result.SkippedArtifacts, GitHubTestsSkippedArtifact{
					RunID: runID, ArtifactID: markerID, Cause: cause,
				})
				continue
			}
			result.ReportsRead++
			for index := range suites {
				suites[index].ReportMemberPath = name
			}
			result.Suites = append(result.Suites, suites...)
			result.Cases = append(result.Cases, cases...)
			result.DuplicateCases += countDuplicateTestCases(cases)
			result.NonFiniteTimes += nonFinite
		case "coverage":
			coverage, err := parseGitHubCoverageRow(body, name, scopeID, repoID, runID, orgID, normalizedAt)
			if err != nil {
				cause := githubTestsParseRefusalCause(err)
				result.recordSkipped(cause, false)
				result.SkippedArtifacts = append(result.SkippedArtifacts, GitHubTestsSkippedArtifact{
					RunID: runID, ArtifactID: markerID, Cause: cause,
				})
				continue
			}
			result.ReportsRead++
			for _, legacyScope := range legacyScopes {
				coverage.LegacySnapshotIDs = append(coverage.LegacySnapshotIDs, githubTestsSnapshotID(runID, legacyScope, *coverage.ReportFormat, name))
			}
			result.Coverage = append(result.Coverage, coverage)
		}
	}
	// The ordinal of a suite among the artifact's suites of its name, as parseJUnitRows counts it in suiteOccurrence: every suite
	// it counts becomes a row, in order.
	if len(legacyScopes) > 0 {
		occurrence := map[string]int{}
		for index := range result.Suites {
			name := result.Suites[index].SuiteName
			for _, legacyScope := range legacyScopes {
				result.Suites[index].LegacySuiteIDs = append(result.Suites[index].LegacySuiteIDs, githubTestsSuiteID(runID, legacyScope, name, occurrence[name]))
			}
			occurrence[name]++
		}
	}
	// Computed once over every suite this artifact produced, across all
	// report members, matching suiteOccurrence's artifact-wide scope --
	// unlike DuplicateCases, which is scoped within one suite and so is
	// correctly accumulated per member above.
	result.DuplicateSuites = countDuplicateTestSuites(result.Suites)
	return result, nil
}

// githubTestsReportCandidateMember is the parser's member rule: a safe file
// name ending in .xml or .info, the only members it reads as reports.
func githubTestsReportCandidateMember(member *zip.File) bool {
	lower := strings.ToLower(member.Name)
	return isSafeGitHubTestsArchiveMemberName(member.Name) && !member.FileInfo().IsDir() &&
		(strings.HasSuffix(lower, ".xml") || strings.HasSuffix(lower, ".info"))
}

func isSafeGitHubTestsArchiveMemberName(name string) bool {
	if name == "" || strings.HasSuffix(name, "/") {
		return false
	}
	if strings.HasPrefix(name, "/") || strings.HasPrefix(name, `\`) {
		return false
	}
	for _, part := range strings.Split(strings.ReplaceAll(name, `\`, "/"), "/") {
		if part == ".." {
			return false
		}
	}
	if len(name) >= 2 && name[1] == ':' {
		return false
	}
	return true
}

type coberturaDocument struct {
	LinesValid      string           `xml:"lines-valid,attr"`
	LinesCovered    string           `xml:"lines-covered,attr"`
	BranchesValid   string           `xml:"branches-valid,attr"`
	BranchesCovered string           `xml:"branches-covered,attr"`
	Classes         []coberturaClass `xml:"packages>package>classes>class"`
}
type coberturaClass struct {
	Filename string          `xml:"filename,attr"`
	Lines    []coberturaLine `xml:"lines>line"`
	Methods  []coberturaLine `xml:"methods>method>lines>line"`
}
type coberturaLine struct {
	Number            string `xml:"number,attr"`
	Hits              string `xml:"hits,attr"`
	ConditionCoverage string `xml:"condition-coverage,attr"`
	Branch            string `xml:"branch,attr"`
}

// coberturaLineEntry is one <line> element read once; merge combines two entries of the same line number order-free.
type coberturaLineEntry struct {
	hasHits, hasPair, branch     bool
	hits, pairTotal, pairCovered int64
}

func coberturaEntryOf(line coberturaLine) coberturaLineEntry {
	entry := coberturaLineEntry{branch: line.Branch == "true"}
	if hits := parseOptionalInt64(line.Hits); hits != nil {
		entry.hasHits, entry.hits = true, *hits
	}
	if total, covered, ok := coberturaConditionPair(line.ConditionCoverage); ok {
		entry.hasPair, entry.pairTotal, entry.pairCovered = true, total, covered
	}
	return entry
}

func (entry *coberturaLineEntry) merge(other coberturaLineEntry) {
	if other.hasHits && (!entry.hasHits || other.hits > entry.hits) {
		entry.hasHits, entry.hits = true, other.hits
	}
	if other.hasPair && (!entry.hasPair || other.pairTotal > entry.pairTotal || (other.pairTotal == entry.pairTotal && other.pairCovered > entry.pairCovered)) {
		entry.hasPair, entry.pairTotal, entry.pairCovered = true, other.pairTotal, other.pairCovered
	}
	entry.branch = entry.branch || other.branch
}

func parseGitHubCoverageRow(body []byte, reportPath, artifactID, repoID, runID, orgID string, normalizedAt time.Time) (coverageSnapshotRow, error) {
	// The XML root element decides Cobertura, not a byte prefix: the report may
	// open with a BOM, an XML declaration, comments and a DOCTYPE (CHAOS-13985).
	if _, root, err := githubTestsInspectXMLReport(body, githubTestsIsLCOVName(reportPath, body)); err != nil {
		return coverageSnapshotRow{}, err
	} else if root == "coverage" {
		return parseCoberturaRow(body, reportPath, artifactID, repoID, runID, orgID, normalizedAt)
	}
	return parseLCOVRow(body, reportPath, artifactID, repoID, runID, orgID, normalizedAt)
}

func parseCoberturaRow(body []byte, reportPath, artifactID, repoID, runID, orgID string, normalizedAt time.Time) (coverageSnapshotRow, error) {
	if len(body) > githubTestsMaxReportBytes {
		return coverageSnapshotRow{}, ErrGitHubTestsReportInvalid
	}
	body, _, inspectErr := githubTestsInspectXMLReport(body, false)
	if inspectErr != nil {
		return coverageSnapshotRow{}, inspectErr
	}
	var document coberturaDocument
	if err := xml.Unmarshal(body, &document); err != nil {
		return coverageSnapshotRow{}, err
	}
	type metrics struct {
		path                                                     string
		linesTotal, linesCovered, branchesTotal, branchesCovered int64
		linesWithHits                                            int64
		branchPairs, branchMissing, branchOver                   int64
	}
	// One file holds each line number once, whatever its source (class lines, method lines, a repeated filename): hits are the
	// maximum over its entries, so the element order never decides. A class with an empty filename is a file of its own.
	type fileLines struct {
		numbered map[int64]*coberturaLineEntry
		plain    []coberturaLineEntry
	}
	var fileOrder []string
	byName := map[string]*fileLines{}
	var emptyNames []*fileLines
	addEntry := func(file *fileLines, line coberturaLine, fromMethod bool) {
		entry := coberturaEntryOf(line)
		number, err := strconv.ParseInt(strings.TrimSpace(line.Number), 10, 64)
		if err != nil {
			if !fromMethod {
				file.plain = append(file.plain, entry)
			}
			return
		}
		if held, ok := file.numbered[number]; ok {
			held.merge(entry)
			return
		}
		file.numbered[number] = &entry
	}
	for _, class := range document.Classes {
		var file *fileLines
		if class.Filename == "" {
			file = &fileLines{numbered: map[int64]*coberturaLineEntry{}}
			emptyNames = append(emptyNames, file)
		} else if held, ok := byName[class.Filename]; ok {
			file = held
		} else {
			file = &fileLines{numbered: map[int64]*coberturaLineEntry{}}
			byName[class.Filename] = file
			fileOrder = append(fileOrder, class.Filename)
		}
		for _, line := range class.Lines {
			addEntry(file, line, false)
		}
		for _, line := range class.Methods {
			addEntry(file, line, true)
		}
	}
	files := make([]metrics, 0, len(fileOrder)+len(emptyNames))
	build := func(path string, file *fileLines) {
		current := metrics{path: path}
		entries := append([]coberturaLineEntry{}, file.plain...)
		for _, entry := range file.numbered {
			entries = append(entries, *entry)
		}
		current.linesTotal = int64(len(entries))
		for _, entry := range entries {
			if entry.hasHits {
				current.linesWithHits++
			}
			if entry.hasHits && entry.hits > 0 {
				current.linesCovered++
			}
			switch {
			case entry.hasPair:
				current.branchPairs++
				current.branchesTotal += entry.pairTotal
				current.branchesCovered += entry.pairCovered
				if entry.pairCovered > entry.pairTotal {
					current.branchOver++
				}
			case entry.branch:
				current.branchMissing++
			}
		}
		files = append(files, current)
	}
	for _, name := range fileOrder {
		build(name, byName[name])
	}
	for _, file := range emptyNames {
		build("", file)
	}
	linesTotal := parseOptionalInt64(document.LinesValid)
	linesCovered := parseOptionalInt64(document.LinesCovered)
	branchesTotal := parseOptionalInt64(document.BranchesValid)
	branchesCovered := parseOptionalInt64(document.BranchesCovered)
	if linesTotal == nil {
		var value int64
		for _, file := range files {
			value += file.linesTotal
		}
		linesTotal = nilIfZero(value)
	}
	if linesCovered == nil {
		// Covered lines are known from a known zero total or from hit records on every counted line; a total with no such
		// records (a rate alone, or fewer detail lines than the total) leaves them unknown (NULL), never 0.
		var detailLines, detailHits, value int64
		for _, file := range files {
			detailLines += file.linesTotal
			detailHits += file.linesWithHits
			value += file.linesCovered
		}
		switch {
		case linesTotal != nil && *linesTotal == 0:
			zero := int64(0)
			linesCovered = &zero
		case detailLines > 0 && detailHits == detailLines && (linesTotal == nil || *linesTotal == detailLines):
			linesCovered = &value
		}
	}
	{
		var detailTotal, detailCovered, pairs, missing, over int64
		for _, file := range files {
			detailTotal += file.branchesTotal
			detailCovered += file.branchesCovered
			pairs += file.branchPairs
			missing += file.branchMissing
			over += file.branchOver
		}
		evidence := coverageCountEvidence{summaryTotal: branchesTotal, summaryCovered: branchesCovered}
		// Every condition-coverage pair holds its own covered count, so the pairs are hit evidence for every counted branch, but a
		// branch line without a pair makes the detail partial: it then gives neither a total nor a covered count.
		if missing == 0 && pairs > 0 {
			evidence.detail, evidence.detailHits, evidence.detailCovered = detailTotal, detailTotal, detailCovered
			if branchesTotal == nil {
				evidence.summaryTotal = &detailTotal
			}
		}
		summaryCoveredMissing := branchesCovered == nil
		branchesTotal, branchesCovered = evidence.resolve()
		// A pair whose covered count is above its own total is bad evidence: it is checked before the zero-total rule and before
		// the sum, and leaves the covered count unknown (total kept) unless the report states a covered summary.
		if over > 0 && summaryCoveredMissing {
			branchesCovered = nil
		}
	}
	if linesCovered != nil && linesTotal != nil && *linesCovered > *linesTotal {
		return coverageSnapshotRow{}, ErrGitHubTestsReportInvalid
	}
	if branchesCovered != nil && branchesTotal != nil && *branchesCovered > *branchesTotal {
		branchesCovered = nil
	}
	serviceCounts := map[string]int{}
	serviceOrder := []string{}
	for _, file := range files {
		if service := testServiceID(file.path); service != nil {
			if _, ok := serviceCounts[*service]; !ok {
				serviceOrder = append(serviceOrder, *service)
			}
			serviceCounts[*service]++
		}
	}
	var serviceID *string
	best := 0
	for _, service := range serviceOrder {
		if serviceCounts[service] > best {
			value := service
			serviceID = &value
			best = serviceCounts[service]
		}
	}
	format := "cobertura"
	row := coverageSnapshotRow{RepoID: repoID, RunID: runID, SnapshotID: githubTestsSnapshotID(runID, artifactID, format, reportPath), ReportFormat: &format, LinesTotal: linesTotal, LinesCovered: linesCovered, BranchesTotal: branchesTotal, BranchesCovered: branchesCovered, ServiceID: serviceID, OrgID: orgID, LastSynced: normalizedAt}
	row.LineCoveragePct = coveragePercent(row.LinesCovered, row.LinesTotal)
	row.BranchCoveragePct = coveragePercent(row.BranchesCovered, row.BranchesTotal)
	return row, nil
}

func coberturaConditionCounts(value string) (int64, int64) {
	total, covered, _ := coberturaConditionPair(value)
	return total, covered
}

// coberturaConditionPair reads a condition-coverage value "50% (1/2)"; ok is false when the value holds no such pair.
func coberturaConditionPair(value string) (int64, int64, bool) {
	start := strings.Index(value, "(")
	slash := strings.Index(value, "/")
	if start < 0 || slash < start {
		return 0, 0, false
	}
	end := strings.Index(value[slash:], ")")
	if end < 0 {
		return 0, 0, false
	}
	covered := parseOptionalInt64(value[start+1 : slash])
	total := parseOptionalInt64(value[slash+1 : slash+end])
	if covered == nil || total == nil {
		return 0, 0, false
	}
	return *total, *covered, true
}

func readZipReport(member *zip.File) ([]byte, error) {
	stream, err := member.Open()
	if err != nil {
		return nil, err
	}
	defer stream.Close()
	body, err := io.ReadAll(io.LimitReader(stream, githubTestsMaxReportBytes+1))
	if err != nil || len(body) > githubTestsMaxReportBytes {
		return nil, ErrGitHubTestsReportInvalid
	}
	return body, nil
}

func classifyGitHubTestReport(name string, body []byte) string {
	head := strings.ToLower(string(body))
	if len(head) > 2048 {
		head = head[:2048]
	}
	if strings.Contains(head, "<testsuite") || strings.Contains(head, "<testsuites") {
		return "junit"
	}
	if strings.HasSuffix(name, ".info") || strings.HasPrefix(strings.TrimSpace(head), "tn:") || strings.HasPrefix(strings.TrimSpace(head), "sf:") || strings.Contains(head, "<coverage") {
		return "coverage"
	}
	return ""
}

// suiteOccurrence is the CALLER-owned, artifact-wide counter keyed on
// normalized suite name that disambiguates sibling suite OBJECTS sharing a
// name (CHAOS-4508) -- the suite-level twin of caseOccurrence below. It is
// threaded in rather than allocated per call so two report members in the
// SAME artifact that each emit a same-named root suite (e.g. two files both
// producing <testsuite name="pytest">) are disambiguated too, not just
// siblings within one XML document.
func parseJUnitRows(
	body []byte, artifactID, repoID, runID, orgID string,
	fallbackStarted, fallbackFinished *time.Time,
	normalizedAt time.Time,
	suiteOccurrence map[string]int,
) ([]testSuiteResultRow, []testCaseResultRow, int, error) {
	nonFinite := 0
	if len(body) > githubTestsMaxReportBytes {
		return nil, nil, 0, ErrGitHubTestsReportInvalid
	}
	body, _, inspectErr := githubTestsInspectXMLReport(body, false)
	if inspectErr != nil {
		return nil, nil, 0, inspectErr
	}
	var document junitDocument
	if err := xml.Unmarshal(body, &document); err != nil {
		return nil, nil, 0, err
	}
	suites := document.Suites
	if document.XMLName.Local == "testsuite" {
		suites = []junitSuite{{Cases: document.Cases}}
		var root junitSuite
		if err := xml.Unmarshal(body, &root); err != nil {
			return nil, nil, 0, err
		}
		suites = []junitSuite{root}
	}
	flat := make([]junitSuite, 0, len(suites))
	var visit func(junitSuite)
	visit = func(suite junitSuite) {
		if len(suite.Cases) > 0 {
			flat = append(flat, suite)
		}
		for _, child := range suite.Suites {
			visit(child)
		}
	}
	for _, suite := range suites {
		visit(suite)
	}
	resultSuites := make([]testSuiteResultRow, 0, len(flat))
	resultCases := make([]testCaseResultRow, 0)
	for _, suite := range flat {
		name := suite.Name
		if name == "" {
			name = "unnamed"
		}
		framework := inferJUnitFramework(suite)
		// The ordinal suiteOccurrence[name] disambiguates two SIBLING suite
		// OBJECTS that would hash to the identical suiteID because they share a
		// (run, artifact, name) triple (CHAOS-4508, prod sync_run
		// a7b60282-4af1-58ad-a094-8dc8baab7a1f, run_id=33248832747): an
		// ordinary shape when one artifact bundles multiple report files or
		// matrix legs that each emit a generically-named root suite (e.g.
		// two files both producing <testsuite name="pytest">). Neither
		// CHAOS-4190 (artifact scoping) nor CHAOS-4392's caseOccurrence
		// below (reset fresh per suite OBJECT, so two colliding objects each
		// start their first case at occurrence=0 and collide too) covers
		// this. Folded into the hash ONLY when non-zero -- hash-of-hash, not
		// a three-way join through hashTestIdentifier's unescaped "::"
		// separator, matching caseOccurrence's own fix below -- so the first
		// (and every non-colliding) suite keeps the exact suiteID it always
		// has: existing rows for single-suite artifacts are unaffected.
		suiteID := githubTestsSuiteID(runID, artifactID, name, suiteOccurrence[name])
		suiteOccurrence[name]++
		started := parseGitHubTestsTime(suite.Timestamp)
		hasSuiteTimestamp := started != nil
		if started == nil {
			started = cloneTime(fallbackStarted)
		}
		duration, durationNonFinite := parseOptionalFloat(suite.Time)
		if durationNonFinite {
			nonFinite++
		}
		finished := cloneTime(fallbackFinished)
		if hasSuiteTimestamp && started != nil && duration != nil {
			value := started.Add(time.Duration(*duration * float64(time.Second))).UTC().Truncate(time.Millisecond)
			finished = &value
		}
		service := junitServiceID(suite)
		row := testSuiteResultRow{
			RepoID: repoID, RunID: runID, SuiteID: suiteID, SuiteName: name,
			Framework: &framework, TotalCount: int64(len(suite.Cases)), DurationSeconds: duration,
			StartedAt: started, FinishedAt: finished, ServiceID: service,
			OrgID: orgID, LastSynced: normalizedAt,
		}
		// caseOccurrence disambiguates within-suite duplicate case names
		// (CHAOS-4392): two <testcase> elements sharing a name in the same
		// suite otherwise hash to the identical case_id in newJUnitCaseRow,
		// and WriteEffect's recordGitHubTestsKey rejects the whole batch with
		// a bare ErrInvalidConfiguration -- the unit then burns all 5 River
		// attempts on the same deterministic collision (prod run 33149651369,
		// full-chaos/dev-health-ops). Keyed on the NORMALIZED name (codex
		// review finding, P2): an empty name="" and a literal name="unnamed"
		// both normalize to "unnamed" in newJUnitCaseRow, so keying on the
		// raw pre-normalization string let each reach occurrence=0
		// independently and still collide on the same CaseID -- the exact
		// defect this fix exists to remove.
		caseOccurrence := map[string]int{}
		for _, testCase := range suite.Cases {
			name := testCase.Name
			if name == "" {
				name = "unnamed"
			}
			occurrence := caseOccurrence[name]
			caseOccurrence[name] = occurrence + 1
			caseRow, caseNonFinite := newJUnitCaseRow(testCase, row, normalizedAt, occurrence)
			if caseNonFinite {
				nonFinite++
			}
			switch caseRow.Status {
			case "passed":
				row.PassedCount++
			case "failed":
				row.FailedCount++
			case "skipped":
				row.SkippedCount++
			case "error":
				row.ErrorCount++
			case "quarantined":
				row.QuarantinedCount++
			}
			resultCases = append(resultCases, caseRow)
		}
		resultSuites = append(resultSuites, row)
	}
	return resultSuites, resultCases, nonFinite, nil
}

// newJUnitCaseRow builds one test_case_results row. occurrence is 0 for the
// first case with a given name within the enclosing suite and N for the
// (N+1)th duplicate (CHAOS-4392, see parseJUnitRows' caseOccurrence); it is
// folded into the natural-key hash ONLY when non-zero, so the common
// non-colliding case keeps the exact case_id it always has and no existing
// row's identity shifts.
func newJUnitCaseRow(item junitCase, suite testSuiteResultRow, normalizedAt time.Time, occurrence int) (testCaseResultRow, bool) {
	name := item.Name
	if name == "" {
		name = "unnamed"
	}
	status, detail := "passed", (*junitDetail)(nil)
	switch {
	case item.Skipped != nil:
		status, detail = "skipped", item.Skipped
	case item.Failure != nil:
		status, detail = "failed", item.Failure
	case item.Error != nil:
		status, detail = "error", item.Error
	}
	if detail != nil && looksQuarantined(detail.Message, detail.Type, detail.Text) {
		status = "quarantined"
	}
	var message, failureType, trace *string
	if detail != nil {
		message = testsOptionalString(detail.Message)
		failureType = testsOptionalString(detail.Type)
		parts := make([]string, 0, 3)
		for _, value := range []string{strings.TrimSpace(detail.Text), strings.TrimSpace(item.SystemErr), strings.TrimSpace(item.SystemOut)} {
			if value != "" {
				parts = append(parts, value)
			}
		}
		if len(parts) > 0 {
			value := strings.Join(parts, "\n")
			if len(value) > 4096 {
				value = value[:4096]
			}
			trace = &value
		}
	}
	caseID := hashTestIdentifier(suite.SuiteID, name)
	if occurrence > 0 {
		// Hash the ALREADY-COMPUTED digest with the ordinal, rather than
		// joining (suite.SuiteID, name, ordinal) as three raw parts through
		// hashTestIdentifier's unescaped "::" separator (codex review
		// finding, P2): a case literally named "foo::1" would otherwise hash
		// to hashTestIdentifier(suite.SuiteID, "foo::1"), which is
		// byte-for-byte the same input hashTestIdentifier joins for a
		// DIFFERENT case named "foo" at occurrence=1 --
		// hashTestIdentifier(suite.SuiteID, "foo", "1") -- both produce
		// "suiteID::foo::1" before hashing. caseID is already a fixed-length
		// hex digest that can never itself contain "::", so hashing it
		// together with the ordinal has no such ambiguity, matching the
		// hash-of-a-hash pattern this package already uses for SuiteID
		// (itself hashTestIdentifier(runID, artifactID, name, "")) feeding
		// into this very call.
		caseID = hashTestIdentifier(caseID, strconv.Itoa(occurrence))
	}
	duration, nonFinite := parseOptionalFloat(item.Time)
	return testCaseResultRow{
		RepoID: suite.RepoID, RunID: suite.RunID, SuiteID: suite.SuiteID,
		CaseID: caseID, CaseName: name,
		ClassName: testsOptionalString(item.ClassName), Status: status,
		DurationSeconds: duration, FailureMessage: message,
		FailureType: failureType, StackTrace: trace, IsQuarantined: status == "quarantined",
		OrgID: suite.OrgID, LastSynced: normalizedAt,
	}, nonFinite
}

func parseLCOVRow(body []byte, reportPath, artifactID, repoID, runID, orgID string, normalizedAt time.Time) (coverageSnapshotRow, error) {
	var currentPath *string
	var linesTotal, linesCovered, branchesTotal, branchesCovered, functionsTotal, functionsCovered *int64
	lineNumbers := map[int64]struct{}{}
	coveredLineNumbers := map[int64]struct{}{}
	hitLineNumbers := map[int64]struct{}{}
	branchRecords := map[string]int64{}
	functionDecls := map[string]lcovFunctionDecl{}
	functionHits := map[string][]int64{}
	files := make([]lcovFileMetrics, 0)
	flush := func() {
		if currentPath == nil {
			return
		}
		files = append(files, lcovFileMetrics{
			path: *currentPath, linesTotal: linesTotal, linesCovered: linesCovered,
			branchesTotal: branchesTotal, branchesCovered: branchesCovered,
			functionsTotal: functionsTotal, functionsCovered: functionsCovered,
			lineNumbers: lineNumbers, coveredLineNumbers: coveredLineNumbers, hitLineNumbers: hitLineNumbers,
			branchRecords: branchRecords, functionDecls: functionDecls, functionHits: functionHits,
		})
		currentPath = nil
		linesTotal, linesCovered = nil, nil
		branchesTotal, branchesCovered = nil, nil
		functionsTotal, functionsCovered = nil, nil
		lineNumbers = map[int64]struct{}{}
		coveredLineNumbers = map[int64]struct{}{}
		hitLineNumbers = map[int64]struct{}{}
		branchRecords = map[string]int64{}
		functionDecls = map[string]lcovFunctionDecl{}
		functionHits = map[string][]int64{}
	}
	for _, raw := range strings.Split(string(body), "\n") {
		line := strings.TrimSpace(raw)
		if line == "end_of_record" {
			flush()
			continue
		}
		key, value, found := strings.Cut(line, ":")
		if !found {
			continue
		}
		switch key {
		case "SF":
			flush()
			path := strings.TrimSpace(value)
			currentPath = &path
		case "DA":
			parts := strings.Split(value, ",")
			lineNumber, err := strconv.ParseInt(strings.TrimSpace(parts[0]), 10, 64)
			if err != nil {
				continue
			}
			lineNumbers[lineNumber] = struct{}{}
			if len(parts) > 1 {
				hits, hitErr := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64)
				if hitErr == nil {
					hitLineNumbers[lineNumber] = struct{}{}
				}
				if hitErr == nil && hits > 0 {
					coveredLineNumbers[lineNumber] = struct{}{}
				}
			}
		case "BRDA":
			// BRDA:line,block,branch,taken: taken "-" is a block that never ran, a measured 0. A record whose taken field is
			// neither holds no hit count (-1).
			parts := strings.Split(value, ",")
			if len(parts) != 4 {
				continue
			}
			hits := int64(-1)
			if taken := strings.TrimSpace(parts[3]); taken == "-" {
				hits = 0
			} else if parsed, err := strconv.ParseInt(taken, 10, 64); err == nil && parsed >= 0 {
				hits = parsed
			}
			branchRecords[strings.TrimSpace(parts[0])+","+strings.TrimSpace(parts[1])+","+strings.TrimSpace(parts[2])] = hits
		case "FN":
			if decl, ok := lcovFunctionDeclOf(value); ok {
				functionDecls[strings.TrimSpace(value)] = decl
			}
		case "FNDA":
			hitsText, name, ok := strings.Cut(value, ",")
			if !ok {
				continue
			}
			if hits, err := strconv.ParseInt(strings.TrimSpace(hitsText), 10, 64); err == nil && hits >= 0 {
				functionHits[strings.TrimSpace(name)] = append(functionHits[strings.TrimSpace(name)], hits)
			}
		case "LF":
			linesTotal = parseOptionalInt64(value)
		case "LH":
			linesCovered = parseOptionalInt64(value)
		case "BRF":
			branchesTotal = parseOptionalInt64(value)
		case "BRH":
			branchesCovered = parseOptionalInt64(value)
		case "FNF":
			functionsTotal = parseOptionalInt64(value)
		case "FNH":
			functionsCovered = parseOptionalInt64(value)
		}
	}
	flush()
	if len(files) == 0 {
		return coverageSnapshotRow{}, ErrGitHubTestsReportInvalid
	}
	var aggregateLinesTotal, aggregateLinesCovered int64
	var aggregateBranches, aggregateFunctions lcovCountAggregate
	serviceCounts := map[string]int{}
	serviceOrder := make([]string, 0)
	// The total and the covered count are known apart: the total from LF or DA records, the covered count from LH, from DA hit
	// records that cover every counted line, or from a known zero total. A file with a total and no such evidence leaves the
	// covered count unknown (NULL), never 0.
	var hasLineTotal, hasLineHits, hitsUnknown bool
	for _, file := range files {
		totalKnown := file.linesTotal != nil || len(file.lineNumbers) > 0
		fileTotal := int64(len(file.lineNumbers))
		if file.linesTotal != nil {
			fileTotal = *file.linesTotal
		}
		hitsKnown := file.linesCovered != nil || fileTotal == 0 ||
			(len(file.lineNumbers) > 0 && len(file.hitLineNumbers) == len(file.lineNumbers) && fileTotal == int64(len(file.lineNumbers)))
		hasLineTotal = hasLineTotal || totalKnown
		hasLineHits = hasLineHits || file.linesCovered != nil || (totalKnown && hitsKnown)
		hitsUnknown = hitsUnknown || (totalKnown && !hitsKnown)
		aggregateLinesTotal += int64(len(file.lineNumbers))
		if file.linesTotal != nil {
			aggregateLinesTotal += *file.linesTotal - int64(len(file.lineNumbers))
		}
		aggregateLinesCovered += int64(len(file.coveredLineNumbers))
		if file.linesCovered != nil {
			aggregateLinesCovered += *file.linesCovered - int64(len(file.coveredLineNumbers))
		}
		aggregateBranches.add(file.branchEvidence().resolve())
		aggregateFunctions.add(file.functionEvidence().resolve())
		if service := testServiceID(file.path); service != nil {
			if _, seen := serviceCounts[*service]; !seen {
				serviceOrder = append(serviceOrder, *service)
			}
			serviceCounts[*service]++
		}
	}
	if aggregateLinesCovered > aggregateLinesTotal {
		return coverageSnapshotRow{}, ErrGitHubTestsReportInvalid
	}
	var serviceID *string
	bestCount := 0
	for _, service := range serviceOrder {
		if serviceCounts[service] > bestCount {
			value := service
			serviceID = &value
			bestCount = serviceCounts[service]
		}
	}
	format := "lcov"
	row := coverageSnapshotRow{
		RepoID: repoID, RunID: runID, SnapshotID: githubTestsSnapshotID(runID, artifactID, format, reportPath),
		ReportFormat: &format, LinesTotal: presentIf(hasLineTotal, aggregateLinesTotal), LinesCovered: presentIf(hasLineHits && !hitsUnknown, aggregateLinesCovered),
		BranchesTotal: aggregateBranches.totalValue(), BranchesCovered: aggregateBranches.coveredValue(),
		FunctionsTotal: aggregateFunctions.totalValue(), FunctionsCovered: aggregateFunctions.coveredValue(),
		ServiceID: serviceID, OrgID: orgID, LastSynced: normalizedAt,
	}
	row.LineCoveragePct = coveragePercent(row.LinesCovered, row.LinesTotal)
	row.BranchCoveragePct = coveragePercent(row.BranchesCovered, row.BranchesTotal)
	return row, nil
}

func parseOptionalInt64(value string) *int64 {
	parsed, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
	if err != nil {
		return nil
	}
	return &parsed
}

func optionalInt64Value(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

func inferJUnitFramework(suite junitSuite) string {
	for _, item := range suite.Cases {
		path := strings.ToLower(item.File)
		if strings.HasSuffix(path, ".spec.js") || strings.HasSuffix(path, ".spec.ts") || strings.HasSuffix(path, ".test.js") || strings.HasSuffix(path, ".test.ts") {
			return "jest"
		}
		if strings.Contains(item.ClassName, "::") || strings.HasSuffix(path, ".py") {
			return "pytest"
		}
	}
	for _, candidate := range []string{suite.Framework, suite.Runner, suite.Hostname} {
		lower := strings.ToLower(candidate)
		if strings.Contains(lower, "jest") {
			return "jest"
		}
		if strings.Contains(lower, "pytest") {
			return "pytest"
		}
	}
	return "junit"
}

func junitServiceID(suite junitSuite) *string {
	path := suite.File
	if path == "" {
		for _, item := range suite.Cases {
			if item.File != "" {
				path = item.File
				break
			}
		}
	}
	return testServiceID(path)
}

func testServiceID(path string) *string {
	path = strings.TrimPrefix(strings.ReplaceAll(path, "\\", "/"), "./")
	parts := strings.FieldsFunc(path, func(r rune) bool { return r == '/' })
	for index, part := range parts {
		if (part == "services" || part == "apps" || part == "packages") && index+1 < len(parts) {
			return testsOptionalString(parts[index+1])
		}
	}
	if len(parts) > 0 {
		return testsOptionalString(parts[0])
	}
	return nil
}

// githubTestsSuiteID is a JUnit suite's key: the run, the scope (the artifact id before CHAOS-13873, the report slot after), the
// suite name, and, folded in only when it is not 0, the suite's ordinal among the artifact's suites of that name (CHAOS-4508).
func githubTestsSuiteID(runID, scopeID, name string, occurrence int) string {
	suiteID := hashTestIdentifier(runID, scopeID, name, "")
	if occurrence > 0 {
		suiteID = hashTestIdentifier(suiteID, strconv.Itoa(occurrence))
	}
	return suiteID
}

// githubTestsSnapshotID is a coverage snapshot's key: the run, the scope as for githubTestsSuiteID, the format and the report path.
func githubTestsSnapshotID(runID, scopeID, format, reportPath string) string {
	return hashTestIdentifier(runID, scopeID, format, reportPath)
}

func hashTestIdentifier(parts ...string) string {
	digest := sha256.Sum256([]byte(strings.Join(parts, "::")))
	return hex.EncodeToString(digest[:])
}

// countDuplicateTestCases reports how many rows in cases collided on the same
// (SuiteID, CaseName) pair before newJUnitCaseRow/normalizeGitLabNativeTestReport
// disambiguated their case_id with an ordinal suffix (CHAOS-4392). The rows
// are already unique by construction by the time this runs; this exists
// purely to feed the dev_health_cicd_duplicate_test_case_total counter so an
// operator can see how often the collision fires, not to detect or fix
// anything itself.
func countDuplicateTestCases(cases []testCaseResultRow) int {
	seen := make(map[string]struct{}, len(cases))
	duplicates := 0
	for _, row := range cases {
		key := row.SuiteID + "\x00" + row.CaseName
		if _, exists := seen[key]; exists {
			duplicates++
			continue
		}
		seen[key] = struct{}{}
	}
	return duplicates
}

// countDuplicateTestSuites reports how many rows in suites collided on the
// same SuiteName, artifact-wide, before parseJUnitRows'/
// normalizeGitLabNativeTestReport's suiteOccurrence disambiguated their
// suite_id with an ordinal suffix (CHAOS-4508). The rows are already unique
// by construction by the time this runs; this exists purely to feed the
// dev_health_cicd_duplicate_test_suite_total counter so an operator can see
// how often the collision fires, not to detect or fix anything itself.
func countDuplicateTestSuites(suites []testSuiteResultRow) int {
	seen := make(map[string]struct{}, len(suites))
	duplicates := 0
	for _, row := range suites {
		if _, exists := seen[row.SuiteName]; exists {
			duplicates++
			continue
		}
		seen[row.SuiteName] = struct{}{}
	}
	return duplicates
}

// parseOptionalFloat returns nil for an empty or unreadable value. nonFinite is true when the text names NaN, an infinity or
// a value past float64 range: those are stored as NULL too, and the caller counts them (CHAOS-13888).
func parseOptionalFloat(value string) (parsed *float64, nonFinite bool) {
	if value == "" {
		return nil, false
	}
	number, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return nil, errors.Is(err, strconv.ErrRange)
	}
	if math.IsNaN(number) || math.IsInf(number, 0) {
		return nil, true
	}
	return &number, false
}

func parseGitHubTestsTime(value string) *time.Time {
	if value == "" {
		return nil
	}
	parsed, err := time.Parse(time.RFC3339Nano, strings.Replace(value, "Z", "+00:00", 1))
	if err != nil {
		return nil
	}
	parsed = parsed.UTC().Truncate(time.Millisecond)
	return &parsed
}

func cloneTime(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	copy := value.UTC().Truncate(time.Millisecond)
	return &copy
}

func testsOptionalString(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

func looksQuarantined(values ...string) bool {
	haystack := strings.ToLower(strings.Join(values, " "))
	return strings.Contains(haystack, "quarantine") || strings.Contains(haystack, "quarantined") || strings.Contains(haystack, "xfail")
}

func nilIfZero(value int64) *int64 {
	if value == 0 {
		return nil
	}
	return &value
}

// presentIf stores a count that the report really holds, zero included; no line data at all is missing, never 0.
func presentIf(present bool, value int64) *int64 {
	if !present {
		return nil
	}
	return &value
}

func coveragePercent(covered, total *int64) *float64 {
	if covered == nil || total == nil || *total == 0 {
		return nil
	}
	value := float64(*covered) / float64(*total) * 100
	return &value
}

// recordGitHubTestsNonReportMembers counts the members of one parsed artifact
// that are not reports (CHAOS-13193): a bounded counter by extension class and
// one Info line, counts only. It never touches the incomplete list.
func recordGitHubTestsNonReportMembers(client *providerfoundation.HTTPClient, claim Claim, rows githubTestsReportRows) {
	if rows.NonReportJSON+rows.NonReportOther == 0 {
		return
	}
	if client != nil {
		client.Metrics.RecordNonReportMembersSkipped(claim.Provider, claim.Dataset, "json", rows.NonReportJSON)
		client.Metrics.RecordNonReportMembersSkipped(claim.Provider, claim.Dataset, "other", rows.NonReportOther)
	}
	slog.Info(
		"artifact members that are not test reports were skipped",
		"provider", claim.Provider, "dataset", claim.Dataset, "unit", claim.ID,
		"reports_parsed", rows.ReportsParsed, "skipped_json", rows.NonReportJSON, "skipped_other", rows.NonReportOther,
		"suites", len(rows.Suites),
	)
}

// githubTestsSplitExpiredArtifacts separates artifacts GitHub lists as expired from the readable ones. Callers pass the selected,
// newest-per-name set and apply the per-run cap to the readable ones only, so an expired artifact never takes a cap slot, and an
// older attempt's expired copy (already superseded by a newer one of its name) is never seen here.
func githubTestsSplitExpiredArtifacts(items []githubTestsArtifactPayload) (live, expired []githubTestsArtifactPayload) {
	live = make([]githubTestsArtifactPayload, 0, len(items))
	for _, item := range items {
		if item.Expired {
			expired = append(expired, item)
			continue
		}
		live = append(live, item)
	}
	return live, expired
}

// githubTestsSkippedMarkerRecorded reports whether the bounded marker sample already holds this (run, artifact, cause). A
// deterministic skip (expired, oversized, unreadable_archive, a member skip) is recorded once per unit: a run listed again (the
// inclusive boundary of the next search range, or a re-anchored page) must not count its artifact twice. This is the only dedup
// evidence the cursor holds; once the sample is full a revisit of an artifact whose marker was dropped cannot be told apart and
// counts again (the count then errs toward loss, never away from it). artifact_unavailable is counted per failed look.
func githubTestsSkippedMarkerRecorded(records []GitHubTestsSkippedArtifact, runID, artifactID, cause string) bool {
	runID, artifactID = githubTestsTruncateArtifactID(runID), githubTestsTruncateArtifactID(artifactID)
	for _, record := range records {
		if record.RunID == runID && record.ArtifactID == artifactID && githubTestsSkippedArtifactCause(record) == cause {
			return true
		}
	}
	return false
}

// githubTestsIsMemberGuardCause reports whether cause is one of the two size-guard skips of the shared archive parse
// (CHAOS-14030). The GitHub routes record them as report_member observations; GitLab's has no such vocabulary.
func githubTestsIsMemberGuardCause(cause string) bool {
	return cause == githubTestsCompressionRatioCause || cause == githubTestsArchiveEntryCapCause
}

// withoutMemberGuardSkips returns rows with the guard skips removed from Skipped, the issues and the markers, and counted in
// GuardDropped. Every other skip is left as the parse recorded it.
func (rows githubTestsReportRows) withoutMemberGuardSkips() githubTestsReportRows {
	issues := make([]githubTestsReportIssue, 0, len(rows.issues))
	for _, issue := range rows.issues {
		if githubTestsIsMemberGuardCause(issue.evidence.Cause) {
			rows.Skipped -= issue.evidence.Count
			rows.GuardDropped += issue.evidence.Count
			if !slices.Contains(rows.GuardCauses, issue.evidence.Cause) {
				rows.GuardCauses = append(rows.GuardCauses, issue.evidence.Cause)
				slices.Sort(rows.GuardCauses)
			}
			continue
		}
		issues = append(issues, issue)
	}
	rows.issues = issues
	markers := make([]GitHubTestsSkippedArtifact, 0, len(rows.SkippedArtifacts))
	for _, marker := range rows.SkippedArtifacts {
		if !githubTestsIsMemberGuardCause(marker.Cause) {
			markers = append(markers, marker)
		}
	}
	rows.SkippedArtifacts = markers
	return rows
}

// githubTestsReplayDedupMemberCauses are the member skips of the shared archive parse. The parse is deterministic for the same
// bytes, so a (run, artifact, cause) marker already in the sample means the walk read this artifact before.
var githubTestsReplayDedupMemberCauses = []string{
	githubTestsCompressionRatioCause, githubTestsArchiveEntryCapCause,
	githubTestsMalformedCause, githubTestsUnreadableCause, githubTestsUnsafeDoctypeCause,
}

// withoutReplayedMemberSkips takes out the member skips of causes whose marker for (runID, artifactID) is already in
// recorded: a re-anchored or peeled walk read the same artifact again (CHAOS-14030, CHAOS-14223). Blocking skips are left as
// they are.
func (rows githubTestsReportRows) withoutReplayedMemberSkips(recorded []GitHubTestsSkippedArtifact, runID, artifactID string) (githubTestsReportRows, []string) {
	replayed := map[string]bool{}
	for _, cause := range githubTestsReplayDedupMemberCauses {
		if githubTestsSkippedMarkerRecorded(recorded, runID, artifactID, cause) {
			replayed[cause] = true
		}
	}
	if len(replayed) == 0 {
		return rows, nil
	}
	var dropped []string
	issues := make([]githubTestsReportIssue, 0, len(rows.issues))
	for _, issue := range rows.issues {
		if !issue.blocking && replayed[issue.evidence.Cause] {
			rows.Skipped -= issue.evidence.Count
			dropped = append(dropped, issue.evidence.Cause)
			continue
		}
		issues = append(issues, issue)
	}
	rows.issues = issues
	markers := make([]GitHubTestsSkippedArtifact, 0, len(rows.SkippedArtifacts))
	for _, marker := range rows.SkippedArtifacts {
		if !replayed[marker.Cause] {
			markers = append(markers, marker)
		}
	}
	rows.SkippedArtifacts = markers
	return rows, dropped
}
