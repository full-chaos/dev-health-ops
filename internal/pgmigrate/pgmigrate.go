// Package pgmigrate is `dho migrate postgres`: it brings the application's
// PostgreSQL database (the public schema alembic owns) to its head.
//
// The head is not rebuilt from the historical alembic chain. That chain
// (src/dev_health_ops/alembic/versions) is Python, and many of its revisions
// run SQL through the connection and read data, so alembic cannot render it
// as SQL. So the migrator is a BASELINE plus a numbered SQL CHAIN: the baseline
// is the end state of a fresh database at the baseline revision, checked in as
// baseline/head.json -- the schema and the rows the chain seeds, both as pg_dump
// SQL, and the alembic heads it records; every revision after it is a
// sql/<revision>_<slug>.sql file.
//
// The baseline moved ONCE, by decision D6430 (CHAOS-11743): from 0138 (the Python
// upgrade to 0138, executed and captured) to 0162, the schema the 0138 baseline plus
// the chain 0139..0162 builds (TestPostgresBaselineEqualsTheArchivedChain holds the two
// equal). The 0138 baseline and the files 0139..0162 are history in archive/, which
// nothing applies; the binary embeds only archive/chain_manifest.tsv, so it knows
// those revisions and refuses a database that records one as below the baseline.
//
// The chain's end state depends on two settings, and the baseline is the
// combination production runs (read from prod, 2026-09-24): revision 0066,
// the Celery-to-River job-route cutover, applied
// (DEV_HEALTH_ALLOW_CELERY_RIVER_CUTOVER=1, so 0066 is a second head), and the
// River schema named "river" (RIVER_DATABASE_SCHEMA, which revision 0110
// reads). Any other environment either runs that same combination or is
// re-created from this baseline: dho refuses a different setting, naming it,
// before it touches a database.
//
// Upgrade decides from the database's own state:
//   - no alembic_version table and no object (relation, function or type)
//     in any non-system schema: apply the baseline,
//     schema then data, and then every .sql revision after it (sql/), all in ONE
//     transaction with the alembic_version updates that record them, so an
//     interrupted or failed run leaves nothing behind (as Python's Alembic walk:
//     CHAOS-7291);
//   - alembic_version holds every baseline head and no later revision, but
//     tables the baseline creates are absent: schema_mismatch, refused;
//   - alembic_version holds every baseline head (or a chain revision that
//     continues it): apply the .sql revisions after the one it holds (sql/), ALL in
//     one transaction together with the alembic_version updates (a failing revision
//     rolls the whole walk back to the revision the run started from);
//   - alembic_version records a revision this build does not know (its embedded
//     Alembic walk, its baseline heads and its chain are the ones it knows), however
//     many baseline heads it also records: refused as ahead of the build, naming the
//     unknown revisions, before anything else is decided. A newer build migrated the
//     database (an image was rolled back onto it), and dho never downgrades;
//   - alembic_version without every baseline head: refused, naming what the database
//     holds and what is required -- below the baseline (it records a revision before
//     0162: bring it to 0162 with a build from before the squash first), or without the
//     River cutover;
//   - objects but no alembic_version: a database this migrator
//     did not create, refused.
package pgmigrate

import (
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
)

// CutoverEnv gates revision 0066 in the Python upgrade
// (src/dev_health_ops/migrate.py): exactly "1" authorizes the cutover.
const CutoverEnv = "DEV_HEALTH_ALLOW_CELERY_RIVER_CUTOVER"

// RiverSchemaEnv names the River schema; revision 0110 reads it.
const RiverSchemaEnv = "RIVER_DATABASE_SCHEMA"

// defaultRiverSchema is what 0110 (and internal/platform/config) use when
// RiverSchemaEnv is blank.
const defaultRiverSchema = "river"

//go:embed baseline/head.json
var baselineFile []byte

//go:embed sql
var chainFiles embed.FS

//go:embed archive/chain_manifest.tsv
var archiveManifestFile []byte

func mustParseArchive(data []byte) []ChainFile {
	var out []ChainFile
	for _, line := range strings.Split(strings.TrimSuffix(string(data), "\n"), "\n") {
		fields := strings.Split(line, "\t")
		if len(fields) != 3 || chainName.FindStringSubmatch(fields[2]) == nil || chainName.FindStringSubmatch(fields[2])[1] != fields[0] {
			panic(fmt.Sprintf("pgmigrate: archive/chain_manifest.tsv line %q is not <revision><TAB><sha256><TAB><revision>_<slug>.sql", line))
		}
		out = append(out, ChainFile{Revision: fields[0], Name: fields[2]})
	}
	return out
}

// ArchivedChain is the chain revisions the baseline replaced (archive/chain_manifest.tsv), in order: revision and file
// name, no SQL.
func ArchivedChain() []ChainFile { return mustParseArchive(archiveManifestFile) }

// FrozenHead is the last revision the Python-recorded goldens cover (CHAOS-10365 froze them; no tool can record
// them again). The chain up to and including it equals those goldens byte for byte and is never edited. A revision
// above it is Go-only: the Go-owned checks in chain_tail_test.go judge it, and the frozen comparisons run on the
// chain through FrozenHead (ChainThrough), never on the full chain.
const FrozenHead = "0152"

// chainFS is where LoadChain and LoadDownChain read the chain (layout sql/ and sql/down/). nil is the embedded
// chain; only tests install another, through export_test.go.
var chainFS atomic.Pointer[fs.FS]

func chainSource() fs.FS {
	if installed := chainFS.Load(); installed != nil {
		return *installed
	}
	return chainFiles
}

// ChainThrough is the chain files with a revision at or below revision, in order.
func ChainThrough(chain []ChainFile, revision string) []ChainFile {
	var out []ChainFile
	for _, file := range chain {
		if !revisionLess(revision, file.Revision) {
			out = append(out, file)
		}
	}
	return out
}

// ChainAbove is the chain files with a revision above revision, in order.
func ChainAbove(chain []ChainFile, revision string) []ChainFile {
	var out []ChainFile
	for _, file := range chain {
		if revisionLess(revision, file.Revision) {
			out = append(out, file)
		}
	}
	return out
}

// Baseline is the head: the combination production runs.
type Baseline struct {
	// Cutover and RiverSchema are the settings the baseline was captured
	// with; dho refuses an environment that sets them differently.
	Cutover     bool   `json:"cutover"`
	RiverSchema string `json:"river_schema"`
	// Heads are the alembic_version rows a fresh upgrade records.
	Heads []string `json:"heads"`
	// Schema and Data are pg_dump plain-format SQL (schema only; data only as
	// column INSERTs), sanitized by SanitizeDump.
	Schema string `json:"schema"`
	Data   string `json:"data"`
}

// LoadBaseline returns the checked-in head.
func LoadBaseline() (Baseline, error) {
	var baseline Baseline
	if err := json.Unmarshal(baselineFile, &baseline); err != nil {
		return Baseline{}, fmt.Errorf("decode the baseline: %w", err)
	}
	if len(baseline.Heads) == 0 || baseline.RiverSchema == "" || !strings.Contains(baseline.Schema, "CREATE TABLE") {
		return Baseline{}, fmt.Errorf("the baseline is malformed (%d heads, river schema %q)", len(baseline.Heads), baseline.RiverSchema)
	}
	return baseline, nil
}

// Settings are the two environment values the chain's end state depends on,
// read the way the Python upgrade reads them.
type Settings struct {
	Cutover     bool
	RiverSchema string
}

// ReadSettings reads CutoverEnv (exactly "1" authorizes) and RiverSchemaEnv
// (blank falls back to "river", as 0110 does).
func ReadSettings(lookup func(string) (string, bool)) Settings {
	raw, present := lookup(CutoverEnv)
	schema, _ := lookup(RiverSchemaEnv)
	if strings.TrimSpace(schema) == "" {
		schema = defaultRiverSchema
	}
	return Settings{Cutover: present && raw == "1", RiverSchema: schema}
}

// SettingsMismatchError is the refusal for an environment whose settings
// differ from the ones the baseline was captured with.
type SettingsMismatchError struct{ Mismatches []string }

func (e SettingsMismatchError) Error() string {
	return "the environment does not match the PostgreSQL head baseline (production's settings): " +
		strings.Join(e.Mismatches, "; ") +
		". Run with production's settings, or re-create this database from the baseline"
}

// CheckSettings refuses settings that differ from the baseline's.
func CheckSettings(settings Settings, baseline Baseline) error {
	var mismatches []string
	if settings.Cutover != baseline.Cutover {
		mismatches = append(mismatches, fmt.Sprintf("the River cutover (revision 0066) %s expected, %s=%s found",
			map[bool]string{true: "applied is", false: "not applied is"}[baseline.Cutover], CutoverEnv,
			map[bool]string{true: "1", false: "unset"}[settings.Cutover]))
	}
	if settings.RiverSchema != baseline.RiverSchema {
		mismatches = append(mismatches, fmt.Sprintf("River schema %q expected, %q found (%s)", baseline.RiverSchema, settings.RiverSchema, RiverSchemaEnv))
	}
	if len(mismatches) > 0 {
		return SettingsMismatchError{Mismatches: mismatches}
	}
	return nil
}

// ChainFile is one revision after the head. Its file name is
// "<revision>_<slug>.sql"; revision is what alembic_version records.
type ChainFile struct {
	Revision string
	Name     string
	SQL      string
}

var chainName = regexp.MustCompile(`^([0-9]{4,})_[a-z0-9_]+\.sql$`)

var chainHeader = regexp.MustCompile(`^-- (?:Alembic )?[Rr]evision ([0-9]{4,})(?: \(down_revision ([0-9]{4,})\))?`)

// revisionLess orders revisions as integers: "10000" is after "9999". Every revision is digits only
// (chainName), so a string compare is wrong as soon as two widths meet.
func revisionLess(a, b string) bool {
	x, _ := strconv.ParseUint(a, 10, 64)
	y, _ := strconv.ParseUint(b, 10, 64)
	return x < y
}

func sortChain(chain []ChainFile) {
	sort.SliceStable(chain, func(i, j int) bool { return revisionLess(chain[i].Revision, chain[j].Revision) })
}

// LoadChain returns the revisions after the head, in order. It fails closed on a chain Decide would
// apply wrongly (it applies only the files after the recorded head): a duplicate revision, a gap,
// a file whose first line does not name its revision and its down_revision, or a down_revision that
// is not the predecessor (the first file continues the baseline's application head).
func LoadChain() ([]ChainFile, error) {
	source := chainSource()
	entries, err := fs.ReadDir(source, "sql")
	if err != nil {
		return nil, err
	}
	var chain []ChainFile
	for _, entry := range entries {
		if entry.IsDir() || path.Ext(entry.Name()) != ".sql" {
			continue
		}
		match := chainName.FindStringSubmatch(entry.Name())
		if match == nil {
			return nil, fmt.Errorf("sql/%s is not named <revision>_<slug>.sql", entry.Name())
		}
		if _, err := strconv.ParseUint(match[1], 10, 64); err != nil {
			return nil, fmt.Errorf("sql/%s: the revision is not a number: %w", entry.Name(), err)
		}
		data, err := fs.ReadFile(source, "sql/"+entry.Name())
		if err != nil {
			return nil, err
		}
		chain = append(chain, ChainFile{Revision: match[1], Name: entry.Name(), SQL: string(data)})
	}
	sortChain(chain)
	if err := checkChain(chain); err != nil {
		return nil, err
	}
	return chain, nil
}

func checkChain(chain []ChainFile) error {
	if len(chain) == 0 {
		return nil
	}
	baseline, err := LoadBaseline()
	if err != nil {
		return fmt.Errorf("load the baseline to check the chain: %w", err)
	}
	return checkChainAfter(chain, applicationHead(baseline))
}

// checkChainAfter checks chain as the continuation of previous.
func checkChainAfter(chain []ChainFile, previous string) error {
	for index, file := range chain {
		if index > 0 && chain[index-1].Revision == file.Revision {
			return fmt.Errorf("sql/: revision %s has more than one file (%s, %s)", file.Revision, chain[index-1].Name, file.Name)
		}
		have, _ := strconv.ParseUint(file.Revision, 10, 64)
		before, err := strconv.ParseUint(previous, 10, 64)
		if err != nil {
			return fmt.Errorf("sql/: the revision before %s is %q, not a number", file.Name, previous)
		}
		if have != before+1 {
			return fmt.Errorf("sql/: gap in the chain: revision %s follows %s, want %0*d", file.Revision, previous, len(previous), before+1)
		}
		header, _, _ := strings.Cut(file.SQL, "\n")
		match := chainHeader.FindStringSubmatch(header)
		if match == nil || match[2] == "" {
			return fmt.Errorf("sql/%s: the first line must be a header naming the revision and its down_revision, \"-- Revision %s (down_revision %s)\"", file.Name, file.Revision, previous)
		}
		if match[1] != file.Revision {
			return fmt.Errorf("sql/%s: the header names revision %s, the file name says %s", file.Name, match[1], file.Revision)
		}
		if match[2] != previous {
			return fmt.Errorf("sql/%s: down_revision %s is not the predecessor %s", file.Name, match[2], previous)
		}
		previous = file.Revision
	}
	return nil
}

// State is what a database holds before an upgrade.
type State int

const (
	// StateEmpty: no alembic_version and no object in a non-system schema.
	StateEmpty State = iota
	// StateAtHead: every baseline head (or a chain revision after it) is recorded.
	StateAtHead
	// StateBelowHead: alembic_version lacks a baseline head.
	StateBelowHead
	// StateForeign: objects but no alembic_version.
	StateForeign
	// StateSchemaMismatch: alembic_version records the baseline heads and no
	// later revision, but tables the baseline creates are absent.
	StateSchemaMismatch
	// StateAheadOfBuild: alembic_version records a revision this build does not
	// know: a newer build migrated the database (an image was rolled back onto it).
	StateAheadOfBuild
	// StateAuthSchemaMismatch: objects but no alembic_version, and the auth
	// migrator's lineage sits in a schema other than the configured auth schema.
	StateAuthSchemaMismatch
	// StateChainRevisionUnapplied: alembic_version is at or above the ledger
	// revision, and a chain revision at or below the recorded head has no ledger
	// row (or the ledger table is absent).
	StateChainRevisionUnapplied
	// StateChainRevisionSHAMismatch: a ledger row the migrator wrote (source
	// apply) records a sha256 other than the build's file for that revision.
	StateChainRevisionSHAMismatch
)

// LedgerTable is the applied-revision ledger; the chain revision whose file is
// named *_add_dho_chain_applied.sql creates it.
const LedgerTable = "dho_chain_applied"

const ledgerFileSuffix = "_add_" + LedgerTable + ".sql"

// LedgerRow is one ledger row as observe reads it: SHA256 is "" for a seed row.
type LedgerRow struct {
	SHA256 string
	Seed   bool
}

// ledgerIndex is the position of the ledger revision in chain, or -1 when this
// chain does not carry it.
func ledgerIndex(chain []ChainFile) int {
	for index, file := range chain {
		if strings.HasSuffix(file.Name, ledgerFileSuffix) {
			return index
		}
	}
	return -1
}

// FileSHA256 is the sha256 of a chain file's SQL, the value chain_manifest.tsv
// and the ledger record.
func FileSHA256(file ChainFile) string {
	sum := sha256.Sum256([]byte(file.SQL))
	return hex.EncodeToString(sum[:])
}

// Observation is what Decide needs to know about a database.
type Observation struct {
	HasVersionTable bool
	Versions        []string
	// Objects counts the relations, functions and types outside the system
	// schemas and outside extensions; an index, a sequence, a function, an
	// enum or a River table each makes the database not empty.
	Objects int
	// PublicTables names the ordinary and partitioned tables in public.
	PublicTables []string
	// AuthConfigured is the auth schema name this migrator was given (default auth).
	AuthConfigured string
	// AuthSchema is the configured auth schema when it holds the lineage's
	// bookkeeping table and so is not counted in Objects ("" otherwise);
	// AuthObjects is how many objects it holds.
	AuthSchema  string
	AuthObjects int
	// AuthLineageElsewhere is a schema other than the configured one that holds
	// the auth lineage's bookkeeping table under a name the auth migrator could
	// own ("" when none); set only for a database without alembic_version.
	AuthLineageElsewhere string
	// HasLedger reports whether public.dho_chain_applied exists; Ledger holds
	// its rows by revision.
	HasLedger bool
	Ledger    map[string]LedgerRow
}

// Plan is the decision Upgrade acts on.
type Plan struct {
	State   State
	Missing []string
	// MissingTables are the baseline tables a StateSchemaMismatch database lacks.
	MissingTables []string
	// ApplicationHead is the revision the chain continues from.
	ApplicationHead string
	Pending         []ChainFile
	// Unknown are the recorded revisions this build does not know
	// (StateAheadOfBuild), sorted.
	Unknown []string
	// AuthSchemaFound is the schema StateAuthSchemaMismatch found.
	AuthSchemaFound string
	// Unapplied are the chain revisions at or below the recorded head with no
	// ledger row (StateChainRevisionUnapplied); LedgerAbsent is set when the
	// ledger table itself is missing.
	Unapplied    []string
	LedgerAbsent bool
	// SHAMismatch are the revisions whose apply row records another file
	// (StateChainRevisionSHAMismatch).
	SHAMismatch []string
}

// applicationHead is the baseline head the chain continues: the one that is
// not the cutover revision.
func applicationHead(baseline Baseline) string {
	for _, head := range baseline.Heads {
		if head != cutoverRevision {
			return head
		}
	}
	return ""
}

// cutoverRevision is the alembic revision the cutover variant adds as a
// second head.
const cutoverRevision = "0066"

// Decide classifies a database. known is every revision this build knows (see
// KnownRevisions); a recorded revision outside it makes the database ahead of this
// build and is refused before anything else is decided: dho never downgrades, and
// applying the chain over a database a newer build migrated is not an upgrade.
func Decide(observation Observation, baseline Baseline, chain []ChainFile, known map[string]bool) Plan {
	if !observation.HasVersionTable {
		if observation.Objects == 0 {
			return Plan{State: StateEmpty, ApplicationHead: applicationHead(baseline), Pending: chain}
		}
		if observation.AuthLineageElsewhere != "" {
			return Plan{State: StateAuthSchemaMismatch, AuthSchemaFound: observation.AuthLineageElsewhere}
		}
		return Plan{State: StateForeign}
	}
	if unknown := unknownRevisions(observation.Versions, known); len(unknown) > 0 {
		return Plan{State: StateAheadOfBuild, Unknown: unknown}
	}
	recorded := map[string]bool{}
	for _, version := range observation.Versions {
		recorded[version] = true
	}
	// A recorded chain revision stands for the application head it replaced.
	current := applicationHead(baseline)
	position := -1
	for index, file := range chain {
		if recorded[file.Revision] {
			current, position = file.Revision, index
		}
	}
	var missing []string
	for _, head := range baseline.Heads {
		if head == applicationHead(baseline) && position >= 0 {
			continue
		}
		if !recorded[head] {
			missing = append(missing, head)
		}
	}
	if len(missing) > 0 {
		return Plan{State: StateBelowHead, Missing: missing}
	}
	// With no chain revision recorded, the database claims exactly the
	// baseline, so the baseline's tables must be there: alembic_version rows
	// alone do not prove the schema. Once a chain revision is recorded, a
	// revision may have dropped a baseline table, and alembic_version is
	// trusted as Alembic trusts it.
	if position < 0 {
		present := map[string]bool{}
		for _, table := range observation.PublicTables {
			present[table] = true
		}
		var absent []string
		for _, table := range baseline.Tables() {
			if !present[table] {
				absent = append(absent, table)
			}
		}
		if len(absent) > 0 {
			return Plan{State: StateSchemaMismatch, MissingTables: absent}
		}
	}
	if plan, refused := checkLedger(observation, chain, position); refused {
		return plan
	}
	return Plan{State: StateAtHead, ApplicationHead: current, Pending: chain[position+1:]}
}

// checkLedger judges the ledger of a database whose recorded chain position is
// position. Below the ledger revision there is no ledger to judge. At or above it,
// every chain revision through position needs a row, and a row the migrator wrote
// (apply) must carry the build file's sha256; a seed row has no sha and is never
// compared.
func checkLedger(observation Observation, chain []ChainFile, position int) (Plan, bool) {
	ledger := ledgerIndex(chain)
	if ledger < 0 || position < ledger {
		return Plan{}, false
	}
	if !observation.HasLedger {
		var all []string
		for _, file := range chain[:position+1] {
			all = append(all, file.Revision)
		}
		return Plan{State: StateChainRevisionUnapplied, Unapplied: all, LedgerAbsent: true}, true
	}
	var unapplied, mismatch []string
	for _, file := range chain[:position+1] {
		row, ok := observation.Ledger[file.Revision]
		switch {
		case !ok:
			unapplied = append(unapplied, file.Revision)
		case !row.Seed && row.SHA256 != FileSHA256(file):
			mismatch = append(mismatch, file.Revision)
		}
	}
	if len(unapplied) > 0 {
		return Plan{State: StateChainRevisionUnapplied, Unapplied: unapplied}, true
	}
	if len(mismatch) > 0 {
		return Plan{State: StateChainRevisionSHAMismatch, SHAMismatch: mismatch}, true
	}
	return Plan{}, false
}

// unknownRevisions are the recorded revisions outside known, sorted. A nil known
// is a programming error, not "everything is known": it would silently switch the
// refusal off.
func unknownRevisions(recorded []string, known map[string]bool) []string {
	if known == nil {
		panic("pgmigrate: Decide needs the set of revisions this build knows")
	}
	var unknown []string
	for _, revision := range recorded {
		if !known[revision] {
			unknown = append(unknown, revision)
		}
	}
	sort.Strings(unknown)
	return unknown
}

// AheadOfBuildError is the refusal for a database that records a revision this build
// does not know.
type AheadOfBuildError struct {
	Recorded []string
	Unknown  []string
}

func (e AheadOfBuildError) Error() string {
	return fmt.Sprintf("the database records revision(s) %v that this build does not know (alembic_version holds %v): "+
		"it was migrated by a newer build (an image rolled back?). dho never downgrades: run the build that knows them, "+
		"or restore the database from a backup. Nothing was changed", e.Unknown, e.Recorded)
}

// BelowBaselineError is the refusal for a database that records the River cutover and a revision before the
// baseline: the squashed baseline cannot be applied over it, and its pending revisions are history.
type BelowBaselineError struct {
	Recorded []string
	Baseline string
}

func (e BelowBaselineError) Error() string {
	return fmt.Sprintf("the PostgreSQL schema is below the squashed baseline %s: alembic_version holds %v. "+
		"This build upgrades only an empty database or one at %s or later. Run `dho migrate postgres` from a build before the squash "+
		"(CHAOS-11743) to reach %s first, or re-create the database. Nothing was changed", e.Baseline, e.Recorded, e.Baseline, e.Baseline)
}

// BelowHeadError is the refusal for a database below the head.
type BelowHeadError struct {
	Recorded []string
	Missing  []string
}

func (e BelowHeadError) Error() string {
	detail := ""
	for _, missing := range e.Missing {
		if missing == cutoverRevision {
			detail = " The River cutover (revision 0066) is expected, as in production, and is not applied."
		}
	}
	return fmt.Sprintf("the PostgreSQL schema is below the head: alembic_version holds %v and lacks %v.%s "+
		"dho upgrades an empty database and one at the baseline revision or later; bring the database to the baseline with production's settings first",
		e.Recorded, e.Missing, detail)
}

// ForeignDatabaseError is the refusal for a database with objects but no
// alembic_version.
type ForeignDatabaseError struct{ Objects int }

func (e ForeignDatabaseError) Error() string {
	return fmt.Sprintf("the database holds %d object(s) (relations, functions or types, in any schema but the system ones) but no public.alembic_version table; refusing to apply the head over a database this migrator did not create", e.Objects)
}

// AuthSchemaMismatchError is the refusal for a database that holds the auth
// migrator's own lineage in a schema other than the one this migrator was told
// (AUTH_DATABASE_SCHEMA): the two migrators disagree about the auth schema's
// name. It is a refusal with its own cause, so the operator learns what to set
// instead of reading a generic foreign-database message.
type AuthSchemaMismatchError struct {
	Found      string
	Configured string
	Objects    int
}

func (e AuthSchemaMismatchError) Error() string {
	return fmt.Sprintf("the database holds %d object(s) and the auth migrator's lineage in schema %q, but %s names %q for this migrator; "+
		"set %s=%s for the ops migrator (the value auth-migrate runs with); if %q is not the auth schema this database is foreign; "+
		"refusing to apply the head", e.Objects, e.Found, AuthSchemaEnv, e.Configured, AuthSchemaEnv, e.Found, e.Found)
}

// ChainRevisionUnappliedError is the refusal for a database whose
// alembic_version claims chain revisions the ledger has no row for.
type ChainRevisionUnappliedError struct {
	Recorded     []string
	Unapplied    []string
	LedgerAbsent bool
}

func (e ChainRevisionUnappliedError) Error() string {
	if e.LedgerAbsent {
		return fmt.Sprintf("alembic_version records %v, at or above the revision that creates public.%s, but the table is absent: "+
			"the database does not show which chain revisions ran. Nothing was changed", e.Recorded, LedgerTable)
	}
	return fmt.Sprintf("alembic_version records %v, but public.%s has no row for chain revision(s) %v at or below it: "+
		"they were never applied by dho (a hand-set alembic_version, or a revision merged below the head). Nothing was changed",
		e.Recorded, LedgerTable, e.Unapplied)
}

// ChainRevisionSHAMismatchError is the refusal for a database whose ledger
// records, for a revision the migrator applied, another file than the build's.
type ChainRevisionSHAMismatchError struct {
	Recorded  []string
	Revisions []string
}

func (e ChainRevisionSHAMismatchError) Error() string {
	return fmt.Sprintf("public.%s records chain revision(s) %v as applied from a file whose sha256 differs from this build's "+
		"(another build applied a different file under the same number; alembic_version holds %v). Nothing was changed",
		LedgerTable, e.Revisions, e.Recorded)
}

// SchemaMismatchError is the refusal for a database whose alembic_version
// records the baseline heads while tables the baseline creates are absent.
type SchemaMismatchError struct {
	Recorded      []string
	MissingTables []string
}

func (e SchemaMismatchError) Error() string {
	shown := e.MissingTables
	more := ""
	if len(shown) > 10 {
		shown, more = shown[:10], fmt.Sprintf(" and %d more", len(e.MissingTables)-10)
	}
	return fmt.Sprintf("alembic_version records %v, but %d table(s) the head creates are absent: %v%s; "+
		"refusing to treat this database as at the head", e.Recorded, len(e.MissingTables), shown, more)
}

// baselineTable matches a table the baseline schema creates.
var baselineTable = regexp.MustCompile(`(?m)^CREATE TABLE public\.(\w+) \(`)

// Tables names the tables the baseline schema creates, in dump order.
func (b Baseline) Tables() []string {
	var tables []string
	for _, match := range baselineTable.FindAllStringSubmatch(b.Schema, -1) {
		tables = append(tables, match[1])
	}
	return tables
}

// SanitizeDump turns pg_dump plain output into SQL a driver can execute. It
// removes only what a driver cannot run or what differs between two dumps of
// the same database: the psql meta-commands \restrict and \unrestrict (their
// key is random per dump), and `SET transaction_timeout`, which only
// PostgreSQL 17+ accepts. Everything else, comments included, stays: a line
// that starts with "--" can be part of a function body or a string value.
func SanitizeDump(dump string) string {
	var out []string
	for _, line := range strings.Split(dump, "\n") {
		switch {
		case strings.HasPrefix(line, `\restrict `), strings.HasPrefix(line, `\unrestrict `),
			strings.HasPrefix(line, "SET transaction_timeout = "):
			continue
		}
		out = append(out, line)
	}
	return strings.Join(out, "\n")
}
