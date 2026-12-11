# Recorded Python/Go parity pairs

`parity_test.go` (`TestCLIOutputParityRecordedPair`) replays each case under `parity/` with `docstools.Run` in a temp work directory (the repository root of the run) and compares exit code, stdout, stderr and every written file byte for byte, and fails on any extra file. Case layout: `args` (one per line, verb first), `rc`, `stdout`, `stderr`, `in/`, `out/`; `{WORK}` is the work directory. The Python side was recorded once, locally, with the scripts as at the parent of the porting commit. Parts follow.

# Recorded Python/Go parity pairs, queue-map verbs

Cases `genqm-*` and `driftqm-*` under `parity/`. The Python side was recorded once from the scripts as they
were at ops `8a47d3e948d99450a614c3ac0fbae11dd2d137a0` (`git rev-parse HEAD`), Python 3.12.3. Each case is replayed by
`TestCLIOutputParityRecordedPair` (exit code, stdout, stderr, written files, no stray files).

Recording: for each case a work directory `$W` receives `in/`, the script is copied to `$W/scripts/` (so its `ROOT` is
`$W`; `check_queue_mapping_docs_drift.py` also needs `gen_queue_mapping_docs.py` beside it), and it runs with cwd `$W`:

| cases | Python command (cwd `$W`) | Go args |
| --- | --- | --- |
| `genqm-*` | `python3 $W/scripts/gen_queue_mapping_docs.py` | `gen-queue-mapping` |
| `driftqm-*` | `python3 $W/scripts/check_queue_mapping_docs_drift.py` | `check-queue-mapping-drift` |


`$W` is replaced by `{WORK}` in `stdout` and `stderr`. `out/` holds each file the script created or changed.
A case with `stderr.traceback` has no `stderr`: Python stopped on an uncaught exception there and printed a traceback.
The Go verb prints exactly the one line in `stderr.traceback` instead (the exception line, `Kind: message`; `{WORK}` is
substituted); the harness compares Go stderr to it exactly and requires exactly one line. Its exit code, stdout and
written files are compared with the Python run as in every other case. No case skips stderr.

`genqm-crlf-doc` and `driftqm-crlf-doc`: the page has CRLF line ends. Python reads text mode (universal newlines) and
writes LF: the drift check passes, the generator writes an LF page. `*-invalid-utf8-*` cases: the file is not UTF-8,
Python raises UnicodeDecodeError (traceback, rc 1, nothing written); Go prints `UnicodeDecodeError: <path>: invalid UTF-8`.

Not a parity pair, by decision: a kind in `registry.json` and `migration-state.json` that no `deployment.json` process
lists in `job_kinds`. Python iterated only the process kinds and passed (rc 0, the kind absent from the table). Go
refuses (rc 1, the kind named) because a guard must not pass a kind it leaves out; `queuemap_guard_test.go` covers it.

Also not a parity pair, by decision (D6129): a kind a process lists in `job_kinds` whose `registry.json` queue is not one
of that process's `queues`. Python generated the page without the kind and passed (rc 0, "Queue mapping docs drift
check passed"). Go refuses (rc 1; `gen-queue-mapping` stderr names the kind, process and queue, stdout empty;
`check-queue-mapping-drift` prints `ERROR: generator failed to render ...` on stdout); the expectation is hand-written in
`TestQueuemapRefusesKindQueueMismatch`, since a recording from Python would say rc 0.

Unicode rows (D6129 amendment): every ported regex and character test, with the Python source it ports.

| Python | Go | Same Unicode semantics | Planted rows |
| --- | --- | --- | --- |
| `KEY_RE` `` `([a-z][a-z_]*(?:\.[a-z][a-z_]*)?)` `` (literal ASCII classes) | `invTxKeyRe`, same pattern | yes, ASCII-only in both | `check-investment-drift-key-word-nonascii` (cafe with e-acute, u-umlaut), `check-investment-drift-key-digit-nonascii` (U+0663), `check-investment-drift-key-nbsp-padded` (U+00A0) |
| `JSON_BLOCK_RE` ```` ```json\s*(.*?)\s*``` ```` (DOTALL) | `invTxJSONBlockRe`, `\s` as `a1PySpace` | yes | `check-investment-drift-json-nbsp-fence` |
| `str.strip()` | `a1Strip` (`a1IsPySpace`) | yes | `check-investment-drift-block-unicode-space` |
| `str.splitlines()` | `invTxSplitLines` | yes (the Python separator set) | `check-investment-drift-block-unicode-space` |
| `sorted()` of str | `sort.Strings` | yes (UTF-8 byte order is code point order) | `genqm-nonascii-names`, `driftqm-nonascii-names` (kind with e-acute) |
| `repr()` of str | `a1Repr`, `a1ListRepr` (`qmList` quotes only the curated ASCII queue names) | yes | none needed (the kind is not repr-ed) |

`queuemap.go` has no regex or character test. `*-nonascii-names`: the kind `sync.cafe` carries an e-acute in all three
JSON files; Python recorded rc 0 and the page row, Go matches.

Deliberate message edits made to the recordings after the run (the Go verb names itself, not the dead script):
`gen_queue_mapping_docs:` -> `gen-queue-mapping:`, `CELERY_CORRESPONDENCE` -> `qmCorrespondence`,
`scripts/gen_queue_mapping_docs.py` -> `internal/cigates/docstools/queuemap.go`, and in the stale-block line
`Run 'python scripts/gen_queue_mapping_docs.py' and commit` -> `Run 'cigate docs gen-queue-mapping' and commit`.

Inputs are synthetic: the nine curated process names with a handful of job kinds.

# Part f1: gen-taxonomy, check-investment-drift

Cases `parity/gen-taxonomy-*` and `parity/check-investment-drift-*`. Recorded once with Python 3.12.3 (`python3 -I -B`) from
the scripts at ops `8a47d3e948d99450a614c3ac0fbae11dd2d137a0^` (`scripts/gen_taxonomy_docs.py`) and `bbc071d61`
(`scripts/check_investment_docs_drift.py`); both read the same inputs, so no case depends on the commit.

Record commands, per case, in a fresh work directory `$W` (cwd `$W`, so the script's `ROOT` is `$W`):

1. Write the files of the case's `in/` into `$W`. They are Markdown pages only (`docs/reference/taxonomies/investment.md`,
   other `docs/**/*.md` for the JSON-example cases).
2. Copy the script to `$W/scripts/` (`git show <commit>:scripts/<script>`). Write `$W/src/dev_health_ops/investment_taxonomy.py`
   as a stub of two set literals, `THEMES = {...}` and `SUBCATEGORIES = {...}`, holding the 5 themes and 15 subcategories in
   the sorted order of `units.SortedThemes` / `units.SortedSubcategories`. Neither script file nor stub is stored here.
3. Run `python3 -I -B $W/scripts/gen_taxonomy_docs.py` (cases `gen-taxonomy-*`, Go args `gen-taxonomy`) or
   `python3 -I -B $W/scripts/check_investment_docs_drift.py` (cases `check-investment-drift-*`, Go args `check-investment-drift`).
4. Store rc, stdout, stderr with `$W` replaced by `{WORK}`, and under `out/` every file the run created or changed
   (`gen-taxonomy` rewrites the page).

Case pages: a base page with the 5 theme rows, the 15 subcategory bullets, the placeholder `theme.subcategory`, a
`src/dev_health_ops/investment_taxonomy.py` mention and a generated block in sorted order. `gen-taxonomy-ok` starts from a
block in reverse order, so the run reorders it. The drift cases delete or add one line (theme, subcategory, theme row,
subcategory bullet), add JSON examples (nested `investment`, invalid JSON, list payload, list-valued field) and order several
`docs/**/*.md` files (`B.md`, `a.md`, `b/z.md`, `b.md`).

Substitutions in recorded text: none. No output of these two verbs names the `.py` file or a Python command.

Cases with `stderr.traceback` (Python died on a traceback; the Go verb prints the one exception line and exits 1):
`gen-taxonomy-missing-doc`, `check-investment-drift-missing-doc`, `check-investment-drift-no-markers`,
`check-investment-drift-bad-mapping-line`, `check-investment-drift-invalid-utf8-page`. `check-investment-drift-json-nan-example`
holds JSON examples with NaN, Infinity and -Infinity (accepted by Python's json.loads, so the keys are checked) and one
with a constant as a key (rejected, the block is skipped).

Differences on purpose:

- The Go verbs read the live registry (`internal/jobs/workgraph/units`), which is sorted; Python read source-literal order
  (the page, and `gen_taxonomy_docs.py`, used the order of the set literal). The stub above has the sorted order, so the
  recording equals the Go output. The real page was regenerated in the sorted order, so the block test compares it exactly.
- "THEMES not found / not a set literal / non-string literal / lacks theme prefix" ValueErrors have no Go equivalent.
- `generated subcategory mapping drift` is not recorded: Python printed the expected dict in set-iteration order (changes with
  `PYTHONHASHSEED`). Go prints it in sorted-key order; `invtaxonomy_guard_test.go` asserts it.
- Python's `str` regex and string classes are Unicode: `\s` (and `str.strip()`) match exactly the code points where
  `str.isspace()` is true (`\t`-`\r`, `\x1c`-`\x1f`, space, `\x85`, `\xa0`, `\u1680`, `\u2000`-`\u200a`, `\u2028`, `\u2029`,
  `\u202f`, `\u205f`, `\u3000`; checked over all code points). The Go port uses the same set (`a1PySpace`, `a1Strip`),
  not Go's `\s` or `unicode.IsSpace` (which lacks `\x1c`-`\x1f`). Cases: `check-investment-drift-json-nbsp-fence` (NBSP,
  U+3000, `\x1c`, `\x1f` around the JSON fence body hide no unknown key) and `check-investment-drift-block-unicode-space`
  (generated-block lines padded with `\x1f`, U+3000, U+2003 U+00A0, U+1680, U+0085 still parse). The other regex in the
  package, the key regex, has only `[a-z_.]` classes (ASCII in Python too); no `\w`, `\d` or `\b` is ported.
- JSON examples decode as in Python: NaN, Infinity and
  -Infinity outside strings are accepted (rewritten to null before Go's decoder); other input Python rejects, Go rejects.

# Part r3: symlinked pages and producer records with a missing field

Recorded with Python 3.12.3 (`python3 -I -B`) from the scripts at ops `28adf8cd` (`check_investment_docs_drift.py`,
`gen_queue_mapping_docs.py`, `check_queue_mapping_docs_drift.py`), same work-directory recipe as the parts above.

`check-investment-drift-symlink-*`, `-dir-named-md`: Python walks `docs` with `Path.rglob("*.md")`, then `read_text()`.
A case with a `symlinks` file (lines `<link> -> <target>`, relative to the link's directory) gets those links made in the
work directory before the run (git keeps a dangling or looping link badly, so they are text). Python 3.12 results:
a symlink to a page is read (`symlink-page-unknown-key`: rc 1, the unknown key reported under the link's name); a symlink
to a directory is not descended (`symlink-dir`: rc 0, the page inside is never read); a dangling `*.md` link is listed
and read (`FileNotFoundError`, rc 1); a directory named `*.md`, real or by link, is listed and read
(`IsADirectoryError`, rc 1, `dir-named-md`, `symlink-to-dir-named-md`); a link loop named `*.md` gives
`OSError: [Errno 40]` (rc 1, `symlink-loop`). The tracebacks are pinned as one line each (`stderr.traceback`).

`genqm-missing-*`, `driftqm-missing-*`: one producer key removed from the first record of the list (or the list itself,
`*-top-*`) in `genqm-ok` / `driftqm-ok` inputs. The Python generator indexes every one of these with `[]`: in
`deployment.json` `processes`, `name`, `queues`, `job_kinds`, `binary`; in `registry.json` `jobs`, `kind`, `queue`,
`timeout_seconds`, `max_attempts`; in `migration-state.json` `jobs`, `kind`, `state`, `route`, `rollback_route`. It reads
none with `.get()`. Each gives `KeyError: '<key>'` (traceback), rc 1, stdout empty, for both verbs (the drift check
catches only `SystemExit`, so the `KeyError` is not turned into an `ERROR:` line).

## Stricter than Python: producer values (RISK-NOTES)

Recorded with the scripts at 28adf8cd, Python 3.12.3, on the `genqm-ok` inputs with the `coverage.c` record changed.
Go refuses each of these (rc 1, stdout empty, one stderr line, no page written); Python generated the page (rc 0)
except where marked. Hand-written rows: `TestQueuemapRefusesNullAndNonIntegerProducerValues`.

| input | Python | Go |
| --- | --- | --- |
| `timeout_seconds` 30.0 | rc 0, cell `30.0` | rc 1 |
| `max_attempts` 30.0 | rc 0, cell `30.0` | rc 1 |
| `timeout_seconds` / `max_attempts` true | rc 0, cell `True` | rc 1 |
| `timeout_seconds` / `max_attempts` "30" | rc 0, cell `30` | rc 1 |
| `timeout_seconds` / `max_attempts` NaN | rc 0, cell `nan` | rc 1 (the JSON parser refuses NaN anywhere in the file) |
| `timeout_seconds` null | rc 0, cell `None` | rc 1 |
| `max_attempts` null | rc 0, cell `None` | rc 1 |
| `state` null | rc 0, `state=`None` ⚠` | rc 1 |
| `route` null | rc 0, `route=`None`` | rc 1 |
| `rollback_route` null | rc 0, `rollback_route=`None`` | rc 1 |
| registry `queue` null | rc 0, the kind left out of its row (cells `—`) | rc 1 |
| registry `kind` null | rc 1, `TypeError: '<' not supported between instances of 'str' and 'NoneType'` | rc 1, other message |

Same as Python (recorded pairs): an absent key (`genqm-missing-registry-queue`, `genqm-missing-state`), a case-folded
key (`genqm-key-case-folded-kind`, `genqm-key-case-folded-queue`) and a Unicode-folded key
(`genqm-key-unicode-folded-state`, U+017F): `KeyError` naming the key, rc 1.

# Recorded Python/Go parity pairs, link and freshness verbs

Cases `check-docs-links-*`, `check-freshness-*` and `check-external-links-*` under `parity/`, and
`argparse-cases.json`. The Python side was recorded once from `scripts/check_docs_links.py`,
`scripts/check_freshness_inventory.py` and `scripts/check_external_links.py` as at ops `8f2e19e471` (frozen under
`refusals/`), with Python 3.14.7 and PyYAML 6.0.3, in a network namespace with no network (`unshare -rn`), so no case
reached the internet. Each script ran from `$W/scripts/` with cwd `$W` (its `ROOT`) and the case's `in/` and `symlinks`
in `$W`; `{E9}` in a path is `é`. `$W` is replaced by `{WORK}`.

A case with `stderr.prefix` has a Python traceback whose message the Go verb does not reproduce word for word (a
PyYAML parser message, a UnicodeDecodeError position): `stderr.python` holds the Python exception text, and the Go
verb prints one line that starts with the text of `stderr.prefix` (`yaml.` for a PyYAML parse error). The dates in
these cases are far in the past or the future, so no recorded output depends on the day it runs; the review cadence
itself is tested with a fixed date.today() in `link_gates_test.go`.

`argparse-cases.json`: for each argument list, the exit code of the script in a work dir holding only an empty
`site/`, and either the argparse error message (exit 2), `help` (usage on stdout, exit 0) or stdout and stderr.
`TestArgumentParsingMatchesPythonArgparse` compares the Go verb with each row.

# validate-inventory-review

Cases `parity/val-*`. Recorded with Python 3.14.7 (`python3.14 -I`, the version CI ran the script on) from
`scripts/validate_docs_inventory_review.py` as at ops `8f2e19e47` (frozen as
`refusals/validate_docs_inventory_review.py.frozen`), the script itself unmodified. Recorded again with 3.12.3: every
rc, stdout, stderr, stderr.traceback and out/ file is byte-identical; only the 72 whole tracebacks (`stderr.python`)
differ, in their frame layout.

Per case, in a fresh work directory `$W`: write the inputs (below), make the links of `symlinks`, pad (below), then run, with cwd `$W`,
`python3 -I pyrun.py validate-inventory-review <script> <args after the verb>` with `PYTHONHASHSEED=0`. `pyrun.py`
sets `sys.argv[0]` to the verb (so argparse names the verb, not the `.py` file) and `exec`s the script as `__main__`.
Store rc and stdout, every file the run created or changed under `out/`, and stderr with `$W`, the script directory and
the recorder directory replaced by `{WORK}`, `{SCRIPTS}` and `{RECORDER}`. When stderr is a traceback it is kept whole
as `stderr.python`, and `stderr.traceback` holds the exception text that ends it (it can be several lines: the
`Inventory review failed:` message is); the Go verb prints exactly that text. Cases `val-x-*` were built from `val-ok`'s
inputs by one edit each; for an accepted edit of the factual JSON the committed TSV and summary were written by the
script's own `_write_factual_tsv` and `_summary`.

Inputs: a case with a `base` file (`val-ok`) starts from that case's `in/`; its own `in/` holds only the files that
differ and is written over it; its `drop` file lists base inputs it does not have (removed). A `.fixture` suffix is
dropped from a name: it marks an input that is not valid JSON. In stored paths `{DOT}` stands for a leading dot (the
`.build` directories, which the repository's ignore rules would drop), `{FF}` and `{FE}` for those raw bytes of a
non-UTF-8 name, and `{E9}` for e-acute (`caseRel` in `parity_test.go`). `placeInputs` in `parity_test.go` does this for every
case; the recording did the same, so the recorded bytes are those of the full inputs.

Padding: the script checks fixed sizes (439 disposition rows: 303 ops, 136 web). A case holds a few rows; its `counts`
file says how many ("disposition ops web"). Before the run, Python's and Go's alike (`ivPadCase` in
`validate_inventory_review_cases_test.go`), the disposition matrix gets the first `303-ops` ops and `136-web` web rows of
the one shared filler file `validate_inventory_filler.tsv` (valid, non-public rows) appended, the web snapshot the same
web rows, and `docs-data/inventory/ops-~pad.tsv` the ops rows under the standard header. A file that is missing or not a regular file is not padded. So the recorded script and the Go verb check the
real constants.

`validate_inventory_argparse.golden.json`: Python 3.14.7 argparse with the script's three options over 5657 argument
vectors (recipe inside). 736 rows differ on 3.12.3 (3.14 reports an ambiguous prefix only when it consumes it, treats
`-1e5` / `-.5x` as negative numbers, splits `-x=y` prefixes at `=`, and prints Unicode 16 characters in repr); each keeps
the 3.12.3 result in `py312` and the Go verb follows 3.14.7. `TestValidateInventoryArgparseMatchesPython` compares exit code, help, usage error and the
`str(Path)` of each value.

The refusal inventory (`refusals/validate-inventory-review.tsv`) maps every line of the frozen script that can refuse
to the cases (run live through the built binary by `TestValidateInventoryRefusalRowsRunLiveThroughTheCLI`) or Go tests
that answer it.

Not recordable, hand-written in `validate_inventory_review_refusals_test.go` with what Python 3.14.7 printed (3.12.3 printed the same):
mode 000 inputs (`PermissionError`; an unreadable IA directory is an empty glob in Python, so every target URL is
non-IA).

Python's order is not fixed in two places: `REQUIRED_DISPOSITION_FIELDS` is a set (the "missing <field>" lines of one
row come in hash order; Go uses a fixed order, the cases were recorded with `PYTHONHASHSEED=0` and have one missing
field per row) and `LIST_FIELDS` (which list field's `TypeError` comes first when two are bad).

## Stricter than Python (RISK-NOTES)

The Go verb refuses these (exit 1, no stdout, one stderr line `cigate: refused (stricter than the Python checker): ...`);
`TestValidateInventoryStricterThanPython` pins each.

| input | Python 3.14.7 (and 3.12.3) |
| --- | --- |
| a JSON string with a lone surrogate (`\ud800`) in a field the TSV writes | rc 1, `UnicodeEncodeError` (now: the field reads as U+FFFD and the snapshot is stale: rc 1, `ValueError`) |
| the same in a key nothing writes | rc 0 (unchanged) |
| JSON nested deeper than 200 | rc 0 (unchanged; deeper than 500 is refused) |
| `publication_classification` / `artifact_type` values of mixed types (None next to str) | rc 1, `TypeError: '<' not supported ...` |
| two or more numeric (bool/int/float) classification or artifact-type values | sorts them; rc 0 when the snapshots match |
| `rows` a str, an empty str, or an object; a row given as a list of pairs | iterates it (`dict()` of the items); rc 0 or rc 1 by shape |
| a non-UTF-8 file name the `ops-*.tsv` or `*.tsv` glob matches (one it does not match is skipped, as Python skips it: `val-x-nonutf8-names-glob-misses`) | rc 0 |

# Part c1: check-built-site-links, check-docs-search

Cases `parity/links-*`, `parity/search-*` and the helper corpora under `helpers/`. Recorded once with
Python 3.14.7 (`python3.14 -I -B`, Unicode 16.0.0: the Python the CI jobs run, set up as `python-version: '3.14'`) from `scripts/check_built_site_links.py`
and `scripts/check_docs_candidate_search.py` at ops `a64af6106a44`
(`git show a64af6106a44:scripts/<script>`). The two scripts and their tests under `tests/docs` are not part of the recording.
(The facts check was ported separately as `check-candidate-facts`, with its own refusal inventory under `testdata/refusals/`.)

Record recipe, per case, in a fresh work directory `$W` (cwd `$W`): write the files of the
case's `in/` into `$W` (a `.fixture` suffix is dropped; `symlinks` lines `<link> -> <target>` are made after), copy the script to
`$W/scripts/`, run `python3 -I -B $W/scripts/<script> <args>` (`{WORK}` in `args` is `$W`), store rc, stdout and stderr with `$W`
replaced by `{WORK}`, and under `out/` every file the run created or changed (the search report).

Cases with `stderr.traceback`: Python died on an uncaught exception (a traceback); the Go verb prints the one exception line
instead. One of those lines is edited on purpose: for `UnicodeDecodeError` Go names the file, Python the byte position
(`links-invalid-utf8-page`).

| Go verb | Python | cases |
| --- | --- | --- |
| `check-built-site-links` | `check_built_site_links.py` | `links-*`: Unicode `\b` before `href=`/`src=`/`id=` (the `\w` of a non-ASCII letter, digit or underscore blocks the match; a rejected match restarts one character on), same-page anchors skipped when `--site-dir` is relative (`relative_to` of a relative path on a resolved one raises), `Path.resolve()` of symlinks, loops and NUL, `urlsplit` ValueErrors, `rglob` order and symlinked directories, unreadable pages |
| `check-docs-search` | `check_docs_candidate_search.py` | `search-*`: ranking, stemming, double `html.unescape`, tag stripping, `str.lower` with final sigma and U+0130, URL normalisation, every `max_rank` form, the TSV report bytes (tab dialect, `\r\n`), error order |

Helper corpora (`helpers/*.jsonl`, rows `{"in", "out"}` or `{"in", "err"}`), each replayed by `dc_helpers_test.go`:
`urlsplit` (4784 strings of URL pieces, control characters, brackets, fullwidth characters), `unquote` (4116, invalid UTF-8
escapes), `unescape` (11402, with the 4300-digit integer limit, every HTML5 entity name with and without `;` and with a suffix, numeric references), `lower` (6625,
final-sigma contexts), `floatrepr` (523), `csvrow` (3000 rows, `csv.writer(delimiter="\t")`), `normalize` (34, `_normalize_url`), `jsonloads` (83: number forms, the 4300-digit limit with and without a sign, repeated keys, escapes, depth), `pathops` (125 named rows, pinned: `str(Path(p))`, `.parent`, `.suffix`, `Path(a) / b`, `relative_to` over strings with `..`, `.`, `//`, trailing slashes, absolute and empty parts; the table of path string to Python result), `realpath` (one tree of 16 links, 60 queries relative and absolute: chains, loops, dangling, `..` after a link).
The tables below and the corpora were recorded again with 3.14.7 after the first review round found that 3.12.3 differs from it in `Path.suffix` (a trailing dot is a suffix), `Path.resolve()` (a symlink loop is no error), `Path.exists()`/`is_dir()`/`is_file()` (any error is false) and the `os.lstat` NUL message. `pytables/lower.tsv` (every code point whose `str.lower()` differs from itself), `pytables/charref.tsv` (every numeric character
reference whose `html.unescape` result differs from `chr(n)`) and `pytables/final_sigma.tsv` (Case_Ignorable and Cased ranges, probed
through `str.lower()` of U+03A3) are the Python tables the Go helpers use directly; `TestHelperLowerTableCoversEveryCodePoint` and the corpora check them.

Also run, not stored (the built site needs mkdocs): on the real built site (212 pages, 1352 search documents) the Go verbs gave the same
exit code, stdout and report bytes as Python for `check-built-site-links` (relative and absolute `--site-dir`), the 28 queries of
`docs-data/search-acceptance.json`, and 600 generated queries (538 failing, 62 passing: every rank and top result equal).

## Stricter than Python, or different on purpose (RISK-NOTES)

Each row is in the refusal table `cmd/cigate/docs_checks_refusals_test.go` (96 rows, pinned) unless marked.

- Arguments: no abbreviation of an option, no `-h`/`--help` (exit 0 in Python, exit 2 here), no `--`, no value that starts with `-` (a
  negative number, `"-a b"`, `--site-dir=-x`), no empty value (`Path("")` is `.` in Python). Exit code 2 and a usage line; the text differs from argparse's.
- A bracketed netloc (`//[::1]/x`): validated as an IP address by the one URL splitter of every docs check (CHAOS-15213 slice C1); a valid one passes as a link to another site, an unclosed or invalid one is refused with the Python text. Before the merge of the two splitters the link and search checks refused every bracketed netloc (STRICTER).
  (an unclosed or stray bracket is Python's own `Invalid IPv6 URL`).
- JSON (one reader for the search checks and validate-inventory-review since CHAOS-15213 slice C2, built on encoding/json): NaN, Infinity, -Infinity and a float beyond the float range are refused (Python read nan and inf); a lone surrogate escape reads as U+FFFD (the Python str keeps it); nesting deeper than 500 is refused (Python raises `RecursionError` near 990); an integer literal of more than 4300 digits is refused; the error text of a malformed file is encoding/json's, not `JSONDecodeError`'s, with the same exit code; a repeated key keeps its first position and its last value, as in Python.
- Search fields: `location`, `title`, `text`, `query`, `expected` must be strings (Python took `str()` of a truthy number, list or object);
  `max_rank` as a non-empty string is refused (Python parsed it with `int()`). Falsy values still mean the default as in Python.
- Page names that are not UTF-8 and a named pipe named `*.html` are refused (Python listed the first and blocked on the second).
- Paths: every path stays a string as written (pathlib keeps `..`; the kernel resolves `link/../site` through the link, `filepath.Join`/`Dir` would clean it first): the tree walk below `--site-dir`, the report's parent (`new/../report.tsv` makes `new`), and `Path.resolve()` of link targets follow Python (cases `links-site-dir-through-a-link-and-dotdot`, `links-absolute-site-dir-through-a-link-and-dotdot`, `links-site-dir-with-a-dotdot-component`, `search-report-path-with-dotdot-makes-the-parent`, `search-paths-through-a-link-and-dotdot`). The search report is opened and truncated, and its header written, before anything is ranked: a ranking error leaves the header and the rows so far, as in Python (`search-ranking-error-leaves-the-header-in-the-report`, `search-ranking-error-leaves-the-rows-so-far-in-the-report`).
- Working directory is physical: Python's `os.getcwd()` is the `getcwd` system call, Go's `os.Getwd` returns the logical `$PWD` a shell leaves after a `cd` through a symlink and made `Path.resolve()` differ (a link target under the physical path escaped the resolved site directory: a broken site passed). `dcGetwd` calls `syscall.Getwd`; `os.Getwd` is banned in the ported checks by `TestDocsChecksCleanNoUserPath`. Cases `links-logical-cwd-through-a-link`, `links-site-dir-across-a-link-from-a-logical-cwd`, `links-absolute-site-dir-through-a-link-with-anchors` start in a directory reached through a link (a case's `symlinks` file may name `{WORK}` in a target). The queue-map and investment verbs of the earlier port still take their root from `os.Getwd`, as before.
- A decimal character reference of more than 4300 digits is refused in the search text (the integer string limit, `sys.int_info.default_max_str_digits`, raises `ValueError`; it counts digits and leading zeros, not a sign; JSON integers of more than 4300 digits are refused the same way).
- Drift that no test can pin: `repr()` of a string prints a code point as itself when Go's `unicode.IsPrint` (Unicode 17) says printable,
  Python 3.14 (Unicode 16) escapes the characters Unicode 17 added, which only shows in the text of a failure line; `str.lower()`,
  `html.unescape` numeric references and the final-sigma rule use the Python 3.14.7 tables recorded here; named entities
  come from Go's table plus `nGt;` and `nLt;`, which it lacks (the corpus runs every Python entity name through both); `\w` before `href`, `src` and `id` is
  letters, numbers and `_` of Go's Unicode (17).
- A file name or an input path with a non-UTF-8 byte is not compared for ordering with Python's surrogate escape (refused for page names; other paths are used as the OS gives them).
- The built-site fixtures of the recorded cases sit in directories named `site`, `site2` and `.build`, which `.gitignore` ignores (`**/site**`, `.build/`);
  the first commit lost 119 of them and the tests passed on the working tree that wrote them. `.gitignore` now ends with `!` rules for this testdata, and
  `TestEveryFileOnDiskUnderARootIsKeptByGit` (internal/testsupport/recordedfiles) fails for any file under a testdata root that git does not keep.
- A lone-surrogate escape in the search index is refused while the index is read (STRICTER), before the report is opened: an existing report is left as it was, where Python would have rewritten it. Both exit 1 only where Python refused; the report is not a result of a passing run.
- The text of the error for a report parent that cannot be made (`mkdir` of a path below a file) is Go's, not Python's (`FileExistsError: ...`); exit code 1 in both.
- `dcRelativeTo` with a base of `//` or an empty base is not reached: the base is always the resolved, absolute site directory.

# Recorded Python/Go parity pairs, check-code-prerequisites

Cases `check-code-prerequisites-*` under `parity/`. The Python side was recorded once from `scripts/check_code_prerequisites.py`
at the parent of the porting commit (Python 3.12.3, PyYAML 6.0.1): `$W/scripts/` holds the script, cwd is `$W`, `$W` is `{WORK}`.
The frozen script and its refusal inventory are `refusals/check_code_prerequisites.py.frozen` and
`refusals/check-code-prerequisites.tsv` (`refusals_codeprereq_test.go`).

Named differences from the Python:
- The repository root is the working directory, not the script location.
- Where Python stops on an uncaught exception the case holds `stderr.traceback` and the verb prints that one `Kind: message` line with the same exit code, as in every docstools verb (a ruled divergence, D6129; the harness requires exactly that line). A scope file the reader refuses prints `YAMLError: <path>: not loadable by yaml.safe_load`.
- The scope reader is stricter than PyYAML `safe_load`. It accepts only an empty file, or a block sequence at column 0 whose items are plain, single-quoted or double-quoted (no backslash) scalars on one line, with whole-line `#` comments and blank lines. It refuses, with the load-error line and exit code 1: tags, anchors, aliases, merge keys, flow collections, mappings, block scalars, multi-line scalars, directives, `---` and `...`, tabs, a BOM, control characters, indented items, trailing comments, an item followed by anything after its closing quote, and every non-sequence root (including the roots Python reads as empty: null, `0`, `false`, `""`, `{}`, `[]`). An item PyYAML 1.1 reads as a non-string (yes, 5, 1.5, a date, an empty item) is refused with the `ValueError` line, as in Python. Scope files that Python loads and the Go reader refuses are under `stricter-scope/` (`python-rc` and `python-stdout` record the Python answer; `TestCodePrerequisitesIsStricterThanPython` requires exit code 1, no stdout and the load-error line). Scope files Python also refuses stay under `parity/`.
- A usage error is one stderr line with exit code 2; an abbreviated option is refused (`TestCodePrerequisitesRefusesAbbreviatedOptions`); `-hfoo` is refused; `--help` prints the Go usage line (the `help` case stdout is hand-written).
- The callers run the verb through `go run`, which adds the line `exit status 1` to stderr when the verb exits non-zero; every cigate caller has that line.

Unicode rows: U+00E9 and U+0663 before the variable name (not a credential), U+00A0, U+001C and U+001F before it (a credential), `_` before it (not a credential); U+088F and U+A7CE are word characters in Go's Unicode 17.0 tables but not in Python's `\w`, so they do not stop a credential (a credential).

## Unicode word table

The `\b` of the credential pattern is Python's `\w` (letter, number, underscore by Python's Unicode data). Go 1.27 ships Unicode 17.0.0, CI Python 3.14 ships 16.0.0. `codeprereq_unicode.go` lists the 4657 code points that Go counts as word characters and Python does not (no code point is a word character in Python only); the verb treats them as non-word. `TestCodePrerequisitesUnicodeTableMatchesGo` fails when `unicode.Version` differs from the version the table was generated for, and when a listed code point is no Go word character. No test runs Python. To generate the table again (by hand, outside CI), print every code point with `unicode.IsLetter(r) || unicode.IsNumber(r) || r == '_'` from a Go program, then with python3.14 compare it against `re.match(r'\w', chr(c))` for every code point except the surrogates, and write the ranges where Go says word and Python does not (and note any range where Python says word and Go does not: the verb would have to treat those as word) into `codeprereq_unicode.go` with both versions (`unicodedata.unidata_version`, `unicode.Version`).

# Part c2: check-docs-accessibility

Cases `parity/a11y-*` (74), corpora `helpers/htmlevents.jsonl` (2838: events of html.parser.HTMLParser(convert_charrefs=True).feed(text)),
`helpers/a11yaudit.jsonl` (2838: findings of `_audit_html`), `helpers/tabindex.jsonl` (3420: `int(text) > 0`, every Python decimal digit and space),
`helpers/utf8err.jsonl` (2832: `str(UnicodeDecodeError)`), frozen script `refusals/check_docs_candidate_accessibility.py.frozen`.
Recorded with Python 3.14.7 (`python3.14 -I -B`) from `scripts/check_docs_candidate_accessibility.py` at the merge base.
Also run, not stored: 133728 further fuzz inputs (events and findings) with 0 differences; on the real built site (212 pages) and on a copy
with 60 pages mutated, Python and Go gave the same stdout and report bytes.
CHAOS-15213 slice 4b: the `pytables/` directory and the html.parser copy are gone. The audit reads tags, attributes and text from the `golang.org/x/net/html` tokenizer, character references come from `html.UnescapeString`, `str.lower` is `strings.ToLower`, `str.title` is a per-rune title/lower mapping, and a tabindex takes ASCII digits only. Where a recorded row now gives another result it is pinned as the new result (`htmlEventDifferences` and `auditDifferences` in `dc_a11y_test.go`, `helperUnescapeDiffs` and `helperLowerDiffs` in `dc_helpers_test.go`): text cut off at the end of the input is delivered, a valueless attribute has the value "", names are lower-cased for ASCII letters only, a numeric reference of more than 4300 digits no longer raises, a numeric reference to a control character stays as written, "&nGt;" is not in Go's entity table, U+0130 lowers to "i", a capital sigma at the end of a word lowers to U+03C3, and a tabindex with a non-ASCII digit is an invalid value. Search text also differs from Python for a numeric reference above U+10FFFF (wraps instead of U+FFFD), a one-digit reference at the very end of the text (stays as written) and a reference to a control character such as `&#1;` (kept, Python drops it); `searchTextDifferences` in `dc_helpers_test.go` pins the three. The tokenizer also follows HTML5 raw-text rules (`<noscript>`, a self-closing `<svg><title/>`, script escape states), which differs from html.parser; no shipped page has them.
Stricter than Python 3.14.7: arguments (as part 1); a page name that is not UTF-8; a named pipe named *.html; the 80 decimal digits Unicode 16 added (`pytables/decimal_unicode16.txt`) in a tabindex: Python 3.14.7 reads them in `int()`, Python 3.13 (Unicode 15.1), on which Cloudflare Workers Builds ran the former script, refuses them, and Go refuses (refusal row `a11y tabindex Unicode 16 digit`, `TestTabindexRefusesUnicode16Digits`; the 80 rows of the corpus that held them are left out, so the corpus is the same under 3.13.15 and 3.14.7). Same text as Python: UnicodeDecodeError
(position and reason), OSError of an unreadable page, FileExistsError/NotADirectoryError of a report parent.

# Part c2: validate-publication

Cases `parity/pub-*` (163), corpora under `helpers/` (YAML 2770 documents recorded with `yaml.safe_load`, base64, `str.title`, csv reader and writer, nav flattening, `sorted()` TypeError, `urlparse`, links, front matter, canonical URL, stem and title), frozen script `refusals/validate_docs_v2_publication.py.frozen`, refusal inventory `refusals/validate-publication.tsv` (39 rows) and `cmd/cigate/docs_pub_refusals_test.go` (81 rows).
Recorded with Python 3.14.7 and PyYAML 6.0.3 (pure-Python SafeLoader) from `scripts/validate_docs_v2_publication.py` at the merge base. On the real repository tree (211 pages, 138 redirects, 239 IA nodes) Python and Go gave the same stdout, stderr and the three `.build` files; the verb passes the real `mkdocs.yml` and the front matter of all 207 pages that have one.
The loader is `ylLoad` (`pyyaml.go`, yaml.v3 plus the YAML 1.1 implicit types of `safe_load`), the same one `check-freshness` and `check-external-links` use (CHAOS-15213 slice 4a; the PyYAML port `dc_pub_yaml_*.go` is gone). It refuses anchors, aliases, merge keys and every explicit tag (`RefusedYAML`), and a YAML syntax error prints `yaml.YAMLError: yaml: <yaml.v3 text>` (cases `pub-front-matter-yaml-error`, `pub-mkdocs-yaml-error` keep that line in `stderr`). `yaml_loader_pinned_test.go` pins 32 inputs recorded from the PyYAML port and loads every YAML input of the real docs tree. Dates in the inventories are `YYYY-MM-DD` only (compact and week forms of `date.fromisoformat` are refused).
Stricter than Python (named): compose nesting deeper than 400 (RecursionError; Python stops near 485); a lone surrogate escape in a double-quoted scalar; a scalar that matches an implicit type only through `$` before a final newline; a non-ASCII decimal digit in an explicit `!!int` or `!!float`; `str()` of a set with two or more members (hash order); a bracketed netloc in a link; a page file name that is not UTF-8.
Different on purpose: a YAML exception prints as one line (kind plus the first line of `str(exc)`); the `sorted()` TypeError text is exact below 64 IA rows and may differ from 64 up (the exit code does not).

# Recorded again: no two paths that differ only in case

Four cases held two input files whose paths differed only in letter case, and a case-insensitive checkout (macOS) keeps one
file of each pair. One file of each pair has a new name that keeps the case's intent (an upper-case name sorts before the
lower-case names in byte order; the page extension is still upper or mixed case):
`a11y-fail-sort-order` (`site/B.html`, `site/a/B.html` -> `C.html`), `links-path-sort-order` (`site/B.html` -> `C.html`),
`check-investment-drift-nested-docs-order` (`docs/B.md` -> `C.md`), `pub-page-uppercase-md-extension` (`docs/UP.MD` -> `UPPER.MD`).
Each was recorded again with the recipe of its part: `check_docs_candidate_accessibility.py.frozen` and `check_built_site_links.py`
at `a64af6106a44` with Python 3.14.7, `check_investment_docs_drift.py` at `28adf8cd` with Python 3.12.3 and the taxonomy stub,
`validate_docs_v2_publication.py.frozen` with Python 3.14.7 and PyYAML 6.0.3. Before the renames the same recipe gave the stored
bytes of all four cases again. Only the renamed names changed in the output; the order is the same.
`internal/cigates/scripts` `TestNoTwoTrackedPathsDifferOnlyInCase` keeps it so.

# Cut to outcome classes (CHAOS-15213, slice 3)

The recorded bulk above was cut; where a part above names a removed file, the text is history.

- `hostsmoke/`: 69 cases, one per decision point of `hostsmoke.go` and `hostsmoke_dial.go` that no in-process test reaches (`hostsmoke/README.md`). The host-smoke refusal table and `NAMED.txt` are gone.
- `stricter-scope/`: 13 cases, one per rule class of the scope reader.
- `helpers/`: the corpora that are tables now (`dc_helper_rows_test.go`) are removed; the rows there were picked from them so that together they run every statement the whole corpus ran (statement coverage of the package, rows added by new coverage, shortest first, plus a few spread over the corpus). Corpora kept whole: canonurl, frontmatter, jsonloads, links, normalize, pathops, realpath, stemtitle, urlparse. The 4300-digit limit rows are hand-written (`TestHelperDigitLimit`, `TestHTMLParserRefusesCharacterReferenceOverDigitLimit`).
- `argparse-cases.json` and `validate_inventory_argparse.golden.json` are gone; `TestArgumentParsingMatchesPythonArgparse` and `TestValidateInventoryArgparseMatchesPython` hold one row per outcome class; the help and usage text there are the recorded Python text, held by the test. CHAOS-15213 slice C3: check-freshness, check-external-links and validate-inventory-review read their options with the one flag parser (`dcParseFlags`, as the other verbs do), so `TestArgumentParsingMatchesPythonArgparse` is `TestArgumentParsingOfFreshnessAndExternalLinks` and `TestValidateInventoryArgparseMatchesPython` is `TestValidateInventoryArgumentParsing`; `-h` and `--help` print no help (they are "unrecognized arguments", exit 2), an abbreviation (`--inv`) and `--`, a value that is empty or starts with "-" are refused, and the whole usage and error text is pinned. The parity cases `val-help` and `val-ambiguous` are gone.
- `refusals/check_docs_candidate_accessibility.py.frozen` and `refusals/host-smoke.tsv` are gone.
