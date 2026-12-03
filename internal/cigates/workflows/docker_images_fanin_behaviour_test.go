package workflows_test

import (
	"cmp"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// Behaviour of the docker-images fan-in job's tag-application step (`_inspect_classify`), run under bash with a recording
// `docker` shim standing in for the registry and a `git` shim that records `log` and `merge-base --is-ancestor` separately
// (testdata/fanin_*_shim.sh). A swapped rc==1/rc==2 mapping, an inverted ancestry check or a deleted `::error::` decline
// leaves every source-text assertion green; these cases observe what the step DOES.

const faninLabelledRevision = "baseshabaseshabaseshabaseshabaseshabase"

type faninOpts struct {
	ancestor         bool
	candidates       []string
	matchShort       string
	sourceTag        string
	baseMissing      bool
	overrideFamily   string
	overrideScenario string
	workflowRoot     string
	release          bool
}

type faninResult struct {
	record    string
	gitLog    bool
	mergeBase bool
	stdout    string
	code      int
}

func faninLatestTagScript(t *testing.T, root string) string {
	t.Helper()
	var matches []string
	for name, job := range jobsOf(loadWf(t, root, "docker-images.yml")) {
		if !strings.Contains(name, "fan-in") && !strings.Contains(name, "fan_in") {
			continue
		}
		for _, s := range stepsOf(job) {
			if run := asString(s["run"]); strings.Contains(run, "_inspect_classify") {
				matches = append(matches, run)
			}
		}
	}
	if len(matches) != 1 {
		t.Fatalf("expected exactly one fan-in step whose run text contains _inspect_classify, found %d", len(matches))
	}
	return matches[0]
}

func runFaninStep(t *testing.T, scenario string, o faninOpts) faninResult {
	t.Helper()
	root := rootOf(t)
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, src := range map[string]string{"docker": "fanin_docker_shim.sh", "git": "fanin_git_shim.sh"} {
		body := readFile(t, filepath.Join(root, "internal", "cigates", "workflows", "testdata", src))
		if err := writeExecFile(filepath.Join(bin, name), []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := writeExecFile(filepath.Join(bin, "sleep"), []byte("#!/usr/bin/env bash\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(dir, "fanin.sh")
	if err := os.WriteFile(script, []byte(faninLatestTagScript(t, cmp.Or(o.workflowRoot, root))), 0o644); err != nil {
		t.Fatal(err)
	}
	record, gitLog, mergeBase := filepath.Join(dir, "record.txt"), filepath.Join(dir, "git_log_called.txt"), filepath.Join(dir, "git_merge_base_called.txt")
	if err := os.WriteFile(record, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	ancestor := "false"
	if o.ancestor {
		ancestor = "true"
	}
	isRelease := fmt.Sprint(o.release)
	env := inheritedEnv(nil,
		"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
		"BUILT_SHA=deadbeef1234567890deadbeef1234567890dead0", "OWNER=full-chaos", "IS_RELEASE="+isRelease, "IS_MAIN_REF=true",
		"REF_IS_BRANCH=false", "BRANCH_TAG=", "SCENARIO="+scenario, "RECORD_FILE="+record,
		"GIT_LOG_CALLED_FILE="+gitLog, "GIT_MERGE_BASE_CALLED_FILE="+mergeBase, "LABELLED_REVISION="+faninLabelledRevision,
		"MERGE_BASE_IS_ANCESTOR="+ancestor, "DIGEST_WALK_CANDIDATES="+strings.Join(o.candidates, "\n"),
		"DIGEST_WALK_MATCH_SHORT="+o.matchShort, "SOURCE_TAG_SCENARIO="+o.sourceTag,
		"SOURCE_TAG_OVERRIDE_FAMILY="+o.overrideFamily, "SOURCE_TAG_OVERRIDE_SCENARIO="+o.overrideScenario, "MISSING_BASE="+fmt.Sprint(o.baseMissing))
	res := cmdSpec{dir: dir, env: env}.run("bash", script)
	exists := func(p string) bool { _, err := os.Stat(p); return err == nil }
	return faninResult{record: readFile(t, record), gitLog: exists(gitLog), mergeBase: exists(mergeBase), stdout: res.stdout, code: res.code}
}

func faninWant(t *testing.T, ok bool, format string, a ...any) {
	t.Helper()
	if !ok {
		t.Fatalf(format, a...)
	}
}

const faninNoOp = "0 of 7 families had a moving tag applied this run"

func TestFanInLatestCheckBootstrapsOnlyOnConfirmedAbsence(t *testing.T) {
	t.Parallel()
	absent := runFaninStep(t, "absent", faninOpts{})
	faninWant(t, absent.code == 0 && strings.Contains(absent.record, "imagetools create") && strings.Contains(absent.record, ":latest"),
		"CONFIRMED ABSENT must record a bootstrap `imagetools create ... :latest` (exit %d): %q", absent.code, absent.record)
	faninWant(t, !absent.gitLog && !absent.mergeBase, "CONFIRMED ABSENT must short-circuit to bootstrap without git")

	unknown := runFaninStep(t, "unknown", faninOpts{})
	faninWant(t, unknown.code != 0 && unknown.record == "", "UNKNOWN must fail the step and tag nothing (exit %d): %q", unknown.code, unknown.record)
	faninWant(t, !unknown.gitLog && !unknown.mergeBase, "UNKNOWN must decline without git")

	empty := runFaninStep(t, "empty_success", faninOpts{})
	faninWant(t, empty.code != 0 && empty.record == "", "an empty :latest read must fail closed (exit %d): %q", empty.code, empty.record)
	faninWant(t, !empty.gitLog && !empty.mergeBase, "an empty :latest read must decline without git")
	faninWant(t, strings.Contains(empty.stdout, "::error::"), "an empty :latest read emits no ::error:: annotation: %q", empty.stdout)

	found := runFaninStep(t, "unlabelled", faninOpts{})
	faninWant(t, found.gitLog && !found.mergeBase, "unlabelled must reach the digest walk, never the ancestry check")
	faninWant(t, found.code == 1, "no digest-walk match for every family must fail the run, got exit %d:\n%s", found.code, found.stdout)
	faninWant(t, strings.Contains(found.stdout, "WARNING: ") && strings.Contains(found.stdout, "has no revision label on :latest"),
		"the per-family decline must keep its WARNING line: %q", found.stdout)
}

func TestFanInLatestCheckTagsOnlyTrueDescendants(t *testing.T) {
	t.Parallel()
	d := runFaninStep(t, "labelled", faninOpts{ancestor: true})
	faninWant(t, d.code == 0 && d.mergeBase && !d.gitLog, "the descendant case must reach the ancestry check, not the digest walk (exit %d)", d.code)
	faninWant(t, strings.Contains(d.record, "imagetools create") && strings.Contains(d.record, ":latest"), "a true descendant must be tagged: %q", d.record)
	n := runFaninStep(t, "labelled", faninOpts{ancestor: false})
	faninWant(t, n.code == 0 && n.mergeBase && !n.gitLog, "the non-descendant case must reach the ancestry check (exit %d)", n.code)
	faninWant(t, n.record == "", "a non-descendant build must decline, never overwrite a newer latest: %q", n.record)
}

func TestFanInDigestWalkFindsAMatchPartwayThroughHistory(t *testing.T) {
	t.Parallel()
	r := runFaninStep(t, "unlabelled", faninOpts{
		candidates: []string{"1111111111111111111111111111111111111a", "2222222222222222222222222222222222222b", "3333333333333333333333333333333333333c"},
		matchShort: "2222222",
	})
	faninWant(t, r.code == 0 && r.gitLog && !r.mergeBase, "the digest walk must be reached, not the ancestry check (exit %d)", r.code)
	faninWant(t, strings.Contains(r.record, "imagetools create") && strings.Contains(r.record, ":latest"), "a walk with a match must tag latest: %q / %q", r.record, r.stdout)
	faninWant(t, strings.Contains(r.stdout, "2222222222222222222222222222222222222b"), "the fallback log line must name the matched candidate: %q", r.stdout)
}

func TestFanInSourceTagDistinguishesConfirmedAbsentFromUnknown(t *testing.T) {
	t.Parallel()
	a := runFaninStep(t, "labelled", faninOpts{sourceTag: "absent"})
	faninWant(t, a.record == "" && !a.gitLog && !a.mergeBase, "a confirmed-absent source tag must tag nothing and skip git: %q", a.record)
	faninWant(t, strings.Contains(a.stdout, "SKIP") && strings.Contains(a.stdout, "confirmed absent") && !strings.Contains(a.stdout, "::error::"),
		"confirmed absent must be a SILENT skip naming the absence: %q", a.stdout)
	u := runFaninStep(t, "labelled", faninOpts{sourceTag: "unknown"})
	faninWant(t, u.code != 0 && u.record == "" && !u.gitLog && !u.mergeBase, "an unknown source tag must fail the step and tag nothing (exit %d)", u.code)
	faninWant(t, strings.Contains(u.stdout, "::error::") && strings.Contains(u.stdout, "could not confirm whether"), "an unknown source tag must emit ::error::: %q", u.stdout)
}

func TestFanInNoOpRunsFailTheJob(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name     string
		scenario string
		o        faninOpts
		git      bool
		extra    string
	}{
		{"every source tag unknown", "labelled", faninOpts{sourceTag: "unknown"}, false, ""},
		{"a mix of unknown and confirmed absent with none found", "labelled", faninOpts{sourceTag: "unknown", overrideFamily: "dev-health-go-migrate", overrideScenario: "absent"}, false, "SKIP dev-health-go-migrate"},
		{"every latest read unknown", "unknown", faninOpts{}, false, ""},
		{"every family's digest walk exhausted", "unlabelled", faninOpts{}, true, ""},
		{"every family's platform labels disagree", "disagree", faninOpts{}, false, "platform labels disagree"},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := runFaninStep(t, c.scenario, c.o)
			faninWant(t, r.code == 1, "expected exit 1, got %d:\n%s", r.code, r.stdout)
			faninWant(t, r.record == "", "the failing run still recorded an `imagetools create`: %q", r.record)
			faninWant(t, r.gitLog == c.git && !r.mergeBase, "git use: log=%v mergeBase=%v, want log=%v and no merge-base", r.gitLog, r.mergeBase, c.git)
			faninWant(t, strings.Contains(r.stdout, faninNoOp), "the job-level annotation %q is missing:\n%s", faninNoOp, r.stdout)
			if c.extra != "" {
				faninWant(t, strings.Contains(r.stdout, c.extra), "expected %q in the output:\n%s", c.extra, r.stdout)
			}
		})
	}
}

func TestFanInLatestResolvesAPromotedPRHeadLabelByDigestWalk(t *testing.T) {
	t.Parallel()
	r := runFaninStep(t, "labelled", faninOpts{baseMissing: true, ancestor: false,
		candidates: []string{"1111111111111111111111111111111111111a", "2222222222222222222222222222222222222b"}, matchShort: "2222222"})
	faninWant(t, r.code == 0 && r.gitLog && !r.mergeBase, "a :latest label commit absent from the clone must use the digest walk, never decline on ancestry (exit %d)\n%s", r.code, r.stdout)
	faninWant(t, strings.Contains(r.stdout, "not in this clone") && strings.Contains(r.record, ":latest"), "the promoted-head fallback must tag latest: %q", r.record)
}

// CHAOS-6503: publication contract. The step's recorded `imagetools create` calls ARE what reaches the registry: every
// family, each with its moving tags, from that family's own immutable sha tag. A family dropped from the list, a moving
// tag dropped from a call or a call sourced from the wrong tag leaves the source-text assertions green.
var faninFamilies = []string{
	"dev-health-go-operator", "dev-health-go-contractcheck", "dev-health-go-migrate", "dev-health-go-dho",
	"dev-health-go-auth-service", "dev-health-go-auth-migrate", "dev-health-go-api-tools",
}

const faninPublishedImagePrefix = "ghcr.io/full-chaos/"
const faninBuiltSource = "sha-deadbee"

func faninPublicationViolations(record string, wantTags []string) []string {
	got := map[string][]string{}
	var out []string
	for _, line := range strings.Split(strings.TrimSpace(record), "\n") {
		f := strings.Fields(strings.TrimPrefix(line, "CREATE: "))
		if len(f) < 4 || f[0] != "buildx" || f[1] != "imagetools" || f[2] != "create" {
			continue
		}
		var tags []string
		var image, source string
		for i := 3; i < len(f); i++ {
			if f[i] == "-t" && i+1 < len(f) {
				ref := strings.TrimPrefix(f[i+1], faninPublishedImagePrefix)
				name, tag, _ := strings.Cut(ref, ":")
				image = name
				tags = append(tags, tag)
				i++
				continue
			}
			src := strings.TrimPrefix(f[i], faninPublishedImagePrefix)
			if name, tag, _ := strings.Cut(src, ":"); name == image && tag == faninBuiltSource {
				source = src
			}
		}
		if source == "" {
			out = append(out, fmt.Sprintf("create for %s is not sourced from its own %s tag: %q", image, faninBuiltSource, line))
		}
		slices.Sort(tags)
		got[image] = append(got[image], tags...)
	}
	for _, fam := range faninFamilies {
		tags, ok := got[fam]
		if !ok {
			out = append(out, fmt.Sprintf("family %s was never published", fam))
			continue
		}
		slices.Sort(tags)
		if !slices.Equal(tags, wantTags) {
			out = append(out, fmt.Sprintf("family %s moving tags = %v, want %v", fam, tags, wantTags))
		}
	}
	for fam := range got {
		if !slices.Contains(faninFamilies, fam) {
			out = append(out, fmt.Sprintf("unexpected family %s published", fam))
		}
	}
	return out
}

type faninPublicationCase struct {
	name string
	scn  string
	o    faninOpts
	want []string
}

func faninPublicationCases() []faninPublicationCase {
	return []faninPublicationCase{
		{"bootstrap tags latest and main on every family", "absent", faninOpts{}, []string{"latest", "main"}},
		{"a true descendant moves latest and main on every family", "labelled", faninOpts{ancestor: true}, []string{"latest", "main"}},
		{"a release moves latest on every family", "labelled", faninOpts{release: true}, []string{"latest"}},
	}
}

func TestFanInPublishesEveryFamilyItsMovingTags(t *testing.T) {
	t.Parallel()
	for _, c := range faninPublicationCases() {
		t.Run(c.name, func(t *testing.T) {
			r := runFaninStep(t, c.scn, c.o)
			faninWant(t, r.code == 0, "the fan-in step failed (exit %d):\n%s", r.code, r.stdout)
			v := faninPublicationViolations(r.record, c.want)
			faninWant(t, len(v) == 0, "publication contract broken:\n%s\nrecord:\n%s", strings.Join(v, "\n"), r.record)
		})
	}
}

func TestFanInPublicationPlantedDefects(t *testing.T) {
	t.Parallel()
	const wf = ".github/workflows/docker-images.yml"
	root := rootOf(t)
	for _, p := range []struct {
		label string
		mut   mutation
		scn   string
		o     faninOpts
		want  []string
		found string
	}{
		{"planted: dho family dropped from the fan-in list", mutation{wf, " dev-health-go-dho", ""}, "absent", faninOpts{}, []string{"latest", "main"}, "family dev-health-go-dho was never published"},
		{"planted: main tag dropped from the bootstrap create", mutation{wf, `-t "${image}:latest" -t "${image}:main" "${source_ref}"`, allMarker + `-t "${image}:latest" "${source_ref}"`}, "absent", faninOpts{}, []string{"latest", "main"}, "moving tags = [latest], want [latest main]"},
		{"planted: create sourced from the wrong tag", mutation{wf, `source_ref="${image}:sha-${short_sha}"`, `source_ref="${image}:sha-0000000"`}, "absent", faninOpts{}, []string{"latest", "main"}, "is not sourced from its own sha-deadbee tag"},
		{"planted: release tags nothing", mutation{wf, `docker buildx imagetools create -t "${image}:latest" "${source_ref}"`, "true"}, "labelled", faninOpts{release: true}, []string{"latest"}, "was never published"},
	} {
		t.Run(p.label, func(t *testing.T) {
			tree := plantTree(t, root, []string{wf}, p.mut)
			p.o.workflowRoot = tree
			r := runFaninStep(t, p.scn, p.o)
			v := faninPublicationViolations(r.record, p.want)
			faninWant(t, strings.Contains(strings.Join(v, "\n"), p.found), "%s: planted defect not caught; want %q in:\n%s", p.label, p.found, strings.Join(v, "\n"))
		})
	}
}
