package devhealth_test

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

var sessionPoolers = map[string]string{"queueSession": queuePooler, "coordinatorSession": coordinatorPool}

func sessionRU(pooler, v string) []string {
	return []string{"--set-json", sessionRollingUpdateKey(pooler) + "=" + v}
}

func zeroSurge(pooler string) []string { return sessionRU(pooler, `{"maxSurge":0,"maxUnavailable":1}`) }

var goldenRenderArgs = []string{"--set", "web.env.BACKEND_URL=http://backend.example", "--set", "web.authSecret.secretName=web-auth"}

var goldenProdArgs = append(append([]string{}, goldenRenderArgs...),
	"--set", "authService.phase=1", "--set", "authService.database.secretName=auth-db",
	"--set", "authService.signingKey.secretName=auth-key", "--set", "authService.signingKey.keyId=auth-2026-10",
	"--set", "authService.migrate.secretName=auth-migrate-db", "--set", "authService.migrate.secretKey=MIGRATION_URI",
	"--set-json", `authService.networkPolicy.egress.database.to=[{"podSelector":{"matchLabels":{"app":"auth-postgres"}}}]`,
	// CHAOS-11648 changed the auth-service drain defaults after the base sha; with the drain off and the old
	// grace the render is the base's, so this check still isolates the pooler change.
	"--set", "authService.drain.preStopSeconds=0", "--set", "authService.terminationGracePeriodSeconds=30",
	"--set", "goWorkers.pgbouncer.transaction.poolSize=16", "--set", "goWorkers.pgbouncer.queueSession.poolSize=36",
	"--set", "goWorkers.pgbouncer.coordinatorSession.poolSize=10")

const goldenBaseSha = "97c204c79a34175b7ecb81240539bd1bf1dd8cb3"

// CHAOS-11583: with rollingUpdate unset on the session poolers the whole render is
// byte-equal to the base chart. The base chart is taken from git history (the base
// sha must be an ancestor of HEAD) and rendered with the SAME helm binary as the tip,
// so a helm version change cannot make the two differ.
func TestSessionRollingUpdateUnsetRendersByteEqual(t *testing.T) {
	ci := os.Getenv("CI") != ""
	for _, tool := range []string{"helm", "git", "tar"} {
		if _, err := exec.LookPath(tool); err != nil {
			if ci {
				t.Fatalf("CI is set and %s is not installed: the byte-equal check must run in CI", tool)
			}
			t.Skip(tool + " is not installed")
		}
	}
	if skip, err := checkGoldenBase("../../..", goldenBaseSha, ci); skip != "" {
		t.Skip(skip)
	} else if err != nil {
		t.Fatal(err)
	}
	baseDir := t.TempDir()
	tarball, err := exec.Command("git", "-c", "maintenance.auto=false", "-c", "gc.auto=0", "-C", "../../..", "archive", goldenBaseSha, "deploy/helm/dev-health").Output()
	if err != nil {
		t.Fatalf("git archive %s: %v", goldenBaseSha, err)
	}
	untar := exec.Command("tar", "-x", "-C", baseDir)
	untar.Stdin = bytes.NewReader(tarball)
	if out, err := untar.CombinedOutput(); err != nil {
		t.Fatalf("tar: %v %s", err, out)
	}
	baseChart := baseDir + "/deploy/helm/dev-health"
	tipChart := t.TempDir() + "/dev-health"
	if out, err := exec.Command("cp", "-R", ".", tipChart).CombinedOutput(); err != nil {
		t.Fatalf("cp chart: %v %s", err, out)
	}
	for _, chart := range []string{baseChart, tipChart} {
		if err := installDigestOverlay(chart); err != nil {
			t.Fatal(err)
		}
	}
	for name, args := range map[string][]string{"default": goldenRenderArgs, "prod-like": goldenProdArgs} {
		render := func(dir string) string {
			cmd := helmCommand(append([]string{"template", "a", "."}, args...)...)
			cmd.Dir = dir
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("%s render in %s: %v\n%.300s", name, dir, err, out)
			}
			return string(out)
		}
		// The Valkey Deployment gained its Recreate strategy after the base: that one block is left out of
		// both sides, and the rest of the document is compared like every other document.
		baseDigest, rawBase := workerConfigDigest(t, name+" base", render(baseChart))
		tipDigest, rawTip := workerConfigDigest(t, name+" tip", render(tipChart))
		base, baseValkey := splitValkeyDeployment(t, rawBase)
		base = withoutRetiredHS256Key(t, name, base, strings.Count(rawTip, "kind: Deployment\nmetadata:\n  name: a-dev-health-go-api\n"))
		tip, tipValkey := splitValkeyDeployment(t, rawTip)
		// The auth-service container gained an always-rendered OTEL_ENABLED "false" (tracing off by
		// default) after the base, and so did every other dho container (CHAOS-15069): those entries are left out
		// of the tip, at least once where auth-service renders.
		otelOff := "            - name: OTEL_ENABLED\n              value: \"false\"\n"
		if n := strings.Count(tip, otelOff); n < strings.Count(tip, "kind: Deployment\nmetadata:\n  name: a-dev-health-auth-service\n") {
			t.Errorf("%s render: %d OTEL_ENABLED \"false\" entries, want at least one per auth-service Deployment", name, n)
		}
		tip = strings.ReplaceAll(tip, otelOff, "")
		// The chart default config.OTEL_ENABLED moved from "true" to "false" after the base (CHAOS-15035): the
		// ConfigMap entries are restored to the base's, in ConfigMap documents only.
		tipDocs := splitRenderDocs(tip)
		for i, doc := range tipDocs {
			if strings.Contains(doc.body, "\nkind: ConfigMap\n") {
				tipDocs[i].body = strings.ReplaceAll(doc.body, "\n  OTEL_ENABLED: \"false\"\n", "\n  OTEL_ENABLED: \"true\"\n")
			}
		}
		tip = joinRenderDocs(tipDocs)
		// Every worker group's checksum/config was proven above to hash its own side's ConfigMap output; the tip's
		// digest follows the ConfigMap change, so it is mapped to the base's validated digest.
		tip = strings.ReplaceAll(tip, "checksum/config: "+tipDigest+"\n", "checksum/config: "+baseDigest+"\n")
		// The chart-owned PgBouncer Secret gained helm.sh/resource-policy: keep after the base: that one annotation is
		// left out of the tip, exactly once where the Secret renders.
		keepAnn := "  annotations:\n    helm.sh/resource-policy: keep\ntype: Opaque\n"
		if n := strings.Count(tip, keepAnn); n != strings.Count(tip, "kind: Secret\nmetadata:\n  name: a-dev-health-go-pgbouncer\n") {
			t.Errorf("%s render: %d keep annotations on the PgBouncer Secret, want one per Secret", name, n)
		}
		tip = strings.ReplaceAll(tip, keepAnn, "type: Opaque\n")
		// The auth-migrate Job is kept after success (CHAOS-10812): its hook-succeeded delete policy and the
		// ttlSecondsAfterFinished line are restored to the base's, exactly once where the Job renders.
		keptJob := "    helm.sh/hook-delete-policy: before-hook-creation\nspec:\n  ttlSecondsAfterFinished: 86400\n  backoffLimit:"
		if n := strings.Count(tip, keptJob); n != strings.Count(tip, "kind: Job\nmetadata:\n  name: a-dev-health-auth-migrate\n") {
			t.Errorf("%s render: %d kept-Job policy blocks, want one per auth-migrate Job", name, n)
		}
		tip = strings.ReplaceAll(tip, keptJob, "    helm.sh/hook-delete-policy: before-hook-creation,hook-succeeded\nspec:\n  backoffLimit:")
		// The auth-service Deployment gained the four PDP rate-limit env entries after the base: they are left out of the tip,
		// four per Deployment where it renders.
		pdpEnv := regexp.MustCompile(`            - name: AUTH_SERVICE_PDP_[A-Z_]+\n              value: "[^"]*"\n`)
		if n := len(pdpEnv.FindAllString(tip, -1)); n != 4*strings.Count(tip, "kind: Deployment\nmetadata:\n  name: a-dev-health-auth-service\n") {
			t.Errorf("%s render: %d PDP rate-limit env entries, want four per auth-service Deployment", name, n)
		}
		tip = pdpEnv.ReplaceAllString(tip, "")
		// go-api and the River step (the River hook, and the migrate Job that runs it) gained the always-rendered pair
		// AUTH_PROXY_ORG_PROVISIONING and AUTH_USERS_OWNED after the base (CHAOS-10867): with both off, as here, the two "false" entries are
		// left out of the tip, once each per go-api Deployment and per River-step Job where they render.
		riverPair := regexp.MustCompile(`            - name: AUTH_(PROXY_ORG_PROVISIONING|USERS_OWNED)\n              value: "false"\n`)
		riverJobs := strings.Count(tip, "kind: Job\nmetadata:\n  name: a-dev-health-migrate\n") + strings.Count(tip, "kind: Job\nmetadata:\n  name: a-dev-health-river-migrate\n") +
			strings.Count(tip, "kind: Deployment\nmetadata:\n  name: a-dev-health-go-api\n")
		if n := len(riverPair.FindAllString(tip, -1)); n < 2*riverJobs {
			t.Errorf("%s render: %d River-step switch entries, want two per go-api Deployment and River-step Job (%d)", name, n, riverJobs)
		}
		tip = riverPair.ReplaceAllString(tip, "")
		// The Valkey args gained a pinned --appendfsync after the base: that one pair is left out of the tip, exactly once.
		fsyncArgs := "            - --appendfsync\n            - everysec\n"
		if n := strings.Count(tipValkey, fsyncArgs); n != 1 {
			t.Errorf("%s render: %d pinned appendfsync pairs on the Valkey Deployment, want 1", name, n)
		}
		tipValkey = strings.ReplaceAll(tipValkey, fsyncArgs, "")
		if b, c := withoutSpecStrategy(t, baseValkey, false), withoutSpecStrategy(t, tipValkey, true); b != c {
			t.Errorf("%s render: the Valkey Deployment differs from base %s beyond spec.strategy:\n  base: %q\n  tip:  %q", name, goldenBaseSha[:10], b, c)
		}
		if base == tip {
			continue
		}
		bl, tl := strings.Split(base, "\n"), strings.Split(tip, "\n")
		for i := 0; i < len(bl) || i < len(tl); i++ {
			var b, c string
			if i < len(bl) {
				b = bl[i]
			}
			if i < len(tl) {
				c = tl[i]
			}
			if b != c {
				t.Errorf("%s render differs from base %s at line %d:\n  base: %s\n  tip:  %s", name, goldenBaseSha[:10], i+1, b, c)
				break
			}
		}
	}
}

// splitValkeyDeployment returns a render without the one in-chart Valkey Deployment document, and that document.
func splitValkeyDeployment(t *testing.T, render string) (rest, valkey string) {
	t.Helper()
	parts := strings.Split(render, "\n---\n")
	kept := parts[:0]
	found := 0
	for _, part := range parts {
		if strings.Contains(part, "# Source: dev-health/templates/redis.yaml\n") && strings.Contains(part, "\nkind: Deployment\n") {
			found++
			valkey = part
			continue
		}
		kept = append(kept, part)
	}
	if found != 1 {
		t.Fatalf("the render holds %d Valkey Deployment documents, want 1", found)
	}
	return strings.Join(kept, "\n---\n"), valkey
}

// withoutSpecStrategy removes the spec.strategy block (the line "  strategy:" under "spec:" and the deeper
// lines after it) and nothing else; want says whether the document must have one.
func withoutSpecStrategy(t *testing.T, doc string, want bool) string {
	t.Helper()
	lines := strings.Split(doc, "\n")
	var kept []string
	inSpec, skipping, found := false, false, 0
	for _, line := range lines {
		indent := len(line) - len(strings.TrimLeft(line, " "))
		if skipping {
			if line != "" && indent > 2 {
				continue
			}
			skipping = false
		}
		if indent == 0 && line != "" {
			inSpec = line == "spec:"
		}
		if inSpec && line == "  strategy:" {
			found++
			skipping = true
			continue
		}
		kept = append(kept, line)
	}
	if want && found != 1 || !want && found != 0 {
		t.Fatalf("the Valkey Deployment has %d spec.strategy blocks, want %v", found, want)
	}
	return strings.Join(kept, "\n")
}

func TestSessionRollingUpdateSchemaAcceptsAndRefuses(t *testing.T) {
	t.Parallel()

	for pooler := range sessionPoolers {
		for name, v := range map[string]string{
			"surge 0 unavailable 1": `{"maxSurge":0,"maxUnavailable":1}`,
			"surge 1 unavailable 0": `{"maxSurge":1,"maxUnavailable":0}`,
			"surge 2":               `{"maxSurge":2}`,
			"empty":                 `{}`,
		} {
			if _, out, err := renderAuth(t, authWith(sessionRU(pooler, v)...)...); err != nil {
				t.Errorf("%s %s must render: %v\n%.400s", pooler, name, err, out)
			}
		}
		for name, v := range map[string]string{
			"surge 0 alone": `{"maxSurge":0}`,
			"both zero":     `{"maxSurge":0,"maxUnavailable":0}`,
			"percentage":    `{"maxSurge":"25%"}`,
			"too large":     `{"maxSurge":11}`,
			"unknown key":   `{"minReady":1}`,
		} {
			_, out, err := renderAuth(t, authWith(sessionRU(pooler, v)...)...)
			if err == nil || !strings.Contains(out, schemaRefusal) || !strings.Contains(out, pooler+"/rollingUpdate") {
				t.Errorf("%s %s: the SCHEMA must refuse: err=%v out=%.400s", pooler, name, err, out)
			}
		}
	}
}

func TestSessionRollingUpdateRendersStrategyOnThatPoolerOnly(t *testing.T) {
	t.Parallel()

	for pooler, name := range sessionPoolers {
		docs, out, err := renderAuth(t, authWith(zeroSurge(pooler)...)...)
		if err != nil {
			t.Fatalf("%s: %v\n%.300s", pooler, err, out)
		}
		ru := at(authDoc(docs, "Deployment", name), "spec", "strategy", "rollingUpdate")
		if (at(ru, "maxSurge") != float64(0) && at(ru, "maxSurge") != 0) || (at(ru, "maxUnavailable") != float64(1) && at(ru, "maxUnavailable") != 1) {
			t.Errorf("%s Deployment must carry maxSurge 0 / maxUnavailable 1, got %v", pooler, ru)
		}
		for _, other := range []string{transactionPooler, queuePooler, coordinatorPool} {
			if other == name {
				continue
			}
			if s := at(authDoc(docs, "Deployment", other), "spec", "strategy"); s != nil {
				t.Errorf("%s: %s must keep the default strategy, got %v", pooler, other, s)
			}
		}
	}
}

// Prod shape: txn (16 + KEDA 4) = 20, queue 36, coordinator 10, direct 24. Every
// pooler at maxSurge 0 counts 90. One session pooler at surge 1 adds its pool.
func TestSessionSurgeIsCountedPerPooler(t *testing.T) {
	t.Parallel()

	allZero := append(append(zeroSurge("queueSession"), zeroSurge("coordinatorSession")...),
		"--set-json", txnSurgeKey+`={"maxSurge":0,"maxUnavailable":1}`)
	pools := []string{"--set", "goWorkers.pgbouncer.queueSession.poolSize=36", "--set", "goWorkers.pgbouncer.coordinatorSession.poolSize=10"}
	with := func(budget string, extra ...string) []string {
		return authWith(append(append(append(append([]string{}, pools...), allZero...), "--set", "authService.database.connectionBudget="+budget), extra...)...)
	}
	if _, out, err := renderAuth(t, with("90")...); err != nil {
		t.Fatalf("all three at maxSurge 0 count 90 and must fit 90: %v\n%.400s", err, out)
	}
	if _, out, err := renderAuth(t, with("89")...); err == nil || !strings.Contains(out, budgetRefusal) || !strings.Contains(out, "90") {
		t.Fatalf("90 over 89 must fail: err=%v out=%.400s", err, out)
	}
	for pooler, want := range map[string]int{"queueSession": 126, "coordinatorSession": 100} {
		one := sessionRU(pooler, `{"maxSurge":1}`)
		if _, out, err := renderAuth(t, with(itoa(want), one...)...); err != nil {
			t.Errorf("%s surge 1 counts %d and must fit %d: %v\n%.300s", pooler, want, want, err, out)
		}
		_, out, err := renderAuth(t, with(itoa(want-1), one...)...)
		if err == nil || !strings.Contains(out, budgetRefusal) || !strings.Contains(out, itoa(want)) {
			t.Errorf("%s surge 1 counts %d and must fail %d: err=%v out=%.300s", pooler, want, want-1, err, out)
		}
	}
}

// Option B (acp, CHAOS-11583): an UNSET session surge counts one pod, the
// Kubernetes default, so the budget cannot pass a roll that exceeds the limit.
func TestSessionSurgeUnsetCountsOnePod(t *testing.T) {
	t.Parallel()

	// 2 x 20 + 2 x 36 + 2 x 10 + 24 = 156 at prod pool sizes with every pooler unset.
	args := authWith("--set", "goWorkers.pgbouncer.queueSession.poolSize=36", "--set", "goWorkers.pgbouncer.coordinatorSession.poolSize=10",
		"--set", "goWorkers.pgbouncer.transaction.poolSize=16", "--set", "authService.database.connectionBudget=97")
	_, out, err := renderAuth(t, args...)
	if err == nil || !strings.Contains(out, budgetRefusal) || !strings.Contains(out, "156") ||
		!strings.Contains(out, "queue-session pool 36 x (1 + 1 surge pod) = 72") || !strings.Contains(out, "coordinator-session pool 10 x (1 + 1 surge pod) = 20") {
		t.Fatalf("unset session surge must count one pod each (156): err=%v out=%.600s", err, out)
	}
	// chart defaults: 2 x 20 + 2 x 50 + 2 x 14 + 24 = 192.
	if _, out, err := renderAuth(t, authWith("--set", "authService.database.connectionBudget=97")...); err == nil || !strings.Contains(out, "192") {
		t.Fatalf("chart defaults count 192: err=%v out=%.400s", err, out)
	}
}

func TestSessionRollingUpdateHelperRefusesWithoutSchema(t *testing.T) {
	t.Parallel()

	for pooler := range sessionPoolers {
		for name, v := range map[string]string{
			"percentage":    `{"maxSurge":"25%"}`,
			"negative":      `{"maxSurge":-1}`,
			"too large":     `{"maxSurge":11}`,
			"fraction":      `{"maxUnavailable":0.5}`,
			"both zero":     `{"maxSurge":0,"maxUnavailable":0}`,
			"surge 0 alone": `{"maxSurge":0}`,
			"unknown key":   `{"minReady":1}`,
		} {
			_, out, err := renderAuth(t, authWith(append(sessionRU(pooler, v), "--skip-schema-validation")...)...)
			if err == nil || !strings.Contains(out, "goWorkers.pgbouncer."+pooler+".rollingUpdate") {
				t.Errorf("%s %s: want the helper refusal naming the key: err=%v out=%.300s", pooler, name, err, out)
			}
		}
	}
}

// The transaction messages did not change when the helper was generalised.
func TestTransactionRollingUpdateMessagesAreByteIdentical(t *testing.T) {
	t.Parallel()

	for v, want := range map[string]string{
		`{"maxSurge":"25%"}`:      "goWorkers.pgbouncer.transaction.rollingUpdate.maxSurge must be a whole number from 0 to 10: the connection budget counts surge pods, a percentage cannot be counted",
		`{"minReady":1}`:          "goWorkers.pgbouncer.transaction.rollingUpdate.minReady is not a known key: use maxSurge and maxUnavailable",
		`{"maxSurge":0}`:          "goWorkers.pgbouncer.transaction.rollingUpdate: maxSurge 0 needs maxUnavailable of 1 or more (Kubernetes refuses a rolling update that may neither surge nor remove a pod)",
		`{"maxUnavailable":"1%"}`: "goWorkers.pgbouncer.transaction.rollingUpdate.maxUnavailable must be a whole number from 0 to 10: the connection budget counts surge pods, a percentage cannot be counted",
	} {
		_, out, err := renderAuth(t, authWith("--set-json", txnSurgeKey+"="+v, "--skip-schema-validation")...)
		if err == nil || !strings.Contains(out, want) {
			t.Errorf("%s: want exactly %q: err=%v out=%.400s", v, want, err, out)
		}
	}
}

const goldenNoGitSkip = "no .git: the golden base sha cannot be checked as an ancestor of HEAD; the go-quality legs check out full history (fetch-depth 0) and run this test there"

// checkGoldenBase returns a skip message ONLY when repo has no .git at all. A sha
// missing from the history (a shallow clone) is an error, never a skip.
func checkGoldenBase(repo, sha string, ci bool) (skip string, err error) {
	if _, e := os.Stat(repo + "/.git"); e != nil {
		if errors.Is(e, fs.ErrNotExist) {
			if ci {
				return "", fmt.Errorf("CI is set and %s/.git does not exist: the golden base check must run in CI", repo)
			}
			return goldenNoGitSkip, nil
		}
		return "", fmt.Errorf("golden base check: cannot stat %s/.git: %v", repo, e)
	}
	if out, e := exec.Command("git", "-C", repo, "cat-file", "-e", sha+"^{commit}").CombinedOutput(); e != nil {
		return "", fmt.Errorf("golden base %s not in history: run with full history (%v %s)", sha, e, strings.TrimSpace(string(out)))
	}
	if out, e := exec.Command("git", "-C", repo, "merge-base", "--is-ancestor", sha, "HEAD").CombinedOutput(); e != nil {
		return "", fmt.Errorf("golden base sha %s is not an ancestor of HEAD (set goldenBaseSha to a main sha that HEAD contains): %v %s", sha, e, out)
	}
	return "", nil
}

func TestGoldenBaseCheckFailsOnAbsentShaAndNonAncestorAndSkipsOnlyWithoutGit(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	repo := t.TempDir()
	git := func(args ...string) string {
		t.Helper()
		out, err := exec.Command("git", append([]string{"-c", "maintenance.auto=false", "-c", "gc.auto=0", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v %s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", "-q", "-b", "main")
	git("commit", "-q", "--allow-empty", "-m", "base")
	base := git("rev-parse", "HEAD")
	git("checkout", "-q", "-b", "side")
	git("commit", "-q", "--allow-empty", "-m", "side")
	side := git("rev-parse", "HEAD")
	git("checkout", "-q", "main")
	git("commit", "-q", "--allow-empty", "-m", "main2")

	if skip, err := checkGoldenBase(repo, base, false); skip != "" || err != nil {
		t.Errorf("an ancestor must pass: skip=%q err=%v", skip, err)
	}
	absent := strings.Repeat("ab", 20)
	skip, err := checkGoldenBase(repo, absent, false)
	if skip != "" || err == nil || !strings.HasPrefix(err.Error(), "golden base "+absent+" not in history: run with full history") {
		t.Errorf("an absent sha must FAIL with the exact message, never skip: skip=%q err=%v", skip, err)
	}
	skip, err = checkGoldenBase(repo, side, false)
	if skip != "" || err == nil || !strings.HasPrefix(err.Error(), "golden base sha "+side+" is not an ancestor of HEAD") {
		t.Errorf("a present non-ancestor sha must FAIL: skip=%q err=%v", skip, err)
	}
	skip, err = checkGoldenBase(t.TempDir(), base, false)
	if skip != goldenNoGitSkip || err != nil {
		t.Errorf("no .git must skip with the named message: skip=%q err=%v", skip, err)
	}
	noGit := t.TempDir()
	if skip, err = checkGoldenBase(noGit, base, true); skip != "" || err == nil || !strings.HasPrefix(err.Error(), "CI is set and "+noGit+"/.git does not exist") {
		t.Errorf("CI set and no .git must FAIL, never skip: skip=%q err=%v", skip, err)
	}
	if skip, err = checkGoldenBase(repo, absent, true); skip != "" || err == nil || !strings.HasPrefix(err.Error(), "golden base "+absent+" not in history") {
		t.Errorf("CI set and an absent sha must FAIL: skip=%q err=%v", skip, err)
	}
	notDir := t.TempDir() + "/file"
	if e := os.WriteFile(notDir, nil, 0o600); e != nil {
		t.Fatal(e)
	}
	skip, err = checkGoldenBase(notDir, base, false)
	if skip != "" || err == nil || !strings.HasPrefix(err.Error(), "golden base check: cannot stat "+notDir+"/.git:") {
		t.Errorf("a stat error other than not-exist must FAIL, never skip: skip=%q err=%v", skip, err)
	}
}

// A non-map rollingUpdate (false, a string, a list) must reach the helper and be
// refused, for every pooler: the chart default must not replace an explicit value.
func TestPgbouncerRollingUpdateNonMapIsRefusedByTheHelper(t *testing.T) {
	t.Parallel()

	for _, pooler := range []string{"transaction", "queueSession", "coordinatorSession"} {
		for name, v := range map[string]string{"false": `false`, "string": `"x"`, "list": `[1]`, "number": `5`} {
			set := []string{"--set-json", "goWorkers.pgbouncer." + pooler + ".rollingUpdate=" + v, "--skip-schema-validation"}
			_, out, err := renderAuth(t, authWith(set...)...)
			want := "goWorkers.pgbouncer." + pooler + ".rollingUpdate must be a map of maxSurge and maxUnavailable, or unset"
			if err == nil || !strings.Contains(out, want) {
				t.Errorf("%s %s: want the helper refusal %q: err=%v out=%.300s", pooler, name, want, err, out)
			}
		}
	}
}

// Without --skip-schema-validation the same non-map values are refused by the schema.
func TestPgbouncerRollingUpdateNonMapIsRefusedBySchema(t *testing.T) {
	t.Parallel()

	for _, pooler := range []string{"transaction", "queueSession", "coordinatorSession"} {
		for name, v := range map[string]string{"false": `false`, "string": `"x"`, "list": `[1]`, "number": `5`} {
			_, out, err := renderAuth(t, authWith("--set-json", "goWorkers.pgbouncer."+pooler+".rollingUpdate="+v)...)
			if err == nil || !strings.Contains(out, schemaRefusal) || !strings.Contains(out, pooler+"/rollingUpdate") {
				t.Errorf("%s %s: the SCHEMA must refuse: err=%v out=%.300s", pooler, name, err, out)
			}
		}
	}
}

// An explicit null is "unset": it renders the same as no key, with and without the schema.
func TestPgbouncerRollingUpdateExplicitNullRendersAsUnset(t *testing.T) {
	t.Parallel()

	_, want, err := renderAuth(t, authWith()...)
	if err != nil {
		t.Fatalf("unset render: %v\n%.300s", err, want)
	}
	for _, pooler := range []string{"transaction", "queueSession", "coordinatorSession"} {
		for _, skip := range []bool{false, true} {
			args := authWith("--set-json", "goWorkers.pgbouncer."+pooler+".rollingUpdate=null")
			if skip {
				args = append(args, "--skip-schema-validation")
			}
			_, out, err := renderAuth(t, args...)
			if err != nil {
				t.Errorf("%s null (skip schema %v) must render: %v\n%.300s", pooler, skip, err, out)
			} else if out != want {
				t.Errorf("%s null (skip schema %v) must render byte-equal to unset", pooler, skip)
			}
		}
	}
}

// The retired HS256 key left the chart after the base: the base's hs256 Secret document, its go-api JWT_SECRET_KEY env
// row and its checksum/hs256 pod annotation are left out of the base, once per go-api Deployment, and the rest is compared.
func withoutRetiredHS256Key(t *testing.T, name, base string, goAPIs int) string {
	t.Helper()
	docs := strings.Split(base, "\n---\n")
	var kept []string
	dropped := 0
	for _, d := range docs {
		if strings.HasPrefix(d, "# Source: dev-health/templates/hs256-secret.yaml\n") {
			dropped++
			continue
		}
		kept = append(kept, d)
	}
	if dropped > 1 {
		t.Errorf("%s render: %d hs256 Secret documents in the base, want at most one", name, dropped)
	}
	out := strings.Join(kept, "\n---\n")
	row := regexp.MustCompile(`            - name: JWT_SECRET_KEY\n              valueFrom: \{secretKeyRef: \{name: [^,}]+, key: JWT_SECRET_KEY\}\}\n`)
	if n := len(row.FindAllString(out, -1)); n != goAPIs {
		t.Errorf("%s render: %d JWT_SECRET_KEY env rows in the base, want one per go-api Deployment (%d)", name, n, goAPIs)
	}
	out = row.ReplaceAllString(out, "")
	ann := regexp.MustCompile(`      annotations:\n        checksum/hs256: [0-9a-f]{64}\n`)
	if n := len(ann.FindAllString(out, -1)); n != goAPIs {
		t.Errorf("%s render: %d checksum/hs256 annotations in the base, want one per go-api Deployment (%d)", name, n, goAPIs)
	}
	return ann.ReplaceAllString(out, "")
}

// configDigestOverlay is a test-only template added to a temporary copy of each chart: it carries the digest the worker
// groups hash and the include text it is the digest of, so the check does not depend on how helm prints a manifest.
const configDigestOverlay = `apiVersion: v1
kind: ConfigMap
metadata:
  name: zz-config-digest
data:
  digest: {{ include (print $.Template.BasePath "/configmap.yaml") $ | sha256sum | quote }}
  text: {{ include (print $.Template.BasePath "/configmap.yaml") $ | b64enc | quote }}
`

const digestOverlayRel = "/templates/zz-config-digest.yaml"

func installDigestOverlay(chart string) error {
	f, err := os.OpenFile(chart+digestOverlayRel, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(configDigestOverlay); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// workerConfigDigest checks, on a render of a chart carrying configDigestOverlay, that every go-worker group
// Deployment's checksum/config equals the overlay digest and that the overlay text is the printed configmap.yaml
// section (modulo outer whitespace). It returns the digest and the render without the overlay document.
func workerConfigDigest(t *testing.T, label, render string) (string, string) {
	t.Helper()
	digest, kept, problems := checkWorkerConfigDigest(label, render)
	if digest == "" {
		t.Fatal(strings.Join(problems, "\n"))
	}
	for _, p := range problems {
		t.Error(p)
	}
	return digest, kept
}

// renderDoc is one YAML document of a helm render: the separator line that opened it (empty for the first document) and
// its body with the original bytes.
type renderDoc struct {
	sep  string
	body string
}

// isDocBoundary reports whether a render line starts a new YAML document: "---" alone, or "--- #" and a comment.
func isDocBoundary(line string) bool {
	return line == "---" || strings.HasPrefix(line, "--- #")
}

// splitRenderDocs cuts a render at document boundary lines. The newline before a boundary line ends the previous body
// and is not part of it, so joinRenderDocs returns the original bytes.
func splitRenderDocs(render string) []renderDoc {
	var docs []renderDoc
	sep, bodyStart := "", 0
	for pos := 0; pos < len(render); {
		nl := strings.IndexByte(render[pos:], '\n')
		if nl < 0 {
			break
		}
		lineEnd := pos + nl
		if pos > 0 && isDocBoundary(render[pos:lineEnd]) {
			docs = append(docs, renderDoc{sep: sep, body: render[bodyStart : pos-1]})
			sep, bodyStart = render[pos:lineEnd+1], lineEnd+1
		}
		pos = lineEnd + 1
	}
	return append(docs, renderDoc{sep: sep, body: render[bodyStart:]})
}

// joinRenderDocs is the inverse of splitRenderDocs: the first document has no separator line before it.
func joinRenderDocs(docs []renderDoc) string {
	var b strings.Builder
	for i, d := range docs {
		if i > 0 {
			b.WriteString("\n" + d.sep)
		}
		b.WriteString(d.body)
	}
	return b.String()
}

// docSource returns the path of the first "# Source: " line among the leading blank, comment and boundary lines of a
// document body, and the body after that line.
func docSource(body string) (string, string) {
	rest := body
	for rest != "" {
		line, tail, _ := strings.Cut(rest, "\n")
		switch {
		case strings.HasPrefix(line, "# Source: "):
			return strings.TrimPrefix(line, "# Source: "), tail
		case strings.TrimSpace(line) == "" || strings.HasPrefix(line, "#") || isDocBoundary(line):
			rest = tail
		default:
			return "", body
		}
	}
	return "", body
}

func checkWorkerConfigDigest(label, render string) (string, string, []string) {
	const configSrc = "dev-health/templates/configmap.yaml"
	const workersSrc = "dev-health/templates/go-workers.yaml"
	const overlaySrc = "dev-health/templates/zz-config-digest.yaml"
	var problems []string
	var printed, overlay string
	var workerDocs []string
	overlays := 0
	var kept []renderDoc
	for _, doc := range splitRenderDocs(render) {
		src, rest := docSource(doc.body)
		switch src {
		case overlaySrc:
			overlay = rest
			overlays++
			continue
		case configSrc:
			printed = rest
		case workersSrc:
			workerDocs = append(workerDocs, rest)
		}
		kept = append(kept, doc)
	}
	if overlays != 1 {
		return "", "", []string{fmt.Sprintf("%s render: %d overlay documents, want exactly 1", label, overlays)}
	}
	var o struct {
		Data struct {
			Digest string `yaml:"digest"`
			Text   string `yaml:"text"`
		} `yaml:"data"`
	}
	if err := yaml.Unmarshal([]byte(overlay), &o); err != nil {
		return "", "", []string{fmt.Sprintf("%s render: the overlay is not YAML: %v", label, err)}
	}
	if !regexp.MustCompile(`^[0-9a-f]{64}$`).MatchString(o.Data.Digest) || o.Data.Text == "" || printed == "" {
		return "", "", []string{label + " render: overlay, digest or configmap.yaml section missing"}
	}
	text, err := base64.StdEncoding.DecodeString(o.Data.Text)
	if err != nil {
		return "", "", []string{fmt.Sprintf("%s render: overlay text: %v", label, err)}
	}
	if strings.TrimSpace(string(text)) != strings.TrimSpace(printed) {
		problems = append(problems, label+" render: the include text of configmap.yaml differs from the printed section")
	}
	want := o.Data.Digest
	type workerDeployment struct {
		Metadata struct {
			Name string `yaml:"name"`
		} `yaml:"metadata"`
		Spec struct {
			Template struct {
				Metadata struct {
					Annotations map[string]string `yaml:"annotations"`
				} `yaml:"metadata"`
			} `yaml:"template"`
		} `yaml:"spec"`
	}
	groups := 0
	for _, doc := range workerDocs {
		var k struct {
			Kind string `yaml:"kind"`
		}
		if err := yaml.Unmarshal([]byte(doc), &k); err != nil {
			problems = append(problems, fmt.Sprintf("%s render: a go-workers.yaml document is not YAML: %v", label, err))
			continue
		}
		if k.Kind != "Deployment" {
			continue
		}
		var d workerDeployment
		if err := yaml.Unmarshal([]byte(doc), &d); err != nil {
			problems = append(problems, fmt.Sprintf("%s render: a go-workers.yaml document is not YAML: %v", label, err))
			continue
		}
		groups++
		got, ok := d.Spec.Template.Metadata.Annotations["checksum/config"]
		switch {
		case !ok:
			problems = append(problems, fmt.Sprintf("%s render: worker Deployment %s has no pod-template checksum/config annotation", label, d.Metadata.Name))
		case got != want:
			problems = append(problems, fmt.Sprintf("%s render: worker Deployment %s checksum/config = %s, want sha256 of the rendered ConfigMap %s", label, d.Metadata.Name, got, want))
		}
	}
	if groups == 0 {
		problems = append(problems, label+" render: no worker Deployment in go-workers.yaml")
	}
	return want, joinRenderDocs(kept), problems
}

// syntheticDigestRender builds a render shaped like the helm output for the overlay checks: the ConfigMap section, overlays
// overlay documents (digest "a" x64) and the given worker Deployment documents.
func syntheticDigestRender(overlays int, workers ...string) string {
	printed := "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\ndata:\n  K: v\n"
	parts := []string{"# Source: dev-health/templates/configmap.yaml\n" + printed}
	for i := 0; i < overlays; i++ {
		parts = append(parts, "# Source: dev-health/templates/zz-config-digest.yaml\n"+
			"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: zz-config-digest\ndata:\n  digest: \""+strings.Repeat("a", 64)+"\"\n  text: \""+
			base64.StdEncoding.EncodeToString([]byte(printed))+"\"\n")
	}
	for _, w := range workers {
		parts = append(parts, "# Source: dev-health/templates/go-workers.yaml\n"+w)
	}
	return strings.Join(parts, "\n---\n")
}

// syntheticWorker is a worker group Deployment whose pod template carries annotationLines (already indented 8 spaces).
func syntheticWorker(name, annotationLines string) string {
	return "apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: " + name + "\nspec:\n  template:\n    metadata:\n      annotations:\n" +
		annotationLines + "        checksum/secret: bbbb\n      labels:\n        dev-health.io/worker-group: g\n"
}

func TestDigestOverlayIsCreatedExclusively(t *testing.T) {
	t.Parallel()

	chart := t.TempDir()
	if err := os.MkdirAll(chart+"/templates", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := installDigestOverlay(chart); err != nil {
		t.Fatalf("a chart without the file must take the overlay: %v", err)
	}
	if got, err := os.ReadFile(chart + digestOverlayRel); err != nil || string(got) != configDigestOverlay {
		t.Fatalf("overlay content: %v", err)
	}
	const existing = "a real template of the chart\n"
	if err := os.WriteFile(chart+digestOverlayRel, []byte(existing), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := installDigestOverlay(chart); !errors.Is(err, fs.ErrExist) {
		t.Errorf("an existing templates/zz-config-digest.yaml must be refused with fs.ErrExist, got %v", err)
	}
	if got, _ := os.ReadFile(chart + digestOverlayRel); string(got) != existing {
		t.Errorf("the existing template was replaced: %q", got)
	}
}

func TestDigestOverlayRequiresExactlyOneDocument(t *testing.T) {
	t.Parallel()

	ok := syntheticWorker("a-go-x", "        checksum/config: "+strings.Repeat("a", 64)+"\n")
	if _, _, problems := checkWorkerConfigDigest("one", syntheticDigestRender(1, ok)); len(problems) != 0 {
		t.Errorf("one overlay document, a matching worker: want no problem, got %v", problems)
	}
	_, _, problems := checkWorkerConfigDigest("two", syntheticDigestRender(2, ok))
	if !strings.Contains(strings.Join(problems, "\n"), "2 overlay documents, want exactly 1") {
		t.Errorf("two overlay documents must be reported as %q, got %v", "2 overlay documents, want exactly 1", problems)
	}
}

func TestDigestCheckMatchesTheFirstDocumentOfARenderThatStartsWithABoundary(t *testing.T) {
	t.Parallel()

	ok := syntheticWorker("a-go-x", "        checksum/config: "+strings.Repeat("a", 64)+"\n")
	digest, _, problems := checkWorkerConfigDigest("lead", "---\n"+syntheticDigestRender(1, ok))
	if digest != strings.Repeat("a", 64) || len(problems) != 0 {
		t.Errorf("a render with a leading boundary line: digest %q problems %v", digest, problems)
	}
}

func TestWorkerChecksumIsReadFromTheDeploymentAnnotation(t *testing.T) {
	t.Parallel()

	good := strings.Repeat("a", 64)
	render := syntheticDigestRender(1,
		syntheticWorker("a-go-good", "        checksum/config: "+good+"\n"),
		syntheticWorker("a-go-spaced-good", "        checksum/config:    "+good+"\n"),
		syntheticWorker("a-go-spaced-wrong", "        checksum/config:    "+strings.Repeat("c", 64)+"\n"),
		syntheticWorker("a-go-quoted-wrong", "        \"checksum/config\": \""+strings.Repeat("d", 64)+"\"\n"),
		syntheticWorker("a-go-missing", ""))
	_, _, problems := checkWorkerConfigDigest("synthetic", render)
	all := strings.Join(problems, "\n")
	for _, name := range []string{"a-go-spaced-wrong", "a-go-quoted-wrong", "a-go-missing"} {
		found := false
		for _, p := range problems {
			found = found || strings.Contains(p, "Deployment "+name+" ")
		}
		if !found {
			t.Errorf("a problem must name Deployment %s: %v", name, problems)
		}
	}
	for _, name := range []string{"a-go-good", "a-go-spaced-good"} {
		if strings.Contains(all, "Deployment "+name+" ") {
			t.Errorf("Deployment %s carries the right value and must not be reported: %v", name, problems)
		}
	}
}

func TestCheckWorkerConfigDigestReadsAWorkerAfterABlankLine(t *testing.T) {
	t.Parallel()

	good := syntheticWorker("a-go-good", "        checksum/config: "+strings.Repeat("a", 64)+"\n")
	render := syntheticDigestRender(1, good) + "\n---\n\n# Source: dev-health/templates/go-workers.yaml\n" +
		syntheticWorker("a-go-blank-wrong", "        checksum/config: "+strings.Repeat("c", 64)+"\n")
	_, _, problems := checkWorkerConfigDigest("blank", render)
	if !strings.Contains(strings.Join(problems, "\n"), "Deployment a-go-blank-wrong ") {
		t.Errorf("a worker whose source line follows a blank line must still be checked, got %v", problems)
	}
}

func TestCheckWorkerConfigDigestCountsAnOverlayAfterACommentedSeparator(t *testing.T) {
	t.Parallel()

	good := syntheticWorker("a-go-good", "        checksum/config: "+strings.Repeat("a", 64)+"\n")
	one := syntheticDigestRender(1, good)
	two := syntheticDigestRender(2, good)
	second := two[strings.LastIndex(two, "# Source: dev-health/templates/zz-config-digest.yaml"):]
	second = second[:strings.Index(second, "\n---\n")]
	render := one + "\n--- # second overlay\n" + second
	_, _, problems := checkWorkerConfigDigest("commented", render)
	if !strings.Contains(strings.Join(problems, "\n"), "2 overlay documents, want exactly 1") {
		t.Errorf("an overlay after a commented separator must be counted, got %v", problems)
	}
}

func TestCheckWorkerConfigDigestAcceptsYAMLScalarForms(t *testing.T) {
	t.Parallel()

	good := syntheticWorker("a-go-good", "        checksum/config: "+strings.Repeat("a", 64)+"\n")
	render := syntheticDigestRender(1, good)
	render = strings.Replace(render, "digest: \""+strings.Repeat("a", 64)+"\"", "digest: '"+strings.Repeat("a", 64)+"'", 1)
	i := strings.Index(render, "  text: \"")
	j := strings.Index(render[i:], "\"\n") + i
	render = render[:i] + "  text: " + render[i+len("  text: \""):j] + render[j+1:]
	_, _, problems := checkWorkerConfigDigest("scalars", render)
	if len(problems) != 0 {
		t.Errorf("a single-quoted digest and a plain-scalar text are the same YAML, want no problem, got %v", problems)
	}
}

func TestCheckWorkerConfigDigestDecodesKindBeforeTheDeploymentSchema(t *testing.T) {
	t.Parallel()

	good := syntheticWorker("a-go-good", "        checksum/config: "+strings.Repeat("a", 64)+"\n")
	other := "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: x\nspec: scalar\n"
	_, _, problems := checkWorkerConfigDigest("kind", syntheticDigestRender(1, good, other))
	if len(problems) != 0 {
		t.Errorf("a valid non-Deployment document in go-workers.yaml is not a problem, got %v", problems)
	}
}

func TestSplitRenderDocsCutsAtBoundaryLinesAndKeepsBytes(t *testing.T) {
	t.Parallel()

	render := "a: 1\n---\nb: 2\n--- # note\nc: 3\n----\nd: 4\n--- x\ne: 5\n"
	docs := splitRenderDocs(render)
	want := []renderDoc{
		{sep: "", body: "a: 1"},
		{sep: "---\n", body: "b: 2"},
		{sep: "--- # note\n", body: "c: 3\n----\nd: 4\n--- x\ne: 5\n"},
	}
	if len(docs) != len(want) {
		t.Fatalf("want %d documents, got %d: %q", len(want), len(docs), docs)
	}
	for i := range want {
		if docs[i] != want[i] {
			t.Errorf("document %d = %q, want %q", i, docs[i], want[i])
		}
	}
	if got := joinRenderDocs(docs); got != render {
		t.Errorf("join(split(render)) = %q, want the original bytes %q", got, render)
	}
}

func TestSplitRenderDocsFindsTheSourceLineAfterBlankAndCommentLines(t *testing.T) {
	t.Parallel()

	src, rest := docSource("\n# a note\n# Source: x/y.yaml\nkind: A\n")
	if src != "x/y.yaml" || rest != "kind: A\n" {
		t.Errorf("source = %q rest = %q", src, rest)
	}
	if src, rest := docSource("kind: A\n# Source: x/y.yaml\n"); src != "" || rest != "kind: A\n# Source: x/y.yaml\n" {
		t.Errorf("a source line after content is not a header: %q %q", src, rest)
	}
}

func TestDocSourceSkipsTheLeadingBoundaryOfTheFirstDocument(t *testing.T) {
	t.Parallel()

	render := "---\n# Source: x/y.yaml\nkind: A\n--- # note\n# Source: x/z.yaml\nkind: B\n"
	docs := splitRenderDocs(render)
	if len(docs) != 2 {
		t.Fatalf("want 2 documents, got %d: %q", len(docs), docs)
	}
	if src, rest := docSource(docs[0].body); src != "x/y.yaml" || rest != "kind: A" {
		t.Errorf("first document source = %q rest = %q", src, rest)
	}
	if src, rest := docSource("--- # note\n# Source: x/y.yaml\nkind: A\n"); src != "x/y.yaml" || rest != "kind: A\n" {
		t.Errorf("commented boundary source = %q rest = %q", src, rest)
	}
}

func TestDigestOverlayIsInstalledWithAPrivateMode(t *testing.T) {
	t.Parallel()

	chart := t.TempDir()
	if err := os.MkdirAll(chart+"/templates", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := installDigestOverlay(chart); err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(chart + "/templates/zz-config-digest.yaml")
	if err != nil {
		t.Fatalf("the overlay must be at <chart>/templates/zz-config-digest.yaml: %v", err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
		t.Errorf("overlay mode = %v, want a regular file with 0600", info.Mode())
	}
}

func TestDigestOverlayCountKeepsTheRestOfTheRender(t *testing.T) {
	t.Parallel()

	ok := syntheticWorker("a-go-x", "        checksum/config: "+strings.Repeat("a", 64)+"\n")
	digest, kept, problems := checkWorkerConfigDigest("one", syntheticDigestRender(1, ok))
	if digest != strings.Repeat("a", 64) || len(problems) != 0 {
		t.Errorf("one overlay: digest %q problems %v", digest, problems)
	}
	if want := syntheticDigestRender(0, ok); kept != want {
		t.Errorf("one overlay: kept render\n%q\nwant the render without the overlay part\n%q", kept, want)
	}
	for n, want := range map[int]string{0: "zero render: 0 overlay documents, want exactly 1", 2: "two render: 2 overlay documents, want exactly 1"} {
		label := map[int]string{0: "zero", 2: "two"}[n]
		digest, kept, problems := checkWorkerConfigDigest(label, syntheticDigestRender(n, ok))
		if digest != "" || kept != "" || len(problems) != 1 || problems[0] != want {
			t.Errorf("%d overlays: digest %q kept %q problems %q, want an empty result and the one problem %q", n, digest, kept, problems, want)
		}
	}
}
