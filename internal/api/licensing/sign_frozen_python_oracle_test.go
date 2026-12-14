package licensing

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"math/rand"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/programoracle"
)

// The frozen Python build signed agent_context_runtime false at every tier (an explicit-purchase feature there); the
// owner rule "paid plans only" makes a team or enterprise license say true. acrTrue and acrFalse are the two spellings
// of that member in a signed payload (compact JSON, hashform.ModelV1).
const (
	acrTrue  = `"agent_context_runtime":true`
	acrFalse = `"agent_context_runtime":false`
)

// frozenAcrTwin is the named divergence of the signed-license goldens: the Go-signed license with agent_context_runtime
// false in its payload, signed again with the same seed (Ed25519 is deterministic). It is the license the frozen build
// signed, so every other byte of the Go license still compares with the frozen digest.
func frozenAcrTwin(t *testing.T, seedB64, license string) string {
	t.Helper()
	payloadB64, _, ok := strings.Cut(license, ".")
	payload, err := base64.StdEncoding.DecodeString(payloadB64)
	if !ok || err != nil {
		t.Fatalf("license %q is not payload.signature: %v", license, err)
	}
	switch strings.Count(string(payload), acrTrue) {
	case 0:
		return license
	case 1:
	default:
		t.Fatalf("payload %s holds agent_context_runtime more than once", payload)
	}
	seed, err := pythonB64Decode(seedB64)
	if err != nil {
		t.Fatal(err)
	}
	frozen := []byte(strings.Replace(string(payload), acrTrue, acrFalse, 1))
	return base64.StdEncoding.EncodeToString(frozen) + "." + base64.StdEncoding.EncodeToString(ed25519.Sign(ed25519.NewKeyFromSeed(seed), frozen))
}

// TestSignedLicenseCarriesAgentContextRuntimeByPlan pins the new value the
// frozen comparisons set aside: a team or enterprise license says
// agent_context_runtime true, a community license false.
func TestSignedLicenseCarriesAgentContextRuntimeByPlan(t *testing.T) {
	zero := base64.StdEncoding.EncodeToString(make([]byte, 32))
	for tier, want := range map[string]bool{"community": false, "team": true, "enterprise": true} {
		license, err := SignLicense(zero, LicenseRequest{OrgID: "o", Tier: tier, IssuedAt: 1790000000, LicenseID: "l"})
		if err != nil {
			t.Fatalf("%s: %v", tier, err)
		}
		payloadB64, _, _ := strings.Cut(license, ".")
		raw, err := base64.StdEncoding.DecodeString(payloadB64)
		if err != nil {
			t.Fatal(err)
		}
		var payload struct {
			Features map[string]bool `json:"features"`
		}
		if err := json.Unmarshal(raw, &payload); err != nil {
			t.Fatal(err)
		}
		if got, ok := payload.Features["agent_context_runtime"]; !ok || got != want {
			t.Errorf("%s license: agent_context_runtime = %v (present %v), want %v", tier, got, ok, want)
		}
	}
}

// digestOf is the digest a golden holds for text.
func digestOf(text string) textDigest {
	sum := sha256.Sum256([]byte(text))
	return textDigest{SHA256: hex.EncodeToString(sum[:]), Length: len(text)}
}

type signCase struct {
	key, org, tier string
	issued         int64
	licenseID      string
	days           string
}

func signCases() []signCase {
	random := rand.New(rand.NewSource(6258))
	seed := func() string {
		raw := make([]byte, 32)
		random.Read(raw)
		return base64.StdEncoding.EncodeToString(raw)
	}
	zero := base64.StdEncoding.EncodeToString(make([]byte, 32))
	keys := []string{zero, seed(), seed(), seed()}
	orgs := []string{"8d0b9f0e-0000-4000-8000-000000000001", "org-abc", "", "Ünïcødé org \u2028 \"quoted\" \\ / <tag>", "\U0001F600"}
	tiers := []string{"community", "team", "enterprise"}
	issued := []int64{0, 1, 1790200000, 4102444800, -86400}
	var cases []signCase
	for index, key := range keys {
		for _, org := range orgs {
			for _, tier := range tiers {
				cases = append(cases, signCase{key, org, tier, issued[(index+len(org))%len(issued)], fmt.Sprintf("lic-%d-%s", index, tier), ""})
			}
		}
	}
	// Tier spelling and key shapes that sign_license refuses or reads
	// leniently.
	cases = append(cases,
		signCase{zero, "o", "Team", 5, "l", ""},
		signCase{zero, "o", "gold", 5, "l", ""},
		signCase{" " + zero[:10] + "\n" + zero[10:] + " ", "o", "team", 5, "l", ""},
		signCase{base64.StdEncoding.EncodeToString(make([]byte, 31)), "o", "team", 5, "l", ""},
		signCase{base64.StdEncoding.EncodeToString(make([]byte, 33)), "o", "team", 5, "l", ""},
		signCase{"not base64 at all!", "o", "team", 5, "l", ""},
		signCase{zero, "o", "team", 5, "", ""},
		// Excess padding, non-ASCII text and one stray character: the
		// review round's inputs (binascii's lenient loop).
		signCase{"AAAA====", "o", "team", 5, "l", ""},
		signCase{zero + "====", "o", "team", 5, "l", ""},
		signCase{zero[:43] + "=" + "=", "o", "team", 5, "l", ""},
		signCase{"\u00e9" + zero, "o", "team", 5, "l", ""},
		signCase{"AAAAA", "o", "team", 5, "l", ""},
		signCase{"", "o", "team", 5, "l", ""},
	)
	// Python's integers are unbounded: durations beyond 64 bits (and the
	// review round's inputs) are signed with an exact expiry; a duration that
	// is not positive is refused whatever its size.
	for _, days := range []string{"1", "365", "106751991167301", "106751991167302", "9223372036854775807", "9223372036854775808", "18446744073709551616", "1" + strings.Repeat("0", 40), "0", "-1", "-9223372036854775809", "-1" + strings.Repeat("0", 40)} {
		for _, issued := range []int64{0, 5, 1790200000, -86400, math.MaxInt64} {
			cases = append(cases, signCase{zero, "o", "team", issued, "l", days})
		}
	}
	return cases
}

// TestSignLicenseMatchesFrozenPython holds SignLicense to the frozen answers
// of the Python sign_license: the SHA-256 and the length of every license
// text, over keys, tiers, org ids (non-ASCII, JSON-escaped characters), issue
// times and license ids, and the text of every refusal.
func TestSignLicenseMatchesFrozenPython(t *testing.T) {
	cases := signCases()
	input := make([][]any, len(cases))
	for index, c := range cases {
		licenseID := any(c.licenseID)
		if c.licenseID == "" {
			licenseID = "0"
		}
		input[index] = []any{c.key, c.org, c.tier, c.issued, licenseID, c.days}
	}
	stdin, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	output := frozenPython(t, "sign-license.golden.json", programoracle.Program{Name: "sign license", Stdin: stdin})[0]
	var answers []json.RawMessage
	if err := json.Unmarshal([]byte(output), &answers); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(answers) != len(cases) {
		t.Fatalf("python answered %d of %d cases", len(answers), len(cases))
	}
	// Each answer is a refusal text or the digest of a license.
	refusals, digests := make([]string, len(cases)), make([]*textDigest, len(cases))
	for index, raw := range answers {
		if err := json.Unmarshal(raw, &refusals[index]); err == nil {
			if !strings.HasPrefix(refusals[index], "error: ") {
				t.Fatalf("answer %d is the text %q: a license is stored as its digest, never as text", index, refusals[index])
			}
			continue
		}
		digest := new(textDigest)
		if err := json.Unmarshal(raw, digest); err != nil || len(digest.SHA256) != 64 || digest.Length == 0 {
			t.Fatalf("answer %d is neither a refusal nor a digest: %s", index, raw)
		}
		digests[index] = digest
	}
	mismatches, signed, twinned := 0, 0, 0
	for index, c := range cases {
		licenseID := c.licenseID
		if licenseID == "" {
			licenseID = "0"
		}
		request := LicenseRequest{OrgID: c.org, Tier: c.tier, IssuedAt: c.issued, LicenseID: licenseID}
		if c.days != "" {
			request.DurationDays, _ = new(big.Int).SetString(c.days, 10)
		}
		got, err := SignLicense(c.key, request)
		pythonRefused := digests[index] == nil
		switch {
		case err != nil && pythonRefused:
			if want := strings.TrimPrefix(refusals[index], "error: "); err.Error() != want {
				mismatches++
				t.Errorf("case %d %+v: go error %q, python error %q", index, c, err.Error(), want)
			}
		case err == nil && !pythonRefused:
			signed++
			frozen := frozenAcrTwin(t, c.key, got)
			if frozen != got {
				twinned++
			}
			if digestOf(frozen) != *digests[index] {
				mismatches++
				t.Errorf("case %d %+v: the Go license (agent_context_runtime as frozen) is not the Python license:\n go     %s (%+v)\n python %+v", index, c, frozen, digestOf(frozen), *digests[index])
			}
		default:
			mismatches++
			t.Errorf("case %d %+v: go (%q, %v), python %s", index, c, got, err, answers[index])
		}
	}
	if signed < 60 {
		t.Fatalf("only %d cases signed on both planes; the comparison measured too little", signed)
	}
	if twinned == 0 {
		t.Fatal("no Go license held agent_context_runtime true: the frozen twin set nothing aside")
	}
	t.Logf("%d cases, %d signed on both planes, %d mismatches", len(cases), signed, mismatches)
}

// TestPythonB64DecodeMatchesFrozenPython holds pythonB64Decode to the frozen
// answers of base64.b64decode over every text of up to five characters drawn
// from a set that covers the alphabet, padding, skipped characters and
// non-ASCII, plus random longer ones.
func TestPythonB64DecodeMatchesFrozenPython(t *testing.T) {
	pieces := []string{"A", "Q", "/", "=", " ", "\n", "-", "\u00e9"}
	var texts []string
	var build func(prefix string, depth int)
	build = func(prefix string, depth int) {
		texts = append(texts, prefix)
		if depth == 0 {
			return
		}
		for _, piece := range pieces {
			build(prefix+piece, depth-1)
		}
	}
	build("", 5)
	random := rand.New(rand.NewSource(6675))
	for index := 0; index < 4000; index++ {
		var text strings.Builder
		for length := random.Intn(14); length > 0; length-- {
			text.WriteString(pieces[random.Intn(len(pieces))])
		}
		texts = append(texts, text.String())
	}
	stdin, err := json.Marshal(texts)
	if err != nil {
		t.Fatal(err)
	}
	output := frozenPython(t, "b64decode.golden.json", programoracle.Program{Name: "b64decode", Stdin: stdin})[0]
	var want []string
	if err := json.Unmarshal([]byte(output), &want); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(want) != len(texts) {
		t.Fatalf("python answered %d of %d texts", len(want), len(texts))
	}
	mismatches, decoded := 0, 0
	for index, text := range texts {
		got, err := pythonB64Decode(text)
		answer := fmt.Sprintf("%x", got)
		if err != nil {
			answer = "error: " + err.Error()
		} else {
			decoded++
		}
		if answer != want[index] {
			mismatches++
			if mismatches <= 20 {
				t.Errorf("%q: go %q, python %q", text, answer, want[index])
			}
		}
	}
	if decoded < 1000 {
		t.Fatalf("only %d texts decoded on the Go side; the comparison measured too little", decoded)
	}
	t.Logf("%d texts, %d decoded, %d mismatches", len(texts), decoded, mismatches)
}

// TestBigDurationLicensesAreThePythonLicensesAndPythonAcceptsThem: a license
// whose expiry is beyond 64 bits is a capability only if the verifier accepts
// it. The Go-signed license text is the Python-signed text (the same SHA-256
// and length), and the frozen verdict of the real Python LicenseValidator for
// that text is "valid", with the tier and the exact expiry in its payload.
// (The Go verifier, processlicense, is held to that validator by
// TestVerifierMatchesFrozenPythonLicenseValidator.)
func TestBigDurationLicensesAreThePythonLicensesAndPythonAcceptsThem(t *testing.T) {
	zero := base64.StdEncoding.EncodeToString(make([]byte, 32))
	const issued, now = 1790000000, 1790200000
	days := []string{"365", "106751991167301", "9223372036854775808", "1" + strings.Repeat("0", 40)}
	cases := make([][]any, len(days))
	for index, d := range days {
		cases[index] = []any{zero, "o", "team", issued, "l", d}
	}
	stdin, err := json.Marshal(map[string]any{"now": now, "cases": cases})
	if err != nil {
		t.Fatal(err)
	}
	output := frozenPython(t, "big-duration-license.golden.json", programoracle.Program{Name: "sign and judge", Stdin: stdin})[0]
	var answers []struct {
		digest  textDigest
		valid   bool
		failure *string
		payload *string
		grace   bool
	}
	var raw [][]json.RawMessage
	if err := json.Unmarshal([]byte(output), &raw); err != nil || len(raw) != len(days) {
		t.Fatalf("decode: %v (%d of %d answers)", err, len(raw), len(days))
	}
	answers = make([]struct {
		digest  textDigest
		valid   bool
		failure *string
		payload *string
		grace   bool
	}, len(raw))
	for index, fields := range raw {
		if len(fields) != 5 {
			t.Fatalf("answer %d has %d fields, want 5", index, len(fields))
		}
		for position, target := range []any{&answers[index].digest, &answers[index].valid, &answers[index].failure, &answers[index].payload, &answers[index].grace} {
			if err := json.Unmarshal(fields[position], target); err != nil {
				t.Fatalf("answer %d field %d: %v", index, position, err)
			}
		}
	}
	for index, d := range days {
		duration, _ := new(big.Int).SetString(d, 10)
		license, err := SignLicense(zero, LicenseRequest{OrgID: "o", Tier: "team", IssuedAt: issued, LicenseID: "l", DurationDays: duration})
		if err != nil {
			t.Fatalf("%s days: %v", d, err)
		}
		answer := answers[index]
		license = frozenAcrTwin(t, zero, license)
		if digestOf(license) != answer.digest {
			t.Errorf("%s days: the Go-signed license is not the Python-signed license: go %s (%+v), python %+v", d, license, digestOf(license), answer.digest)
		}
		if !answer.valid || answer.failure != nil || answer.payload == nil || answer.grace {
			t.Errorf("%s days: the Python verifier did not accept the license as in force: valid %v, error %v, grace %v", d, answer.valid, answer.failure, answer.grace)
			continue
		}
		// The payload the verifier read holds the exact expiry: issued + days * 86400.
		expiry := new(big.Int).Add(big.NewInt(issued), new(big.Int).Mul(duration, big.NewInt(86400)))
		if !strings.Contains(*answer.payload, `"exp":`+expiry.String()) || !strings.Contains(*answer.payload, `"tier":"team"`) {
			t.Errorf("%s days: the payload Python read is %s, want the tier team and the expiry %s", d, *answer.payload, expiry)
		}
	}
}
