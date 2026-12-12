package authconfig

import (
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// The chart refuses an AUTH_OAUTH_WEB_ORIGIN and an issuer URL that auth-service would refuse at start, with a copy of
// each pattern in deploy/helm/dev-health/templates/_helpers.tpl. These cells keep each copy equal to the Go pattern.

const chartHelpersPath = "../../../deploy/helm/dev-health/templates/_helpers.tpl"

var chartRegexMatch = regexp.MustCompile(`regexMatch ("(?:[^"\\]|\\.)*")`)

// chartPatternSites are the _helpers.tpl lines that copy a pattern, each found by the fail text on its line.
var chartPatternSites = []struct {
	marker  string
	pattern *regexp.Regexp
}{
	{"goApi.authProxy.oauth needs authService.extraEnv AUTH_OAUTH_WEB_ORIGIN", oauthWebOriginPattern},
	{"authService.accessToken.class=eddsa needs authService.accessToken.issuerURL", issuerURLPattern},
}

// chartPatternLiteral returns the one regexMatch literal on the one line of text that holds marker.
func chartPatternLiteral(text, marker string) (string, error) {
	var found []string
	for _, line := range strings.Split(text, "\n") {
		if strings.Contains(line, marker) {
			found = append(found, line)
		}
	}
	if len(found) != 1 {
		return "", fmt.Errorf("%d lines hold %q, want 1", len(found), marker)
	}
	m := chartRegexMatch.FindAllStringSubmatch(found[0], -1)
	if len(m) != 1 {
		return "", fmt.Errorf("the line that holds %q has %d regexMatch literals, want 1", marker, len(m))
	}
	return strconv.Unquote(m[0][1])
}

// chartPatternDrift names each site whose literal is not the Go pattern.
func chartPatternDrift(text string) []string {
	var problems []string
	for _, site := range chartPatternSites {
		literal, err := chartPatternLiteral(text, site.marker)
		switch {
		case err != nil:
			problems = append(problems, err.Error())
		case literal != site.pattern.String():
			problems = append(problems, fmt.Sprintf("the chart copy for %q is %q, the Go pattern is %q: change both", site.marker, literal, site.pattern.String()))
		}
	}
	return problems
}

func TestChartCopiesOfTheAuthURLPatternsAreTheGoPatterns(t *testing.T) {
	raw, err := os.ReadFile(chartHelpersPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, problem := range chartPatternDrift(string(raw)) {
		t.Error(problem)
	}
}

func TestChartPatternCheckCatchesADrift(t *testing.T) {
	raw, err := os.ReadFile(chartHelpersPath)
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	for _, site := range chartPatternSites {
		literal, err := chartPatternLiteral(text, site.marker)
		if err != nil {
			t.Fatal(err)
		}
		quoted := strconv.Quote(literal)
		if n := strings.Count(text, quoted); n != 1 {
			t.Fatalf("%s: the literal is in the text %d times, want 1", site.marker, n)
		}
		for name, planted := range map[string]string{
			"drift":             strings.Replace(text, quoted, strconv.Quote(strings.Replace(literal, "{0,251}", "{0,250}", 1)), 1),
			"no marker":         strings.Replace(text, site.marker, "", 1),
			"two markers":       text + "\n" + site.marker + "\n",
			"second regexMatch": strings.Replace(text, quoted, quoted+" $x) (regexMatch \"^http://\"", 1),
		} {
			if planted == text {
				t.Fatalf("%s/%s: the plant changed nothing", site.marker, name)
			}
			if len(chartPatternDrift(planted)) == 0 {
				t.Errorf("%s/%s: the check passed a planted defect", site.marker, name)
			}
		}
	}
}
