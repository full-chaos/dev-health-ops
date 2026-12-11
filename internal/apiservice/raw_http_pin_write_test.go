package apiservice

import "testing"

func TestScenarioWriteProblemRefusesAPartialOrFailedRun(t *testing.T) {
	complete := [][]string{{"HTTP/1.1 404 Not Found"}, {"HTTP/1.1 404 Not Found", "EOF"}, {"HTTP/1.1 404 Not Found"}}
	if got := scenarioWriteProblem(3, complete, false); got != "" {
		t.Errorf("a complete run is refused: %s", got)
	}
	for _, tc := range []struct {
		name      string
		scenarios int
		results   [][]string
		failed    bool
	}{
		{"a scenario that did not run (a -run filter)", 3, [][]string{{"HTTP/1.1 404 Not Found"}, nil, {"HTTP/1.1 404 Not Found"}}, false},
		{"a scenario with an empty result", 3, [][]string{{"HTTP/1.1 404 Not Found"}, {}, {"HTTP/1.1 404 Not Found"}}, false},
		{"fewer results than scenarios", 3, complete[:2], false},
		{"a failed scenario", 3, complete, true},
		{"no scenarios", 0, nil, false},
	} {
		if got := scenarioWriteProblem(tc.scenarios, tc.results, tc.failed); got == "" {
			t.Errorf("%s: the write is allowed", tc.name)
		}
	}
}
