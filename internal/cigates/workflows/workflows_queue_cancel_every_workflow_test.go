package workflows_test

import (
	"fmt"
	"sort"
	"strings"
	"testing"
)

// A merge queue entry can fail first in any workflow, so every merge_group workflow that is not go.yml carries the same
// cancel-stacked-queue-children job. Its needs is every other job of the workflow: the job is declared last and a job added
// later without the needs edge fails here.

var cancelEveryWorkflows = []string{"go-quality.yml", "go-auth-service.yml", "codeql-analysis.yml", "docker-images.yml"}

// go-auth-service.yml requires every job key to carry the auth- prefix, so its job has that key and the shared display name.
func cancelEveryKey(wf string) string {
	if wf == "go-auth-service.yml" {
		return "auth-" + cancelJobName
	}
	return cancelJobName
}

func sortedCopy(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}

func cancelEveryDefects(doc yamlMap, key string) []string {
	jobs := jobsOf(doc)
	job := asMap(jobs[key])
	if job == nil {
		return []string{"job " + key + " is absent"}
	}
	var out []string
	var want []string
	for name := range jobs {
		if name != key {
			want = append(want, name)
		}
	}
	got := pinNeeds(job)
	if fmt.Sprint(sortedCopy(got)) != fmt.Sprint(sortedCopy(want)) {
		out = append(out, fmt.Sprintf("needs is %v, want every other job %v", sortedCopy(got), sortedCopy(want)))
	}
	out = append(out, cancelJobDefectsNeeds(doc, key, fmt.Sprint(job["needs"]))...)
	for name, j := range jobs {
		if name == key {
			continue
		}
		for _, n := range pinNeeds(asMap(j)) {
			if n == key {
				out = append(out, name+" needs "+key+" (it must not become a required context)")
			}
		}
		if asMap(asMap(j)["permissions"])["actions"] == "write" {
			out = append(out, name+" has actions: write; only "+key+" may")
		}
	}
	if asMap(doc["permissions"])["actions"] == "write" {
		out = append(out, "workflow-level permissions carry actions: write")
	}
	return out
}

func TestQueueCancelEveryWorkflowCarriesTheJob(t *testing.T) {
	root := rootOf(t)
	for _, wf := range cancelEveryWorkflows {
		if d := cancelEveryDefects(loadWf(t, root, wf), cancelEveryKey(wf)); len(d) > 0 {
			t.Errorf("%s:\n%s", wf, strings.Join(d, "\n"))
		}
	}
}

// cancelPlantSet replaces the value of a key that must already be in m: a plant on an absent key would prove nothing.
func cancelPlantSet(t *testing.T, m yamlMap, key string, v any) {
	t.Helper()
	if _, ok := m[key]; !ok {
		t.Fatalf("planted defect did not land: no key %q", key)
	}
	m[key] = v
}

func TestQueueCancelEveryWorkflowNegativeControls(t *testing.T) {
	root := rootOf(t)
	laterJob := func(needs ...any) yamlMap {
		job := yamlMap{"runs-on": "ubuntu-latest", "steps": []any{yamlMap{"run": "echo later"}}}
		if len(needs) > 0 {
			job["needs"] = needs
		}
		return job
	}
	plants := []struct {
		name string
		do   func(t *testing.T, doc yamlMap, key string)
	}{
		{"job missing", func(t *testing.T, doc yamlMap, key string) {
			jobs := jobsOf(doc)
			jobs[key+"-x"] = jobs[key]
			delete(jobs, key)
		}},
		{"needs missing one job", func(t *testing.T, doc yamlMap, key string) {
			job := asMap(jobsOf(doc)[key])
			needs := asList(job["needs"])
			if len(needs) < 2 {
				t.Fatal("planted defect did not land: fewer than two needs to drop one from")
			}
			job["needs"] = needs[:len(needs)-1]
		}},
		{"job added later without the needs edge", func(t *testing.T, doc yamlMap, key string) {
			jobsOf(doc)["later-job"] = laterJob()
		}},
		{"another job needs the cancel job", func(t *testing.T, doc yamlMap, key string) {
			jobsOf(doc)["later-job"] = laterJob(key)
		}},
		{"contents widened to write", func(t *testing.T, doc yamlMap, key string) {
			cancelPlantSet(t, asMap(asMap(jobsOf(doc)[key])["permissions"]), "contents", "write")
		}},
		{"extra permission", func(t *testing.T, doc yamlMap, key string) {
			asMap(asMap(jobsOf(doc)[key])["permissions"])["packages"] = "write"
		}},
		{"checkout ref is the merge group sha", func(t *testing.T, doc yamlMap, key string) {
			cancelPlantSet(t, asMap(stepsOf(jobsOf(doc)[key])[0]["with"]), "ref", "${{ github.sha }}")
		}},
		{"checkout ref is the merge group head sha", func(t *testing.T, doc yamlMap, key string) {
			cancelPlantSet(t, asMap(stepsOf(jobsOf(doc)[key])[0]["with"]), "ref", "${{ github.event.merge_group.head_sha }}")
		}},
		{"persist-credentials true", func(t *testing.T, doc yamlMap, key string) {
			cancelPlantSet(t, asMap(stepsOf(jobsOf(doc)[key])[0]["with"]), "persist-credentials", true)
		}},
		{"if is only failure()", func(t *testing.T, doc yamlMap, key string) {
			cancelPlantSet(t, asMap(jobsOf(doc)[key]), "if", "failure()")
		}},
		{"continue-on-error removed", func(t *testing.T, doc yamlMap, key string) {
			job := asMap(jobsOf(doc)[key])
			cancelPlantSet(t, job, "continue-on-error", nil)
			delete(job, "continue-on-error")
		}},
	}
	for _, wf := range cancelEveryWorkflows {
		for _, p := range plants {
			doc := loadWf(t, root, wf)
			p.do(t, doc, cancelEveryKey(wf))
			if len(cancelEveryDefects(doc, cancelEveryKey(wf))) == 0 {
				t.Errorf("%s: planted defect %q was not caught", wf, p.name)
			}
		}
	}
}
