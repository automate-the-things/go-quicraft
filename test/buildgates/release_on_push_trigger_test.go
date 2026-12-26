package buildgates

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// releaseOnPushTriggers is the whole `on` of release-on-push.yml.
var releaseOnPushTriggers = map[string]map[string][]string{
	"workflow_run": {
		"workflows": {"CI"},
		"types":     {"completed"},
		"branches":  {"main"},
	},
}

// releaseOnPushTerms are the comparisons the `if` of its first job joins with
// &&. A workflow_run also fires for a failed run, for a pull request's run and for
// a fork's branch named main, so each one keeps a release from the wrong run.
var releaseOnPushTerms = []string{
	"github.event.workflow_run.conclusion == 'success'",
	"github.event.workflow_run.event == 'push'",
	"github.event.workflow_run.head_branch == 'main'",
	"github.event.workflow_run.head_repository.full_name == github.repository",
}

// releaseTriggerProblems checks when the workflow in raw starts and when its
// jobs run. Only a job without `needs` starts by itself, so each of those must
// hold the whole condition; a job with `needs` waits for them.
func releaseTriggerProblems(t *testing.T, raw []byte) []string {
	t.Helper()
	var wf struct {
		On   map[string]map[string][]string `yaml:"on"`
		Jobs map[string]struct {
			If    string    `yaml:"if"`
			Needs yaml.Node `yaml:"needs"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(raw, &wf); err != nil {
		return []string{fmt.Sprintf("parse: %v", err)}
	}
	var problems []string
	if !reflect.DeepEqual(wf.On, releaseOnPushTriggers) {
		problems = append(problems, fmt.Sprintf("triggers are %v, want exactly %v", wf.On, releaseOnPushTriggers))
	}
	want := slices.Sorted(slices.Values(releaseOnPushTerms))
	first := 0
	for name, job := range wf.Jobs {
		if len(jobNeeds(t, job.Needs)) > 0 {
			continue
		}
		first++
		condition := strings.TrimSuffix(strings.TrimPrefix(job.If, "${{"), "}}")
		terms := strings.Split(condition, "&&")
		for i := range terms {
			terms[i] = strings.TrimSpace(terms[i])
		}
		slices.Sort(terms)
		if !slices.Equal(terms, want) {
			problems = append(problems, fmt.Sprintf("job %s runs if %q, want exactly these terms joined with &&: %q", name, job.If, want))
		}
	}
	if first == 0 {
		problems = append(problems, "no job without needs")
	}
	return problems
}

// TestReleaseOnPushStartsOnlyOnAGreenMainPush holds the automatic pre-release
// to a successful CI run of a push to this repository's main (#1202).
func TestReleaseOnPushStartsOnlyOnAGreenMainPush(t *testing.T) {
	raw := string(readWorkflow(t, "release-on-push.yml"))
	for _, p := range releaseTriggerProblems(t, []byte(raw)) {
		t.Errorf("release-on-push.yml: %s", p)
	}

	type edit struct{ name, old, new string }
	edits := []edit{
		{"terms joined with ||", releaseOnPushTerms[1] + " && ", releaseOnPushTerms[1] + " || "},
		{"another trigger", "on:\n", "on:\n  workflow_dispatch:\n"},
		{"another workflow", "workflows: [CI]", "workflows: [CI, Nightly]"},
		{"another type", "types: [completed]", "types: [completed, requested]"},
		{"another branch", "branches: [main]", "branches: [main, dev]"},
		{"no branch filter", "    branches: [main]\n", ""},
	}
	for _, term := range releaseOnPushTerms {
		edits = append(edits, edit{"without " + term, term, "true"})
	}
	for _, e := range edits {
		t.Run(e.name, func(t *testing.T) {
			changed := strings.ReplaceAll(raw, e.old, e.new)
			if changed == raw {
				t.Fatalf("release-on-push.yml does not hold %q", e.old)
			}
			if len(releaseTriggerProblems(t, []byte(changed))) == 0 {
				t.Errorf("no problem reported with %q in place of %q", e.new, e.old)
			}
		})
	}
}
