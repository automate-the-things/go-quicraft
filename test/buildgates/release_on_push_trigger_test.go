package buildgates

import (
	"fmt"
	"reflect"
	"regexp"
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

// releaseStatusConditions are the only conditions that may name a status
// function, each compared as a whole. These two jobs report a failed release;
// they run after a failure on purpose and release nothing.
var releaseStatusConditions = map[string]string{
	"cut-off":       "${{ always() && contains(needs.*.result, 'cancelled') }}",
	"failure-issue": "${{ always() && github.server_url == 'https://github.com' && (contains(needs.*.result, 'failure') || needs.publish.result == 'success' || needs.plan.outputs.finished != '') }}",
}

// statusFunction matches a status function. With one in its condition, a job
// no longer waits for the success of the jobs it needs.
var statusFunction = regexp.MustCompile(`(?i)\b(always|failure|cancelled|success)\s*\(`)

// releaseTriggerProblems checks when the workflow in raw starts and when its
// jobs run. A job without `needs` starts by itself, so each of those must hold
// the whole condition. A job with `needs` runs only after them: every path of
// its needs must end at such a job, and no status function may let it run
// after a job that was skipped or failed.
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
	needs := map[string][]string{}
	for name, job := range wf.Jobs {
		needs[name] = jobNeeds(t, job.Needs)
	}
	// started holds the jobs whose every path ends at a job that holds the
	// whole condition.
	started := map[string]bool{}
	for name, job := range wf.Jobs {
		if want, ok := releaseStatusConditions[name]; ok {
			if job.If != want {
				problems = append(problems, fmt.Sprintf("job %s runs if %q, want exactly %q", name, job.If, want))
			}
		} else if hit := statusFunction.FindString(job.If); hit != "" {
			problems = append(problems, fmt.Sprintf("job %s has the status function %q in its condition: it can run after a job it needs was skipped or failed", name, hit))
		}
		if len(needs[name]) > 0 {
			continue
		}
		condition := strings.TrimSuffix(strings.TrimPrefix(job.If, "${{"), "}}")
		terms := strings.Split(condition, "&&")
		for i := range terms {
			terms[i] = strings.TrimSpace(terms[i])
		}
		slices.Sort(terms)
		if !slices.Equal(terms, want) {
			problems = append(problems, fmt.Sprintf("job %s runs if %q, want exactly these terms joined with &&: %q", name, job.If, want))
			continue
		}
		started[name] = true
	}
	if len(started) == 0 {
		problems = append(problems, "no job without needs holds the whole condition")
	}
	for grown := true; grown; {
		grown = false
		for name, before := range needs {
			if !started[name] && len(before) > 0 && !slices.ContainsFunc(before, func(n string) bool { return !started[n] }) {
				started[name], grown = true, true
			}
		}
	}
	for name := range needs {
		if !started[name] {
			problems = append(problems, fmt.Sprintf("job %s needs %q: a path does not end at a job that holds the whole condition", name, needs[name]))
		}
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

	const (
		gatesIf     = "    if: ${{ needs.plan.outputs.tag != '' }}\n"
		buildName   = "    name: Build the release\n"
		publishName = "    name: Publish the release\n"
		status      = "has the status function"
		path        = "a path does not end at a job"
	)
	type edit struct{ name, old, new, want string }
	edits := []edit{
		{"terms joined with ||", releaseOnPushTerms[1] + " && ", releaseOnPushTerms[1] + " || ", "job plan runs if"},
		{"another trigger", "on:\n", "on:\n  workflow_dispatch:\n", "triggers are"},
		{"another workflow", "workflows: [CI]", "workflows: [CI, Nightly]", "triggers are"},
		{"another type", "types: [completed]", "types: [completed, requested]", "triggers are"},
		{"another branch", "branches: [main]", "branches: [main, dev]", "triggers are"},
		{"no branch filter", "    branches: [main]\n", "", "triggers are"},
		{"gates after a skipped plan", gatesIf, "    if: ${{ always() && needs.plan.outputs.tag != '' }}\n", "job gates " + status},
		{"gates unless cancelled", gatesIf, "    if: ${{ !cancelled() }}\n", "job gates " + status},
		{"build after a failure", buildName, buildName + "    if: failure()\n", "job build " + status},
		{"publish on another success", publishName, publishName + "    if: ${{ success() || true }}\n", "job publish " + status},
		{"other casing", publishName, publishName + "    if: ${{ Always () }}\n", "job publish " + status},
		{"cut-off always", "always() && contains(needs.*.result, 'cancelled')", "always()", "job cut-off runs if"},
		{"no issue for a failure", "contains(needs.*.result, 'failure') || ", "", "job failure-issue runs if"},
		{"gates without needs", "    needs: plan\n", "", "job gates runs if"},
		{"a job outside the condition", "jobs:\n", "jobs:\n  loose:\n    runs-on: ubuntu-latest\n  after:\n    needs: [plan, loose]\n", "job after needs [\"plan\" \"loose\"]: " + path},
		{"a need that is no job", "    needs: plan\n", "    needs: [plan, gone]\n", "job gates needs [\"plan\" \"gone\"]: " + path},
		{"needs in a circle", "    needs: plan\n", "    needs: [plan, publish]\n", "job gates needs [\"plan\" \"publish\"]: " + path},
	}
	for _, term := range releaseOnPushTerms {
		edits = append(edits, edit{"without " + term, term, "true", "job plan runs if"})
	}
	for _, e := range edits {
		t.Run(e.name, func(t *testing.T) {
			changed := strings.ReplaceAll(raw, e.old, e.new)
			if changed == raw {
				t.Fatalf("release-on-push.yml does not hold %q", e.old)
			}
			requireProblem(t, releaseTriggerProblems(t, []byte(changed)), e.want)
		})
	}
}
