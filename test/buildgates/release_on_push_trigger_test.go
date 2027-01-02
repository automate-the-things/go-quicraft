package buildgates

import (
	"fmt"
	"maps"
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

// releaseReportConditions are the whole conditions of the jobs that report a
// failed release. They are the only ones that run after a failed or skipped job.
var releaseReportConditions = map[string]string{
	"cut-off":       "${{ always() && contains(needs.*.result, 'cancelled') }}",
	"failure-issue": "${{ always() && github.server_url == 'https://github.com' && (contains(needs.*.result, 'failure') || needs.publish.outputs.published == 'true' || needs.plan.outputs.finished != '') }}",
}

// releaseTriggerProblems checks when the workflow in raw starts and when its
// jobs run. A job without `needs` starts by itself, so each of those must hold
// the whole condition. A job with `needs` is skipped when a job before it did
// not succeed, unless its own `if` calls always(), failure() or cancelled(); so
// none may, but for the reporting jobs, and every path of `needs` must end at a
// job without them.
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
	first := 0
	for _, name := range slices.Sorted(maps.Keys(wf.Jobs)) {
		job := wf.Jobs[name]
		if report, ok := releaseReportConditions[name]; ok {
			if job.If != report {
				problems = append(problems, fmt.Sprintf("job %s runs if %q, want %q", name, job.If, report))
			}
		} else if len(needs[name]) > 0 && runsAfterFailedNeed(job.If) {
			problems = append(problems, fmt.Sprintf("job %s runs if %q, so it can run after a job that failed or was skipped", name, job.If))
		}
		if len(needs[name]) > 0 {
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
	// A job is settled once every job it needs is: a name that is no job, or a
	// circle, never is.
	settled := map[string]bool{}
	for changed := true; changed; {
		changed = false
		for name, before := range needs {
			if !settled[name] && !slices.ContainsFunc(before, func(n string) bool { return !settled[n] }) {
				settled[name], changed = true, true
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(needs)) {
		if !settled[name] {
			problems = append(problems, fmt.Sprintf("job %s needs %v, and not every path of them ends at a job without needs", name, needs[name]))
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

	const (
		publish = "    name: Publish the release\n"
		report  = "    needs: [plan, gates, build, sign, publish, cut-off]\n"
		after   = "can run after a job that failed or was skipped"
	)
	for name, tc := range map[string]struct{ from, to, want string }{
		"publish always":               {publish, publish + "    if: ${{ always() }}\n", "job publish runs if \"${{ always() }}\", so it " + after},
		"publish after a failure":      {publish, publish + "    if: ${{ failure() }}\n", after},
		"publish unless cancelled":     {publish, publish + "    if: ${{ !cancelled() }}\n", after},
		"publish in capitals":          {publish, publish + "    if: ${{ needs.sign.result == 'success' || ALWAYS () }}\n", after},
		"a new job that always runs":   {"  gates:\n", "  extra:\n    needs: plan\n    if: always()\n    runs-on: ubuntu-latest\n    steps: []\n\n  gates:\n", "job extra runs if"},
		"another report condition":     {"needs.publish.outputs.published == 'true' || ", "", "job failure-issue runs if"},
		"another cut-off condition":    {"always() && contains(needs.*.result, 'cancelled')", "always()", "job cut-off runs if"},
		"a need that is no job":        {"    needs: [plan, gates, build, sign]\n", "    needs: [plan, gates, build, sign, tests]\n", "job publish needs [plan gates build sign tests]"},
		"needs in a circle":            {"    needs: plan\n", "    needs: [plan, publish]\n", "job gates needs [plan publish]"},
		"a report that needs nothing":  {report, "", "want exactly these terms"},
		"a second job without a needs": {"    needs: [plan, gates]\n", "", "job build runs if"},
	} {
		t.Run(name, func(t *testing.T) {
			requireProblem(t, releaseTriggerProblems(t, []byte(mustEdit(t, raw, tc.from, tc.to))), tc.want)
		})
	}
}
