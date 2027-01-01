package buildgates

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

// The gate job of code-review.yml must stay closed while a twin run (same
// head, same run-name) has its `Codex review` job queued or in progress,
// even when an older APPROVED verdict stands on the head: adding the
// code-review label to an approved head requests a fresh review, and a title
// edit or unrelated label that starts another run while that review is
// pending must not pass on the old verdict. These tests run the gate's own
// shell (fail(), the twin read through its live-base guard, and the verdict
// block) under bash with the forge API stubbed.

const (
	gateTwinSHA      = "0123456789abcdef0123456789abcdef01234567"
	gateTwinPR       = "42"
	gateTwinBase     = "main"
	gateTwinReviewer = "codex-reviewer"
	gateTwinRunID    = "1000"
	gateTwinWF       = "77"
	gateTwinRun      = "555"
)

type gateTwinScript struct {
	fail string // the fail() definition
	twin string // `twin=` through the checks before the failed re-review block
	// code-review v5.16.0: `author=$(jq ... <<<"$pr")` (the allowlisted
	// verdict, approval_of) through its `case "$verdict"` esac.
	verdict string
	// The gate's own verdict_of() and lineage() definitions, which its
	// APPROVED branch calls on GitHub (v5.14.2), and approval_of(), which
	// decides the verdict (v5.16.0, ruling 590).
	verdictOf  string
	lineage    string
	approvalOf string
	// code-review v5.19.0 (B1-B4): the workflow-level env the gate's jq
	// reads, HEAD_APPROVAL_JQ, TENANT_APPROVER_ID and the SENSITIVE_*
	// patterns its cr_sensitive uses, as NAME=value pairs.
	env []string
}

// workflowEnv returns the workflow-level env entry name from code-review.yml
// as NAME=value: a `|` block scalar (its lines less the block's 4-space
// indent) or a single-quoted scalar.
func workflowEnv(t *testing.T, lines []string, name string) string {
	t.Helper()
	for i, l := range lines {
		switch {
		case l == "  "+name+": |":
			var b strings.Builder
			for _, f := range lines[i+1:] {
				if f != "" && !strings.HasPrefix(f, "    ") {
					break
				}
				b.WriteString(strings.TrimPrefix(f, "    "))
				b.WriteString("\n")
			}
			return name + "=" + strings.TrimRight(b.String(), "\n") + "\n"
		case strings.HasPrefix(l, "  "+name+": '") && strings.HasSuffix(l, "'"):
			v := strings.TrimSuffix(strings.TrimPrefix(l, "  "+name+": '"), "'")
			return name + "=" + strings.ReplaceAll(v, "''", "'")
		}
	}
	t.Fatalf("code-review.yml: no workflow-level env %s", name)
	return ""
}

// sliceFrom returns lines[i:] up to the first line (after i) for which end
// returns true, that line included only when inclusive is set, with the
// leading indent of lines[i] removed. It returns false when no line ends it.
func sliceFrom(lines []string, i int, end func(string) bool, inclusive bool) (string, bool) {
	l := lines[i]
	indent := l[:len(l)-len(strings.TrimLeft(l, " "))]
	out := []string{strings.TrimPrefix(l, indent)}
	for _, f := range lines[i+1:] {
		if end(f) {
			if inclusive {
				out = append(out, strings.TrimPrefix(f, indent))
			}
			return strings.Join(out, "\n"), true
		}
		out = append(out, strings.TrimPrefix(f, indent))
	}
	return "", false
}

func extractGateTwin(t *testing.T) gateTwinScript {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", "code-review.yml"))
	if err != nil {
		t.Fatalf("read code-review.yml: %v", err)
	}
	lines := strings.Split(string(b), "\n")
	gate := -1
	for i, l := range lines {
		if strings.TrimSpace(l) == "gate:" {
			gate = i
		}
	}
	if gate < 0 {
		t.Fatal("code-review.yml: no gate: job")
	}
	var s gateTwinScript
	for _, n := range []string{"HEAD_APPROVAL_JQ", "TENANT_APPROVER_ID", "SENSITIVE_PATHS", "SENSITIVE_WORDS", "SENSITIVE_PARTS",
		"REVIEWED_PATHS", "CONFIG_ONLY_EXCLUDE", "NON_CODE_PATHS", "NOT_CODE_SH"} {
		s.env = append(s.env, workflowEnv(t, lines, n))
	}
	// The repository's own .github/sensitive-paths list: none here.
	s.env = append(s.env, "SENSITIVE_REPO_PATHS=")
	for i := gate; i < len(lines); i++ {
		l := lines[i]
		ts := strings.TrimSpace(l)
		switch {
		case s.fail == "" && strings.HasPrefix(ts, "fail() {"):
			s.fail = ts
		case s.verdictOf == "" && strings.HasPrefix(ts, "verdict_of() {"),
			s.lineage == "" && strings.HasPrefix(ts, "lineage() {"),
			s.approvalOf == "" && strings.HasPrefix(ts, "approval_of() {"):
			indent := l[:len(l)-len(strings.TrimLeft(l, " "))]
			body, _ := sliceFrom(lines, i, func(f string) bool { return f == indent+"}" }, true)
			switch {
			case strings.HasPrefix(ts, "verdict_of"):
				s.verdictOf = body
			case strings.HasPrefix(ts, "lineage"):
				s.lineage = body
			default:
				s.approvalOf = body
			}
		case s.fail != "" && s.twin == "" && ts == "twin=":
			s.twin, _ = sliceFrom(lines, i, func(f string) bool {
				return strings.HasPrefix(strings.TrimSpace(f), `# LOCAL (security): P1 "Preserve failed re-reviews`)
			}, false)
		case s.twin != "" && s.verdict == "" && strings.HasPrefix(ts, `author=$(jq -r '.user.login // empty' <<<"$pr")`):
			indent := l[:len(l)-len(strings.TrimLeft(l, " "))]
			seenCase := false
			s.verdict, _ = sliceFrom(lines, i, func(f string) bool {
				if strings.TrimSpace(f) == `case "$verdict" in` {
					seenCase = true
				}
				return seenCase && f == indent+"esac"
			}, true)
		}
	}
	if s.fail == "" {
		t.Fatal("code-review.yml: gate job has no fail() definition")
	}
	if s.twin == "" || !strings.Contains(s.twin, "live_base_guard") {
		t.Fatal("code-review.yml: gate job has no twin read ending at its live-base guard before the failed re-review block")
	}
	if s.verdict == "" {
		t.Fatal(`code-review.yml: gate job has no author=$(jq ... <<<"$pr") verdict block through its case "$verdict" esac`)
	}
	if s.verdictOf == "" || s.lineage == "" || s.approvalOf == "" {
		t.Fatal("code-review.yml: gate job has no verdict_of(), lineage() or approval_of() definition")
	}
	return s
}

type gateTwinCase struct {
	name      string
	twinState string // "", "queued" or "in_progress"
	verdict   string // review state on the head: APPROVED, CHANGES_REQUESTED or ""
	wantPass  bool
}

func gateTwinAnswers(c gateTwinCase) map[string]string {
	title := fmt.Sprintf("Code Review: PR #%s into %s at %s", gateTwinPR, gateTwinBase, gateTwinSHA)
	runs := func(st string) string {
		if st != c.twinState {
			return `{"workflow_runs":[]}`
		}
		return fmt.Sprintf(`{"workflow_runs":[{"id":%s,"display_title":%q},{"id":%s,"display_title":%q}]}`,
			gateTwinRunID, title, gateTwinRun, title)
	}
	reviews := `[]`
	if c.verdict != "" {
		reviews = fmt.Sprintf(`[{"id":1,"user":{"login":%q},"commit_id":%q,"state":%q,"submitted_at":"2026-11-20T00:00:00Z","body":""}]`,
			gateTwinReviewer, gateTwinSHA, c.verdict)
	}
	list := func(st string) string {
		return "/actions/workflows/" + gateTwinWF + "/runs?head_sha=" + gateTwinSHA + "&status=" + st + "&per_page=100"
	}
	a := map[string]string{
		"/actions/runs/" + gateTwinRunID:     `{"workflow_id":` + gateTwinWF + `}`,
		list("queued"):                       runs("queued"),
		list("in_progress"):                  runs("in_progress"),
		"/pulls/" + gateTwinPR + "/reviews?": reviews,
		// v5.19.0 (B1): the gate reads every changed path of the PR.
		"/pulls/" + gateTwinPR + "/files?": `[{"filename":"README.md"}]`,
	}
	if c.twinState != "" {
		a["/actions/runs/"+gateTwinRun+"/jobs?per_page=100"] = fmt.Sprintf(
			`{"jobs":[{"name":"Scope","status":"completed"},{"name":"Codex review","status":%q}]}`, c.twinState)
	}
	return a
}

func runGateTwin(t *testing.T, s gateTwinScript, c gateTwinCase) (int, string) {
	t.Helper()
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash is not installed")
	}
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq is not installed")
	}
	dir := t.TempDir()
	answers := gateTwinAnswers(c)
	keys := make([]string, 0, len(answers))
	for k := range answers {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var stub strings.Builder
	stub.WriteString("answer() {\n  case \"$1\" in\n")
	for i, k := range keys {
		f := filepath.Join(dir, fmt.Sprintf("answer-%d.json", i))
		if err := os.WriteFile(f, []byte(answers[k]), 0o600); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&stub, "    %q) cat %q ;;\n", k, f)
	}
	stub.WriteString("    *) echo \"stub: unexpected API path $1\" >&2; return 1 ;;\n  esac\n}\n")
	stub.WriteString("get() { answer \"$1\"; }\n")
	stub.WriteString("get_all() { answer \"$1\"; }\n")
	stub.WriteString("live_base_guard() { :; }\n")
	// The review-attempt read is covered by the v5.14.2 template tests; here
	// no other run has reviewed the head.
	stub.WriteString("attempts() { echo none; }\n")

	script := strings.Join([]string{
		"set -euo pipefail",
		"FORGE=github",
		"EVENT_SHA=" + gateTwinSHA,
		"PR_NUM=" + gateTwinPR,
		"BASE_REF=" + gateTwinBase,
		"REVIEWER=" + gateTwinReviewer,
		"GITHUB_RUN_ID=" + gateTwinRunID,
		// The subsequent edited/labeled event: its review job skipped.
		"REVIEW_RESULT=skipped",
		"SCOPE_RESULT=success",
		"REVIEW_SKIP=",
		// v5.25.1: the gate sets this only when its own review job was cancelled;
		// that job was skipped here.
		"cancelled=",
		// v5.16.0: the live PR the gate's holds read; approval_of takes its
		// author, who is not the reviewer. v5.19.0 (B1): its changed_files
		// counts the one stubbed /files entry, so the list is read in full.
		`pr='{"user":{"login":"pr-author"},"changed_files":1}'`,
		s.fail,
		stub.String(),
		s.verdictOf,
		s.lineage,
		s.approvalOf,
		s.twin,
		s.verdict,
		"",
	}, "\n")
	path := filepath.Join(dir, "gate.sh")
	if err := os.WriteFile(path, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), bash, path)
	// The gate writes cr-held.json to its working directory.
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), s.env...)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	code := 0
	if err := cmd.Run(); err != nil {
		ee, ok := err.(*exec.ExitError)
		if !ok {
			t.Fatalf("run bash: %v", err)
		}
		code = ee.ExitCode()
	}
	return code, out.String()
}

// packageDirState describes every entry of the package directory by name, size
// and modification time, so a file written again with the bytes it already
// held shows too.
func packageDirState(t *testing.T) string {
	t.Helper()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&b, "%s %d %s\n", e.Name(), info.Size(), info.ModTime().Format(time.RFC3339Nano))
	}
	return b.String()
}

func TestCodeReviewGateTwin(t *testing.T) {
	before := packageDirState(t)
	defer func() {
		if after := packageDirState(t); after != before {
			t.Errorf("the gate script changed the package directory; before:\n%s\nafter:\n%s", before, after)
		}
	}()
	s := extractGateTwin(t)
	for _, c := range []gateTwinCase{
		{name: "approved head, queued twin re-review", twinState: "queued", verdict: "APPROVED"},
		{name: "approved head, in_progress twin re-review", twinState: "in_progress", verdict: "APPROVED"},
		{name: "approved head, no twin", verdict: "APPROVED", wantPass: true},
		{name: "not approved, queued twin", twinState: "queued"},
		{name: "changes requested, in_progress twin", twinState: "in_progress", verdict: "CHANGES_REQUESTED"},
	} {
		t.Run(c.name, func(t *testing.T) {
			code, out := runGateTwin(t, s, c)
			if strings.Contains(out, "stub: unexpected API path") {
				t.Fatalf("gate asked an unstubbed path:\n%s", out)
			}
			if c.wantPass {
				if code != 0 {
					t.Fatalf("gate failed (exit %d), want pass:\n%s", code, out)
				}
				return
			}
			if code == 0 {
				t.Fatalf("gate passed, want it closed while twin run %s reviews the head:\n%s", gateTwinRun, out)
			}
			if !strings.Contains(out, "run "+gateTwinRun) {
				t.Fatalf("gate failed (exit %d) without naming twin run %s:\n%s", code, gateTwinRun, out)
			}
		})
	}
}
