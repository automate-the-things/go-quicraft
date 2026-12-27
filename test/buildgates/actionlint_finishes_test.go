// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build unix

package buildgates

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	// actionlintRuns is how often the recipe runs actionlint, each time under
	// `timeout $(ACTIONLINT_TIMEOUT)`: with shellcheck and without it.
	actionlintRuns = 2

	// actionlintDeadline bounds one `make actionlint` run in the test. It is
	// longer than the recipe's bounded runs together (2 x 300 s, and a minute
	// for make's own start), so the recipe's limit decides: a hang fails with
	// the recipe's message, and a slow run on a loaded machine passes.
	// TestActionlintDeadlineOutlastsTheRecipe ties it to the Makefile.
	actionlintDeadline = 11 * time.Minute

	// actionlintKillMargin is the time kept before go test's own -timeout,
	// whose panic would leave make running: enough for the kill and WaitDelay.
	actionlintKillMargin = 20 * time.Second
)

// TestActionlintTargetFinishes runs the real `make actionlint` on this
// branch's workflows with the pinned actionlint and shellcheck and fails if it
// does not finish. actionlint v1.7.12 writes a run: script to shellcheck's
// stdin before it starts shellcheck, so a script larger than a pipe buffer
// blocks it for ever; the Makefile must keep such workflows away from
// shellcheck.
func TestActionlintTargetFinishes(t *testing.T) {
	if testing.Short() {
		t.Skip("runs actionlint and shellcheck over every workflow")
	}
	for _, tool := range []string{"make", "actionlint", "shellcheck"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is not on PATH: %v", tool, err)
		}
	}

	start := time.Now()
	deadline := start.Add(actionlintDeadline)
	if end, ok := t.Deadline(); ok && end.Add(-actionlintKillMargin).Before(deadline) {
		deadline = end.Add(-actionlintKillMargin)
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()

	cmd := exec.CommandContext(ctx, "make", "--no-print-directory", "-C", repoRoot, "actionlint")
	// make and its shells share one process group, so a hang is killed whole.
	// The recipe's timeout leads a group of its own and ends actionlint
	// itself; WaitDelay keeps it from holding the output pipe until then.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 10 * time.Second
	cmd.Stdin = nil
	cmd.Env = os.Environ()
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("make actionlint did not finish within %v:\n%s", time.Since(start).Round(time.Second), tail(out))
	}
	if err != nil {
		t.Fatalf("make actionlint failed: %v\n%s", err, tail(out))
	}
	if !strings.Contains(string(out), "Workflows pass actionlint") {
		t.Fatalf("make actionlint did not report a pass:\n%s", tail(out))
	}
}

// TestActionlintTargetIsBounded keeps the recipe's own deadline: a future hang
// in actionlint must fail the Lint Gates job with a message, not run until the
// job is cancelled.
func TestActionlintTargetIsBounded(t *testing.T) {
	text := regexp.MustCompile(`(?m)^actionlint:[^\n]*\n(?:\t[^\n]*\n)+`).FindString(actionlintMakefile(t))
	if text == "" {
		t.Fatal("the Makefile has no `actionlint:` target")
	}
	if !strings.Contains(text, "timeout") || !strings.Contains(text, "$(ACTIONLINT_TIMEOUT)") {
		t.Fatalf("`actionlint` does not run under timeout $(ACTIONLINT_TIMEOUT) (%q); "+
			"a hang would run until CI cancels the job", text)
	}
}

// TestActionlintDeadlineOutlastsTheRecipe keeps actionlintDeadline above the
// time the recipe allows itself. A shorter one ends a slow run that the recipe
// still permits, and hides the recipe's message for a real hang.
func TestActionlintDeadlineOutlastsTheRecipe(t *testing.T) {
	value := makefileAssign(t, actionlintMakefile(t), "ACTIONLINT_TIMEOUT")
	seconds, err := strconv.Atoi(value)
	if err != nil {
		t.Fatalf("ACTIONLINT_TIMEOUT defaults to %q, not a number of seconds: %v", value, err)
	}
	if recipe := actionlintRuns * time.Duration(seconds) * time.Second; actionlintDeadline <= recipe {
		t.Fatalf("actionlintDeadline is %v, but `make actionlint` may take %v (%d runs of ACTIONLINT_TIMEOUT=%ds); "+
			"raise actionlintDeadline above that", actionlintDeadline, recipe, actionlintRuns, seconds)
	}
}

// actionlintMakefile returns the text of the repository's Makefile.
func actionlintMakefile(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(repoRoot, "Makefile"))
	if err != nil {
		t.Fatalf("read Makefile: %v", err)
	}
	return string(data)
}

// tail returns the last lines of a command's output for a failure message.
func tail(out []byte) string {
	lines := strings.Split(strings.TrimRight(string(out), "\n"), "\n")
	if len(lines) > 40 {
		lines = lines[len(lines)-40:]
	}
	return strings.Join(lines, "\n")
}
