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
	"fmt"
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

	// actionlintStart is the time kept for make's own start, on top of the
	// recipe's bounded runs.
	actionlintStart = time.Minute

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

	limit, err := actionlintDeadline(actionlintMakeDefault(t), os.LookupEnv)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	deadline := start.Add(limit)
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

// actionlintDeadline returns how long the test waits for one `make actionlint`:
// the recipe's bounded runs together and actionlintStart. It is longer than the
// recipe allows itself, so the recipe's limit decides: a hang fails with the
// recipe's message, and a slow run on a loaded machine passes.
//
// The limit is the ACTIONLINT_TIMEOUT make uses: the environment's when it is
// set, even to nothing, because the Makefile assigns it with ?=, and
// makeDefault otherwise. Only a positive whole number of seconds is accepted.
// The other forms timeout takes ("5m", "1.5") are refused, and so is 0, which
// turns the recipe's limit off.
func actionlintDeadline(makeDefault string, lookupEnv func(string) (string, bool)) (time.Duration, error) {
	value, source := makeDefault, "the Makefile"
	if v, ok := lookupEnv("ACTIONLINT_TIMEOUT"); ok {
		value, source = v, "the environment"
	}
	// 31 bits keep the sum below within a time.Duration.
	seconds, err := strconv.ParseUint(value, 10, 31)
	if err != nil || seconds == 0 {
		return 0, fmt.Errorf("ACTIONLINT_TIMEOUT is %q in %s, want a positive whole number of seconds without a unit", value, source)
	}
	return actionlintRuns*time.Duration(seconds)*time.Second + actionlintStart, nil
}

// TestActionlintDeadlineFollowsTheSetting checks that the deadline outlasts the
// recipe's runs under the ACTIONLINT_TIMEOUT make uses, and that a value that
// is no number of seconds is refused rather than replaced by a default.
func TestActionlintDeadlineFollowsTheSetting(t *testing.T) {
	unset := func(string) (string, bool) { return "", false }
	set := func(value string) func(string) (string, bool) {
		return func(name string) (string, bool) { return value, name == "ACTIONLINT_TIMEOUT" }
	}
	for _, tc := range []struct {
		name        string
		makeDefault string
		lookupEnv   func(string) (string, bool)
		want        time.Duration // 0: refused
	}{
		{"default", "300", unset, 11 * time.Minute},
		{"larger override", "300", set("900"), 31 * time.Minute},
		{"smaller override", "300", set("30"), 2 * time.Minute},
		{"unit in the override", "300", set("5m"), 0},
		{"word in the override", "300", set("soon"), 0},
		{"empty override", "300", set(""), 0},
		{"zero override", "300", set("0"), 0},
		{"negative override", "300", set("-1"), 0},
		{"override past a duration", "300", set("9223372036854775807"), 0},
		{"unit in the default", "5m", unset, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := actionlintDeadline(tc.makeDefault, tc.lookupEnv)
			if tc.want == 0 {
				if err == nil || !strings.Contains(err.Error(), "ACTIONLINT_TIMEOUT") {
					t.Fatalf("actionlintDeadline = %v, %v, want an error naming ACTIONLINT_TIMEOUT", got, err)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("actionlintDeadline = %v, %v, want %v", got, err, tc.want)
			}
		})
	}

	t.Run("the Makefile's default", func(t *testing.T) {
		if _, err := actionlintDeadline(actionlintMakeDefault(t), unset); err != nil {
			t.Fatal(err)
		}
	})
}

// actionlintMakeDefault returns the ACTIONLINT_TIMEOUT the Makefile assigns.
func actionlintMakeDefault(t *testing.T) string {
	t.Helper()
	return makefileAssign(t, actionlintMakefile(t), "ACTIONLINT_TIMEOUT")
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
