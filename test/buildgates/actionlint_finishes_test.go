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
	"strings"
	"syscall"
	"testing"
	"time"
)

// actionlintDeadline bounds one `make actionlint` run in the test. The
// workflows lint in seconds; the CI hang this guards against (run
// 47429673684) ran until the job was cancelled.
const actionlintDeadline = 3 * time.Minute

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

	ctx, cancel := context.WithTimeout(context.Background(), actionlintDeadline)
	defer cancel()

	cmd := exec.CommandContext(ctx, "make", "--no-print-directory", "-C", repoRoot, "actionlint")
	// The kill reaches make and its shell. The recipe's timeout moves itself,
	// actionlint and shellcheck to a process group of their own, so they
	// outlive the kill until ACTIONLINT_TIMEOUT; WaitDelay ends the wait for
	// the output pipe they hold.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 10 * time.Second
	cmd.Stdin = nil
	cmd.Env = os.Environ()
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("make actionlint did not finish within %v:\n%s", actionlintDeadline, tail(out))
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
	data, err := os.ReadFile(filepath.Join(repoRoot, "Makefile"))
	if err != nil {
		t.Fatalf("read Makefile: %v", err)
	}
	rule := regexp.MustCompile(`(?m)^actionlint:[^\n]*\n(?:\t[^\n]*\n)+`).Find(data)
	if rule == nil {
		t.Fatal("the Makefile has no `actionlint:` target")
	}
	text := string(rule)
	if !strings.Contains(text, "timeout") || !strings.Contains(text, "$(ACTIONLINT_TIMEOUT)") {
		t.Fatalf("`actionlint` does not run under timeout $(ACTIONLINT_TIMEOUT) (%q); "+
			"a hang would run until CI cancels the job", text)
	}
}

// tail returns the last lines of a command's output for a failure message.
func tail(out []byte) string {
	lines := strings.Split(strings.TrimRight(string(out), "\n"), "\n")
	if len(lines) > 40 {
		lines = lines[len(lines)-40:]
	}
	return strings.Join(lines, "\n")
}
