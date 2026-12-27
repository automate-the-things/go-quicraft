// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package buildgates

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// wireGateScript is the release gate for the wire layouts, the transport's
// pinned frames among them.
const wireGateScript = "scripts/check-wire-version.sh"

// TestWireFixtureGate_ListMatchesPinnedLayouts pins that the transport frames
// scripts/check-wire-version.sh compares with the last release are exactly
// the rows of docs/compatibility/engineering.md's pinned layouts table under
// pkg/internal/transport/testdata/golden/, so a frame added to the table is
// compared by the gate.
func TestWireFixtureGate_ListMatchesPinnedLayouts(t *testing.T) {
	doc := readFile(t, filepath.Join(repoRoot, "docs/compatibility/engineering.md"))
	all, err := pinnedLayoutFixtures(doc)
	if err != nil {
		t.Fatalf("engineering.md: %v", err)
	}
	var want []string
	for _, f := range all {
		if strings.HasPrefix(f, wireOnlyFixtureDir) {
			want = append(want, f)
		}
	}
	if len(want) == 0 {
		t.Fatalf("no row of engineering.md's pinned layouts table is under %s", wireOnlyFixtureDir)
	}

	cmd := exec.CommandContext(t.Context(), "bash", wireGateScript, "--list")
	cmd.Dir = repoRoot
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s --list: %v", wireGateScript, err)
	}
	got := strings.Fields(string(out))
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("%s compares:\n%s\nengineering.md's rows under %s are:\n%s",
			wireGateScript, strings.Join(got, "\n"), wireOnlyFixtureDir, strings.Join(want, "\n"))
	}
	for _, f := range got {
		if _, err := os.Stat(filepath.Join(repoRoot, f)); err != nil {
			t.Errorf("compared fixture %s: %v", f, err)
		}
	}
}

// TestWireFixtureGate_ScriptTests runs scripts/check-wire-version-tests.sh,
// the cases of the wire gate: the fingerprint golden and the transport
// frames, each changed, unchanged, bumped, new and removed.
func TestWireFixtureGate_ScriptTests(t *testing.T) {
	t.Parallel()
	// The caller's git configuration must not reach the script's fixture
	// repositories: this one refuses every commit, so the cases fail if the
	// script inherits it.
	out, err := runWireGateScriptTests(t, repoRoot, refuseCommits(t))
	if err != nil {
		t.Fatalf("scripts/check-wire-version-tests.sh: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "check-wire-version-tests: all cases passed") {
		t.Fatalf("scripts/check-wire-version-tests.sh did not report all cases passed:\n%s", out)
	}
}

// TestWireFixtureGate_ScriptTestsRunDirectly runs the script as its header
// says, with the caller's environment, whose global configuration and
// GIT_CONFIG_KEY_n pairs each refuse every commit: the script itself must
// withhold both from its fixture repositories.
func TestWireFixtureGate_ScriptTestsRunDirectly(t *testing.T) {
	t.Parallel()
	cmd := exec.CommandContext(t.Context(), "bash", "scripts/check-wire-version-tests.sh")
	cmd.Dir = repoRoot
	cmd.Env = gitFixtureEnv(refuseCommits(t))
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("scripts/check-wire-version-tests.sh: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "check-wire-version-tests: all cases passed") {
		t.Fatalf("scripts/check-wire-version-tests.sh did not report all cases passed:\n%s", out)
	}
}

// runWireGateScriptTests runs scripts/check-wire-version-tests.sh under dir
// with wireGateEnv(caller).
func runWireGateScriptTests(t *testing.T, dir string, caller []string) ([]byte, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "bash", "scripts/check-wire-version-tests.sh")
	cmd.Dir = dir
	cmd.Env = wireGateEnv(caller)
	return cmd.CombinedOutput()
}

// wireGateEnv is caller, a process environment, without the caller's git
// configuration, the global and system files, GIT_CONFIG_PARAMETERS and the
// GIT_CONFIG_KEY_n pairs (isolatedEnvFrom), and without the variables that name
// the caller's repository.
func wireGateEnv(caller []string) []string {
	return slices.DeleteFunc(isolatedEnvFrom(caller), func(kv string) bool {
		name, _, _ := strings.Cut(kv, "=")
		return slices.Contains(gitRepositoryVars, name)
	})
}

// refuseCommits returns the process environment with a pre-commit hook that
// refuses every commit, set both ways a caller can: in the global configuration file
// and as a GIT_CONFIG_KEY_n pair, which git reads with that file disabled.
func refuseCommits(t *testing.T) []string {
	t.Helper()
	dir := t.TempDir()
	hooks := filepath.Join(dir, "hooks")
	if err := os.MkdirAll(hooks, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(hooks, "pre-commit"), "#!/bin/sh\nexit 1\n", 0o755)
	cfg := filepath.Join(dir, "gitconfig")
	if err := os.WriteFile(cfg, []byte("[core]\n\thooksPath = "+hooks+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return append(os.Environ(), "GIT_CONFIG_GLOBAL="+cfg, "GIT_CONFIG_COUNT=1",
		"GIT_CONFIG_KEY_0=core.hooksPath", "GIT_CONFIG_VALUE_0="+hooks)
}

// TestWireFixtureGate_ScriptTestsAfterVersionBump runs the gate's cases in a
// repository whose live goldens moved on, wire_layout.golden to version 2
// with another fingerprint and wire_types.golden to one more message type, as
// after a later WireVersion bump. The cases hold their own goldens, so they
// still pass there.
func TestWireFixtureGate_ScriptTestsAfterVersionBump(t *testing.T) {
	t.Parallel()
	caller := refuseCommits(t)
	dir := t.TempDir()
	files := map[string]string{
		"pkg/proto/testdata/wire_layout.golden": "# bumped\nversion 2\nderivation encoded-fixtures\n" +
			"sha256 00000000000000000000000000000000000000000000000000000000000000aa\n",
		"pkg/proto/testdata/wire_types.golden": "# bumped\nmessage 0-30\nentry 0-4,16-20\nconfig-change 0-5\n",
	}
	for _, s := range []string{"scripts/check-wire-version.sh", "scripts/check-wire-version-tests.sh"} {
		files[s] = readFile(t, filepath.Join(repoRoot, s))
	}
	for name, body := range files {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, args := range [][]string{
		{"init", "-q"},
		{"add", "-A"},
		{"-c", "user.name=test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false",
			"commit", "-q", "-m", "bumped"},
	} {
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Dir = dir
		cmd.Env = wireGateEnv(caller)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	out, err := runWireGateScriptTests(t, dir, caller)
	if err != nil {
		t.Fatalf("scripts/check-wire-version-tests.sh after a version bump: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "check-wire-version-tests: all cases passed") {
		t.Fatalf("scripts/check-wire-version-tests.sh did not report all cases passed:\n%s", out)
	}
}
