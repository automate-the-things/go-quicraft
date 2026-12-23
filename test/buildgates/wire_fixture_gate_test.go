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
	cmd := exec.CommandContext(t.Context(), "bash", "scripts/check-wire-version-tests.sh")
	cmd.Dir = repoRoot
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("scripts/check-wire-version-tests.sh: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "check-wire-version-tests: all cases passed") {
		t.Fatalf("scripts/check-wire-version-tests.sh did not report all cases passed:\n%s", out)
	}
}
