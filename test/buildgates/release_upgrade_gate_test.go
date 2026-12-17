package buildgates

import (
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestReleaseUpgradeGateRunsBeforeReleaseBody pins the order of make
// release-candidate's recipe (#1512): the wire gate, then the two-build
// upgrade test, then release-body, which is the first step that writes
// VERSION or pushes anything. The gate picks its source with
// test/upgrade/previous-candidate.sh and runs make test-upgrade.
func TestReleaseUpgradeGateRunsBeforeReleaseBody(t *testing.T) {
	mk := readFile(t, filepath.Join(repoRoot, "Makefile"))

	recipe := regexp.MustCompile(`(?m)^release-candidate:\n((?:\t.*\n)+)`).FindStringSubmatch(mk)
	if recipe == nil {
		t.Fatal("Makefile has no release-candidate recipe")
	}
	var steps []string
	for _, line := range strings.Split(strings.TrimRight(recipe[1], "\n"), "\n") {
		steps = append(steps, strings.TrimSpace(line))
	}
	want := []string{"$(release-wire-gate)", "$(release-upgrade-gate)", "$(release-body)"}
	if strings.Join(steps, " ") != strings.Join(want, " ") {
		t.Errorf("release-candidate runs %q, want %q: the upgrade test must run after the wire gate and before release-body writes anything", steps, want)
	}

	def := regexp.MustCompile(`(?m)^release-upgrade-gate = (?:.*\\\n)*.*\n`).FindString(mk)
	if def == "" {
		t.Fatal("Makefile defines no release-upgrade-gate")
	}
	for _, need := range []string{"test/upgrade/previous-candidate.sh", "PREVIOUS_CANDIDATE_TAGS=refs/release-baseline", "test-upgrade", "Nothing has been written"} {
		if !strings.Contains(def, need) {
			t.Errorf("release-upgrade-gate does not contain %q:\n%s", need, def)
		}
	}
}

// TestReleaseUpgradeGateFailureStopsTheCandidate runs make release-candidate
// in the release fixture with the upgrade gate failing, once at the selector
// (the only earlier release tag is at HEAD) and once at the upgrade test (the
// fixture's test/upgrade package fails). Each refuses with VERSION and the
// release remote unchanged.
func TestReleaseUpgradeGateFailureStopsTheCandidate(t *testing.T) {
	const maintainer = "release@example.invalid"
	key, pub := newSigningKey(t)

	for _, tc := range []struct {
		name string
		want string
		prep func(f *releaseFixture)
	}{
		{"no earlier tag at another commit", "could not choose the release to upgrade from", func(f *releaseFixture) {
			f.pushWireBaseline("v0.9.4") // at HEAD, the commit being released
		}},
		{"upgrade test fails", "the upgrade test from v0.9.4 failed", func(f *releaseFixture) {
			f.pushWireBaseline("v0.9.4")
			writeFile(t, filepath.Join(f.dir, "test/upgrade/fixture_test.go"),
				"package upgrade\n\nimport \"testing\"\n\nfunc TestFixture(t *testing.T) { t.Fatal(\"fixture upgrade failure\") }\n", 0o644)
			f.git("add", ".")
			f.git("commit", "-qm", "an upgrade that fails")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newReleaseFixture(t, true)
			f.signWith(maintainer, key, true, true)
			signers := writeSigners(t, maintainer+" "+pub)
			appendFile(t, filepath.Join(f.dir, "CHANGELOG.md"), "\n## [0.9.5-rc.2] - 2026-01-02\n\n- fixture rc\n")
			f.git("add", "CHANGELOG.md")
			f.git("commit", "-qm", "changelog for the candidate")
			tc.prep(f)
			f.pushMain()
			pushed := f.remoteRefs()
			before := f.version()
			head := f.git("rev-parse", "HEAD")

			out, err := f.make("release-candidate", "VERSION=v0.9.5-rc.2", "RELEASE_REMOTE="+fixtureRemote, "RELEASE_ALLOWED_SIGNERS="+signers)
			if err == nil {
				t.Fatalf("release-candidate SUCCEEDED with the upgrade gate failing:\n%s\nremote:\n%s", out, f.remoteRefs())
			}
			if !strings.Contains(out, tc.want) || !strings.Contains(out, "Nothing has been written") {
				t.Errorf("release-candidate failed, but not at the upgrade gate (want %q):\n%s", tc.want, out)
			}
			if got := f.version(); got != before {
				t.Errorf("VERSION = %q after a refused candidate, want %q", got, before)
			}
			if got := f.git("rev-parse", "HEAD"); got != head {
				t.Errorf("a refused candidate moved HEAD: %s -> %s", strings.TrimSpace(head), strings.TrimSpace(got))
			}
			if refs := f.remoteRefs(); refs != pushed {
				t.Errorf("the remote changed after a refused candidate:\n%s\nwant:\n%s", refs, pushed)
			}
		})
	}
}
