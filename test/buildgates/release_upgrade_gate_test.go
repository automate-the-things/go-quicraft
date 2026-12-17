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
			// The only candidate is at HEAD, the commit being released. The
			// plain and alpha decoys at the commit before it are never chosen.
			for _, decoy := range upgradeDecoys {
				f.git("push", "-q", fixtureRemote, "HEAD~1:refs/tags/"+decoy)
			}
			f.pushWireBaseline(upgradeFromRC)
		}},
		{"upgrade test fails", "the upgrade test from " + upgradeFromRC + " failed", func(f *releaseFixture) {
			f.pushUpgradeBaseline()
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
			if tc.name == "upgrade test fails" {
				requireUpgradeFrom(t, out)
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

// upgradeFromRC is the release candidate pushUpgradeBaseline puts on the
// fixture remote: the one make release-candidate's upgrade gate must choose
// for v0.9.5-rc.2. upgradeDecoys order above it and below v0.9.5-rc.2 but are
// not release candidates (#1512), so the gate must pass them over; v0.9.4 is
// also the wire gate's baseline.
const upgradeFromRC = "v0.9.4-rc.1"

var upgradeDecoys = []string{"v0.9.4", "v0.9.5-alpha"}

// pushUpgradeBaseline pushes upgradeFromRC and upgradeDecoys at the fixture's
// HEAD to the fixture remote. A test commits after it, so the candidate is at
// a commit other than the one being released.
func (f *releaseFixture) pushUpgradeBaseline() {
	f.t.Helper()
	f.pushWireBaseline(upgradeFromRC)
	for _, decoy := range upgradeDecoys {
		f.pushWireBaseline(decoy)
	}
}

// requireUpgradeFrom checks, in the output of make release-candidate, the ref
// the upgrade gate handed make test-upgrade: the fixture's stub
// test/upgrade/build.sh prints it as UPGRADE_FIXTURE_FROM=<ref>. It must be
// upgradeFromRC in the release remote's fetched tags, never a decoy.
func requireUpgradeFrom(t *testing.T, out string) {
	t.Helper()
	want := "UPGRADE_FIXTURE_FROM=refs/release-baseline/" + upgradeFromRC + "\n"
	if !strings.Contains(out, want) {
		t.Errorf("make test-upgrade did not receive refs/release-baseline/%s (want %q):\n%s", upgradeFromRC, want, out)
	}
	for _, decoy := range upgradeDecoys {
		if strings.Contains(out, "UPGRADE_FIXTURE_FROM=refs/release-baseline/"+decoy+"\n") {
			t.Errorf("make test-upgrade received the decoy %s, which is not a release candidate:\n%s", decoy, out)
		}
	}
}
