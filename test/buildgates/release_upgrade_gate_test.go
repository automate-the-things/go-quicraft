package buildgates

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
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
	for _, need := range []string{"test/upgrade/previous-candidate.sh", "PREVIOUS_CANDIDATE_TAGS=refs/release-baseline", "test-upgrade", "verify-tag", "quicraft-release-upgrade-tested", "Nothing has been written"} {
		if !strings.Contains(def, need) {
			t.Errorf("release-upgrade-gate does not contain %q:\n%s", need, def)
		}
	}
}

// TestReleaseUpgradeGateFailureStopsTheCandidate runs make release-candidate
// in the release fixture with the upgrade gate failing: at the selector (the
// only earlier release tag is at HEAD), at the upgrade test (the fixture's
// test/upgrade package fails), at the authentication of the release it
// upgrades from (a lightweight tag, a tag signed by a key the allowed-signers
// file does not list, a signed tag object pushed under another candidate's
// name), and when main moves to a commit the gate did not test while the
// upgrade test runs (another terminal pulls the remote's main). Each refuses
// with VERSION and the release remote unchanged; an unauthenticated candidate
// is never built or run.
func TestReleaseUpgradeGateFailureStopsTheCandidate(t *testing.T) {
	const maintainer = "release@example.invalid"
	key, pub := newSigningKey(t)
	strangerKey, _ := newSigningKey(t)
	const unauthenticated = "could not authenticate the release to upgrade from"

	for _, tc := range []struct {
		name string
		want string
		prep func(f *releaseFixture)
		// after runs once main is on the remote, before the release.
		after func(f *releaseFixture)
	}{
		{"no earlier tag at another commit", "could not choose the release to upgrade from", func(f *releaseFixture) {
			// The only candidate is at HEAD, the commit being released. The
			// alpha and wiped decoys at the commit before it are never chosen.
			for _, decoy := range upgradeDecoys {
				f.git("push", "-q", fixtureRemote, "HEAD~1:refs/tags/"+decoy)
			}
			f.pushWireBaseline(upgradeFromRC)
		}, nil},
		{"upgrade test fails", "the upgrade test from " + upgradeFromRC + " failed", func(f *releaseFixture) {
			f.pushUpgradeBaseline()
			writeFile(t, filepath.Join(f.dir, "test/upgrade/fixture_test.go"),
				"package upgrade\n\nimport \"testing\"\n\nfunc TestFixture(t *testing.T) { t.Fatal(\"fixture upgrade failure\") }\n", 0o644)
			f.git("add", ".")
			f.git("commit", "-qm", "an upgrade that fails")
		}, nil},
		{"lightweight previous candidate", unauthenticated, func(f *releaseFixture) {
			f.pushWireBaseline(upgradeFromRC)
			f.git("commit", "-q", "--allow-empty", "-m", "the candidate")
		}, nil},
		{"previous candidate signed by an unlisted key", unauthenticated, func(f *releaseFixture) {
			f.git("-c", "user.signingkey="+strangerKey, "tag", "-s", "-m", upgradeFromRC, upgradeFromRC)
			f.git("push", "-q", fixtureRemote, "refs/tags/"+upgradeFromRC)
			f.git("tag", "-d", upgradeFromRC)
			f.git("commit", "-q", "--allow-empty", "-m", "the candidate")
		}, nil},
		{"signed tag pushed under another candidate's name", unauthenticated, func(f *releaseFixture) {
			const older = "v1.9.3-rc.1"
			f.git("tag", "-s", "-m", older, older)
			f.git("push", "-q", fixtureRemote, "refs/tags/"+older+":refs/tags/"+upgradeFromRC)
			f.git("tag", "-d", older)
			f.git("commit", "-q", "--allow-empty", "-m", "the candidate")
		}, nil},
		{"main moves during the upgrade test", "not the commit the upgrade gate tested", func(f *releaseFixture) {
			f.pushUpgradeBaseline()
			// Another terminal brings the local main up to the remote's
			// while the upgrade test runs.
			writeFile(t, filepath.Join(f.dir, "test/upgrade/fixture_test.go"),
				"package upgrade\n\nimport (\n\t\"os/exec\"\n\t\"testing\"\n)\n\n"+
					"func TestFixture(t *testing.T) {\n"+
					"\tfor _, args := range [][]string{{\"fetch\", \"-q\", \"--no-tags\", \""+fixtureRemote+"\", \"main\"}, {\"merge\", \"-q\", \"--ff-only\", \"FETCH_HEAD\"}} {\n"+
					"\t\tif out, err := exec.Command(\"git\", append([]string{\"-C\", "+strconv.Quote(f.dir)+"}, args...)...).CombinedOutput(); err != nil {\n"+
					"\t\t\tt.Fatalf(\"git %v: %v\\n%s\", args, err, out)\n\t\t}\n\t}\n}\n", 0o644)
			f.git("add", ".")
			f.git("commit", "-qm", "the tested commit")
		}, func(f *releaseFixture) {
			// The remote's main moves one commit past the tested one,
			// which the local main is left at.
			f.git("commit", "-q", "--allow-empty", "-m", "landed after the gate started")
			f.pushMain()
			f.git("reset", "-q", "--hard", "HEAD~1")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newReleaseFixture(t, true)
			f.signWith(maintainer, key, true, true)
			signers := writeSigners(t, maintainer+" "+pub)
			appendFile(t, filepath.Join(f.dir, "CHANGELOG.md"), "\n## [1.9.5-rc.2] - 2026-01-02\n\n- fixture rc\n")
			f.git("add", "CHANGELOG.md")
			f.git("commit", "-qm", "changelog for the candidate")
			tc.prep(f)
			f.pushMain()
			if tc.after != nil {
				tc.after(f)
			}
			pushed := f.remoteRefs()
			before := f.version()
			head := f.git("rev-parse", "HEAD")

			out, err := f.make("release-candidate", "VERSION=v1.9.5-rc.2", "RELEASE_REMOTE="+fixtureRemote, "RELEASE_ALLOWED_SIGNERS="+signers)
			if err == nil {
				t.Fatalf("release-candidate SUCCEEDED with the upgrade gate failing:\n%s\nremote:\n%s", out, f.remoteRefs())
			}
			if !strings.Contains(out, tc.want) || !strings.Contains(out, "Nothing has been written") {
				t.Errorf("release-candidate failed, but not at the upgrade gate (want %q):\n%s", tc.want, out)
			}
			if tc.name == "upgrade test fails" {
				requireUpgradeFrom(t, out)
			}
			if tc.want == unauthenticated && strings.Contains(out, "UPGRADE_FIXTURE_FROM=") {
				t.Errorf("release-candidate built and ran a release it could not authenticate:\n%s", out)
			}
			if got := f.version(); got != before {
				t.Errorf("VERSION = %q after a refused candidate, want %q", got, before)
			}
			// The moving-main case's other terminal moves HEAD on purpose.
			if got := f.git("rev-parse", "HEAD"); tc.after == nil && got != head {
				t.Errorf("a refused candidate moved HEAD: %s -> %s", strings.TrimSpace(head), strings.TrimSpace(got))
			}
			if refs := f.remoteRefs(); refs != pushed {
				t.Errorf("the remote changed after a refused candidate:\n%s\nwant:\n%s", refs, pushed)
			}
			requireNoUpgradeWorktree(t, f)
		})
	}
}

// upgradeFromRC is the release candidate pushUpgradeBaseline puts on the
// fixture remote: the one make release-candidate's upgrade gate must choose
// for v1.9.5-rc.2, its base line. upgradeDecoys are never a base line
// (#1512), so the gate must pass them over: an alpha that orders above it and
// below v1.9.5-rc.2, and v1.0.0-rc.1, a candidate before the v1.0.0-rc.2
// wipe.
const upgradeFromRC = "v1.9.4-rc.1"

var upgradeDecoys = []string{"v1.9.5-alpha", "v1.0.0-rc.1"}

// pushUpgradeBaseline pushes upgradeFromRC, as an annotated tag signed with
// the fixture's signing key (signWith first), and upgradeDecoys at the
// fixture's HEAD to the fixture remote. A test commits after it, so the candidate is at
// a commit other than the one being released.
func (f *releaseFixture) pushUpgradeBaseline() {
	f.t.Helper()
	f.git("tag", "-s", "-m", upgradeFromRC, upgradeFromRC)
	f.git("push", "-q", fixtureRemote, "refs/tags/"+upgradeFromRC)
	f.git("tag", "-d", upgradeFromRC)
	for _, decoy := range upgradeDecoys {
		f.pushWireBaseline(decoy)
	}
}

// requireUpgradeFrom checks, in the output of make release-candidate, the
// release the upgrade gate chose and what it handed make test-upgrade: the
// fixture's stub test/upgrade/build.sh prints it as UPGRADE_FIXTURE_FROM=<ref>.
// The gate must choose upgradeFromRC from the release remote's fetched tags,
// never a decoy, and hand on only the commit its verified tag names.
func requireUpgradeFrom(t *testing.T, out string) {
	t.Helper()
	m := regexp.MustCompile(`release-upgrade-gate: upgrading from (\S+) \(([0-9a-f]{40,64}), signed tag verified`).FindStringSubmatch(out)
	if m == nil {
		t.Fatalf("release-candidate's upgrade gate did not report the release it upgrades from:\n%s", out)
	}
	if m[1] != upgradeFromRC {
		t.Errorf("the upgrade gate chose %s, want %s; an alpha or wiped decoy is never chosen:\n%s", m[1], upgradeFromRC, out)
	}
	if want := "UPGRADE_FIXTURE_FROM=" + m[2] + "\n"; !strings.Contains(out, want) {
		t.Errorf("make test-upgrade did not receive the verified commit of %s (want %q):\n%s", upgradeFromRC, want, out)
	}
}

// upgradeEnvProbe is a fixture test/upgrade test that fails when a credential
// of the caller's environment (upgradeLeaks) reaches the upgrade harness, and
// logs the directory it runs in as UPGRADE_FIXTURE_DIR=<dir> (#1512).
const upgradeEnvProbe = "package upgrade\n\nimport (\n\t\"os\"\n\t\"testing\"\n)\n\n" +
	"func TestFixture(t *testing.T) {\n" +
	"\tfor _, k := range []string{\"GITHUB_TOKEN\", \"GH_TOKEN\", \"SSH_AUTH_SOCK\", \"FIXTURE_SECRET\"} {\n" +
	"\t\tif v, ok := os.LookupEnv(k); ok {\n\t\t\tt.Fatalf(\"%s=%q reached the upgrade harness\", k, v)\n\t\t}\n\t}\n" +
	"\twd, err := os.Getwd()\n\tif err != nil {\n\t\tt.Fatal(err)\n\t}\n" +
	"\tt.Logf(\"UPGRADE_FIXTURE_DIR=%s\", wd)\n}\n"

// upgradeLeaks are credentials make release-candidate's caller holds; none may
// reach the upgrade harness, which runs under env -i with a short list.
var upgradeLeaks = []string{"GITHUB_TOKEN=fixture-token", "GH_TOKEN=fixture-token", "SSH_AUTH_SOCK=/nonexistent/fixture-agent", "FIXTURE_SECRET=fixture"}

// requireUpgradeIsolated checks, in the output of a make release-candidate
// whose fixture runs upgradeEnvProbe, that the upgrade harness ran in a
// temporary worktree of the tested commit, never the live checkout, and that
// the worktree is gone once the gate ends.
func requireUpgradeIsolated(t *testing.T, f *releaseFixture, out string) {
	t.Helper()
	m := regexp.MustCompile(`UPGRADE_FIXTURE_DIR=(\S+)`).FindStringSubmatch(out)
	if m == nil {
		t.Fatalf("the upgrade harness did not run the fixture's probe:\n%s", out)
	}
	dir := m[1]
	for _, live := range []string{f.dir, evalSymlinks(t, f.dir)} {
		if dir == live || strings.HasPrefix(dir, live+string(filepath.Separator)) {
			t.Errorf("the upgrade harness ran in the live checkout %s, not a temporary worktree of the tested commit", dir)
		}
	}
	if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the upgrade gate left its worktree %s behind (stat: %v)", dir, err)
	}
	requireNoUpgradeWorktree(t, f)
}

// requireNoUpgradeWorktree fails when the fixture repository still lists a
// worktree besides the live checkout: the gate removes its own on every exit.
func requireNoUpgradeWorktree(t *testing.T, f *releaseFixture) {
	t.Helper()
	if list := f.git("worktree", "list", "--porcelain"); strings.Count(list, "worktree ") != 1 {
		t.Errorf("the upgrade gate left a worktree registered:\n%s", list)
	}
}

func evalSymlinks(t *testing.T, p string) string {
	t.Helper()
	r, err := filepath.EvalSymlinks(p)
	if err != nil {
		t.Fatal(err)
	}
	return r
}
