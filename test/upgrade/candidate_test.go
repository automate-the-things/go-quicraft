package upgrade

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// TestPreviousCandidate: previous-candidate.sh names the release
// release-gates.yml's upgrade gate and make release-candidate start from: the
// newest vX.Y.Z or vX.Y.Z-rc.N tag from v1.0.0-rc.2 on, never an alpha, below
// the released tag in semver order (never text order) at another commit
// (#1512). Tags before v1.0.0-rc.2 are passed over, and a candidate or final
// after v1.0.0-rc.2 that has no such tag fails. An alpha, or a target at or
// before v1.0.0-rc.2, has no base line and passes. A tag not made yet is
// placed by its <commit> argument.
func TestPreviousCandidate(t *testing.T) {
	// A setting the caller's environment passes to git must not reach the
	// fixture's git or the selector: every case below runs with one set.
	// t.Setenv: this test does not run in parallel.
	t.Setenv("GIT_CONFIG_PARAMETERS", "'core.abbrev'='1'")
	script, err := filepath.Abs("previous-candidate.sh")
	if err != nil {
		t.Fatal(err)
	}
	repo := t.TempDir()
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Dir = repo
		cmd.Env = candidateGitEnv()
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", "-q")
	// Each group of tags is at one commit, in this order; the last commit
	// is untagged. Text order differs from version order: rc.10 sorts
	// before rc.9 and v1.1.0 before v1.1.0-rc.9.
	for _, tags := range [][]string{
		{"v0.9.0-rc.1"},
		{"v0.9.0"},
		{"v1.0.0-alpha"},
		{"v1.0.0-rc.1"},
		{"v1.0.0-rc.2"},
		{"v1.0.0-rc.3"},
		{"v1.0.0"},
		{"v1.0.1-alpha"},
		{"v1.0.1"},
		{"v1.1.0-rc.9"},
		{"v1.1.0-rc.10", "v1.1.0"},
		{},
	} {
		git("commit", "-q", "--allow-empty", "--no-gpg-sign", "-m", strings.Join(tags, " ")+".")
		for _, tag := range tags {
			git("tag", tag)
		}
	}
	// runIn runs the selector with PREVIOUS_CANDIDATE_TAGS=ns (the default
	// refs/tags when ns is empty), in the fixture's git environment, and
	// returns its stdout and stderr.
	runIn := func(ns string, args ...string) (string, string, error) {
		cmd := exec.CommandContext(t.Context(), script, args...)
		cmd.Dir = repo
		cmd.Env = candidateGitEnv()
		if ns != "" {
			cmd.Env = append(cmd.Env, "PREVIOUS_CANDIDATE_TAGS="+ns)
		}
		var stderr strings.Builder
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		return strings.TrimSpace(string(out)), stderr.String(), err
	}
	run := func(args ...string) (string, error) {
		out, _, err := runIn("", args...)
		return out, err
	}

	// The base line of a target is the newest earlier release tag that is
	// not an alpha: a candidate or a final, at another commit. A target at
	// or before v1.0.0-rc.2 has none (that boundary is a wipe,
	// docs/compatibility/architecture.md), and neither has an alpha (the
	// alpha line does not support rolling upgrades): the selector says so on
	// stderr, prints nothing and passes. want "" is that case.
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"v1.0.0-rc.1 is before the wipe", []string{"v1.0.0-rc.1"}, ""},
		{"v1.0.0-rc.2 is the wipe boundary", []string{"v1.0.0-rc.2"}, ""},
		{"v1.0.0-rc.3 from v1.0.0-rc.2", []string{"v1.0.0-rc.3"}, "v1.0.0-rc.2"},
		{"v1.0.0 from the last candidate", []string{"v1.0.0"}, "v1.0.0-rc.3"},
		{"v1.0.1 from v1.0.0, skipping the alpha", []string{"v1.0.1"}, "v1.0.0"},
		{"alpha has no base line", []string{"v1.0.1-alpha"}, ""},
		{"alpha whose tag is made after the gates", []string{"v1.1.1-alpha", "HEAD"}, ""},
		{"alpha before the wipe", []string{"v1.0.0-alpha"}, ""},
		{"final before the wipe", []string{"v0.9.0"}, ""},
		{"candidate before the wipe", []string{"v0.9.0-rc.1"}, ""},
		{"untagged target before the wipe", []string{"v0.9.5-rc.2", "HEAD"}, ""},
		{"candidate from the final before it", []string{"v1.1.0-rc.9"}, "v1.0.1"},
		{"rc.9 below rc.10", []string{"v1.1.0-rc.10"}, "v1.1.0-rc.9"},
		{"same commit skipped", []string{"v1.1.0"}, "v1.1.0-rc.9"},
		{"tag made later from the newest final", []string{"v1.2.0-rc.1", "HEAD"}, "v1.1.0"},
		{"tag made later at a tagged commit", []string{"v1.2.0-rc.1", "HEAD~1"}, "v1.1.0-rc.9"},
		{"commit ignored for an existing tag", []string{"v1.0.0", "HEAD"}, "v1.0.0-rc.3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, stderr, err := runIn("", tc.args...)
			if err != nil {
				t.Fatalf("previous-candidate.sh %v: %v\n%s", tc.args, err, stderr)
			}
			if got != tc.want {
				t.Errorf("previous-candidate.sh %v = %q, want %q", tc.args, got, tc.want)
			}
			if tc.want == "" && !strings.Contains(stderr, "no base line") {
				t.Errorf("previous-candidate.sh %v passed without saying it has no base line:\n%s", tc.args, stderr)
			}
		})
	}
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"unknown tag", []string{"v9.9.9"}},
		{"non-release name", []string{"main"}},
		{"rc.0", []string{"v1.0.0-rc.0"}},
		{"unknown commit", []string{"v9.9.9", "no-such-ref"}},
		{"alpha tag not made yet, no commit", []string{"v1.1.1-alpha"}},
		{"alpha tag not made yet, unknown commit", []string{"v1.1.1-alpha", "no-such-ref"}},
		{"extra argument", []string{"v1.0.0", "HEAD", "HEAD"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := run(tc.args...); err == nil {
				t.Errorf("previous-candidate.sh %v passed with %q; want a failure", tc.args, got)
			}
		})
	}

	// PREVIOUS_CANDIDATE_TAGS reads the tags from another namespace (make
	// release-candidate's refs/release-baseline, the release remote's
	// tags) and ignores refs/tags, so a local-only tag is never chosen.
	for _, tag := range []string{"v1.0.0-rc.1", "v1.0.0-rc.2", "v1.0.0-rc.3", "v1.0.1-alpha"} {
		git("update-ref", "refs/release-baseline/"+tag, "refs/tags/"+tag)
	}
	for _, tc := range []struct {
		name, ns string
		args     []string
		want     string
	}{
		{"namespace skips local-only tags", "refs/release-baseline", []string{"v1.2.0-rc.1", "HEAD"}, "v1.0.0-rc.3"},
		{"namespace with a trailing slash", "refs/release-baseline/", []string{"v1.2.0-rc.1", "HEAD"}, "v1.0.0-rc.3"},
		{"namespace holds the tag", "refs/release-baseline", []string{"v1.0.0-rc.3"}, "v1.0.0-rc.2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, stderr, err := runIn(tc.ns, tc.args...)
			if err != nil {
				t.Fatalf("PREVIOUS_CANDIDATE_TAGS=%s previous-candidate.sh %v: %v\n%s", tc.ns, tc.args, err, stderr)
			}
			if got != tc.want {
				t.Errorf("PREVIOUS_CANDIDATE_TAGS=%s previous-candidate.sh %v = %s, want %s", tc.ns, tc.args, got, tc.want)
			}
		})
	}
	// A target after v1.0.0-rc.2 with no base line in the namespace fails:
	// only alpha tags and tags before the wipe, or the only base at the
	// commit being released. The gate never skips such a target.
	for _, tag := range []string{"v0.9.0-rc.1", "v0.9.0", "v1.0.0-alpha", "v1.0.0-rc.1", "v1.0.1-alpha"} {
		git("update-ref", "refs/wiped-only/"+tag, "refs/tags/"+tag)
	}
	git("update-ref", "refs/same-commit/v1.0.0-rc.2", "refs/tags/v1.0.0-rc.3")
	for _, tc := range []struct {
		name, ns string
		args     []string
	}{
		{"namespace outside refs", "release-baseline", []string{"v1.2.0-rc.1", "HEAD"}},
		{"empty namespace", "refs/none", []string{"v1.2.0-rc.1", "HEAD"}},
		{"only alpha and wiped tags", "refs/wiped-only", []string{"v1.2.0-rc.1", "HEAD"}},
		{"only base at the released commit", "refs/same-commit", []string{"v1.0.0-rc.3", "refs/tags/v1.0.0-rc.3"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, _, err := runIn(tc.ns, tc.args...); err == nil {
				t.Errorf("PREVIOUS_CANDIDATE_TAGS=%s previous-candidate.sh %v passed with %q; want a failure", tc.ns, tc.args, got)
			}
		})
	}

	// A candidate-shaped tag that does not peel to a commit, or that has a
	// numeric field longer than nine digits, is refused with an error naming
	// it: never compared, never skipped. Each namespace holds one good
	// candidate beside the malformed tag, so a script that skipped it would
	// pass with v1.0.0-rc.3.
	tree := git("rev-parse", "HEAD^{tree}")
	blobFile := filepath.Join(t.TempDir(), "blob")
	if err := os.WriteFile(blobFile, []byte("not a commit\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	blob := git("hash-object", "-w", blobFile)
	for _, tc := range []struct{ name, ns, tag, obj string }{
		{"tag on a tree", "refs/bad-tree", "v0.5.0-rc.1", tree},
		{"tag on a blob", "refs/bad-blob", "v0.5.0-rc.1", blob},
		{"tag above the target on a tree", "refs/bad-tree-above", "v9.0.0-rc.1", tree},
		{"ten-digit rc number", "refs/bad-rc-len", "v0.5.0-rc.1234567890", git("rev-parse", "HEAD~10")},
		{"ten-digit major", "refs/bad-major-len", "v1234567890.0.0-rc.1", git("rev-parse", "HEAD~10")},
		{"ten-digit patch", "refs/bad-patch-len", "v0.0.1234567890-rc.1", git("rev-parse", "HEAD~10")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			git("update-ref", tc.ns+"/v1.0.0-rc.3", "refs/tags/v1.0.0-rc.3")
			git("update-ref", tc.ns+"/"+tc.tag, tc.obj)
			out, stderr, err := runIn(tc.ns, "v1.1.0-rc.1", "HEAD")
			if err == nil {
				t.Fatalf("previous-candidate.sh with %s -> %s passed with %q; want a refusal", tc.tag, tc.obj, out)
			}
			if !strings.Contains(stderr, tc.tag) {
				t.Errorf("previous-candidate.sh refused %s without naming it:\n%s", tc.tag, stderr)
			}
		})
	}

	// A ten-digit field in the tag asked about is refused the same way.
	if got, err := run("v1.0.0-rc.1234567890", "HEAD"); err == nil {
		t.Errorf("previous-candidate.sh v1.0.0-rc.1234567890 HEAD passed with %q; want a refusal", got)
	}
}

// candidateGitEnv is the environment of TestPreviousCandidate's git commands:
// no global or system configuration, a fixed identity and gitFixtureSettings.
func candidateGitEnv() []string {
	var env []string
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		if slices.Contains(gitRepositoryVars, name) {
			continue
		}
		env = append(env, kv)
	}
	return gitFixtureEnv(append(env,
		"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null",
		"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.invalid",
		"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.invalid"))
}

// TestPreviousCandidateGitFixtureIgnoresCallerRepository runs the fixture's `git init` with GIT_DIR set to an empty
// directory: candidateGitEnv drops it, so the repository is made in the
// fixture's directory and the caller's is not touched. It uses t.Setenv, so
// it does not run in parallel.
func TestPreviousCandidateGitFixtureIgnoresCallerRepository(t *testing.T) {
	callerDir := t.TempDir()
	t.Setenv("GIT_DIR", callerDir)
	dir := t.TempDir()
	cmd := exec.CommandContext(t.Context(), "git", "init", "-q")
	cmd.Dir = dir
	cmd.Env = candidateGitEnv()
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git init: %v\n%s", err, out)
	}
	if _, err := os.Stat(filepath.Join(dir, ".git")); err != nil {
		t.Errorf("git init made no .git in the fixture's directory: %v", err)
	}
	if entries, err := os.ReadDir(callerDir); err != nil || len(entries) != 0 {
		t.Errorf("git init wrote into the caller's GIT_DIR %s (%d entries, err %v)", callerDir, len(entries), err)
	}
}

// gitRepositoryVars name a repository, a work tree or a part of one: set by
// the caller (a git hook, a make run inside a worktree), they would point the
// fixture's git at the caller's repository instead of the temporary one.
var gitRepositoryVars = []string{"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE",
	"GIT_COMMON_DIR", "GIT_OBJECT_DIRECTORY", "GIT_NAMESPACE"}

// TestPreviousCandidateGitRunsNoBackgroundMaintenance: TestPreviousCandidate's
// repository runs no background gc or maintenance (#1202).
func TestPreviousCandidateGitRunsNoBackgroundMaintenance(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not on PATH")
	}
	requireGitFixtureSettings(t, "candidateGitEnv", candidateGitEnv())
	// `git -c maintenance.auto=true` exports GIT_CONFIG_PARAMETERS to the
	// test it runs; git reads it after the GIT_CONFIG_COUNT pairs.
	t.Run("an inherited GIT_CONFIG_PARAMETERS is dropped", func(t *testing.T) {
		t.Setenv("GIT_CONFIG_PARAMETERS", "'maintenance.auto'='true'")
		requireGitFixtureSettings(t, "candidateGitEnv", candidateGitEnv())
	})
}

// gitFixtureSettings switch off every background gc and maintenance path of
// git (#1202). `git commit` and a push received by a bare repository can start
// a detached `git maintenance run --auto` or `git gc --auto`, which goes on
// writing into .git/objects after the command returns; t.TempDir's RemoveAll
// then fails with "directory not empty".
var gitFixtureSettings = [...][2]string{
	{"gc.auto", "0"},
	{"gc.autoDetach", "false"},
	{"maintenance.auto", "false"},
	{"receive.autogc", "false"},
}

// gitFixtureEnv returns env with gitFixtureSettings added as command-scope
// configuration (GIT_CONFIG_COUNT, GIT_CONFIG_KEY_n, GIT_CONFIG_VALUE_n),
// after any pairs env already carries. An inherited GIT_CONFIG_PARAMETERS,
// which a caller's `git -c` exports and which git reads after those pairs, is
// dropped, so it cannot override them. Being environment, the settings also
// reach every git a script under test runs. Every git command of a test
// repository in this package runs with an environment built by it.
func gitFixtureEnv(env []string) []string {
	n := 0
	out := make([]string, 0, len(env)+1+2*len(gitFixtureSettings))
	for _, kv := range env {
		if v, ok := strings.CutPrefix(kv, "GIT_CONFIG_COUNT="); ok {
			if c, err := strconv.Atoi(v); err == nil {
				n = c
			}
			continue
		}
		if strings.HasPrefix(kv, "GIT_CONFIG_PARAMETERS=") {
			continue
		}
		out = append(out, kv)
	}
	for i, kv := range gitFixtureSettings {
		out = append(out,
			fmt.Sprintf("GIT_CONFIG_KEY_%d=%s", n+i, kv[0]),
			fmt.Sprintf("GIT_CONFIG_VALUE_%d=%s", n+i, kv[1]))
	}
	return append(out, fmt.Sprintf("GIT_CONFIG_COUNT=%d", n+len(gitFixtureSettings)))
}

// requireGitFixtureSettings fails t unless git, run in a scratch directory
// under env, reads every gitFixtureSettings value.
func requireGitFixtureSettings(t *testing.T, helper string, env []string) {
	t.Helper()
	dir := t.TempDir()
	// The settings are listed again here, so the check does not shrink with
	// gitFixtureSettings.
	for _, kv := range [...][2]string{{"gc.auto", "0"}, {"gc.autoDetach", "false"}, {"maintenance.auto", "false"}, {"receive.autogc", "false"}} {
		cmd := exec.CommandContext(t.Context(), "git", "config", "--get", kv[0])
		cmd.Dir, cmd.Env = dir, env
		out, err := cmd.Output()
		if got := strings.TrimSpace(string(out)); err != nil || got != kv[1] {
			t.Errorf("%s: git reads %s = %q (%v), want %q: a background gc or maintenance run "+
				"can still write into .git/objects while t.TempDir removes it", helper, kv[0], got, err, kv[1])
		}
	}
}
