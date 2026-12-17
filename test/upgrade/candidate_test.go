package upgrade

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestPreviousCandidate: previous-candidate.sh names the release candidate
// release.yml's upgrade gate starts from: the highest vX.Y.Z-rc.N below the
// released tag in semver order at another commit, and fails when there is
// none (#1512).
func TestPreviousCandidate(t *testing.T) {
	script, err := filepath.Abs("previous-candidate.sh")
	if err != nil {
		t.Fatal(err)
	}
	repo := t.TempDir()
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Dir = repo
		cmd.Env = append(os.Environ(),
			"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null",
			"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.invalid",
			"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.invalid")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", "-q")
	// Each group of tags is at one commit, in this order.
	for _, tags := range [][]string{
		{"v0.9.0-rc.1"},
		{"v0.9.0"},
		{"v0.10.0-alpha"},
		{"v1.0.0-rc.1"},
		{"v1.0.0-rc.2"},
		{"v1.0.0-rc.10"},
		{"v1.0.0-rc.11", "v1.0.0"},
		{"v1.1.0-rc.1"},
	} {
		git("commit", "-q", "--allow-empty", "--no-gpg-sign", "-m", tags[0])
		for _, tag := range tags {
			git("tag", tag)
		}
	}
	for tag, want := range map[string]string{
		"v1.0.0-rc.2":   "v1.0.0-rc.1",
		"v1.0.0-rc.11":  "v1.0.0-rc.10", // rc.10 orders above rc.2
		"v1.0.0":        "v1.0.0-rc.10", // rc.11 is the same commit
		"v1.1.0-rc.1":   "v1.0.0-rc.11",
		"v0.10.0-alpha": "v0.9.0-rc.1",
		"v1.0.0-rc.1":   "v0.9.0-rc.1",
	} {
		cmd := exec.CommandContext(t.Context(), script, tag)
		cmd.Dir = repo
		out, err := cmd.Output()
		if err != nil {
			t.Errorf("previous-candidate.sh %s: %v", tag, err)
			continue
		}
		if got := strings.TrimSpace(string(out)); got != want {
			t.Errorf("previous-candidate.sh %s = %s, want %s", tag, got, want)
		}
	}
	for _, tag := range []string{"v0.9.0-rc.1", "v9.9.9", "main", "v1.0.0-rc.0"} {
		cmd := exec.CommandContext(t.Context(), script, tag)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err == nil {
			t.Errorf("previous-candidate.sh %s passed with %q; want a failure", tag, out)
		}
	}
}
