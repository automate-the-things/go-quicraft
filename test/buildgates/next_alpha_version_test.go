package buildgates

import (
	"path/filepath"
	"strings"
	"testing"
)

// TestNextAlphaVersionFollowsTheHighestTag runs the Makefile's own
// next-alpha-version on repositories with known tags (#1202): the automatic
// pre-release is the patch after the highest version tag, by version order,
// and a release candidate is not counted (#1720).
func TestNextAlphaVersionFollowsTheHighestTag(t *testing.T) {
	requireTools(t, "make", "git")
	for _, tc := range []struct {
		name string
		tags []string
		want string // empty: the target must fail
	}{
		{name: "no tag", want: "v0.0.1-alpha"},
		{name: "candidate with a two-digit minor", tags: []string{"v1.9.9", "v1.10.9-rc.2"}, want: "v1.9.10-alpha"},
		{name: "two-digit patch", tags: []string{"v1.0.9-alpha", "v1.0.10-alpha"}, want: "v1.0.11-alpha"},
		{name: "two-digit minor", tags: []string{"v1.9.9", "v1.10.9-alpha"}, want: "v1.10.10-alpha"},
		{name: "only candidates", tags: []string{"v1.0.0-rc.2", "v1.1.0-rc.1"}, want: "v0.0.1-alpha"},
		{name: "alpha below a candidate", tags: []string{"v1.0.9-alpha", "v1.1.0-rc.1"}, want: "v1.0.10-alpha"},
		{name: "stable after its candidate", tags: []string{"v1.0.9-alpha", "v1.1.0-rc.1", "v1.1.0"}, want: "v1.1.1-alpha"},
		{name: "suffix that only contains -rc", tags: []string{"v1.0.9-alpha", "v1.2.0-beta-rcfix"}, want: "v1.2.1-alpha"},
		{name: "new major", tags: []string{"v1.9.9", "v1.10.9-rc.2", "v2.0.0"}, want: "v2.0.1-alpha"},
		{name: "invalid highest tag", tags: []string{"v2.0.0", "v9.bad"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			work, _, env := newTagGuardRepos(t)
			tagGuardGit(t, work, env, "-c", "user.name=fixture", "-c", "user.email=fixture@example.test",
				"-c", "commit.gpgsign=false", "commit", "--allow-empty", "-qm", "fixture")
			for _, tag := range tc.tags {
				tagGuardGit(t, work, env, "-c", "tag.gpgSign=false", "tag", tag)
			}

			out, errOut, err := runChildMake(t, repoRoot,
				append(childMakeEnv(gitIsolatedEnv()), "GIT_DIR="+filepath.Join(work, ".git"), "GIT_WORK_TREE="+work),
				"next-alpha-version")
			if tc.want == "" {
				if err == nil || out != "" {
					t.Fatalf("make next-alpha-version printed %q (err %v), want a failure without a version", out, err)
				}
				if want := "Invalid highest tag: v9.bad"; !strings.Contains(errOut, want) {
					t.Fatalf("make next-alpha-version failed without %q:\n%s", want, errOut)
				}
				return
			}
			if err != nil {
				t.Fatalf("make next-alpha-version: %v\n%s", err, errOut)
			}
			if got := strings.TrimSpace(out); got != tc.want {
				t.Fatalf("tags %v: next version %q, want %q", tc.tags, got, tc.want)
			}
		})
	}
}
