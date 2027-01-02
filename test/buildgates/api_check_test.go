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

package buildgates

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

var apiCheckScript = filepath.Join("..", "..", "scripts", "api-check.sh")

const apiGateModule = `module example.com/apigate

go 1.24
`

const apiGateSource = `package apigate

// Kept stays in every revision.
func Kept() {}

// Planted is removed after the base tag.
func Planted() {}
`

// apiGateRepo is a throwaway git repository holding one module and a copy of
// the gate, tagged at its first commit.
type apiGateRepo struct {
	t   *testing.T
	dir string
	env []string
}

func newAPIGateRepo(t *testing.T, tag string) *apiGateRepo {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not on PATH")
	}
	script, err := os.ReadFile(apiCheckScript)
	if err != nil {
		t.Fatalf("read %s: %v", apiCheckScript, err)
	}
	r := &apiGateRepo{t: t, dir: t.TempDir()}
	// The repository is built with no global or system git configuration, so
	// it needs no identity or signing setup of the host's.
	r.env = gitFixtureEnv(append(os.Environ(),
		"GIT_CONFIG_GLOBAL="+filepath.Join(r.dir, ".gitconfig-none"),
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_AUTHOR_NAME=gate", "GIT_AUTHOR_EMAIL=gate@example.com",
		"GIT_COMMITTER_NAME=gate", "GIT_COMMITTER_EMAIL=gate@example.com",
		"GOWORK=off", "GOFLAGS=-mod=mod",
	))
	r.write("go.mod", apiGateModule)
	r.write("apigate.go", apiGateSource)
	r.write("VERSION", strings.TrimPrefix(tag, "v")+"\n")
	r.write("scripts/api-check.sh", string(script))
	if err := os.Chmod(filepath.Join(r.dir, "scripts", "api-check.sh"), 0o755); err != nil {
		t.Fatal(err)
	}
	r.git("init", "-q")
	r.git("add", ".")
	r.git("commit", "-q", "-m", "base")
	r.git("tag", tag)
	return r
}

func (r *apiGateRepo) write(name, body string) {
	r.t.Helper()
	p := filepath.Join(r.dir, name)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		r.t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		r.t.Fatal(err)
	}
}

func (r *apiGateRepo) git(args ...string) {
	r.t.Helper()
	cmd := exec.CommandContext(r.t.Context(), "git", args...)
	cmd.Dir, cmd.Env = r.dir, r.env
	if out, err := cmd.CombinedOutput(); err != nil {
		r.t.Fatalf("git %v: %v\n%s", args, err, out)
	}
}

// removePlanted makes the working tree drop Planted and claim version.
func (r *apiGateRepo) removePlanted(version string) {
	r.write("apigate.go", strings.Replace(apiGateSource,
		"\n// Planted is removed after the base tag.\nfunc Planted() {}\n", "", 1))
	r.write("VERSION", version+"\n")
}

// run executes the gate with env added and returns its exit code and
// combined output.
func (r *apiGateRepo) run(apidiff string, env ...string) (int, string) {
	r.t.Helper()
	cmd := exec.CommandContext(r.t.Context(), "./scripts/api-check.sh")
	cmd.Dir = r.dir
	cmd.Env = append(append(r.env, "API_MODULES=.", "API_DIFF_BIN="+apidiff), env...)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	switch {
	case err == nil:
		return 0, string(out)
	case errors.As(err, &exit):
		return exit.ExitCode(), string(out)
	default:
		r.t.Fatalf("run api-check: %v\n%s", err, out)
		return -1, ""
	}
}

// buildAPIDiff builds the apidiff the root go.mod pins.
func buildAPIDiff(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "apidiff")
	cmd := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "golang.org/x/exp/cmd/apidiff")
	cmd.Dir = filepath.Join("..", "..")
	cmd.Env = append(os.Environ(), "GOWORK=off")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build the pinned apidiff: %v\n%s", err, out)
	}
	return bin
}

// TestAPICheckGate proves the exported-API gate's whole policy on a planted
// removal: between pre-releases up to v1.1.0, the first stable version, and
// against a base of major 0, it prints the change and passes. In every other
// case the removal fails, unless VERSION is a new major or the removal is
// approved against its own base.
func TestAPICheckGate(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("builds apidiff and runs the gate on a temporary module")
	}
	apidiff := buildAPIDiff(t)

	t.Run("compatible change passes", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "v1.0.0")
		r.write("apigate.go", apiGateSource+"\n// Added is new.\nfunc Added() {}\n")
		code, out := r.run(apidiff)
		if code != 0 || !strings.Contains(out, "compatible with v1.0.0") {
			t.Fatalf("exit %d, want 0 with a compatible verdict:\n%s", code, out)
		}
	})

	t.Run("removal after v1 fails", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "v1.0.0")
		r.removePlanted("1.1.0")
		code, out := r.run(apidiff)
		if code != 1 || !strings.Contains(out, "Planted") {
			t.Fatalf("exit %d, want 1 naming the removed Planted:\n%s", code, out)
		}
	})

	t.Run("removal in a new major passes", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "v1.0.0")
		r.removePlanted("2.0.0")
		code, out := r.run(apidiff)
		if code != 0 || !strings.Contains(out, "Planted") {
			t.Fatalf("exit %d, want 0 still reporting Planted:\n%s", code, out)
		}
	})

	t.Run("removal before v1 is reported and passes", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "v0.23.0-alpha")
		r.removePlanted("0.24.0-alpha")
		code, out := r.run(apidiff)
		if code != 0 || !strings.Contains(out, "Planted") || !strings.Contains(out, "before v1.0.0") {
			t.Fatalf("exit %d, want 0 reporting Planted as pre-v1:\n%s", code, out)
		}
	})

	t.Run("removed package after v1 fails", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "v1.0.0")
		r.write("sub/sub.go", "package sub\n\nfunc S() {}\n")
		r.git("add", "sub/sub.go")
		r.git("commit", "-q", "-m", "sub")
		r.git("tag", "-f", "v1.0.0")
		if err := os.RemoveAll(filepath.Join(r.dir, "sub")); err != nil {
			t.Fatal(err)
		}
		code, out := r.run(apidiff)
		if code != 1 || !strings.Contains(out, "package removed") {
			t.Fatalf("exit %d, want 1 reporting the removed package:\n%s", code, out)
		}
	})

	const approvePlanted = "v1.0.0-rc.1 example.com/apigate - Planted: removed\n"
	const approveKept = "v1.0.0-rc.1 example.com/apigate - Kept: removed\n"
	const approvePlantedStable = "v1.1.0 example.com/apigate - Planted: removed\n"

	t.Run("approved removal after the first stable version passes", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "v1.1.0")
		r.removePlanted("1.1.1")
		r.write("scripts/api-approved.txt", "# comment\n"+approvePlantedStable)
		code, out := r.run(apidiff)
		if code != 0 || !strings.Contains(out, "is approved in") {
			t.Fatalf("exit %d, want 0 with the removal approved:\n%s", code, out)
		}
	})

	// An automatic alpha tagged after the candidate already holds the removal,
	// so taking it as the base would report nothing.
	t.Run("a later alpha is not the base", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "v1.0.0-rc.1")
		r.removePlanted("1.0.0-rc.1")
		r.git("commit", "-q", "-a", "-m", "removal")
		r.git("tag", "v1.0.1-alpha")
		code, out := r.run(apidiff)
		if code != 0 || !strings.Contains(out, "since v1.0.0-rc.1:") || !strings.Contains(out, "Planted: removed") {
			t.Fatalf("exit %d, want 0 naming the removal since the candidate:\n%s", code, out)
		}
		r.write("VERSION", "1.1.0\n")
		code, out = r.run(apidiff)
		if code != 1 || !strings.Contains(out, "since v1.0.0-rc.1:") || !strings.Contains(out, "not approved") {
			t.Fatalf("exit %d, want 1 naming the removal since the candidate:\n%s", code, out)
		}
		r.write("scripts/api-approved.txt", approvePlanted)
		code, out = r.run(apidiff)
		if code != 0 || !strings.Contains(out, "is approved in") {
			t.Fatalf("exit %d, want 0 with the removal approved against the candidate:\n%s", code, out)
		}
	})

	t.Run("an alpha is the base when there is no other tag", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "v1.0.1-alpha")
		r.removePlanted("1.0.1")
		code, out := r.run(apidiff)
		if code != 1 || !strings.Contains(out, "since v1.0.1-alpha:") {
			t.Fatalf("exit %d, want 1 naming the removal since the alpha:\n%s", code, out)
		}
	})

	t.Run("approval is honoured by a final release", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "v1.0.0-rc.1")
		r.removePlanted("1.0.0")
		r.write("scripts/api-approved.txt", approvePlanted)
		code, out := r.run(apidiff)
		if code != 0 || !strings.Contains(out, "is approved in") {
			t.Fatalf("exit %d, want 0 with the removal approved:\n%s", code, out)
		}
	})

	t.Run("approval for another base does not apply", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "v1.1.0")
		r.removePlanted("1.1.1")
		r.write("scripts/api-approved.txt", "v1.1.0-rc.1 example.com/apigate - Planted: removed\n")
		code, out := r.run(apidiff)
		if code != 1 || !strings.Contains(out, "not approved") {
			t.Fatalf("exit %d, want 1 with the removal not approved:\n%s", code, out)
		}
	})

	// The approval list is the tracked file alone: a list named by the
	// environment approves nothing.
	t.Run("approval list from the environment is ignored", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "v1.1.0")
		r.removePlanted("1.1.1")
		r.write("elsewhere/approved.txt", approvePlantedStable)
		code, out := r.run(apidiff, "API_APPROVED="+filepath.Join(r.dir, "elsewhere", "approved.txt"))
		if code != 1 || !strings.Contains(out, "not approved") {
			t.Fatalf("exit %d, want 1 with the removal not approved:\n%s", code, out)
		}
		r.write("scripts/api-approved.txt", approvePlantedStable)
		r.write("elsewhere/approved.txt", "")
		code, out = r.run(apidiff, "API_APPROVED="+filepath.Join(r.dir, "elsewhere", "approved.txt"))
		if code != 0 || !strings.Contains(out, "is approved in scripts/api-approved.txt") {
			t.Fatalf("exit %d, want 0 with the tracked approval:\n%s", code, out)
		}
	})

	t.Run("unreported approval fails", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "v1.0.0-rc.1")
		r.removePlanted("1.0.0-rc.2")
		r.write("scripts/api-approved.txt", approvePlanted+approveKept)
		code, out := r.run(apidiff)
		if code != 1 || !strings.Contains(out, "Kept: removed") || !strings.Contains(out, "not reported") {
			t.Fatalf("exit %d, want 1 naming the stale approval:\n%s", code, out)
		}
	})

	t.Run("approval against a stable base applies to a pre-release", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "v1.0.0")
		r.removePlanted("1.1.0-rc.1")
		r.write("scripts/api-approved.txt", "v1.0.0 example.com/apigate - Planted: removed\n")
		code, out := r.run(apidiff)
		if code != 0 || !strings.Contains(out, "is approved in") {
			t.Fatalf("exit %d, want 0 with the removal approved against a stable base:\n%s", code, out)
		}
	})

	t.Run("approval with nothing reported fails", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "v1.0.0-rc.1")
		r.write("VERSION", "1.0.0-rc.2\n")
		r.write("scripts/api-approved.txt", approvePlanted)
		code, out := r.run(apidiff)
		if code != 1 || !strings.Contains(out, "Planted: removed") || !strings.Contains(out, "not reported") {
			t.Fatalf("exit %d, want 1 naming the stale approval of a compatible API:\n%s", code, out)
		}
	})

	// A leftover approval is refused whatever VERSION is.
	for _, tc := range []struct{ base, version string }{
		{"v1.1.0-rc.1", "1.1.0-rc.2"},
		{"v1.1.0", "1.1.1"},
		{"v1.0.0-rc.1", "1.0.0"},
		{"v1.1.0-rc.1", "1.1.1-rc.1"},
		{"v1.0.0", "1.0.1"},
		{"v1.0.0-rc.1", "2.0.0"},
	} {
		t.Run("leftover approval with VERSION "+tc.version+" against "+tc.base+" fails", func(t *testing.T) {
			t.Parallel()
			r := newAPIGateRepo(t, tc.base)
			r.write("VERSION", tc.version+"\n")
			r.write("scripts/api-approved.txt", tc.base+" example.com/apigate - Planted: removed\n")
			code, out := r.run(apidiff)
			if code != 1 || !strings.Contains(out, "\nexample.com/apigate - Planted: removed\n") || !strings.Contains(out, "not reported") {
				t.Fatalf("exit %d, want 1 naming the leftover approval:\n%s", code, out)
			}
		})
	}

	// A check that could not run fails on both sides of the first stable
	// version.
	for _, tc := range []struct{ base, version string }{
		{"v1.0.0", "1.0.1"},
		{"v1.1.0-rc.1", "1.1.0-rc.2"},
	} {
		t.Run("unlistable base "+tc.base+" fails closed", func(t *testing.T) {
			t.Parallel()
			r := newAPIGateRepo(t, tc.base)
			r.write("go.mod", apiGateModule+"\nbogus directive\n")
			r.git("add", "go.mod")
			r.git("commit", "-q", "-m", "unparsable go.mod")
			r.git("tag", "-f", tc.base)
			r.write("go.mod", apiGateModule)
			r.write("VERSION", tc.version+"\n")
			code, out := r.run(apidiff)
			if code != 2 || !strings.Contains(out, "cannot list") {
				t.Fatalf("exit %d, want 2 reporting the unlistable module:\n%s", code, out)
			}
		})
	}

	// A malformed VERSION or base picks no rule: the check could not run,
	// whether or not the API changed.
	for _, version := range []string{
		"", "1", "1.1", "1.1.", "1.0.-rc.1", "1..0-rc.1", ".1.0", "1.1.0.0", "1.0.0.0-rc.1", "1.x.0", "1.0.0a-rc.1",
		"1.01.0", "1.0.01-rc.1", "2.0", "2.0.x", "1.1.0-", "1.1.0-rc..1", "1.1.0-rc.", "1.1.0-rc.01", "1.1.0-rc_1",
		"1.1.0+", "1.1.0-+build", "1.1.0+a+b", "vv2.0.0", "1\n1.0.0", "1.1.0 -rc.1",
	} {
		t.Run(fmt.Sprintf("malformed VERSION %q cannot run", version), func(t *testing.T) {
			t.Parallel()
			r := newAPIGateRepo(t, "v1.0.0-rc.2")
			r.write("VERSION", version+"\n")
			code, out := r.run(apidiff)
			if code != 2 || !strings.Contains(out, "is not MAJOR.MINOR.PATCH") {
				t.Fatalf("no change: exit %d, want 2 naming the malformed VERSION:\n%s", code, out)
			}
			r.removePlanted(version)
			code, out = r.run(apidiff)
			if code != 2 || !strings.Contains(out, "is not MAJOR.MINOR.PATCH") {
				t.Fatalf("removal: exit %d, want 2 naming the malformed VERSION:\n%s", code, out)
			}
		})
	}
	t.Run("failed VERSION read cannot run", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "v1.1.0-rc.1")
		r.removePlanted("1.1.0-rc.2")
		tr, err := exec.LookPath("tr")
		if err != nil {
			t.Fatal(err)
		}
		// A read can fail after returning data. Keep the old pipeline's
		// final formatting step working to reproduce its false pass.
		r.write("bin/tr", "#!/bin/sh\n"+
			"if [ \"$2\" = ' \\n' ]; then exec \"$REAL_TR\" \"$@\"; fi\n"+
			"\"$REAL_TR\" \"$@\"\n"+
			"echo 'injected VERSION read failure' >&2\nexit 1\n")
		bin := filepath.Join(r.dir, "bin")
		if err := os.Chmod(filepath.Join(bin, "tr"), 0o755); err != nil {
			t.Fatal(err)
		}
		code, out := r.run(apidiff, "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"), "REAL_TR="+tr)
		if code != 2 || !strings.Contains(out, "cannot read VERSION") || !strings.Contains(out, "injected VERSION read failure") {
			t.Fatalf("exit %d, want 2 reporting the VERSION read failure:\n%s", code, out)
		}
	})

	// The bytes of VERSION count, not the text a shell variable keeps of them.
	for _, tc := range []struct {
		name, body string
		want       int
	}{
		{"no newline at the end", "1.0.0-rc.3", 0},
		{"one newline at the end", "1.0.0-rc.3\n", 0},
		{"an extra blank line", "1.0.0-rc.3\n\n", 2},
		{"a NUL byte inside", "1.0\x00.0-rc.3\n", 2},
		{"a NUL byte at the end", "1.0.0-rc.3\x00", 2},
		{"a NUL byte after the newline", "1.0.0-rc.3\n\x00", 2},
	} {
		t.Run("VERSION with "+tc.name, func(t *testing.T) {
			t.Parallel()
			r := newAPIGateRepo(t, "v1.0.0-rc.2")
			r.write("VERSION", tc.body)
			wantTagged, wantUntagged := "compatible with v1.0.0-rc.2", "no release tag"
			if tc.want != 0 {
				wantTagged = "VERSION is not one line"
				wantUntagged = wantTagged
			}
			code, out := r.run(apidiff)
			if code != tc.want || !strings.Contains(out, wantTagged) {
				t.Fatalf("exit %d, want %d with %q:\n%s", code, tc.want, wantTagged, out)
			}
			r.git("tag", "-d", "v1.0.0-rc.2")
			code, out = r.run(apidiff)
			if code != tc.want || !strings.Contains(out, wantUntagged) {
				t.Fatalf("no tag: exit %d, want %d with %q:\n%s", code, tc.want, wantUntagged, out)
			}
		})
	}

	// Only a tag is a base. git also looks for refs/tags/NAME below
	// refs/heads, so a branch can carry even the full name of a tag.
	for _, branch := range []string{"v1.0.0-rc.1", "refs/tags/v1.0.0-rc.1"} {
		t.Run("base that is only the branch "+branch+" cannot run", func(t *testing.T) {
			t.Parallel()
			r := newAPIGateRepo(t, "v1.0.0-rc.2")
			r.git("update-ref", "refs/heads/"+branch, "HEAD")
			code, out := r.run(apidiff, "API_BASE=v1.0.0-rc.1")
			if code != 2 || !strings.Contains(out, "base v1.0.0-rc.1 is not a tag") {
				t.Fatalf("exit %d, want 2 naming the base:\n%s", code, out)
			}
		})
	}
	t.Run("an exact tag wins over competing refs", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "v1.1.0")
		r.removePlanted("1.1.1")
		r.git("commit", "-q", "-a", "-m", "removal")
		r.git("branch", "v1.1.0")
		r.git("update-ref", "refs/v1.1.0", "HEAD")
		for _, env := range [][]string{nil, {"API_BASE=v1.1.0"}} {
			code, out := r.run(apidiff, env...)
			if code != 1 || !strings.Contains(out, "Planted: removed") {
				t.Fatalf("env %v: exit %d, want 1 naming the removal since the tag:\n%s", env, code, out)
			}
		}
	})

	t.Run("unprefixed version tag needs an explicit base", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "1.1.0")
		r.removePlanted("1.1.1")
		code, out := r.run(apidiff)
		if code != 0 || !strings.Contains(out, "no release tag") {
			t.Fatalf("automatic base: exit %d, want 0 with no release tag:\n%s", code, out)
		}
		code, out = r.run(apidiff, "API_BASE=1.1.0")
		if code != 1 || !strings.Contains(out, "since 1.1.0:") || !strings.Contains(out, "Planted: removed") {
			t.Fatalf("explicit base: exit %d, want 1 naming the removal since the tag:\n%s", code, out)
		}
	})

	for _, base := range []string{"v1", "v1.0", "v1.0.-rc.1", "v1.0.0.0-rc.1", "v1.0.x-rc.1", "v1.1.0-", "v0.1"} {
		t.Run("malformed base "+base+" cannot run", func(t *testing.T) {
			t.Parallel()
			r := newAPIGateRepo(t, base)
			r.removePlanted("1.1.0-rc.1")
			code, out := r.run(apidiff)
			if code != 2 || !strings.Contains(out, "base '"+base+"' is not MAJOR.MINOR.PATCH") {
				t.Fatalf("exit %d, want 2 naming the malformed base:\n%s", code, out)
			}
		})
	}
	t.Run("a base that is not a version tag cannot run", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "v1.0.0-rc.2")
		r.removePlanted("1.1.0-rc.1")
		code, out := r.run(apidiff, "API_BASE=HEAD")
		if code != 2 || !strings.Contains(out, "base 'HEAD' is not MAJOR.MINOR.PATCH") {
			t.Fatalf("exit %d, want 2 naming the base:\n%s", code, out)
		}
	})
	t.Run("no reachable tag", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "v1.0.0-rc.2")
		r.git("tag", "-d", "v1.0.0-rc.2")
		code, out := r.run(apidiff)
		if code != 0 || !strings.Contains(out, "no release tag") {
			t.Fatalf("exit %d, want 0 with nothing to compare:\n%s", code, out)
		}
		r.write("VERSION", "1.0.-rc.1\n")
		code, out = r.run(apidiff)
		if code != 2 || !strings.Contains(out, "is not MAJOR.MINOR.PATCH") {
			t.Fatalf("exit %d, want 2 naming the malformed VERSION:\n%s", code, out)
		}
	})

	t.Run("one approval frees one change", func(t *testing.T) {
		t.Parallel()
		r := newAPIGateRepo(t, "v1.1.0")
		r.write("apigate.go", "package apigate\n")
		r.write("VERSION", "1.1.1\n")
		r.write("scripts/api-approved.txt", approvePlantedStable)
		code, out := r.run(apidiff)
		_, unapproved, found := strings.Cut(out, "not approved:\n")
		if code != 1 || !found || !strings.Contains(unapproved, "example.com/apigate - Kept: removed\n") ||
			strings.Contains(unapproved, "Planted") {
			t.Fatalf("exit %d, want 1 with only Kept not approved:\n%s", code, out)
		}
	})

	// The first stable version is v1.1.0: a removal is only reported while
	// VERSION and the base are both pre-releases up to v1.1.0. In every other
	// case it needs an approval against that base.
	for _, tc := range []struct {
		base, version string
		reported      bool
	}{
		{"v1.0.0-rc.2", "1.1.0-rc.1", true},
		{"v1.1.0-rc.1", "1.1.0-rc.2", true},
		{"v1.0.0-rc.2", "1.0.7-alpha", true},
		{"v1.0.0-rc.2", "1.1.0-rc.1+build-1", true},
		{"v1.1.0-rc.1", "1.1.0", false},
		{"v1.1.0-rc.1", "1.1.0+build-1", false},
		{"v1.1.0-rc.1", "1.1.1-rc.1", false},
		{"v1.1.0-rc.1", "1.2.0-rc.1", false},
		{"v1.1.0-rc.1", "1.10.0-rc.1", false},
		{"v1.1.0", "1.1.0-rc.2", false},
		{"v1.1.0", "1.1.1", false},
		{"v1.2.0-rc.1", "1.1.0-rc.2", false},
	} {
		t.Run("removal with VERSION "+tc.version+" against "+tc.base, func(t *testing.T) {
			t.Parallel()
			planted := tc.base + " example.com/apigate - Planted: removed\n"
			wantCode, wantText, wantApproved := 1, "not approved", "is approved in"
			if tc.reported {
				wantCode, wantText, wantApproved = 0, "reported and do not fail", "reported and do not fail"
			}
			r := newAPIGateRepo(t, tc.base)
			r.removePlanted(tc.version)
			code, out := r.run(apidiff)
			if code != wantCode || !strings.Contains(out, "\n- Planted: removed\n") || !strings.Contains(out, wantText) {
				t.Fatalf("no approval: exit %d, want %d printing the removal and %q:\n%s", code, wantCode, wantText, out)
			}
			r.write("scripts/api-approved.txt", planted)
			code, out = r.run(apidiff)
			if code != 0 || !strings.Contains(out, "\n- Planted: removed\n") || !strings.Contains(out, wantApproved) {
				t.Fatalf("approval: exit %d, want 0 printing the removal and %q:\n%s", code, wantApproved, out)
			}
			stale := planted + tc.base + " example.com/apigate - Kept: removed\n"
			r.write("scripts/api-approved.txt", stale)
			code, out = r.run(apidiff)
			if code != 1 || !strings.Contains(out, "Kept: removed") || !strings.Contains(out, "not reported") {
				t.Fatalf("stale approval: exit %d, want 1 naming it:\n%s", code, out)
			}
		})
	}
}
