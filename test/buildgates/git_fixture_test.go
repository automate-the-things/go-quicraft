// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package buildgates

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// gitFixtureSettings switch off every background gc and maintenance path of
// git. `git commit` and a push received by a bare repository can start a
// detached `git maintenance run --auto` or `git gc --auto`, which goes on
// writing into .git/objects after the command returns; t.TempDir's RemoveAll
// then fails with "directory not empty".
var gitFixtureSettings = [...][2]string{
	{"gc.auto", "0"},
	{"gc.autoDetach", "false"},
	{"maintenance.auto", "false"},
	{"receive.autogc", "false"},
}

// gitFixtureEnv returns env with gitFixtureSettings, and no user ignore file
// (git reads $XDG_CONFIG_HOME/git/ignore by default), added as command-scope
// configuration (GIT_CONFIG_COUNT, GIT_CONFIG_KEY_n, GIT_CONFIG_VALUE_n),
// after any pairs env already carries. An inherited GIT_CONFIG_PARAMETERS,
// which a caller's `git -c` exports and which git reads after those pairs, is
// dropped, so it cannot override them. Being environment, the settings also
// reach every git a script under test runs, but not the receiving side of a
// push to a local path: git removes GIT_CONFIG_COUNT from the environment of
// the receive-pack it starts there, so a bare repository that is pushed to
// needs the settings in its own configuration file (initBareGitFixture).
// Every helper of this package that commits or pushes in a test repository
// runs git with an environment built by it.
func gitFixtureEnv(env []string) []string {
	settings := append(gitFixtureSettings[:], [2]string{"core.excludesFile", os.DevNull})
	n := 0
	out := make([]string, 0, len(env)+1+2*len(settings))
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
	for i, kv := range settings {
		out = append(out,
			fmt.Sprintf("GIT_CONFIG_KEY_%d=%s", n+i, kv[0]),
			fmt.Sprintf("GIT_CONFIG_VALUE_%d=%s", n+i, kv[1]))
	}
	return append(out, fmt.Sprintf("GIT_CONFIG_COUNT=%d", n+len(settings)))
}

// initBareGitFixture creates the bare repository repo with gitFixtureSettings
// in its own configuration file, where the receiving side of a push reads
// them. git runs one git command in dir and fails the test on error.
func initBareGitFixture(git func(dir string, args ...string) string, repo string) {
	git(filepath.Dir(repo), "init", "-q", "--bare", repo)
	for _, kv := range gitFixtureSettings {
		git(repo, "config", "--file", filepath.Join(repo, "config"), kv[0], kv[1])
	}
}

// gitIsolatedEnv is the process environment without gitRepositoryVars and with
// no global or system git configuration, plus the settings gitFixtureEnv adds.
func gitIsolatedEnv() []string {
	var env []string
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		if slices.Contains(gitRepositoryVars, name) {
			continue
		}
		env = append(env, kv)
	}
	return gitFixtureEnv(append(env, "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1"))
}

// gitRepositoryVars name a repository, a work tree or a part of one: set by
// the caller (a git hook, a make run inside a worktree), they would point the
// fixture's git at the caller's repository instead of the temporary one.
var gitRepositoryVars = []string{"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE",
	"GIT_COMMON_DIR", "GIT_OBJECT_DIRECTORY", "GIT_NAMESPACE"}

// TestGitFixtureIgnoresCallerRepository runs the fixture's `git init` with GIT_DIR set to an empty
// directory: gitIsolatedEnv drops it, so the repository is made in the
// fixture's directory and the caller's is not touched. It uses t.Setenv, so
// it does not run in parallel.
func TestGitFixtureIgnoresCallerRepository(t *testing.T) {
	callerDir := t.TempDir()
	t.Setenv("GIT_DIR", callerDir)
	dir := t.TempDir()
	cmd := exec.CommandContext(t.Context(), "git", "init", "-q")
	cmd.Dir = dir
	cmd.Env = gitIsolatedEnv()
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

// TestGitFixtureIgnoresCallerIgnoreFile: git reads $XDG_CONFIG_HOME/git/ignore
// even with no global configuration, and a caller's `build/` there would hide
// a fixture's build/docker. It uses t.Setenv, so it does not run in parallel.
func TestGitFixtureIgnoresCallerIgnoreFile(t *testing.T) {
	requireTools(t, "git")
	config := t.TempDir()
	if err := os.MkdirAll(filepath.Join(config, "git"), 0o755); err != nil {
		t.Fatalf("create the caller's git configuration directory: %v", err)
	}
	writeFile(t, filepath.Join(config, "git", "ignore"), "build/\n", 0o644)
	t.Setenv("XDG_CONFIG_HOME", config)
	for _, tc := range []struct {
		name string
		env  []string
	}{
		{"gitIsolatedEnv", gitIsolatedEnv()},
		{"envWithoutGit", envWithoutGit()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.Mkdir(filepath.Join(dir, "build"), 0o755); err != nil {
				t.Fatalf("create build: %v", err)
			}
			writeFile(t, filepath.Join(dir, "build", "file"), "", 0o644)
			git := func(args ...string) string {
				cmd := exec.CommandContext(t.Context(), "git", args...)
				cmd.Dir, cmd.Env = dir, tc.env
				out, err := cmd.CombinedOutput()
				if err != nil {
					t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
				}
				return strings.TrimSpace(string(out))
			}
			git("init", "-q")
			if got := git("ls-files", "-o", "--exclude-standard"); got != "build/file" {
				t.Errorf("git lists %q, want build/file: the caller's ignore file is read", got)
			}
		})
	}
}

// requireNoBackgroundMaintenance fails t unless git, run by get, reads every
// gitFixtureSettings value.
func requireNoBackgroundMaintenance(t *testing.T, helper string, get func(key string) (string, error)) {
	t.Helper()
	// The settings are listed again here, so the check does not shrink with
	// gitFixtureSettings.
	for _, kv := range [...][2]string{{"gc.auto", "0"}, {"gc.autoDetach", "false"}, {"maintenance.auto", "false"}, {"receive.autogc", "false"}} {
		got, err := get(kv[0])
		if err != nil || strings.TrimSpace(got) != kv[1] {
			t.Errorf("%s: git reads %s = %q (%v), want %q: a background gc or maintenance run "+
				"can still write into .git/objects while t.TempDir removes it", helper, kv[0], strings.TrimSpace(got), err, kv[1])
		}
	}
}

// gitConfigWith reads key with git run in dir under env.
func gitConfigWith(t *testing.T, dir string, env []string) func(string) (string, error) {
	return func(key string) (string, error) {
		cmd := exec.CommandContext(t.Context(), "git", "config", "--get", key)
		cmd.Dir, cmd.Env = dir, env
		out, err := cmd.Output()
		return string(out), err
	}
}

// TestPushToBareFixtureStartsNoMaintenance: a push to the remote of a release
// fixture starts neither `git maintenance` nor `git gc`, on either side. One
// started by the receiving side detaches and can still write below the
// remote's objects/ while t.TempDir removes it.
func TestPushToBareFixtureStartsNoMaintenance(t *testing.T) {
	t.Parallel()
	requireTools(t, "git")
	f := newReleaseFixture(t, true)
	trace := filepath.Join(t.TempDir(), "trace")
	cmd := exec.CommandContext(t.Context(), "git", "push", "-q", fixtureRemote, "main")
	cmd.Dir = f.dir
	cmd.Env = append(isolatedEnv(), "GIT_TRACE2_EVENT="+trace)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git push: %v\n%s", err, out)
	}
	received := false
	for line := range strings.Lines(readFile(t, trace)) {
		var event struct {
			Event string   `json:"event"`
			Name  string   `json:"name"`
			Argv  []string `json:"argv"`
		}
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			t.Fatalf("trace line %q: %v", line, err)
		}
		switch event.Event {
		case "cmd_name":
			received = received || event.Name == "receive-pack"
		case "child_start":
			if slices.Contains(event.Argv, "maintenance") || slices.Contains(event.Argv, "gc") {
				t.Errorf("the push started %q", event.Argv)
			}
		}
	}
	if !received {
		t.Error("the trace does not show the receiving side of the push (receive-pack)")
	}
}

// TestGitFixturesRunNoBackgroundMaintenance: each helper named below that
// creates a git repository runs git with gitFixtureSettings (#1202),
// and gitFixtureEnv keeps configuration pairs its input already carries.
func TestGitFixturesRunNoBackgroundMaintenance(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not on PATH")
	}
	t.Run("gitFixtureEnv keeps earlier pairs", func(t *testing.T) {
		env := gitFixtureEnv([]string{"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull,
			"PATH=" + os.Getenv("PATH"), "GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=fixture.kept", "GIT_CONFIG_VALUE_0=yes"})
		get := gitConfigWith(t, t.TempDir(), env)
		requireNoBackgroundMaintenance(t, "gitFixtureEnv", get)
		if got, err := get("fixture.kept"); err != nil || strings.TrimSpace(got) != "yes" {
			t.Errorf("gitFixtureEnv dropped an earlier GIT_CONFIG pair: fixture.kept = %q (%v)", got, err)
		}
	})
	// `git -c maintenance.auto=true` exports GIT_CONFIG_PARAMETERS to the
	// test it runs; git reads it after the GIT_CONFIG_COUNT pairs.
	t.Run("gitFixtureEnv drops an inherited GIT_CONFIG_PARAMETERS", func(t *testing.T) {
		env := gitFixtureEnv([]string{"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull,
			"PATH=" + os.Getenv("PATH"), "GIT_CONFIG_PARAMETERS='maintenance.auto'='true'"})
		requireNoBackgroundMaintenance(t, "gitFixtureEnv", gitConfigWith(t, t.TempDir(), env))
	})
	t.Run("newTagGuardRepos", func(t *testing.T) {
		work, _, env := newTagGuardRepos(t)
		requireNoBackgroundMaintenance(t, "tagGuardGit", func(key string) (string, error) {
			return tagGuardGit(t, work, env, "config", "--get", key), nil
		})
		// The repositories' own configuration switches the settings off as
		// well; outside them only the environment can.
		requireNoBackgroundMaintenance(t, "newTagGuardRepos env", gitConfigWith(t, t.TempDir(), env))
	})
	t.Run("diskGateRepo", func(t *testing.T) {
		r := &diskGateRepo{t: t, dir: t.TempDir()}
		requireNoBackgroundMaintenance(t, "diskGateRepo.git", func(key string) (string, error) {
			return r.git("config", "--get", key), nil
		})
		requireNoBackgroundMaintenance(t, "diskGateEnv", gitConfigWith(t, r.dir, diskGateEnv()))
	})
	t.Run("apiGateRepo", func(t *testing.T) {
		r := newAPIGateRepo(t, "v1.0.0")
		requireNoBackgroundMaintenance(t, "apiGateRepo", gitConfigWith(t, r.dir, r.env))
	})
	t.Run("releaseFixture", func(t *testing.T) {
		f := &releaseFixture{t: t}
		dir := t.TempDir()
		requireNoBackgroundMaintenance(t, "releaseFixture.gitIn", func(key string) (string, error) {
			return f.gitIn(dir, "config", "--get", key), nil
		})
	})
	t.Run("sigFixture", func(t *testing.T) {
		f := newSigFixture(t)
		requireNoBackgroundMaintenance(t, "sigFixture.git", func(key string) (string, error) {
			return f.git(t, "config", "--get", key), nil
		})
	})
	t.Run("sbomRepo", func(t *testing.T) {
		r := newSBOMRepo(t)
		requireNoBackgroundMaintenance(t, "sbomRepo", gitConfigWith(t, r.dir, r.env))
	})
}
