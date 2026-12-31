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

package releasability

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// exportIgnoreAttr is the git attribute that keeps a tracked file out of every
// archive git builds from the tree, including the source tarball a forge serves
// for a tag. .gitattributes is therefore the one exclusion list.
const exportIgnoreAttr = "export-ignore"

// privateWorkflowFiles are the exact paths that stay private: the private forge workflows and the release trust anchor.
var privateWorkflowFiles = []string{
	".github/workflows/revert-red-main.yml",
	".github/workflows/code-review.yml",
	".release-allowed-signers",
}

// isPrivateWorkflowFile reports whether a slash-separated, root-relative path
// is one of privateWorkflowFiles.
func isPrivateWorkflowFile(name string) bool {
	return slices.Contains(privateWorkflowFiles, name)
}

// gitCommand builds a git invocation against root. safe.directory is set for
// root alone so the gate reads the index the same way when the checkout is
// owned by another uid -- a bind-mounted tree inside the devcontainer, where git
// would otherwise refuse the repository and the gate would fail on ownership
// rather than on content.
func gitCommand(ctx context.Context, root string, args ...string) *exec.Cmd {
	full := append([]string{"-c", "safe.directory=" + root, "-C", root}, args...)
	cmd := exec.CommandContext(ctx, "git", full...)
	var env []string
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		if slices.Contains(gitRepositoryVars, name) {
			continue
		}
		env = append(env, kv)
	}
	cmd.Env = gitFixtureEnv(env)
	return cmd
}

// gitRepositoryVars name a repository, a work tree or a part of one: set by
// the caller (a git hook, a make run inside a worktree), they would point the
// fixture's git at the caller's repository instead of the temporary one.
var gitRepositoryVars = []string{"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE",
	"GIT_COMMON_DIR", "GIT_OBJECT_DIRECTORY", "GIT_NAMESPACE"}

// TestManifestGitFixtureIgnoresCallerRepository runs the fixture's `git init` with GIT_DIR set to an empty
// directory: gitCommand drops it, so the repository is made in the
// fixture's directory and the caller's is not touched. It uses t.Setenv, so
// it does not run in parallel.
func TestManifestGitFixtureIgnoresCallerRepository(t *testing.T) {
	callerDir := t.TempDir()
	t.Setenv("GIT_DIR", callerDir)
	dir := t.TempDir()
	cmd := gitCommand(t.Context(), dir, "init", "-q")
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

// TestGitCommandRunsNoBackgroundMaintenance: gitCommand, which builds every
// test repository of this package, runs git with gitFixtureSettings (#1202).
func TestGitCommandRunsNoBackgroundMaintenance(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not on PATH")
	}
	check := func(t *testing.T) {
		t.Helper()
		dir := t.TempDir()
		// The settings are listed again here, so the check does not shrink with
		// gitFixtureSettings.
		for _, kv := range [...][2]string{{"gc.auto", "0"}, {"gc.autoDetach", "false"}, {"maintenance.auto", "false"}, {"receive.autogc", "false"}} {
			out, err := gitCommand(t.Context(), dir, "config", "--get", kv[0]).Output()
			if got := strings.TrimSpace(string(out)); err != nil || got != kv[1] {
				t.Errorf("gitCommand: git reads %s = %q (%v), want %q: a background gc or maintenance run "+
					"can still write into .git/objects while t.TempDir removes it", kv[0], got, err, kv[1])
			}
		}
	}
	check(t)
	// `git -c maintenance.auto=true` exports GIT_CONFIG_PARAMETERS to the
	// test it runs; git reads it after the GIT_CONFIG_COUNT pairs.
	t.Run("an inherited GIT_CONFIG_PARAMETERS is dropped", func(t *testing.T) {
		t.Setenv("GIT_CONFIG_PARAMETERS", "'maintenance.auto'='true'")
		check(t)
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

// trackedFiles lists the files git has in the index at root, slash-separated,
// relative to it and sorted. The index is where the published manifest starts:
// untracked working-tree litter is nobody's release problem.
func trackedFiles(ctx context.Context, root string) ([]string, error) {
	cmd := gitCommand(ctx, root, "ls-files", "-z", "--cached")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, &listError{root: root, stderr: strings.TrimSpace(stderr.String()), err: err}
	}
	var files []string
	for _, name := range strings.Split(string(out), "\x00") {
		if name != "" {
			files = append(files, name)
		}
	}
	sort.Strings(files)
	return files, nil
}

// publishedFiles lists the tracked files that are published: the git index
// minus every path .gitattributes marks export-ignore. It is the manifest the
// gate scans.
func publishedFiles(ctx context.Context, root string) ([]string, error) {
	if err := statIndex(ctx, root); err != nil {
		return nil, err
	}
	tracked, err := trackedFiles(ctx, root)
	if err != nil {
		return nil, err
	}
	ignored, err := exportIgnored(ctx, root, tracked)
	if err != nil {
		return nil, err
	}
	published := make([]string, 0, len(tracked))
	for _, name := range tracked {
		if !ignored[name] {
			published = append(published, name)
		}
	}
	return published, nil
}

// statIndex stats the git index from this process, so that go test's result
// cache keys on it when it lies under the module root (the index of a linked
// worktree does not). The manifest is read by git in a subprocess, which the
// cache cannot see: without this, staging a new file — whose contents the
// previous run never opened — leaves a plain `go test` reporting a cached pass
// over a tree that now leaks. A missing index (a repository with nothing
// staged yet) is not an error; ls-files then reports an empty index anyway.
func statIndex(ctx context.Context, root string) error {
	out, err := gitCommand(ctx, root, "rev-parse", "--path-format=absolute", "--git-path", "index").Output()
	if err != nil {
		return &listError{root: root, err: err}
	}
	if _, err := os.Stat(strings.TrimSpace(string(out))); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return &listError{root: root, err: err}
	}
	return nil
}

// exportIgnored asks git which of files carry the export-ignore attribute, so
// the answer follows git's own attribute rules rather than a copy of them.
func exportIgnored(ctx context.Context, root string, files []string) (map[string]bool, error) {
	var stdin bytes.Buffer
	for _, name := range files {
		stdin.WriteString(name)
		stdin.WriteByte(0)
	}
	cmd := gitCommand(ctx, root, "check-attr", "-z", "--stdin", exportIgnoreAttr)
	cmd.Stdin = &stdin
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, &listError{root: root, stderr: strings.TrimSpace(stderr.String()), err: err}
	}

	// -z output is NUL-separated triples: path, attribute, value.
	fields := strings.Split(string(out), "\x00")
	ignored := make(map[string]bool)
	for i := 0; i+2 < len(fields); i += 3 {
		if fields[i+2] == "set" {
			ignored[fields[i]] = true
		}
	}
	return ignored, nil
}
