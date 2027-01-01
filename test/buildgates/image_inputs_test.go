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
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

// The devcontainer image tags (#1202): TOOLCHAIN_TAG and IT_TAG are hashes of
// the files their images are built from, so a file the Dockerfile copies from
// the context but the tag leaves out changes the image without changing the
// tag, and a held image of the old content answers for the new tree.

// childMakeEnv returns env without MAKEFLAGS and MFLAGS, which a `make test`
// run passes down: with them the child make would take the caller's flags
// (-n, -k, -e, command-line variables) and its output would not be what the
// test reads. IT_TAG goes as well, since one from the environment is used as
// given. Each name in drop is removed too.
func childMakeEnv(env []string, drop ...string) []string {
	drop = append(drop, "MAKEFLAGS", "MFLAGS", "IT_TAG")
	return slices.DeleteFunc(slices.Clone(env), func(kv string) bool {
		name, _, _ := strings.Cut(kv, "=")
		return slices.Contains(drop, name)
	})
}

// runChildMake runs make with args in dir under env and returns its stdout;
// stderr is kept apart, so a warning cannot become part of a value, and is
// returned for the failure message.
func runChildMake(t *testing.T, dir string, env []string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "make", append([]string{"-s", "--no-print-directory"}, args...)...)
	cmd.Dir = dir
	cmd.Env = env
	var outBuf, errBuf strings.Builder
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err = cmd.Run()
	if ctx.Err() != nil {
		t.Fatalf("make %s did not finish within 60s", strings.Join(args, " "))
	}
	return outBuf.String(), errBuf.String(), err
}

// makeWords returns the words of a make variable as the Makefile in dir
// evaluates it, with the variable removed from the environment so a value
// there cannot win over a ?= default.
func makeWords(t *testing.T, dir, name string, env []string) []string {
	t.Helper()
	out, errOut, err := runChildMake(t, dir, childMakeEnv(env, name),
		"--eval", "print-var-for-test: ; @printf '%s\\n' $("+name+")",
		"print-var-for-test")
	if err != nil {
		t.Fatalf("make print %s: %v\n%s%s", name, err, out, errOut)
	}
	return strings.Fields(out)
}

// dockerInstruction is one Dockerfile instruction with its continuation
// lines joined.
type dockerInstruction struct {
	stage string // the AS name of the stage it belongs to
	op    string // upper-case keyword
	args  string
}

// dockerInstructions splits a Dockerfile into instructions, skipping comments
// and joining backslash continuations.
func dockerInstructions(body string) []dockerInstruction {
	var out []dockerInstruction
	stage := ""
	lines := strings.Split(body, "\n")
	for i := 0; i < len(lines); i++ {
		line := strings.TrimSpace(lines[i])
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		for strings.HasSuffix(line, `\`) && i+1 < len(lines) {
			i++
			next := strings.TrimSpace(lines[i])
			if strings.HasPrefix(next, "#") {
				line = strings.TrimSuffix(line, `\`) + `\`
				continue
			}
			line = strings.TrimSuffix(line, `\`) + " " + next
		}
		op, args, _ := strings.Cut(line, " ")
		op = strings.ToUpper(op)
		if op == "FROM" {
			f := strings.Fields(args)
			if len(f) >= 3 && strings.EqualFold(f[len(f)-2], "AS") {
				stage = f[len(f)-1]
			} else {
				stage = ""
			}
		}
		out = append(out, dockerInstruction{stage: stage, op: op, args: strings.TrimSpace(args)})
	}
	return out
}

// stageClosure returns target and every stage it builds from: its FROM base
// and the stages its COPY --from lines name, transitively.
func stageClosure(ins []dockerInstruction, target string) map[string]bool {
	deps := map[string][]string{}
	for _, in := range ins {
		switch in.op {
		case "FROM":
			f := strings.Fields(in.args)
			for _, w := range f {
				if !strings.HasPrefix(w, "--") {
					deps[in.stage] = append(deps[in.stage], w)
					break
				}
			}
		case "COPY":
			for _, w := range strings.Fields(in.args) {
				if from, ok := strings.CutPrefix(w, "--from="); ok {
					deps[in.stage] = append(deps[in.stage], from)
				}
			}
		}
	}
	seen := map[string]bool{}
	var walk func(string)
	walk = func(s string) {
		if seen[s] {
			return
		}
		seen[s] = true
		for _, d := range deps[s] {
			walk(d)
		}
	}
	walk(target)
	return seen
}

// contextCopies returns the context paths the COPY lines of the given stages
// read, globs as written. COPY --from reads another stage, not the context.
func contextCopies(ins []dockerInstruction, stages map[string]bool) []string {
	var srcs []string
	for _, in := range ins {
		if in.op != "COPY" || !stages[in.stage] {
			continue
		}
		var words []string
		fromStage := false
		for _, w := range strings.Fields(in.args) {
			if strings.HasPrefix(w, "--from=") {
				fromStage = true
			}
			if !strings.HasPrefix(w, "--") {
				words = append(words, w)
			}
		}
		if fromStage || len(words) < 2 {
			continue
		}
		for _, w := range words[:len(words)-1] {
			srcs = append(srcs, path.Clean(strings.TrimPrefix(w, "./")))
		}
	}
	return srcs
}

// inputCoverageProblems checks every context path the stages copy against
// the tag's input list: each must be an input or lie under an input
// directory. A glob counts through the files it matches under root.
func inputCoverageProblems(t *testing.T, root, tag string, srcs, inputs []string) []string {
	t.Helper()
	var problems []string
	covered := func(p string) bool {
		for _, in := range inputs {
			in = path.Clean(in)
			if p == in || strings.HasPrefix(p, in+"/") {
				return true
			}
		}
		return false
	}
	for _, src := range srcs {
		files := []string{src}
		if strings.ContainsAny(src, "*?[") {
			m, err := filepath.Glob(filepath.Join(root, filepath.FromSlash(src)))
			if err != nil {
				t.Fatalf("glob %s: %v", src, err)
			}
			files = files[:0]
			for _, f := range m {
				rel, _ := filepath.Rel(root, f)
				files = append(files, filepath.ToSlash(rel))
			}
		}
		for _, f := range files {
			if !covered(f) {
				problems = append(problems,
					tag+" leaves out "+f+", which the Dockerfile copies from the context; add it to the input list")
			}
		}
	}
	return problems
}

func TestImageTagsHashEveryCopiedFile(t *testing.T) {
	requireTools(t, "make")
	ins := dockerInstructions(readRepoFile(t, filepath.Join(repoRoot, toolchainDockerfile)))
	for _, tc := range []struct {
		stage, list, tag string
		mustCopy         string // a path the stage copies, so the parse cannot pass empty
	}{
		{"toolchain", "TOOLCHAIN_INPUTS", "TOOLCHAIN_TAG", "scripts/tool-pins.sh"},
		{"integration", "IT_INPUTS", "IT_TAG", "pkg"},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			inputs := makeWords(t, repoRoot, tc.list, os.Environ())
			if len(inputs) == 0 {
				t.Fatalf("%s is empty", tc.list)
			}
			if !slices.Contains(inputs, toolchainDockerfile) {
				t.Errorf("%s leaves out %s itself", tc.list, toolchainDockerfile)
			}
			for _, in := range inputs {
				if _, err := os.Stat(filepath.Join(repoRoot, filepath.FromSlash(in))); err != nil {
					t.Errorf("%s names %s, which is not in the tree: %v", tc.list, in, err)
				}
			}
			srcs := contextCopies(ins, stageClosure(ins, tc.stage))
			if !slices.Contains(srcs, tc.mustCopy) {
				t.Fatalf("the %s stage and the stages it builds from copy %v, without %s; the Dockerfile parse is broken",
					tc.stage, srcs, tc.mustCopy)
			}
			for _, p := range inputCoverageProblems(t, repoRoot, tc.tag, srcs, inputs) {
				t.Error(p)
			}
		})
	}
}

func TestStageClosureFollowsFromAndCopyFrom(t *testing.T) {
	body := "FROM img AS a\nCOPY x /x\nFROM img AS b\nCOPY y /y\nFROM a AS c\nCOPY --from=b /y /y\n" +
		"COPY --chown=root:root z* ./\nFROM img AS d\nCOPY w /w\n"
	ins := dockerInstructions(body)
	got := contextCopies(ins, stageClosure(ins, "c"))
	want := []string{"x", "y", "z*"}
	if !slices.Equal(got, want) {
		t.Fatalf("context copies of c: got %v, want %v", got, want)
	}
}

// itTagTree makes a git repository in a temporary directory with this tree's
// Makefile and .dockerignore, every file IT_INPUTS names and a few files under
// pkg and test, all in the index, and returns its path. Its .dockerignore
// excludes pkg/a/out as well.
func itTagTree(t *testing.T) string {
	t.Helper()
	requireTools(t, "make", "git", "sha256sum")
	dir := t.TempDir()
	files := map[string]string{
		".gitignore":        "pkg/generated_*.go\n*.log\ndata/\ntarget/\ngo.work\nCLAUDE.md\n",
		"pkg/a/a.go":        "package a\n",
		"pkg/a/b.go":        "package a\n",
		"test/t/t_test.go":  "package t\n",
		"scripts/unused.sh": "\n",
	}
	copied := []string{"Makefile", ".dockerignore"}
	for _, in := range makeWords(t, repoRoot, "IT_INPUTS", os.Environ()) {
		if in != "pkg" && in != "test" {
			copied = append(copied, in)
		}
	}
	for _, f := range copied {
		files[f] = readRepoFile(t, filepath.Join(repoRoot, filepath.FromSlash(f)))
	}
	files[".dockerignore"] += "pkg/a/out/\n"
	for f, body := range files {
		writeTreeFile(t, dir, f, body)
	}
	runTreeGit(t, dir, "init", "-q")
	runTreeGit(t, dir, "add", "-A")
	return dir
}

// writeTreeFile writes the slash path f under dir, with its directories.
func writeTreeFile(t *testing.T, dir, f, body string) {
	t.Helper()
	p := filepath.Join(dir, filepath.FromSlash(f))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, p, body, 0o644)
}

// removeTreePath removes the slash path f under dir, a directory with its
// content.
func removeTreePath(t *testing.T, dir, f string) {
	t.Helper()
	p := filepath.Join(dir, filepath.FromSlash(f))
	if _, err := os.Lstat(p); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(p); err != nil {
		t.Fatal(err)
	}
}

func runTreeGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	cmd.Env = gitIsolatedEnv()
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %s: %v (context: %v)\n%s", strings.Join(args, " "), err, ctx.Err(), out)
	}
}

// runItImage runs `make it-image` in dir, apart from the caller's repository
// and image variables. Each of args is a variable on make's command line.
func runItImage(t *testing.T, dir string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	env := childMakeEnv(gitIsolatedEnv(), "IT_IMAGE", "IT_TAG", "IT_INPUTS")
	return runChildMake(t, dir, append(env, "GIT_CEILING_DIRECTORIES="+filepath.Dir(dir)), append(args, "it-image")...)
}

var itImageLine = regexp.MustCompile(`^go-quicraft-ci-it:[0-9a-f]{16}\n$`)

// itImage returns the image name `make it-image` prints in dir, with args on
// make's command line.
func itImage(t *testing.T, dir string, args ...string) string {
	t.Helper()
	out, errOut, err := runItImage(t, dir, args...)
	if err != nil {
		t.Fatalf("make it-image failed: %v\n%s%s", err, out, errOut)
	}
	if !itImageLine.MatchString(out) {
		t.Fatalf("make it-image printed %q, want go-quicraft-ci-it:<16 hex>", out)
	}
	return out
}

// requireNoItImage fails t unless `make it-image` in dir fails, prints no
// image name and names the cause.
func requireNoItImage(t *testing.T, dir, cause string) {
	t.Helper()
	out, errOut, err := runItImage(t, dir)
	if err == nil || strings.Contains(out, "go-quicraft-ci-it:") {
		t.Fatalf("make it-image gave a tag (err %v), want a failure naming %q:\n%s%s", err, cause, out, errOut)
	}
	if !strings.Contains(errOut, cause) {
		t.Fatalf("make it-image failed without naming %q:\n%s%s", cause, out, errOut)
	}
}

// TestIntegrationTagFailsOnAMissingInput deletes each input of the integration
// image, from the working tree only and from the index too: Docker's COPY
// would fail on it, so there is no image for a tag to name.
func TestIntegrationTagFailsOnAMissingInput(t *testing.T) {
	t.Parallel()
	for _, in := range makeWords(t, repoRoot, "IT_INPUTS", os.Environ()) {
		t.Run(in, func(t *testing.T) {
			t.Parallel()
			cause := in + " is missing"
			if in == "scripts/tool-pins.sh" {
				cause = in // the Makefile includes it, so make itself stops first
			}
			dir := itTagTree(t)
			itImage(t, dir)
			removeTreePath(t, dir, in)
			requireNoItImage(t, dir, cause)
			runTreeGit(t, dir, "rm", "-r", "-q", "--cached", "--", in)
			requireNoItImage(t, dir, cause)
		})
	}
}

// TestIntegrationTagFailsOnAFailedListingOrHash breaks one step of the tag at
// a time, in a tree that holds every path IT_INPUTS names.
func TestIntegrationTagFailsOnAFailedListingOrHash(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, cause string
		breakTree   func(t *testing.T, dir string)
	}{
		{"unreadable index", "IT_TAG: git cannot list", func(t *testing.T, dir string) {
			writeTreeFile(t, dir, ".git/index", "not an index")
		}},
		{"name git quotes", "IT_TAG: a listed file cannot be hashed", func(t *testing.T, dir string) {
			writeTreeFile(t, dir, "pkg/a/tab\there.go", "package a\n")
		}},
		{"missing .dockerignore", ".dockerignore", func(t *testing.T, dir string) {
			removeTreePath(t, dir, ".dockerignore")
		}},
		{"re-including .dockerignore pattern", "pattern !pkg/a/data is not supported", func(t *testing.T, dir string) {
			appendFile(t, filepath.Join(dir, ".dockerignore"), "!pkg/a/data\n")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := itTagTree(t)
			itImage(t, dir)
			tc.breakTree(t, dir)
			requireNoItImage(t, dir, tc.cause)
		})
	}
}

// TestIntegrationTagFollowsWhatDockerCopies adds, changes or deletes one file,
// in every case but the last under pkg or test: the tag changes when Docker's copy does, by .dockerignore
// and not by .gitignore, and stays when it does not.
func TestIntegrationTagFollowsWhatDockerCopies(t *testing.T) {
	t.Parallel()
	type tagCase struct {
		name, file string
		remove     bool
		changes    bool
	}
	cases := []tagCase{
		{name: "tracked file changed", file: "pkg/a/a.go", changes: true},
		{name: "tracked file deleted", file: "pkg/a/b.go", remove: true, changes: true},
		{name: "untracked file", file: "pkg/a/new.go", changes: true},
		{name: "untracked file with a non-ASCII name", file: "pkg/a/é.go", changes: true},
		{name: "file git ignores", file: "pkg/generated_x.go", changes: true},
		{name: "file git ignores under test", file: "test/t/run.log", changes: true},
		{name: "root-only .dockerignore pattern below the root", file: "pkg/a/go.work", changes: true},
		{name: "directory .dockerignore excludes", file: "pkg/a/data/x.go"},
		{name: "file .dockerignore excludes", file: "test/t/CLAUDE.md"},
		{name: "path .dockerignore excludes", file: "pkg/a/out/x"},
		{name: "file no stage copies", file: "scripts/unused.sh"},
		{name: "benchmark, which no stage copies", file: "test/performance/bench.go"},
		{name: "directory named like the benchmarks", file: "test/performance2/x.go", changes: true},
	}
	ins := dockerInstructions(readRepoFile(t, filepath.Join(repoRoot, toolchainDockerfile)))
	for _, src := range contextCopies(ins, map[string]bool{"integration": true}) {
		if strings.HasPrefix(src, "test") {
			cases = append(cases, tagCase{name: "file under " + src, file: src + "/new.go", changes: true})
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := itTagTree(t)
			before := itImage(t, dir)
			if tc.remove {
				removeTreePath(t, dir, tc.file)
			} else {
				writeTreeFile(t, dir, tc.file, "package changed\n")
			}
			after := itImage(t, dir)
			if changed := after != before; changed != tc.changes {
				t.Fatalf("%s: tag changed = %v, want %v (before %safter %s)", tc.file, changed, tc.changes, before, after)
			}
		})
	}
}

// TestIntegrationTagIgnoresTheTestFilter: IT_SKIP chooses the tests of the
// WAL-sync pass and no file of the image, so a filter on make's command line,
// as ci.yml gives one, neither changes the tag nor hides a copied file from it.
func TestIntegrationTagIgnoresTheTestFilter(t *testing.T) {
	t.Parallel()
	for _, filter := range []string{"IT_SKIP=test/t", "IT_SKIP="} {
		t.Run(filter, func(t *testing.T) {
			t.Parallel()
			dir := itTagTree(t)
			writeTreeFile(t, dir, "test/performance/bench.go", "package bench\n")
			before := itImage(t, dir)
			filtered := itImage(t, dir, filter)
			if filtered != before {
				t.Errorf("%s changes the tag: got %swant %s", filter, filtered, before)
			}
			writeTreeFile(t, dir, "test/t/t_test.go", "package changed\n")
			if after := itImage(t, dir, filter); after == filtered {
				t.Errorf("with %s an edit of test/t/t_test.go keeps the tag %s", filter, filtered)
			}
		})
	}
}

// TestIntegrationTagExclusionIsNoTestFilter: the WAL-sync pass skips no test
// unless IT_SKIP asks for it, and one from the environment counts.
func TestIntegrationTagExclusionIsNoTestFilter(t *testing.T) {
	t.Parallel()
	requireTools(t, "make")
	env := childMakeEnv(os.Environ(), "IT_RUN", "IT_SKIP")
	if got := makeWords(t, repoRoot, "IT_WALSYNC_FILTER", env); len(got) != 0 {
		t.Errorf("IT_WALSYNC_FILTER is %q by default, want it empty", got)
	}
	want := []string{"-skip", "TestSlow"}
	if got := makeWords(t, repoRoot, "IT_WALSYNC_FILTER", append(env, "IT_SKIP=TestSlow")); !slices.Equal(got, want) {
		t.Errorf("IT_WALSYNC_FILTER is %q with IT_SKIP=TestSlow in the environment, want %q", got, want)
	}
}

// symlinkTreePath makes the slash path f under dir a symlink with the given
// link text, in place of what was there.
func symlinkTreePath(t *testing.T, dir, f, text string) {
	t.Helper()
	p := filepath.Join(dir, filepath.FromSlash(f))
	if err := os.RemoveAll(p); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(text, p); err != nil {
		t.Fatal(err)
	}
}

// TestIntegrationTagSeesASymlinkAsASymlink: Docker copies a link under pkg or
// test as a link, so the tag follows its text and not its target's bytes.
func TestIntegrationTagSeesASymlinkAsASymlink(t *testing.T) {
	t.Parallel()
	const link = "pkg/a/link.go"
	for _, tc := range []struct {
		name, text string
		change     func(t *testing.T, dir string)
		changes    bool
	}{
		{"replaced by a regular file of the same bytes", "a.go", func(t *testing.T, dir string) {
			removeTreePath(t, dir, link)
			writeTreeFile(t, dir, link, "package a\n")
		}, true},
		{"link text changed, target bytes equal", "a.go", func(t *testing.T, dir string) {
			symlinkTreePath(t, dir, link, "b.go")
		}, true},
		{"link to a directory, text changed", "../a", func(t *testing.T, dir string) {
			symlinkTreePath(t, dir, link, "../../pkg")
		}, true},
		{"dangling link, text changed", "nowhere", func(t *testing.T, dir string) {
			symlinkTreePath(t, dir, link, "nowhere-else")
		}, true},
		{"file outside the inputs that a link names changed", "../../scripts/unused.sh", func(t *testing.T, dir string) {
			writeTreeFile(t, dir, "scripts/unused.sh", "changed\n")
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := itTagTree(t)
			without := itImage(t, dir)
			symlinkTreePath(t, dir, link, tc.text)
			before := itImage(t, dir)
			if before == without {
				t.Fatalf("a new link %s -> %s keeps the tag %s", link, tc.text, before)
			}
			tc.change(t, dir)
			after := itImage(t, dir)
			if changed := after != before; changed != tc.changes {
				t.Fatalf("tag changed = %v, want %v (before %safter %s)", changed, tc.changes, before, after)
			}
		})
	}
}

// TestIntegrationTagWithoutSymlinksIsTheHashOfTheSums computes the tag of a
// tree without a symlink here: the build arguments, then the line sha256sum
// prints for each listed file in byte order. A held image keeps its name as
// long as this holds.
func TestIntegrationTagWithoutSymlinksIsTheHashOfTheSums(t *testing.T) {
	dir := itTagTree(t)
	files := []string{"pkg/a/a.go", "pkg/a/b.go", "test/t/t_test.go"}
	for _, in := range makeWords(t, repoRoot, "IT_INPUTS", os.Environ()) {
		if in != "pkg" && in != "test" {
			files = append(files, in)
		}
	}
	slices.Sort(files)
	args := []string{"GO_IMAGE=example.com/go:1", "APK_INDEX_SUM=abc"}
	sum := sha256.New()
	fmt.Fprintf(sum, "%s\n%s\n", args[0], args[1])
	for _, f := range files {
		fmt.Fprintf(sum, "%x  %s\n", sha256.Sum256([]byte(readFile(t, filepath.Join(dir, filepath.FromSlash(f))))), f)
	}
	want := fmt.Sprintf("go-quicraft-ci-it:%.16s\n", hex.EncodeToString(sum.Sum(nil)))

	env := childMakeEnv(gitIsolatedEnv(), "IT_IMAGE", "IT_INPUTS")
	got, errOut, err := runChildMake(t, dir, env, append(args, "it-image")...)
	if err != nil {
		t.Fatalf("make it-image failed: %v\n%s%s", err, got, errOut)
	}
	if got != want {
		t.Fatalf("make it-image printed %swant %sfor the files %v", got, want, files)
	}
}

// TestIntegrationTagFailsWithoutGit runs `make it-image` in a tree with every
// input but no git repository: IT_TAG lists its inputs with git, and without a
// listing it must fail rather than hash the build arguments alone.
func TestIntegrationTagFailsWithoutGit(t *testing.T) {
	dir := itTagTree(t)
	removeTreePath(t, dir, ".git")
	requireNoItImage(t, dir, "IT_TAG: git cannot list")

	// The tree remote-% ships, or a source archive, has no .git: there the
	// checkout half has nothing to list and would fail for that reason alone.
	if _, statErr := os.Stat(filepath.Join(repoRoot, ".git")); statErr != nil {
		t.Skipf("the checkout half needs a git checkout; %s has no .git", repoRoot)
	}
	itImage(t, repoRoot)
}

// TestDockerfileMultiCommandRunsSetEU requires `set -eu` first in every RUN
// of the devcontainer Dockerfile that runs more than one command: without it
// the shell goes on after a failed command and the step's status is the last
// command's.
func TestDockerfileMultiCommandRunsSetEU(t *testing.T) {
	ins := dockerInstructions(readRepoFile(t, filepath.Join(repoRoot, toolchainDockerfile)))
	multi := 0
	for _, in := range ins {
		if in.op != "RUN" {
			continue
		}
		script := in.args
		for strings.HasPrefix(script, "--") {
			_, script, _ = strings.Cut(script, " ")
			script = strings.TrimSpace(script)
		}
		if !strings.Contains(script, ";") && !strings.Contains(script, "&&") {
			continue
		}
		multi++
		if !strings.HasPrefix(script, "set -eu;") {
			t.Errorf("stage %s: RUN with more than one command does not start with `set -eu;`:\n  %.120s",
				in.stage, script)
		}
	}
	if multi == 0 {
		t.Fatalf("%s has no RUN with more than one command; the parse is broken", toolchainDockerfile)
	}
}
