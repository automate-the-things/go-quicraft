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
// test reads. Each name in drop is removed too.
func childMakeEnv(env []string, drop ...string) []string {
	drop = append(drop, "MAKEFLAGS", "MFLAGS")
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

// TestIntegrationTagFailsWithoutGit runs `make it-image` in a copy of the
// Makefile outside any git repository: IT_TAG lists its inputs with git, and
// with nothing listed it must fail rather than hash the build arguments alone.
func TestIntegrationTagFailsWithoutGit(t *testing.T) {
	requireTools(t, "make", "git", "sha256sum")
	dir := t.TempDir()
	for _, f := range []string{"Makefile", "scripts/tool-pins.sh"} {
		p := filepath.Join(dir, filepath.FromSlash(f))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		writeFile(t, p, readRepoFile(t, filepath.Join(repoRoot, f)), 0o644)
	}
	env := childMakeEnv(os.Environ(), "GIT_DIR", "GIT_WORK_TREE", "IT_IMAGE", "IT_TAG")
	env = append(env, "GIT_CEILING_DIRECTORIES="+filepath.Dir(dir))

	out, errOut, err := runChildMake(t, dir, env, "it-image")
	if err == nil {
		t.Fatalf("make it-image passed in a tree without .git:\n%s%s", out, errOut)
	}
	if !strings.Contains(errOut, "IT_TAG: git lists no file") {
		t.Fatalf("make it-image failed without naming the missing git listing:\n%s%s", out, errOut)
	}

	// The tree remote-% ships, or a source archive, has no .git: there the
	// checkout half has nothing to list and would fail for that reason alone.
	if _, statErr := os.Stat(filepath.Join(repoRoot, ".git")); statErr != nil {
		t.Skipf("the checkout half needs a git checkout; %s has no .git", repoRoot)
	}
	out, errOut, err = runChildMake(t, repoRoot, env, "it-image")
	if err != nil {
		t.Fatalf("make it-image failed in the checkout: %v\n%s%s", err, out, errOut)
	}
	if !regexp.MustCompile(`^go-quicraft-ci-it:[0-9a-f]{16}\n$`).MatchString(out) {
		t.Fatalf("make it-image in the checkout printed %q, want go-quicraft-ci-it:<16 hex>", out)
	}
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
