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
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// The module lists that must agree with the tree (#1202): every directory
// holding a go.mod needs a gomod entry in .github/dependabot.yml and a place
// in the Makefile's DEPS_CHECK_MODULES, and neither list may name a directory
// without one. The Makefile's MODULE_DIRS cannot stand in for the walk below:
// it leaves tools/ out on purpose, and tools/gotestsum is a module both lists
// must carry.

const (
	dependabotFile     = ".github/dependabot.yml"
	dependabotListName = "the gomod entries of " + dependabotFile
	depsCheckListName  = "DEPS_CHECK_MODULES in the Makefile"
)

// goModuleDirsUnder returns every directory under root holding a go.mod, as a
// slash path relative to root ("." for root itself), sorted. Below root it
// skips testdata, vendor and node_modules, and directories whose name starts
// with "." or "_". It does not skip tools.
func goModuleDirsUnder(root string) ([]string, error) {
	var dirs []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			return nil
		}
		if p != root {
			name := d.Name()
			if strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") ||
				name == "testdata" || name == "vendor" || name == "node_modules" {
				return filepath.SkipDir
			}
		}
		fi, err := os.Stat(filepath.Join(p, "go.mod"))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		if err == nil && fi.Mode().IsRegular() {
			rel, err := filepath.Rel(root, p)
			if err != nil {
				return err
			}
			dirs = append(dirs, filepath.ToSlash(rel))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(dirs)
	return dirs, nil
}

// dependabotUpdate is the part of an updates entry these tests read. The
// pointer and nil slice tell a missing key from an empty one.
type dependabotUpdate struct {
	Ecosystem   string   `yaml:"package-ecosystem"`
	Directory   *string  `yaml:"directory"`
	Directories []string `yaml:"directories"`
}

type dependabotModulesConfig struct {
	Updates []dependabotUpdate `yaml:"updates"`
}

// dependabotGomodDirs parses the text of a dependabot configuration and
// returns the directories of its gomod entries in the form goModuleDirsUnder
// uses, sorted and without duplicates, and one line per problem: a file that
// does not parse, an entry with neither directory nor directories, an
// empty or blank directory, a directory listed twice, or a pattern in place
// of a path.
func dependabotGomodDirs(text string) (dirs, problems []string) {
	var cfg dependabotModulesConfig
	if err := yaml.Unmarshal([]byte(text), &cfg); err != nil {
		return nil, []string{fmt.Sprintf("%s does not parse: %v", dependabotFile, err)}
	}
	seen := map[string]bool{}
	for i, u := range cfg.Updates {
		if u.Ecosystem != "gomod" {
			continue
		}
		var raw []string
		if u.Directory != nil {
			raw = append(raw, *u.Directory)
		}
		raw = append(raw, u.Directories...)
		if len(raw) == 0 {
			problems = append(problems, fmt.Sprintf(
				"gomod entry %d of %s has neither directory nor directories; give it the module directory",
				i+1, dependabotFile))
			continue
		}
		for _, r := range raw {
			if strings.TrimSpace(r) == "" {
				problems = append(problems, fmt.Sprintf(
					"gomod entry %d of %s has an empty directory; give it the module directory, \"/\" for the root",
					i+1, dependabotFile))
				continue
			}
			if strings.ContainsAny(r, "*?[{") {
				problems = append(problems, fmt.Sprintf(
					"gomod directory %q in %s is a pattern; list each module directory by path",
					r, dependabotFile))
				continue
			}
			dir := path.Clean("/" + strings.TrimSpace(r))
			dir = strings.TrimPrefix(dir, "/")
			if dir == "" {
				dir = "."
			}
			if seen[dir] {
				problems = append(problems, fmt.Sprintf(
					"gomod directory %q is listed twice in %s; remove one entry", r, dependabotFile))
				continue
			}
			seen[dir] = true
			dirs = append(dirs, dir)
		}
	}
	slices.Sort(dirs)
	return dirs, problems
}

// moduleListProblems compares the modules found in the tree with a list that
// must name each of them exactly once, and returns one line per problem in
// each direction, naming the directory and the list to change. An empty
// module list, or one without the root module ".", is a problem, so a broken
// walk cannot pass.
func moduleListProblems(modules, listed []string, listName string) []string {
	var problems []string
	if len(modules) == 0 {
		return []string{"the walk found no go.mod in the tree; the discovery is broken"}
	}
	if !slices.Contains(modules, ".") {
		problems = append(problems, "the walk did not find the root module \".\"; the discovery is broken")
	}
	inList := map[string]int{}
	for _, l := range listed {
		inList[path.Clean(l)]++
	}
	inTree := map[string]bool{}
	for _, m := range modules {
		inTree[m] = true
		if inList[m] == 0 {
			problems = append(problems, fmt.Sprintf(
				"module %s is not in %s; add it", m, listName))
		}
	}
	reported := map[string]bool{}
	for _, l := range listed {
		c := path.Clean(l)
		if reported[c] {
			continue
		}
		reported[c] = true
		if !inTree[c] {
			problems = append(problems, fmt.Sprintf(
				"%s: %s holds no go.mod; remove it", listName, c))
		}
		if inList[c] > 1 {
			problems = append(problems, fmt.Sprintf(
				"%s: %s appears %d times; keep one", listName, c, inList[c]))
		}
	}
	return problems
}

func treeModuleDirs(t *testing.T) []string {
	t.Helper()
	mods, err := goModuleDirsUnder(repoRoot)
	if err != nil {
		t.Fatalf("walk the tree for go.mod files: %v", err)
	}
	return mods
}

func reportModuleProblems(t *testing.T, problems []string) {
	t.Helper()
	for _, p := range problems {
		t.Error(p)
	}
}

func TestDependabotCoversEveryModule(t *testing.T) {
	mods := treeModuleDirs(t)
	dirs, problems := dependabotGomodDirs(readRepoFile(t, filepath.Join(repoRoot, dependabotFile)))
	problems = append(problems, moduleListProblems(mods, dirs, dependabotListName)...)
	reportModuleProblems(t, problems)
}

// makeDepsCheckModules returns DEPS_CHECK_MODULES as make evaluates it. The
// Makefile sets it with ?=, so a value in the environment would win: it is
// removed from the command's environment.
func makeDepsCheckModules(t *testing.T) []string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "make", "-s", "--no-print-directory",
		"--eval", "print-deps-check-modules-for-test: ; @printf '%s\\n' $(DEPS_CHECK_MODULES)",
		"print-deps-check-modules-for-test")
	cmd.Dir = repoRoot
	// goTestPkgsEnv drops MAKEFLAGS and the other variables through which a
	// parent make passes its command-line variables down.
	for _, kv := range goTestPkgsEnv(false) {
		if !strings.HasPrefix(kv, "DEPS_CHECK_MODULES=") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("make: %v\n%s", err, out)
	}
	return strings.Fields(string(out))
}

func TestDepsCheckCoversEveryModule(t *testing.T) {
	reportModuleProblems(t, moduleListProblems(treeModuleDirs(t), makeDepsCheckModules(t), depsCheckListName))
}

// TestDepsCheckModulesIgnoresParentMake proves that a DEPS_CHECK_MODULES given
// on a parent make's command line, which reaches a child make through
// MAKEFLAGS, does not replace the Makefile's own list. It uses t.Setenv, so it
// does not run in parallel.
func TestDepsCheckModulesIgnoresParentMake(t *testing.T) {
	t.Setenv("MAKEFLAGS", "")
	t.Setenv("DEPS_CHECK_MODULES", "")
	own := makeDepsCheckModules(t)
	if len(own) == 0 {
		t.Fatal("the Makefile's DEPS_CHECK_MODULES is empty")
	}
	t.Setenv("MAKEFLAGS", "-- DEPS_CHECK_MODULES=only-this")
	t.Setenv("DEPS_CHECK_MODULES", "from-the-environment")
	got := makeDepsCheckModules(t)
	if !slices.Equal(got, own) {
		t.Fatalf("with a parent make's DEPS_CHECK_MODULES the list is %q, want the Makefile's own %q", got, own)
	}
}

func writeTreeFiles(t *testing.T, root string, files []string) {
	t.Helper()
	for _, f := range files {
		p := filepath.Join(root, filepath.FromSlash(f))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("module x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDependabotModulesWalk(t *testing.T) {
	cases := []struct {
		name    string
		files   []string
		want    []string
		setup   func(t *testing.T, root string)
		wantErr bool
	}{
		{"empty", nil, nil, nil, false},
		{"root only", []string{"go.mod"}, []string{"."}, nil, false},
		{"nested and tools", []string{"go.mod", "a/go.mod", "a/b/go.mod", "tools/x/go.mod"},
			[]string{".", "a", "a/b", "tools/x"}, nil, false},
		{"skipped dirs", []string{"go.mod", "testdata/m/go.mod", "p/testdata/go.mod",
			"vendor/v/go.mod", "node_modules/n/go.mod", ".hidden/go.mod", "_old/go.mod"},
			[]string{"."}, nil, false},
		// A directory named go.mod is not a module.
		{"go.mod directory", []string{"go.mod", "a/go.mod/x"}, []string{"."}, nil, false},
		// A go.mod that cannot be read is an error, not a missing module.
		{"go.mod symlink loop", []string{"go.mod"}, nil, func(t *testing.T, root string) {
			if err := os.MkdirAll(filepath.Join(root, "b"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("go.mod", filepath.Join(root, "b", "go.mod")); err != nil {
				t.Fatal(err)
			}
		}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			writeTreeFiles(t, root, tc.files)
			if tc.setup != nil {
				tc.setup(t, root)
			}
			got, err := goModuleDirsUnder(root)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("got %v and no error, want an error", got)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestDependabotModulesParse(t *testing.T) {
	cases := []struct {
		name         string
		text         string
		want         []string
		wantProblems []string // substrings, one per problem
	}{
		{"directory", "updates:\n  - package-ecosystem: gomod\n    directory: \"/\"\n  - package-ecosystem: gomod\n    directory: /a/b\n",
			[]string{".", "a/b"}, nil},
		{"directories list", "updates:\n  - package-ecosystem: gomod\n    directories: [\"/\", \"/a\"]\n",
			[]string{".", "a"}, nil},
		{"other ecosystem ignored", "updates:\n  - package-ecosystem: cargo\n    directory: /a\n  - package-ecosystem: gomod\n    directory: /\n",
			[]string{"."}, nil},
		{"duplicate", "updates:\n  - package-ecosystem: gomod\n    directory: /a\n  - package-ecosystem: gomod\n    directories: [\"/a/\"]\n",
			[]string{"a"}, []string{"listed twice"}},
		{"no directory", "updates:\n  - package-ecosystem: gomod\n    schedule: {interval: weekly}\n",
			nil, []string{"neither directory nor directories"}},
		{"pattern", "updates:\n  - package-ecosystem: gomod\n    directories: [\"/test/*\"]\n",
			nil, []string{"is a pattern"}},
		{"does not parse", "updates: [\n", nil, []string{"does not parse"}},
		{"empty directory", "updates:\n  - package-ecosystem: gomod\n    directory: \"\"\n",
			nil, []string{"has an empty directory"}},
		{"blank directory", "updates:\n  - package-ecosystem: gomod\n    directory: \"   \"\n",
			nil, []string{"has an empty directory"}},
		{"empty directories item", "updates:\n  - package-ecosystem: gomod\n    directories: [\"/a\", \"\"]\n",
			[]string{"a"}, []string{"has an empty directory"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, problems := dependabotGomodDirs(tc.text)
			if !slices.Equal(got, tc.want) {
				t.Errorf("dirs: got %v, want %v", got, tc.want)
			}
			checkProblems(t, problems, tc.wantProblems)
		})
	}
}

func checkProblems(t *testing.T, problems, want []string) {
	t.Helper()
	if len(problems) != len(want) {
		t.Fatalf("got %d problems %q, want %d matching %q", len(problems), problems, len(want), want)
	}
	for i, w := range want {
		if !strings.Contains(problems[i], w) {
			t.Errorf("problem %d: %q does not contain %q", i, problems[i], w)
		}
	}
}

func TestDependabotModulesProblems(t *testing.T) {
	cases := []struct {
		name   string
		files  []string // go.mod files of a made-up tree
		config string   // dependabot text
		want   []string // substrings, one per problem
	}{
		{name: "equal sets",
			files:  []string{"go.mod", "a/go.mod"},
			config: "updates:\n  - package-ecosystem: gomod\n    directory: /\n  - package-ecosystem: gomod\n    directory: /a\n"},
		{name: "module without entry",
			files:  []string{"go.mod", "a/go.mod"},
			config: "updates:\n  - package-ecosystem: gomod\n    directory: /\n",
			want:   []string{"module a is not in " + dependabotListName}},
		{name: "entry without module",
			files:  []string{"go.mod"},
			config: "updates:\n  - package-ecosystem: gomod\n    directory: /\n  - package-ecosystem: gomod\n    directory: /gone\n",
			want:   []string{": gone holds no go.mod"}},
		{name: "duplicate entry",
			files:  []string{"go.mod"},
			config: "updates:\n  - package-ecosystem: gomod\n    directory: /\n  - package-ecosystem: gomod\n    directory: /\n",
			want:   []string{"listed twice"}},
		{name: "directories list",
			files:  []string{"go.mod", "a/go.mod", "b/go.mod"},
			config: "updates:\n  - package-ecosystem: gomod\n    directories: [\"/\", \"/a\", \"/b\"]\n"},
		{name: "other ecosystem for uncovered module",
			files:  []string{"go.mod", "rs/go.mod"},
			config: "updates:\n  - package-ecosystem: gomod\n    directory: /\n  - package-ecosystem: cargo\n    directory: /rs\n",
			want:   []string{"module rs is not in"}},
		{name: "nested module",
			files:  []string{"go.mod", "a/go.mod", "a/b/go.mod"},
			config: "updates:\n  - package-ecosystem: gomod\n    directories: [\"/\", \"/a\"]\n",
			want:   []string{"module a/b is not in"}},
		{name: "go.mod under testdata",
			files:  []string{"go.mod", "s/testdata/pass/go.mod"},
			config: "updates:\n  - package-ecosystem: gomod\n    directory: /\n"},
		{name: "empty walk",
			config: "updates:\n  - package-ecosystem: gomod\n    directory: /\n",
			want:   []string{"found no go.mod"}},
		{name: "walk without root",
			files:  []string{"a/go.mod"},
			config: "updates:\n  - package-ecosystem: gomod\n    directories: [\"/\", \"/a\"]\n",
			want:   []string{"root module", ": . holds no go.mod"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			writeTreeFiles(t, root, tc.files)
			mods, err := goModuleDirsUnder(root)
			if err != nil {
				t.Fatal(err)
			}
			dirs, problems := dependabotGomodDirs(tc.config)
			problems = append(problems, moduleListProblems(mods, dirs, dependabotListName)...)
			checkProblems(t, problems, tc.want)
		})
	}
}

func TestDependabotModulesDepsCheckList(t *testing.T) {
	mods := []string{".", "tools/gotestsum"}
	if p := moduleListProblems(mods, []string{".", "./tools/gotestsum"}, depsCheckListName); len(p) != 0 {
		t.Fatalf("equal sets: %q", p)
	}
	checkProblems(t, moduleListProblems(mods, []string{"."}, depsCheckListName),
		[]string{"module tools/gotestsum is not in " + depsCheckListName})
	checkProblems(t, moduleListProblems(mods, []string{".", "tools/gotestsum", "x", "."}, depsCheckListName),
		[]string{": . appears 2 times", ": x holds no go.mod"})
}
