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
	"bufio"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

var releaseWorkflowFile = filepath.Join(repoRoot, ".github", "workflows", "release.yml")

// buildTagSkipDirs are the trees the tag gate does not scan, relative to the
// root: separate modules with their own build, and the repository's own
// metadata.
var buildTagSkipDirs = []string{".git", "contrib", "test/performance"}

var (
	quicraftTagRe   = regexp.MustCompile(`\bquicraft_[A-Za-z0-9_]+\b`)
	makeVarDefRe    = regexp.MustCompile(`^(?:export\s+|override\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*(?:::=|:=|\?=|\+=|=)\s*(.*)$`)
	makeVarRefRe    = regexp.MustCompile(`\$[({]([A-Za-z_][A-Za-z0-9_]*)[)}]`)
	makeDefineRe    = regexp.MustCompile(`^define\s+([A-Za-z_][A-Za-z0-9_-]*)\s*$`)
	makeCallRe      = regexp.MustCompile(`\$\(call ([A-Za-z_][A-Za-z0-9_-]*)[,)]`)
	makeRuleRe      = regexp.MustCompile(`^([A-Za-z0-9_./%-]+(?:[ \t]+[A-Za-z0-9_./%-]+)*)[ \t]*::?(?:[ \t]+(.*))?$`)
	workflowMakeRe  = regexp.MustCompile(`\bmake[ \t]+(?:-[^\s]+[ \t]+)*([A-Za-z0-9_.-]+)`)
	shellCmdSplitRe = regexp.MustCompile(`&&|\|\||;|\n|\$\$\(|\$\(shell |[ \t]\|[ \t]|\{[ \t]`)
	shellAssignRe   = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*=`)
	tagsArgRe       = regexp.MustCompile(`-tags[= ]+(?:'([^']*)'|"([^"]*)"|([^\s'"]+))`)
)

// treeBuildTags returns every quicraft_* tag named in a //go:build line of a
// Go file under root, outside buildTagSkipDirs and testdata, mapped to one
// file that carries it.
func treeBuildTags(root string) (map[string]string, error) {
	tags := map[string]string{}
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if d.Name() == "testdata" || slices.Contains(buildTagSkipDirs, rel) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(p, ".go") {
			return nil
		}
		f, err := os.Open(p)
		if err != nil {
			return err
		}
		defer f.Close()
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if strings.HasPrefix(line, "package ") {
				break
			}
			expr, ok := strings.CutPrefix(line, "//go:build ")
			if !ok {
				continue
			}
			for _, tag := range quicraftTagRe.FindAllString(expr, -1) {
				if _, seen := tags[tag]; !seen {
					tags[tag] = rel
				}
			}
		}
		return sc.Err()
	})
	return tags, err
}

// makefileRunTags returns every tag that a go command in root's Makefile
// passes to -tags, counting only recipes CI runs: the targets a workflow under
// root/.github/workflows runs with make, and what they reach through
// prerequisites, $(MAKE) and $(call). Variables are expanded, so a tag reaches
// a recipe either as a literal or through a variable such as FUZZ_TAGS. A tag
// in an echo, or in a target no workflow reaches, does not count.
func makefileRunTags(root string) (map[string]bool, error) {
	raw, err := os.ReadFile(filepath.Join(root, "Makefile"))
	if err != nil {
		return nil, err
	}
	// Join continued lines; a recipe's continuation keeps its leading tab.
	text := strings.ReplaceAll(string(raw), "\\\n", " ")
	vars := map[string][]string{}
	type rule struct {
		prereqs []string
		recipe  []string
	}
	rules := map[string]*rule{}
	var current []*rule
	var define string
	var defineBody []string
	for _, line := range strings.Split(text, "\n") {
		if define != "" {
			if strings.TrimSpace(line) == "endef" {
				vars[define] = append(vars[define], strings.Join(defineBody, "\n"))
				define, defineBody = "", nil
			} else {
				defineBody = append(defineBody, line)
			}
			continue
		}
		if m := makeDefineRe.FindStringSubmatch(line); m != nil {
			define = m[1]
			continue
		}
		if strings.HasPrefix(line, "\t") {
			if l := strings.TrimSpace(line); l != "" && !strings.HasPrefix(l, "#") {
				for _, r := range current {
					r.recipe = append(r.recipe, l)
				}
			}
			continue
		}
		if t := strings.TrimSpace(line); t == "" || strings.HasPrefix(t, "#") {
			continue
		}
		if m := makeVarDefRe.FindStringSubmatch(line); m != nil {
			vars[m[1]] = append(vars[m[1]], m[2])
			current = nil
			continue
		}
		current = nil
		if m := makeRuleRe.FindStringSubmatch(line); m != nil {
			prereqs := m[2]
			if i := strings.Index(prereqs, ";"); i >= 0 {
				prereqs = prereqs[:i]
			}
			for _, name := range strings.Fields(m[1]) {
				r := rules[name]
				if r == nil {
					r = &rule{}
					rules[name] = r
				}
				r.prereqs = append(r.prereqs, prereqs)
				current = append(current, r)
			}
		}
	}
	expand := func(s string) string {
		s = strings.ReplaceAll(s, "$(MAKE)", "make")
		for range 16 {
			next := makeCallRe.ReplaceAllStringFunc(s, func(ref string) string {
				return strings.Join(vars[makeCallRe.FindStringSubmatch(ref)[1]], "\n")
			})
			next = makeVarRefRe.ReplaceAllStringFunc(next, func(ref string) string {
				return strings.Join(vars[makeVarRefRe.FindStringSubmatch(ref)[1]], " ")
			})
			if next == s {
				break
			}
			s = next
		}
		return s
	}

	// The roots: every target a workflow runs with make.
	workflows, err := filepath.Glob(filepath.Join(root, ".github", "workflows", "*.yml"))
	if err != nil {
		return nil, err
	}
	var queue []string
	for _, wf := range workflows {
		body, err := os.ReadFile(wf)
		if err != nil {
			return nil, err
		}
		for _, line := range strings.Split(string(body), "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "#") {
				continue
			}
			for _, m := range workflowMakeRe.FindAllStringSubmatch(line, -1) {
				queue = append(queue, m[1])
			}
		}
	}

	// Walk prerequisites and recursive make calls; count -tags only on a go
	// command of a reached recipe, never on an echo or a target CI never runs.
	reached := map[string]bool{}
	run := map[string]bool{}
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		r := rules[name]
		if r == nil || reached[name] {
			continue
		}
		reached[name] = true
		for _, p := range r.prereqs {
			queue = append(queue, strings.Fields(strings.ReplaceAll(expand(p), "|", " "))...)
		}
		for _, line := range r.recipe {
			for _, cmd := range shellCmdSplitRe.Split(expand(line), -1) {
				words := commandWords(cmd)
				switch {
				case len(words) > 1 && words[0] == "make":
					queue = append(queue, words[1:]...)
				case len(words) > 1 && filepath.Base(words[0]) == "go" && slices.Contains([]string{"test", "build", "vet", "run"}, words[1]):
					for _, m := range tagsArgRe.FindAllStringSubmatch(cmd, -1) {
						for _, tag := range strings.FieldsFunc(m[1]+m[2]+m[3], func(c rune) bool { return c == ' ' || c == ',' }) {
							run[tag] = true
						}
					}
				}
			}
		}
	}
	return run, nil
}

// commandWords returns a shell command's words from the command name on: the
// recipe prefixes @, - and +, environment assignments and the wrappers that
// run their argument are dropped.
func commandWords(cmd string) []string {
	words := strings.Fields(cmd)
	for len(words) > 0 {
		w := strings.TrimLeft(words[0], "@-+")
		switch {
		case w == "":
			words = words[1:]
		case shellAssignRe.MatchString(w), slices.Contains([]string{"if", "then", "else", "do", "!", "env", "exec", "time", "command"}, w):
			words = words[1:]
		default:
			words[0] = w
			return words
		}
	}
	return nil
}

// untargetedBuildTags names every quicraft_* tag under root that no recipe
// in root's Makefile runs, sorted, with a file carrying it.
func untargetedBuildTags(root string) ([]string, error) {
	tags, err := treeBuildTags(root)
	if err != nil {
		return nil, err
	}
	run, err := makefileRunTags(root)
	if err != nil {
		return nil, err
	}
	var missing []string
	for tag, file := range tags {
		if !run[tag] {
			missing = append(missing, tag+" ("+file+")")
		}
	}
	slices.Sort(missing)
	return missing, nil
}

// TestEveryBuildTagIsRunByATarget fails when a quicraft_* build tag in the
// tree has no Makefile recipe that runs it: a tagged test no target runs is
// a test CI never runs (#1465).
func TestEveryBuildTagIsRunByATarget(t *testing.T) {
	missing, err := untargetedBuildTags(repoRoot)
	if err != nil {
		t.Fatalf("scan the tree: %v", err)
	}
	for _, m := range missing {
		t.Errorf("build tag %s has no Makefile target that runs it with -tags", m)
	}

	// The gate catches a new tag with no target, and passes once a recipe
	// runs it through a variable.
	t.Run("FixtureTagWithoutTarget", func(t *testing.T) {
		root := t.TempDir()
		write := func(rel, body string) {
			t.Helper()
			p := filepath.Join(root, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		write("pkg/a_test.go", "//go:build quicraft_newtag\n\npackage pkg\n")
		write("contrib/x/b_test.go", "//go:build quicraft_contribonly\n\npackage x\n")
		write("pkg/testdata/c.go", "//go:build quicraft_fixtureonly\n\npackage testdata\n")
		write(".github/workflows/ci.yml", "jobs:\n  t:\n    steps:\n      # make dev-new is for people only\n      - run: make test\n      - run: scripts/in-image.sh \"$IMG\" make -k ci-new\n")
		write("Makefile", "GO ?= go\n\n.PHONY: test\ntest:\n\t$(GO) test -tags=quicraft_other ./...\n")

		got, err := untargetedBuildTags(root)
		if err != nil {
			t.Fatal(err)
		}
		if want := []string{"quicraft_newtag (pkg/a_test.go)"}; !slices.Equal(got, want) {
			t.Fatalf("untargeted tags = %q, want %q", got, want)
		}

		write("Makefile", "GO ?= go\nNEW_TAGS := -tags=quicraft_newtag\nGONEW := $(GO) test $(NEW_TAGS)\n\n.PHONY: ci-new\nci-new:\n\t$(GONEW) \\\n\t\t./pkg/...\n")
		if got, err := untargetedBuildTags(root); err != nil || len(got) != 0 {
			t.Fatalf("with a target through a variable, untargeted tags = %q (err %v), want none", got, err)
		}
		write("Makefile", "ci-new:\n\tgo test -race -tags='integration quicraft_newtag' ./pkg/...\n")
		if got, err := untargetedBuildTags(root); err != nil || len(got) != 0 {
			t.Fatalf("with a literal target, untargeted tags = %q (err %v), want none", got, err)
		}

		// A tag counts only on a go command CI reaches.
		for name, mk := range map[string]string{
			"uncalled target":     "test:\n\tgo test ./...\ndev-new:\n\tgo test -tags=quicraft_newtag ./pkg/...\n",
			"help recipe":         "test:\n\t@echo \"  dev-new   (go test -tags=quicraft_newtag)\"\n\t@printf '%s\\n' '-tags=quicraft_newtag'\n",
			"help through a var":  "NEW := go test -tags=quicraft_newtag\ntest:\n\t@echo \"run $(NEW)\"\n",
			"comment in a recipe": "test:\n\t# go test -tags=quicraft_newtag ./pkg/...\n\tgo test ./...\n",
		} {
			write("Makefile", mk)
			got, err := untargetedBuildTags(root)
			if err != nil {
				t.Fatal(err)
			}
			if want := []string{"quicraft_newtag (pkg/a_test.go)"}; !slices.Equal(got, want) {
				t.Errorf("%s: untargeted tags = %q, want %q", name, got, want)
			}
		}
		for name, mk := range map[string]string{
			"prerequisite": "test: ci-new\n\tgo test ./...\nci-new2:\nx:\nci-new:\n\t@cd pkg && CGO_ENABLED=1 go test -tags=quicraft_newtag ./...\n",
			"$(MAKE)":      "test:\n\t$(MAKE) dev-new\ndev-new:\n\tgo test -tags=quicraft_newtag ./pkg/...\n",
			"$(call)":      "define run\n\t@listing=$$(go test -tags=quicraft_newtag -list=. $(1)) || exit 1\nendef\ntest:\n\t$(call run,./pkg/...)\n",
		} {
			write("Makefile", mk)
			if got, err := untargetedBuildTags(root); err != nil || len(got) != 0 {
				t.Errorf("%s: untargeted tags = %q (err %v), want none", name, got, err)
			}
		}
	})
}

// nextwireScopeFiles must select the mixed-version test on a pull request;
// nextwireOutsideFiles must not.
var (
	nextwireScopeFiles = []string{
		"pkg/internal/transport/conn.go",
		"pkg/internal/transport/sub/x.go",
		"pkg/proto/wire.go",
		"pkg/wireswitch.go",
		"pkg/wireswitch_test.go",
		"pkg/wireswitch_nextwire_test.go",
		"pkg/internal/raft/raft.go",
	}
	nextwireOutsideFiles = []string{"pkg/host.go", "docs/SPEC.md", "pkg/wireswitchx.go", "pkg/logdb/x.go", "README.md"}
)

// TestNextWireCIScope pins the wiring of the quicraft_nextwire test: the
// Makefile target, the ci.yml path selection, step, failure report and CI
// Gate skip, and the release gate (#1465).
func TestNextWireCIScope(t *testing.T) {
	mk, err := os.ReadFile(makefilePath)
	if err != nil {
		t.Fatalf("read %s: %v", makefilePath, err)
	}
	target := regexp.MustCompile(`(?m)^ci-nextwire:.*\n((?:\t.*\n)+)`).FindStringSubmatch(string(mk))
	if target == nil {
		t.Fatalf("Makefile has no ci-nextwire target")
	}
	for _, want := range []string{"-tags=quicraft_nextwire", "./pkg/", "-run '^TestNextWire_'", "-race"} {
		if !strings.Contains(target[1], want) {
			t.Errorf("ci-nextwire's recipe lacks %q", want)
		}
	}
	// A run that selects no test passes, so the recipe lists the tagged build
	// first and fails unless every required test is in the list.
	for _, want := range []string{
		"-tags=quicraft_nextwire -list='^TestNextWire_' ./pkg/",
		"for t in $(NEXTWIRE_TESTS); do",
		`grep -qx "$$t" || {`,
	} {
		if !strings.Contains(target[1], want) {
			t.Errorf("ci-nextwire's recipe lacks the test-count guard %q", want)
		}
	}
	required := regexp.MustCompile(`(?m)^NEXTWIRE_TESTS := ((?:.*\\\n)*.*)$`).FindStringSubmatch(string(mk))
	if required == nil {
		t.Fatalf("Makefile sets no NEXTWIRE_TESTS")
	}
	src, err := os.ReadFile(filepath.Join(repoRoot, "pkg", "wireswitch_nextwire_test.go"))
	if err != nil {
		t.Fatalf("read the nextwire test: %v", err)
	}
	if !regexp.MustCompile(`(?m)^//go:build quicraft_nextwire$`).Match(src) {
		t.Errorf("pkg/wireswitch_nextwire_test.go is not built by exactly -tags=quicraft_nextwire")
	}
	names := strings.Fields(strings.ReplaceAll(required[1], "\\", " "))
	for _, want := range []string{
		"TestNextWire_RollingUpgradeSwitchesOnlyOnceEveryReplicaRunsIt",
		"TestNextWire_RollingUpgradeWithFsyncAndWritesDuringRestarts",
	} {
		if !slices.Contains(names, want) {
			t.Errorf("NEXTWIRE_TESTS %q lacks %s", names, want)
		}
	}
	for _, name := range names {
		if !strings.Contains(string(src), "\nfunc "+name+"(t *testing.T) {") {
			t.Errorf("NEXTWIRE_TESTS names %s, which pkg/wireswitch_nextwire_test.go does not define", name)
		}
	}

	raw, err := os.ReadFile(ciWorkflowPath)
	if err != nil {
		t.Fatalf("read %s: %v", ciWorkflowPath, err)
	}
	body := string(raw)
	m := regexp.MustCompile(`(?m)^  NEXTWIRE_PATTERN: '([^']+)'`).FindStringSubmatch(body)
	if m == nil {
		t.Fatalf("%s sets no top-level NEXTWIRE_PATTERN", ciWorkflowPath)
	}
	pattern := regexp.MustCompile(m[1])
	for _, f := range nextwireScopeFiles {
		if !pattern.MatchString(f) {
			t.Errorf("NEXTWIRE_PATTERN %q does not match %s", m[1], f)
		}
	}
	for _, f := range nextwireOutsideFiles {
		if pattern.MatchString(f) {
			t.Errorf("NEXTWIRE_PATTERN %q matches %s, outside the wire's scope", m[1], f)
		}
	}
	for _, want := range []string{
		"nextwire=true",
		`grep -qE "$NEXTWIRE_PATTERN" || nextwire=false`,
		`echo "nextwire=$nextwire"`,
		"nextwire: ${{ steps.diff.outputs.nextwire }}",
		"NEXTWIRE_SEL: ${{ needs.preflight.outputs.nextwire != 'false' }}",
		`[ "${NEXTWIRE_SEL}" != true ]`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("%s lacks %q", ciWorkflowPath, want)
		}
	}

	job := clusterproofJob(t, body)
	for _, want := range []string{
		"      - name: make ci-nextwire\n        id: nextwire\n",
		`scripts/in-toolchain-image.sh "$TOOLCHAIN_IMAGE" make ci-nextwire`,
		"NEXTWIRE: ${{ steps.nextwire.outcome }}",
		`[ "$NEXTWIRE" != failure ] || failed="$failed nextwire"`,
	} {
		if !strings.Contains(job, want) {
			t.Errorf("toolchain-suites lacks %q", want)
		}
	}
	step := regexp.MustCompile(`(?m)^        id: nextwire\n        if: \$\{\{ (.*) \}\}$`).FindStringSubmatch(job)
	if step == nil {
		t.Fatalf("the nextwire step has no if: line")
	}
	if !strings.Contains(step[1], "needs.preflight.outputs.nextwire == 'true'") || !strings.Contains(step[1], "ci:full") {
		t.Errorf("the nextwire step's if: %q does not run on the nextwire selection or the full tier", step[1])
	}

	rel, err := os.ReadFile(releaseWorkflowFile)
	if err != nil {
		t.Fatalf("read %s: %v", releaseWorkflowFile, err)
	}
	rbody := string(rel)
	nw := regexp.MustCompile(`(?m)^  nextwire:\n(?:(?:    |\n).*\n)*`).FindString(rbody)
	if nw == "" {
		t.Fatalf("%s has no nextwire job", releaseWorkflowFile)
	}
	for _, want := range []string{"    needs: validate\n", "run: make ci-nextwire"} {
		if !strings.Contains(nw, want) {
			t.Errorf("release.yml's nextwire job lacks %q", want)
		}
	}
	needs := regexp.MustCompile(`(?m)^  release:\n(?:(?:    |\n).*\n)*?    needs: \[([^\]]*)\]`).FindStringSubmatch(rbody)
	if needs == nil {
		t.Fatalf("%s's release job has no needs list", releaseWorkflowFile)
	}
	if !slices.Contains(strings.Split(strings.ReplaceAll(needs[1], " ", ""), ","), "nextwire") {
		t.Errorf("release.yml's release job does not need nextwire: [%s]", needs[1])
	}
}
