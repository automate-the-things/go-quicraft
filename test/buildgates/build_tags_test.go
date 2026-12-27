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
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

var releaseWorkflowFile = filepath.Join(repoRoot, ".github", "workflows", "release-gates.yml")

// buildTagSkipDirs are the trees the tag gate does not scan, relative to the
// root: the repository's own metadata. The nested modules (contrib/...,
// test/performance/...) are scanned: ci-modules runs their tests, so a tag
// there needs a reached target that passes it like any other (#1516).
var buildTagSkipDirs = []string{".git"}

var (
	quicraftTagRe = regexp.MustCompile(`\bquicraft_[A-Za-z0-9_]+\b`)
	makeVarDefRe  = regexp.MustCompile(`^(?:export\s+|override\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*(?:::=|:=|\?=|\+=|=)\s*(.*)$`)
	makeVarRefRe  = regexp.MustCompile(`\$[({]([A-Za-z_][A-Za-z0-9_]*)[)}]`)
	tagsArgRe     = regexp.MustCompile(`-tags[= ]+(?:'([^']*)'|"([^"]*)"|([^\s'"]+))`)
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

// makefileRunTags returns every tag a Go invocation (go test, build, vet,
// run, list or install) passes to -tags in a recipe reachable from one of
// roots, with the recipe's variables expanded, so a tag reaches a recipe
// either as a literal or through a variable such as FUZZ_TAGS or ERRFS_TAGS.
// A target is reachable through its prerequisites, a recipe's $(MAKE) or
// make call, and a $(call macro) runs the macro's define body. A -tags in an
// echo or printf (a help line), or in a target no root reaches, counts for
// nothing: CI never runs it.
func makefileRunTags(makefile string, roots []string) (map[string]bool, error) {
	raw, err := os.ReadFile(makefile)
	if err != nil {
		return nil, err
	}
	// Join continued lines; a recipe's continuation keeps its leading tab.
	text := strings.ReplaceAll(string(raw), "\\\n", " ")
	vars := map[string][]string{}
	recipes := map[string][]string{} // target -> recipe lines
	prereqs := map[string][]string{} // target -> prerequisites
	macros := map[string][]string{}  // define name -> body lines
	var current []string             // targets of the rule being read
	macro := ""
	for _, line := range strings.Split(text, "\n") {
		if macro != "" {
			if strings.TrimSpace(line) == "endef" {
				macro = ""
			} else {
				macros[macro] = append(macros[macro], strings.TrimSpace(line))
			}
			continue
		}
		if name, ok := strings.CutPrefix(line, "define "); ok {
			macro = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(name), "="))
			current = nil
			continue
		}
		if strings.HasPrefix(line, "\t") {
			if l := strings.TrimSpace(line); l != "" && !strings.HasPrefix(l, "#") {
				for _, t := range current {
					recipes[t] = append(recipes[t], l)
				}
			}
			continue
		}
		if strings.TrimSpace(line) == "" || strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		if m := makeVarDefRe.FindStringSubmatch(line); m != nil {
			vars[m[1]] = append(vars[m[1]], m[2])
			current = nil
			continue
		}
		if m := makeRuleRe.FindStringSubmatch(line); m != nil {
			current = strings.Fields(m[1])
			deps, _, _ := strings.Cut(m[2], "#")
			deps, _, _ = strings.Cut(deps, ";")
			for _, t := range current {
				prereqs[t] = append(prereqs[t], strings.Fields(strings.ReplaceAll(deps, "|", " "))...)
			}
			continue
		}
		current = nil
	}
	expand := func(s string) string {
		for range 16 {
			next := makeVarRefRe.ReplaceAllStringFunc(s, func(ref string) string {
				return strings.Join(vars[makeVarRefRe.FindStringSubmatch(ref)[1]], " ")
			})
			if next == s {
				break
			}
			s = next
		}
		return s
	}

	run := map[string]bool{}
	seenTarget := map[string]bool{}
	seenMacro := map[string]bool{}
	var visitLines func(lines []string)
	var visit func(target string)
	visitLines = func(lines []string) {
		for _, l := range lines {
			l = strings.NewReplacer("$(MAKE)", "make", "${MAKE}", "make").Replace(l)
			for _, c := range makeCallRe.FindAllStringSubmatch(l, -1) {
				if !seenMacro[c[1]] {
					seenMacro[c[1]] = true
					visitLines(macros[c[1]])
				}
			}
			l = expand(l)
			for _, c := range subMakeRe.FindAllStringSubmatch(l, -1) {
				for _, t := range strings.Fields(c[1]) {
					visit(t)
				}
			}
			for _, tags := range goInvocationTags(l) {
				for _, tag := range strings.FieldsFunc(tags, func(c rune) bool { return c == ' ' || c == ',' }) {
					run[tag] = true
				}
			}
		}
	}
	visit = func(target string) {
		if seenTarget[target] {
			return
		}
		seenTarget[target] = true
		for _, p := range prereqs[target] {
			for _, d := range strings.Fields(expand(p)) {
				visit(d)
			}
		}
		visitLines(recipes[target])
	}
	for _, r := range roots {
		visit(r)
	}
	return run, nil
}

var (
	makeRuleRe   = regexp.MustCompile(`^([^\s:=#][^:=#]*?)\s*::?(?:\s+(.*)|$)`)
	makeCallRe   = regexp.MustCompile(`\$[({]call\s+([A-Za-z_][A-Za-z0-9_-]*)`)
	subMakeRe    = regexp.MustCompile(`(?:^|[\s;&|(@])make((?:\s+[A-Za-z][A-Za-z0-9_.-]*)+)`)
	goCommandRe  = regexp.MustCompile(`(?:^|\s)(?:\S*/)?go\s+(?:test|build|vet|run|list|install)\s`)
	shellSepRe   = regexp.MustCompile(`;|&&|\|\||\||\$\(|\(|\x60`)
	workflowMake = regexp.MustCompile(`(?:^|[\s;&|("'])make((?:\s+[A-Za-z][A-Za-z0-9_.-]*)+)`)
)

// goInvocationTags returns the -tags values a recipe line passes to a Go
// command. A -tags counts when the shell segment it sits in (cut at ;, &&,
// ||, |, a subshell or a backquote) runs a go command and does not start
// with echo or printf.
func goInvocationTags(line string) []string {
	var out []string
	for _, idx := range tagsArgRe.FindAllStringSubmatchIndex(line, -1) {
		seg := line[:idx[0]]
		if cuts := shellSepRe.FindAllStringIndex(seg, -1); len(cuts) > 0 {
			seg = seg[cuts[len(cuts)-1][1]:]
		}
		first := strings.TrimLeft(strings.TrimSpace(seg), "@-+")
		if strings.HasPrefix(first, "echo") || strings.HasPrefix(first, "printf") || !goCommandRe.MatchString(seg+" ") {
			continue
		}
		var tags string
		for k := 2; k < 8; k += 2 {
			if idx[k] >= 0 {
				tags += line[idx[k]:idx[k+1]]
			}
		}
		out = append(out, tags)
	}
	return out
}

// workflowRunKey matches a step's run key: the indentation up to the key
// (with a list item's "- "), and the value on the key's line.
var workflowRunKey = regexp.MustCompile(`^(\s*(?:-\s+)?)run:(?:\s+(.*))?$`)

// workflowRunLines returns the shell a workflow's steps execute: the value
// of an inline run: key, or the lines of a run: | or run: > block (those
// indented deeper than the key), less shell comment lines. A step's name,
// a with: input or any other key is not executed and is not returned
// (#1516).
func workflowRunLines(body string) []string {
	var out []string
	block := -1 // the run key's column while inside its block scalar
	for _, line := range strings.Split(body, "\n") {
		trimmed := strings.TrimSpace(line)
		if block >= 0 {
			if trimmed == "" {
				continue
			}
			if len(line)-len(strings.TrimLeft(line, " ")) > block {
				if !strings.HasPrefix(trimmed, "#") {
					out = append(out, line)
				}
				continue
			}
			block = -1
		}
		m := workflowRunKey.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		value := strings.TrimSpace(m[2])
		if value == "" || strings.HasPrefix(value, "|") || strings.HasPrefix(value, ">") {
			block = len(m[1])
			continue
		}
		out = append(out, value)
	}
	return out
}

// workflowMakeTargets returns every target a workflow under root's
// .github/workflows runs with make, outside comment lines, sorted.
func workflowMakeTargets(root string) ([]string, error) {
	files, err := filepath.Glob(filepath.Join(root, ".github", "workflows", "*.y*ml"))
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			return nil, err
		}
		for _, line := range workflowRunLines(string(raw)) {
			for _, m := range workflowMake.FindAllStringSubmatch(line, -1) {
				for _, t := range strings.Fields(m[1]) {
					seen[t] = true
				}
			}
		}
	}
	targets := make([]string, 0, len(seen))
	for t := range seen {
		targets = append(targets, t)
	}
	slices.Sort(targets)
	return targets, nil
}

// untargetedBuildTags names every quicraft_* tag under root that no recipe
// in root's Makefile a workflow reaches runs, sorted, with a file carrying it.
func untargetedBuildTags(root string) ([]string, error) {
	tags, err := treeBuildTags(root)
	if err != nil {
		return nil, err
	}
	roots, err := workflowMakeTargets(root)
	if err != nil {
		return nil, err
	}
	run, err := makefileRunTags(filepath.Join(root, "Makefile"), roots)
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
// tree has no Makefile recipe that runs it and that a workflow reaches: a
// tagged test no such target runs is a test CI never runs (#1465).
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
		write("test/performance/y/p_test.go", "//go:build quicraft_perfonly\n\npackage y\n")
		write("pkg/testdata/c.go", "//go:build quicraft_fixtureonly\n\npackage testdata\n")
		write(".github/workflows/ci.yml", "jobs:\n  t:\n    steps:\n      - run: make test ci-new\n")
		write("Makefile", "GO ?= go\n\n.PHONY: test\ntest:\n\t$(GO) test -tags=quicraft_other ./...\n")

		got, err := untargetedBuildTags(root)
		if err != nil {
			t.Fatal(err)
		}
		// The nested modules are scanned like the root module.
		want := []string{
			"quicraft_contribonly (contrib/x/b_test.go)",
			"quicraft_newtag (pkg/a_test.go)",
			"quicraft_perfonly (test/performance/y/p_test.go)",
		}
		if !slices.Equal(got, want) {
			t.Fatalf("untargeted tags = %q, want %q", got, want)
		}
		for _, rel := range []string{"contrib/x/b_test.go", "test/performance/y/p_test.go"} {
			if err := os.Remove(filepath.Join(root, filepath.FromSlash(rel))); err != nil {
				t.Fatal(err)
			}
		}

		write("Makefile", "GO ?= go\nNEW_TAGS := -tags=quicraft_newtag\nGONEW := $(GO) test $(NEW_TAGS)\n\n.PHONY: ci-new\nci-new:\n\t$(GONEW) \\\n\t\t./pkg/...\n")
		if got, err := untargetedBuildTags(root); err != nil || len(got) != 0 {
			t.Fatalf("with a target through a variable, untargeted tags = %q (err %v), want none", got, err)
		}
		write("Makefile", "ci-new:\n\tgo test -race -tags='integration quicraft_newtag' ./pkg/...\n")
		if got, err := untargetedBuildTags(root); err != nil || len(got) != 0 {
			t.Fatalf("with a literal target, untargeted tags = %q (err %v), want none", got, err)
		}
		write("Makefile", "ci-new: ci-dep\nci-dep:\n\t$(MAKE) ci-sub\nci-sub:\n\t$(call run,./pkg/...)\ndefine run\n\tgo vet -tags=quicraft_newtag $(1)\nendef\n")
		if got, err := untargetedBuildTags(root); err != nil || len(got) != 0 {
			t.Fatalf("with a target reached through a prerequisite, $(MAKE) and $(call), untargeted tags = %q (err %v), want none", got, err)
		}
	})

	// A -tags only in a recipe no workflow reaches, or only in an echo or
	// printf of a reached one, runs nothing: the gate refuses the tag.
	t.Run("FixtureTagOnlyUncalledOrInformational", func(t *testing.T) {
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
		write("pkg/a_test.go", "//go:build quicraft_uncalled\n\npackage pkg\n")
		write("pkg/b_test.go", "//go:build quicraft_echoed\n\npackage pkg\n")
		write("pkg/c_test.go", "//go:build quicraft_commented\n\npackage pkg\n")
		write(".github/workflows/ci.yml", "jobs:\n  t:\n    steps:\n      # - run: make local-only\n      - run: make ci help\n"+
			"      - name: make local-only\n        run: |\n          # make local-only\n          echo done\n"+
			"      - uses: some/action@v1\n        with:\n          args: make local-only\n")
		write("Makefile", "GO ?= go\n\n"+
			"ci:\n\t$(GO) test ./...\n\t@echo \"next: go test -tags=quicraft_echoed ./pkg/\"\n"+
			"help:\n\t@printf '%s\\n' \"local-only  go test -tags=quicraft_uncalled\"\n"+
			"local-only:\n\t$(GO) test -tags=quicraft_uncalled,quicraft_commented ./pkg/\n")

		got, err := untargetedBuildTags(root)
		if err != nil {
			t.Fatal(err)
		}
		// local-only is named in a comment, a step's name, a run block's
		// shell comment and an action input: none runs it.
		want := []string{"quicraft_commented (pkg/c_test.go)", "quicraft_echoed (pkg/b_test.go)", "quicraft_uncalled (pkg/a_test.go)"}
		if !slices.Equal(got, want) {
			t.Fatalf("untargeted tags = %q, want %q", got, want)
		}

		write(".github/workflows/ci.yml", "jobs:\n  t:\n    steps:\n      - name: tests\n        run: |\n          set -e\n          scripts/in-image.sh \"$IMG\" make ci local-only\n")
		got, err = untargetedBuildTags(root)
		if err != nil {
			t.Fatal(err)
		}
		if want := []string{"quicraft_echoed (pkg/b_test.go)"}; !slices.Equal(got, want) {
			t.Fatalf("with local-only reached, untargeted tags = %q, want %q", got, want)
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
		// git diff -z hands this over unquoted; --name-only without -z
		// would print "pkg/proto/na\303\257ve.go" in quotes and miss.
		"pkg/proto/naïve.go",
		"pkg/wireswitch.go",
		"pkg/wireswitch_test.go",
		"pkg/wireswitch_nextwire_test.go",
		"pkg/internal/raft/raft.go",
		// The switch's inputs: peer advertisements and the window/retries.
		"pkg/messagehandler.go",
		"pkg/host.go",
	}
	nextwireOutsideFiles = []string{"pkg/hostx.go", "pkg/host_test.go", "docs/SPEC.md", "pkg/wireswitchx.go", "pkg/logdb/x.go", "README.md"}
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
	for _, want := range []string{"-tags=quicraft_nextwire", "./pkg/", "-run '^TestNextWire_'", "-race",
		"-list='^TestNextWire_'", "for t in $(NEXTWIRE_TESTS)", "does not discover", "--- PASS: $$t"} {
		if !strings.Contains(target[1], want) {
			t.Errorf("ci-nextwire's recipe lacks %q", want)
		}
	}
	// Both required tests are named, and each exists in the tagged file.
	tests := regexp.MustCompile(`(?m)^NEXTWIRE_TESTS := ((?:.*\\\n)*.*)$`).FindStringSubmatch(string(mk))
	if tests == nil {
		t.Fatalf("Makefile sets no NEXTWIRE_TESTS")
	}
	src, err := os.ReadFile(filepath.Join(repoRoot, "pkg", "wireswitch_nextwire_test.go"))
	if err != nil {
		t.Fatal(err)
	}
	named := strings.Fields(strings.ReplaceAll(tests[1], "\\", " "))
	for _, want := range []string{
		"TestNextWire_RollingUpgradeSwitchesOnlyOnceEveryReplicaRunsIt",
		"TestNextWire_RollingUpgradeWithFsyncAndWritesDuringRestarts",
	} {
		if !slices.Contains(named, want) {
			t.Errorf("NEXTWIRE_TESTS %q lacks %s", named, want)
		}
	}
	for _, name := range named {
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
		`git diff -z --name-only --no-renames "$BASE...$HEAD" > "$nw_files"`,
		`grep -qzE "$NEXTWIRE_PATTERN" "$nw_files" || nw_rc=$?`,
		`if [ "$nw_rc" -eq 1 ]; then nextwire=false; fi`,
		`echo "nextwire=$nextwire"`,
		"nextwire: ${{ steps.diff.outputs.nextwire }}",
		"NEXTWIRE_SEL: ${{ needs.preflight.outputs.nextwire != 'false' }}",
		`[ "${NEXTWIRE_SEL}" != true ]`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("%s lacks %q", ciWorkflowPath, want)
		}
	}
	// A quoted name or a failed scan must not turn the selection off.
	if bad := `grep -qE "$NEXTWIRE_PATTERN" || nextwire=false`; strings.Contains(body, bad) {
		t.Errorf("%s turns nextwire off on any grep failure: %q", ciWorkflowPath, bad)
	}
	// The scan reads the file itself: in a pipeline grep's status alone is
	// reported, so a failed producer would look like "no match".
	if bad := `| grep -qE "$NEXTWIRE_PATTERN"`; strings.Contains(body, bad) {
		t.Errorf("%s scans the diff names through a pipeline: %q", ciWorkflowPath, bad)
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
			t.Errorf("release-gates.yml's nextwire job lacks %q", want)
		}
	}
	needs := regexp.MustCompile(`(?m)^  build-test:\n(?:(?:    |\n).*\n)*?    needs: \[([^\]]*)\]`).FindStringSubmatch(rbody)
	if needs == nil {
		t.Fatalf("%s's build-test job has no needs list", releaseWorkflowFile)
	}
	if !slices.Contains(strings.Split(strings.ReplaceAll(needs[1], " ", ""), ","), "nextwire") {
		t.Errorf("release-gates.yml's build-test job does not need nextwire: [%s]", needs[1])
	}
}

// TestNextWireScanStatus runs ci.yml's scan, grep -qzE on the NUL-delimited
// name file, and checks the status the selection reads: 0 on a match, 1 only
// when the whole file was read and nothing matched, and another status (the
// suite stays on) when the file cannot be read (#1516).
func TestNextWireScanStatus(t *testing.T) {
	if _, err := exec.LookPath("grep"); err != nil {
		t.Skip("grep not on PATH")
	}
	raw, err := os.ReadFile(ciWorkflowPath)
	if err != nil {
		t.Fatalf("read %s: %v", ciWorkflowPath, err)
	}
	m := regexp.MustCompile(`(?m)^  NEXTWIRE_PATTERN: '([^']+)'`).FindStringSubmatch(string(raw))
	if m == nil {
		t.Fatalf("%s sets no top-level NEXTWIRE_PATTERN", ciWorkflowPath)
	}
	status := func(path string) int {
		err := exec.CommandContext(t.Context(), "grep", "-qzE", m[1], path).Run()
		var ee *exec.ExitError
		switch {
		case err == nil:
			return 0
		case errors.As(err, &ee):
			return ee.ExitCode()
		default:
			t.Fatalf("grep: %v", err)
			return -1
		}
	}
	write := func(names ...string) string {
		p := filepath.Join(t.TempDir(), "names")
		if err := os.WriteFile(p, []byte(strings.Join(names, "\x00")+"\x00"), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	if got := status(write(nextwireOutsideFiles...)); got != 1 {
		t.Errorf("scan of names all outside the scope: status %d, want 1", got)
	}
	for _, f := range nextwireScopeFiles {
		if got := status(write(append(slices.Clone(nextwireOutsideFiles), f)...)); got != 0 {
			t.Errorf("scan with %s among the names: status %d, want 0", f, got)
		}
	}
	if got := status(filepath.Join(t.TempDir(), "missing")); got == 1 || got == 0 {
		t.Errorf("scan of an unreadable name file: status %d, want neither 0 nor 1", got)
	}
}
