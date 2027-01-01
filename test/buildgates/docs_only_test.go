// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package buildgates

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// fileReadCalls are the calls whose first argument names a file or glob a
// test reads.
var fileReadCalls = map[string]bool{
	"os.ReadFile":   true,
	"os.Open":       true,
	"filepath.Glob": true,
}

// TestDocsTestedPatternCoversTestReadTargets pins DOCS_TESTED_PATTERN (#1250)
// against the files the repository's tests read: every os.ReadFile, os.Open
// or filepath.Glob target in a _test.go that testReadTargets can evaluate and
// that resolves, from the test's package directory, to a repository file in the
// docs-only class (docsOnlyClass) must also match DOCS_TESTED_PATTERN.
// Otherwise a change of only that file is classed docs-only, skips the unit job that reads
// it, and main goes red after the merge. Removing an alternative from the
// pattern (docs/observability/, say) makes this test name the test file and
// the target it reads.
func TestDocsTestedPatternCoversTestReadTargets(t *testing.T) {
	t.Parallel()
	wfEnv, _ := docsOnlyStep(t)
	for _, k := range []string{"DOCS_ONLY_PATTERN", "DOCS_ONLY_EXCLUDE", "DOCS_PUSH_PATTERN", "DOCS_TESTED_PATTERN"} {
		if wfEnv[k] == "" {
			t.Fatalf("%s: %s must be set in env", ciWorkflowPath, k)
		}
	}
	docsOnly := docsOnlyClass(wfEnv)
	tested := regexp.MustCompile(wfEnv["DOCS_TESTED_PATTERN"])

	targets := testReadTargets(t)
	for _, miss := range uncoveredDocReads(targets, docsOnly, tested) {
		t.Errorf("%s, which ci.yml classes as docs but DOCS_TESTED_PATTERN %q does not list", miss, tested.String())
	}
	var docs []string
	for target := range targets {
		if docsOnly(target) {
			docs = append(docs, target)
		}
	}
	sort.Strings(docs)

	// Every alternative of the pattern is needed: without it some test's
	// read target is uncovered. This is the failure the check gives when a
	// listed path is dropped from ci.yml.
	alts := strings.Split(strings.TrimSuffix(strings.TrimPrefix(tested.String(), "("), ")"), "|")
	for i, alt := range alts {
		rest := append(append([]string{}, alts[:i]...), alts[i+1:]...)
		without := regexp.MustCompile("(" + strings.Join(rest, "|") + ")")
		if len(uncoveredDocReads(targets, docsOnly, without)) == 0 {
			t.Errorf("DOCS_TESTED_PATTERN alternative %q covers no test read target; drop it or the check is blind", alt)
		}
	}

	// The scanner must still see the reads that motivated #1250; if it goes
	// blind (a refactor to a helper it cannot evaluate), this fails instead
	// of passing vacuously.
	for _, want := range []string{
		"contrib/dragonboat/README.md",
		"docs/multi-group-host/api.md",
		"docs/observability/engineering.md",
	} {
		if _, ok := targets[want]; !ok {
			t.Errorf("scanner found no test reading %s (docs targets found: %v)", want, docs)
		}
	}
}

// docsOnlyClass reports whether ci.yml classes a file as documentation on
// either event: on a pull request when DOCS_ONLY_PATTERN matches it and
// DOCS_ONLY_EXCLUDE does not, on a push to main when DOCS_PUSH_PATTERN does.
func docsOnlyClass(wfEnv map[string]string) func(string) bool {
	only := regexp.MustCompile(wfEnv["DOCS_ONLY_PATTERN"])
	exclude := regexp.MustCompile(wfEnv["DOCS_ONLY_EXCLUDE"])
	push := regexp.MustCompile(wfEnv["DOCS_PUSH_PATTERN"])
	return func(file string) bool {
		return only.MatchString(file) && !exclude.MatchString(file) || push.MatchString(file)
	}
}

// uncoveredDocReads lists, sorted, each read target in the docs-only class
// that tested does not match, with the test files reading it.
func uncoveredDocReads(targets map[string][]string, docsOnly func(string) bool, tested *regexp.Regexp) []string {
	var out []string
	for target, readers := range targets {
		if docsOnly(target) && !tested.MatchString(target) {
			out = append(out, strings.Join(readers, ", ")+" reads "+target)
		}
	}
	sort.Strings(out)
	return out
}

// testReadTargets maps each repository-relative file a _test.go reads, by a
// call in fileReadCalls with an argument it can evaluate, to the test files
// that read it. Targets outside the repository (temporary directories) and
// arguments it cannot evaluate are left out.
func testReadTargets(t *testing.T) map[string][]string {
	t.Helper()
	root, err := filepath.Abs(repoRoot)
	if err != nil {
		t.Fatal(err)
	}
	dirs := map[string][]string{}
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", "vendor", "testdata", "node_modules":
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(path, ".go") {
			dirs[filepath.Dir(path)] = append(dirs[filepath.Dir(path)], path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}

	targets := map[string][]string{}
	for dir, files := range dirs {
		fset := token.NewFileSet()
		consts := map[string]string{}
		var tests []*ast.File
		var testNames []string
		for _, path := range files {
			f, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
			if err != nil {
				continue // a file that does not parse fails its own build
			}
			collectStringConsts(f, consts)
			if strings.HasSuffix(path, "_test.go") {
				tests = append(tests, f)
				rel, _ := filepath.Rel(root, path)
				testNames = append(testNames, filepath.ToSlash(rel))
			}
		}
		for i, f := range tests {
			ast.Inspect(f, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok || len(call.Args) == 0 || !fileReadCalls[selectorName(call.Fun)] {
					return true
				}
				arg, ok := evalString(call.Args[0], consts)
				if !ok {
					return true
				}
				for _, p := range resolveTarget(root, dir, arg, selectorName(call.Fun) == "filepath.Glob") {
					targets[p] = appendOnce(targets[p], testNames[i])
				}
				return true
			})
		}
	}
	return targets
}

// resolveTarget turns a path a test in dir reads into repository-relative
// slash paths: the file itself, or a glob's matches. Paths outside root are
// dropped.
func resolveTarget(root, dir, arg string, glob bool) []string {
	abs := arg
	if !filepath.IsAbs(abs) {
		abs = filepath.Join(dir, arg)
	}
	paths := []string{abs}
	if glob {
		paths, _ = filepath.Glob(abs)
	}
	var out []string
	for _, p := range paths {
		rel, err := filepath.Rel(root, p)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			continue
		}
		out = append(out, filepath.ToSlash(rel))
	}
	return out
}

// collectStringConsts records the file's top-level string constants.
func collectStringConsts(f *ast.File, consts map[string]string) {
	for _, decl := range f.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.CONST {
			continue
		}
		for _, spec := range gd.Specs {
			vs := spec.(*ast.ValueSpec)
			for i, name := range vs.Names {
				if i < len(vs.Values) {
					if s, ok := evalString(vs.Values[i], consts); ok {
						consts[name.Name] = s
					}
				}
			}
		}
	}
}

// evalString evaluates a string literal, a known constant, a + concatenation
// or a filepath.Join of those.
func evalString(e ast.Expr, consts map[string]string) (string, bool) {
	switch e := e.(type) {
	case *ast.BasicLit:
		if e.Kind != token.STRING {
			return "", false
		}
		s, err := strconv.Unquote(e.Value)
		return s, err == nil
	case *ast.Ident:
		s, ok := consts[e.Name]
		return s, ok
	case *ast.ParenExpr:
		return evalString(e.X, consts)
	case *ast.BinaryExpr:
		if e.Op != token.ADD {
			return "", false
		}
		x, ok := evalString(e.X, consts)
		if !ok {
			return "", false
		}
		y, ok := evalString(e.Y, consts)
		return x + y, ok
	case *ast.CallExpr:
		if selectorName(e.Fun) != "filepath.Join" || e.Ellipsis.IsValid() {
			return "", false
		}
		parts := make([]string, 0, len(e.Args))
		for _, a := range e.Args {
			s, ok := evalString(a, consts)
			if !ok {
				return "", false
			}
			parts = append(parts, s)
		}
		return filepath.Join(parts...), true
	}
	return "", false
}

// selectorName returns "pkg.Func" for a pkg.Func expression, else "".
func selectorName(e ast.Expr) string {
	sel, ok := e.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	x, ok := sel.X.(*ast.Ident)
	if !ok {
		return ""
	}
	return x.Name + "." + sel.Sel.Name
}

func appendOnce(list []string, s string) []string {
	for _, v := range list {
		if v == s {
			return list
		}
	}
	return append(list, s)
}
