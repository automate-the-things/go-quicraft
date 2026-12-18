// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

//go:build ignore

// disk-compat-tests.go <package-dir> <kept-file-name>
//
// Helper of scripts/check-disk-format.sh, run with go run. It prints, one per
// line, the full name (as go test -v reports it) of every test in
// <package-dir>'s _test.go files that can be the compatibility test of a kept
// fixture: a func TestXxx, or a subtest it starts with t.Run and a string
// literal name ("TestXxx/old_layout"), whose own statements (outside any
// function literal) hold <kept-file-name> inside a string literal (a comment
// does not count) and call a function or method the package declares in a
// non-test file (the production reader the kept bytes are fed through), and
// that starts no subtest of its own. A test that starts subtests passes when
// they skip, so only a leaf can prove the decode ran: the kept bytes fed
// through a table into subtests with computed names are found by no test.
// The gate then runs exactly those tests and requires each one's own PASS
// line, so a test's full name must identify it. Every name is compared in the
// one form go test -v reports and the gate matches, the full '/'-joined name,
// so a subtest named "B/C" and a subtest "C" nested under "B" are the same
// name. A decoding test is refused when another test can take its full name
// or the full name of a test above it first (a repeated name at any depth, a
// test in a loop or function literal, or a subtest with a computed name or
// body above or beside it, or a call to a helper of the package that can
// start a subtest anywhere in the test), or when its literal name, or a '/'-separated part
// of it, ends like the "#NN" suffix go test gives a repeated name (a parent's
// generated suffix sits in the middle of a reported name). That the test checks the decoded
// result is the test's own assertion, which a passing run proves it made.
// Exit status 2 means the package could not be parsed or a decoding
// subtest's name is ambiguous.
package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode"
)

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: go run disk-compat-tests.go <package-dir> <kept-file-name>")
		os.Exit(2)
	}
	dir, kept := os.Args[1], os.Args[2]
	names, err := compatTests(dir, kept)
	if err != nil {
		fmt.Fprintln(os.Stderr, "disk-compat-tests:", err)
		os.Exit(2)
	}
	for _, n := range names {
		fmt.Println(n)
	}
}

func compatTests(dir, kept string) ([]string, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		return nil, err
	}
	fset := token.NewFileSet()
	production := map[string]bool{}
	var tests, all []*ast.File
	for _, p := range paths {
		f, err := parser.ParseFile(fset, p, nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		all = append(all, f)
		if strings.HasSuffix(p, "_test.go") {
			tests = append(tests, f)
			continue
		}
		for _, d := range f.Decls {
			if fn, ok := d.(*ast.FuncDecl); ok {
				production[fn.Name.Name] = true
			}
		}
	}
	starters := subtestStarters(all)
	var names []string
	for _, f := range tests {
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || fn.Body == nil || !isTestName(fn.Name.Name) {
				continue
			}
			found, err := decodingTests(fn.Name.Name, nil, fn.Body, kept, production)
			if err != nil {
				return nil, err
			}
			if len(found) > 0 {
				counts, open := reportedNames(fn.Name.Name, fn.Body, starters, testingTNames(fn))
				for _, d := range found {
					if why := ambiguousName(d.chain, counts, open); why != "" {
						return nil, fmt.Errorf("%s, which reads %s, %s: go test may report another test under that name", d.full(), kept, why)
					}
				}
			}
			for _, d := range found {
				names = append(names, d.full())
			}
		}
	}
	sort.Strings(names)
	return names, nil
}

// isTestName reports whether name is a go test function name: Test followed
// by nothing or by a character that is not a lower-case letter.
func isTestName(name string) bool {
	rest, ok := strings.CutPrefix(name, "Test")
	if !ok {
		return false
	}
	return rest == "" || !(rest[0] >= 'a' && rest[0] <= 'z')
}

// decodingTests returns name, with above (the full names of the tests that
// start it, outermost first) as its chain, when body, the body of the test or subtest
// name, is a leaf that decodes kept itself (see the file comment), and the
// decoding tests of every subtest body starts with a string literal name. It
// fails when a '/'-separated part of such a subtest's own name ends like a
// "#NN" suffix: "old#01/layout" is the name go test gives the child
// "layout" of a repeated "old".
// decodingTest is a test found to decode the kept bytes: chain holds the full
// names of the tests that start it, outermost first, then its own.
type decodingTest struct {
	chain []string
}

// full returns the full name go test reports the decoding test under.
func (d decodingTest) full() string { return d.chain[len(d.chain)-1] }

func decodingTests(name string, above []string, body *ast.BlockStmt, kept string, production map[string]bool) ([]decodingTest, error) {
	chain := append(slices.Clip(above), name)
	var names []decodingTest
	var walkErr error
	namesKept, callsProduction, startsSubtest := false, false, false
	ast.Inspect(body, func(n ast.Node) bool {
		if walkErr != nil {
			return false
		}
		switch n := n.(type) {
		case *ast.FuncLit:
			return false
		case *ast.BasicLit:
			if n.Kind == token.STRING {
				if s, err := strconv.Unquote(n.Value); err == nil && strings.Contains(s, kept) {
					namesKept = true
				}
			}
		case *ast.CallExpr:
			if isRunCall(n) {
				startsSubtest = true
				sub, okName := literalName(n.Args[0])
				fn, okFn := n.Args[1].(*ast.FuncLit)
				if okName && okFn {
					full := name + "/" + subtestName(sub)
					found, err := decodingTests(full, chain, fn.Body, kept, production)
					if err != nil {
						walkErr = err
						return false
					}
					if len(found) > 0 && slices.ContainsFunc(strings.Split(subtestName(sub), "/"), suffixed) {
						walkErr = fmt.Errorf("%s, which reads %s, has a name part ending like the #NN suffix go test gives a repeated name: go test may report another subtest under that name", full, kept)
						return false
					}
					names = append(names, found...)
				}
			}
			callsProduction = callsProduction || production[calleeName(n)]
		}
		return true
	})
	if walkErr != nil {
		return nil, walkErr
	}
	if namesKept && callsProduction && !startsSubtest {
		names = append(names, decodingTest{chain: chain})
	}
	return names, nil
}

// literalName returns the value of arg when it is a string literal.
// isRunCall reports whether call has the shape of t.Run(name, f).
func isRunCall(call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	return ok && sel.Sel.Name == "Run" && len(call.Args) == 2
}

func literalName(arg ast.Expr) (string, bool) {
	lit, ok := arg.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	s, err := strconv.Unquote(lit.Value)
	return s, err == nil
}

// reportedNames counts, by the full name package testing reports, every
// subtest the test name starts anywhere in body, at every depth. The full
// name is the one form every name is compared in: the parent's full name, a
// '/', and the subtest's name rewritten as testing reports it, so a name that
// holds a '/' ("B/C") and a subtest nested under another ("B", then "C") count
// as the same name, the one go test -v prints and the gate matches. A call
// inside a loop or a function literal can run more than once, so it counts
// twice. open lists the full names of the tests that start a subtest whose
// name is not a string literal, or whose body is not a function literal: any
// name under those can be reported at run time. A call to a helper that can
// start a subtest (see subtestStarters) is followed no further: the helper may
// be handed the t of the test or of any test above the call, so it opens the
// whole test name, and every subtest of it is then refused as ambiguous. A
// call that is handed a *testing.T (a name in tNames) opens it the same way
// when its function is not declared in the package: a local closure, a field,
// a helper of another package or a call the name of which cannot be read may
// start a subtest under whatever test it is handed.
func reportedNames(name string, body *ast.BlockStmt, starters map[string]bool, tNames map[string]bool) (counts map[string]int, open []string) {
	counts = map[string]int{name: 1}
	var visit func(parent string, root ast.Node, repeated bool)
	visit = func(parent string, root ast.Node, repeated bool) {
		ast.Inspect(root, func(n ast.Node) bool {
			if n == nil || n == root {
				return true
			}
			switch n := n.(type) {
			case *ast.ForStmt, *ast.RangeStmt, *ast.FuncLit:
				visit(parent, n, true)
				return false
			case *ast.CallExpr:
				if !isRunCall(n) {
					starts, declared := starters[calleeName(n)]
					if starts || (!declared && handsT(n, tNames)) {
						open = append(open, name)
					}
					return true
				}
				visit(parent, n.Fun, repeated)
				visit(parent, n.Args[0], repeated)
				fn, isBody := n.Args[1].(*ast.FuncLit)
				if !isBody {
					visit(parent, n.Args[1], repeated)
				}
				sub, ok := literalName(n.Args[0])
				if !ok {
					open = append(open, parent)
					return false
				}
				full := parent + "/" + subtestName(sub)
				if repeated {
					counts[full] += 2
				} else {
					counts[full]++
				}
				if isBody {
					visit(full, fn.Body, repeated)
				} else {
					open = append(open, full)
				}
				return false
			}
			return true
		})
	}
	visit(name, body, false)
	return counts, open
}

// ambiguousName says why the decoding test whose chain (the full names of
// the tests that start it and its own, outermost first) is chain may not be
// reported under its full name, or "" when it is. Package testing gives the
// second test of a full name a "#NN" suffix, so the test is identified only
// when no other test can be reported under its full name or under the full
// name of any test that actually starts it, and no test whose full name is a
// '/'-prefix of its own starts a subtest that can take any name. A '/'-prefix
// of the full name that names no test above it ("old" for a flat subtest
// "old/layout") does not rename it, so repeated tests of that name do not
// make it ambiguous.
func ambiguousName(chain []string, counts map[string]int, open []string) string {
	for _, n := range chain {
		if counts[n] > 1 {
			return fmt.Sprintf("shares the reported name %s with another test (a '/' in a subtest name nests it), or starts in a loop or function literal", n)
		}
	}
	full := chain[len(chain)-1]
	for _, p := range open {
		if strings.HasPrefix(full, p+"/") {
			return fmt.Sprintf("has a subtest of %s with a computed name or body, or started by a helper, above or beside it", p)
		}
	}
	return ""
}

// suffixed reports whether name ends in '#' and one or more digits.
func suffixed(name string) bool {
	i := strings.LastIndexByte(name, '#')
	if i < 0 || i == len(name)-1 {
		return false
	}
	for _, r := range name[i+1:] {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// calleeName returns the name a call's function is declared under: the
// identifier of f(...) or the selected name of x.f(...), or "".
func calleeName(call *ast.CallExpr) string {
	switch fun := call.Fun.(type) {
	case *ast.Ident:
		return fun.Name
	case *ast.SelectorExpr:
		return fun.Sel.Name
	}
	return ""
}

// subtestStarters maps the names of the package's functions, methods and
// package-level variables to whether they can start a subtest: their body,
// function literals included, holds a t.Run call or a call to another of them.
// A name declared in the package that starts none maps to false, so a name
// missing from the map is not declared in the package.
// Names are matched alone, without a receiver or package, so a name shared by
// a starter and another function counts as a starter: the gate refuses a test
// it cannot prove identified rather than credit a sibling's PASS.
func subtestStarters(files []*ast.File) map[string]bool {
	bodies := map[string][]ast.Node{}
	for _, f := range files {
		for _, d := range f.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				if d.Body != nil {
					bodies[d.Name.Name] = append(bodies[d.Name.Name], d.Body)
				}
			case *ast.GenDecl:
				for _, sp := range d.Specs {
					vs, ok := sp.(*ast.ValueSpec)
					if !ok {
						continue
					}
					for i, n := range vs.Names {
						if i < len(vs.Values) {
							bodies[n.Name] = append(bodies[n.Name], vs.Values[i])
						}
					}
				}
			}
		}
	}
	starters := map[string]bool{}
	for name := range bodies {
		starters[name] = false
	}
	for changed := true; changed; {
		changed = false
		for name, nodes := range bodies {
			if starters[name] {
				continue
			}
			for _, b := range nodes {
				ast.Inspect(b, func(n ast.Node) bool {
					if call, ok := n.(*ast.CallExpr); ok && (isRunCall(call) || starters[calleeName(call)]) {
						starters[name] = true
					}
					return !starters[name]
				})
			}
			changed = changed || starters[name]
		}
	}
	return starters
}

// testingTNames returns the names fn and the function literals in it give a
// *testing.T or testing.TB parameter. Names are not scoped: a name bound to a
// *testing.T anywhere in fn counts everywhere in it, which can only open more
// test names.
func testingTNames(fn *ast.FuncDecl) map[string]bool {
	names := map[string]bool{}
	ast.Inspect(fn, func(n ast.Node) bool {
		ft, ok := n.(*ast.FuncType)
		if !ok || ft.Params == nil {
			return true
		}
		for _, field := range ft.Params.List {
			if !isTestingT(field.Type) {
				continue
			}
			for _, id := range field.Names {
				names[id.Name] = true
			}
		}
		return true
	})
	return names
}

// isTestingT reports whether typ is *testing.T or testing.TB.
func isTestingT(typ ast.Expr) bool {
	if star, ok := typ.(*ast.StarExpr); ok {
		typ = star.X
	}
	sel, ok := typ.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	pkg, ok := sel.X.(*ast.Ident)
	return ok && pkg.Name == "testing" && (sel.Sel.Name == "T" || sel.Sel.Name == "TB")
}

// handsT reports whether call is handed one of the names in tNames as an
// argument.
func handsT(call *ast.CallExpr, tNames map[string]bool) bool {
	for _, arg := range call.Args {
		if id, ok := arg.(*ast.Ident); ok && tNames[id.Name] {
			return true
		}
	}
	return false
}

// subtestName rewrites a t.Run name as package testing reports it: a space
// becomes an underscore and a rune that is not printable is quoted.
func subtestName(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch {
		case unicode.IsSpace(r):
			b.WriteRune('_')
		case !strconv.IsPrint(r):
			q := strconv.QuoteRune(r)
			b.WriteString(q[1 : len(q)-1])
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}
