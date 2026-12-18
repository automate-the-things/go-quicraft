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
// that can start no subtest of its own (no Run call, no helper of the package
// that can start one, and no call of another package handed a t but the
// shared fixture loader's). A test that starts subtests passes when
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
	loader := goldenPath()
	var names []string
	for _, f := range tests {
		golden := goldenImports(f, loader)
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || fn.Body == nil || !isTestName(fn.Name.Name) {
				continue
			}
			sc := newTestScope(fn, starters, golden)
			found, err := decodingTests(fn.Name.Name, nil, fn.Body, kept, production, sc)
			if err != nil {
				return nil, err
			}
			if len(found) > 0 {
				counts, open := reportedNames(fn, sc)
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

func decodingTests(name string, above []string, body *ast.BlockStmt, kept string, production map[string]bool, sc testScope) ([]decodingTest, error) {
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
					found, err := decodingTests(full, chain, fn.Body, kept, production, sc)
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
	if namesKept && callsProduction && !startsSubtest && !sc.mayStartSubtest(body) {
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
// subtest the test fn starts anywhere in its body, at every depth. The full
// name is the one form every name is compared in: the parent's full name, a
// '/', and the subtest's name rewritten as testing reports it, so a name that
// holds a '/' ("B/C") and a subtest nested under another ("B", then "C") count
// as the same name, the one go test -v prints and the gate matches. A call
// inside a loop or a function literal can run more than once, so it counts
// twice. open lists the full names of the tests that start a subtest whose
// name is not a string literal, or whose body is not a function literal: any
// name under those can be reported at run time.
//
// The nesting is read from the source, so the test name is opened whenever
// the source may not match the test a subtest runs under:
//   - a Run call whose receiver is not the *testing.T parameter of the body
//     it is written in (an outer t, a field, a call or any other expression),
//     or a Run call in a function literal that binds that name again;
//   - a statement that assigns to a name bound to a *testing.T;
//   - any use of the name of a helper that can start a subtest (see
//     subtestStarters), called or handed on as a value: the helper may be
//     handed the t of the test or of any test above the call;
//   - a call handed a *testing.T whose function is not declared in the
//     package: a local closure, a field, a helper of another package or a call
//     the name of which cannot be read may start a subtest under whatever test
//     it is handed. The project's shared fixture loader, Load and Check of
//     pkg/internal/golden, is the one exception (see fixtureCall).
//
// Every subtest of an opened test name is then refused as ambiguous.
func reportedNames(fn *ast.FuncDecl, sc testScope) (counts map[string]int, open []string) {
	w := &nameWalker{
		testScope: sc,
		name:      fn.Name.Name,
		counts:    map[string]int{fn.Name.Name: 1},
	}
	w.visit(w.name, tParam(fn.Type), fn.Body, false)
	return w.counts, w.open
}

// nameWalker holds the state reportedNames builds while it walks one test.
type nameWalker struct {
	testScope
	name   string
	counts map[string]int
	open   []string
}

// visit walks root, written in the subtest parent, whose Run calls must use
// the receiver recv. repeated says root can run more than once.
func (w *nameWalker) visit(parent, recv string, root ast.Node, repeated bool) {
	ast.Inspect(root, func(n ast.Node) bool {
		if n == nil || n == root {
			return true
		}
		if rebindsT(n, w.tNames) {
			w.open = append(w.open, w.name)
		}
		switch n := n.(type) {
		case *ast.ForStmt, *ast.RangeStmt:
			w.visit(parent, recv, n, true)
			return false
		case *ast.FuncLit:
			w.visit(parent, shadowed(recv, n.Type), n, true)
			return false
		case *ast.CallExpr:
			if isRunCall(n) {
				w.visitRun(parent, recv, n, repeated)
				return false
			}
			if w.handsTOff(n) {
				w.open = append(w.open, w.name)
			}
		case *ast.Ident:
			if w.starters[n.Name] {
				w.open = append(w.open, w.name)
			}
		}
		return true
	})
}

// visitRun counts the subtest call starts in parent and walks its body.
func (w *nameWalker) visitRun(parent, recv string, call *ast.CallExpr, repeated bool) {
	sel := call.Fun.(*ast.SelectorExpr)
	if id, ok := sel.X.(*ast.Ident); !ok || recv == "" || id.Name != recv {
		w.open = append(w.open, w.name)
	}
	w.visit(parent, recv, sel.X, repeated)
	w.visit(parent, recv, call.Args[0], repeated)
	fn, isBody := call.Args[1].(*ast.FuncLit)
	if !isBody {
		w.visit(parent, recv, call.Args[1], repeated)
	}
	sub, ok := literalName(call.Args[0])
	full := parent + "/" + subtestName(sub)
	switch {
	case !ok:
		// Any name under parent can be reported, but the body is still
		// walked: a Run call on the t of a test above it, or a helper it
		// hands a t to, can start a subtest outside parent. A raw NUL never
		// appears in a reported name (subtestName quotes it), so nothing
		// counted under this placeholder can match a decoding test's chain.
		w.open = append(w.open, parent)
		full = parent + "/\x00computed"
	case repeated:
		w.counts[full] += 2
	default:
		w.counts[full]++
	}
	if isBody {
		w.visit(full, tParam(fn.Type), fn.Body, repeated)
	} else {
		w.open = append(w.open, full)
	}
}

// tParam returns the name of the first parameter of ft when it is a named
// *testing.T or testing.TB, or "" when there is none or it is "_".
func tParam(ft *ast.FuncType) string {
	if ft.Params == nil || len(ft.Params.List) == 0 {
		return ""
	}
	first := ft.Params.List[0]
	if !isTestingT(first.Type) || len(first.Names) == 0 || first.Names[0].Name == "_" {
		return ""
	}
	return first.Names[0].Name
}

// shadowed returns recv, or "" when ft binds a parameter of that name, so a
// Run call on it in the function literal is not credited to the enclosing
// subtest.
func shadowed(recv string, ft *ast.FuncType) string {
	if ft.Params == nil {
		return recv
	}
	for _, field := range ft.Params.List {
		for _, id := range field.Names {
			if id.Name == recv {
				return ""
			}
		}
	}
	return recv
}

// rebindsT reports whether n assigns to, or declares again, one of the names
// in tNames: after it the name may hold the t of another test.
func rebindsT(n ast.Node, tNames map[string]bool) bool {
	var targets []ast.Expr
	switch n := n.(type) {
	case *ast.AssignStmt:
		targets = n.Lhs
	case *ast.RangeStmt:
		targets = []ast.Expr{n.Key, n.Value}
	case *ast.ValueSpec:
		for _, id := range n.Names {
			targets = append(targets, id)
		}
	}
	for _, e := range targets {
		if id, ok := e.(*ast.Ident); ok && tNames[id.Name] {
			return true
		}
	}
	return false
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
// function literals included, holds a t.Run call or uses the name of another
// of them, called or as a value (an argument, an assigned value, a table
// element or a method value), since a function handed a starter may call it.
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
				starters[name] = starters[name] || startsSubtest(b, starters)
			}
			changed = changed || starters[name]
		}
	}
	return starters
}

// startsSubtest reports whether b holds a t.Run call or uses the name of a
// function in starters.
func startsSubtest(b ast.Node, starters map[string]bool) bool {
	found := false
	ast.Inspect(b, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.CallExpr:
			found = found || isRunCall(n)
		case *ast.Ident:
			found = found || starters[n.Name]
		}
		return !found
	})
	return found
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

// testScope holds what the walkers of one test need to tell whether a call
// can start a subtest: the package's subtest starters (see subtestStarters),
// the names the test binds a *testing.T to (see testingTNames), and the
// names under which the test's file imports pkg/internal/golden, the test does
// not bind again (see goldenImports).
type testScope struct {
	starters map[string]bool
	tNames   map[string]bool
	golden   map[string]bool
}

// newTestScope returns the testScope of fn, a test of a file that imports
// pkg/internal/golden under the names in golden.
func newTestScope(fn *ast.FuncDecl, starters, golden map[string]bool) testScope {
	bound := boundNames(fn)
	own := map[string]bool{}
	for name := range golden {
		if !bound[name] {
			own[name] = true
		}
	}
	return testScope{starters: starters, tNames: testingTNames(fn), golden: own}
}

// handsTOff reports whether call is handed a *testing.T of the test and its
// function is not declared in the package, so it may start a subtest under
// that test, and is not the shared fixture loader (see fixtureCall).
func (sc testScope) handsTOff(call *ast.CallExpr) bool {
	if _, declared := sc.starters[calleeName(call)]; declared {
		return false
	}
	return handsT(call, sc.tNames) && !fixtureCall(call, sc.golden)
}

// mayStartSubtest reports whether body, function literals included, can start
// a subtest of the test it is the body of in any way reportedNames opens a
// test name for: a Run call, the name of a helper of the package that can
// start a subtest (called or handed on as a value), or a call handed a
// *testing.T whose function is not declared in the package. Such a test is
// not a leaf: it passes when a subtest it starts that decodes the kept bytes
// skips.
func (sc testScope) mayStartSubtest(body ast.Node) bool {
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.CallExpr:
			found = found || isRunCall(n) || sc.handsTOff(n)
		case *ast.Ident:
			found = found || sc.starters[n.Name]
		}
		return !found
	})
	return found
}

// goldenPath returns the import path of the project's shared fixture
// package: the module path the go.mod of the directory the gate runs from
// declares, followed by /pkg/internal/golden. It returns "" when go.mod
// cannot be read or declares no module path, and then no call is exempt.
func goldenPath() string {
	b, err := os.ReadFile("go.mod")
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(b), "\n") {
		f := strings.Fields(line)
		if len(f) < 2 || f[0] != "module" {
			continue
		}
		mod := f[1]
		if strings.HasPrefix(mod, "\"") || strings.HasPrefix(mod, "`") {
			if mod, err = strconv.Unquote(mod); err != nil {
				return ""
			}
		}
		if mod == "" {
			return ""
		}
		return mod + "/pkg/internal/golden"
	}
	return ""
}

// goldenImports returns the names f imports the project's shared fixture
// package under: the import path must equal loader (see goldenPath). A
// package of another path is not exempt, even one whose path ends in
// /pkg/internal/golden. An empty loader gives no name. A blank or dot import
// gives no name.
func goldenImports(f *ast.File, loader string) map[string]bool {
	names := map[string]bool{}
	if loader == "" {
		return names
	}
	for _, im := range f.Imports {
		path, err := strconv.Unquote(im.Path.Value)
		if err != nil || path != loader {
			continue
		}
		name := "golden"
		if im.Name != nil {
			name = im.Name.Name
		}
		if name != "_" && name != "." {
			names[name] = true
		}
	}
	return names
}

// fixtureCall reports whether call is Load or Check of pkg/internal/golden,
// selected on one of the names in golden. Both only read the named fixture
// (Check writes it with -update-golden, which the gate never passes),
// compare it, and fail the test they are handed: neither starts a subtest.
func fixtureCall(call *ast.CallExpr, golden map[string]bool) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	pkg, ok := sel.X.(*ast.Ident)
	return ok && golden[pkg.Name] && (sel.Sel.Name == "Load" || sel.Sel.Name == "Check")
}

// boundNames returns every name fn declares: its receiver, the parameters
// and results of fn and of its function literals, and the names its
// statements declare. A name bound again may no longer be the import.
func boundNames(fn *ast.FuncDecl) map[string]bool {
	names := map[string]bool{}
	fields := func(fl *ast.FieldList) {
		if fl == nil {
			return
		}
		for _, f := range fl.List {
			for _, id := range f.Names {
				names[id.Name] = true
			}
		}
	}
	fields(fn.Recv)
	ast.Inspect(fn, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.FuncType:
			fields(n.Params)
			fields(n.Results)
		case *ast.AssignStmt:
			if n.Tok == token.DEFINE {
				for _, e := range n.Lhs {
					if id, ok := e.(*ast.Ident); ok {
						names[id.Name] = true
					}
				}
			}
		case *ast.RangeStmt:
			if n.Tok == token.DEFINE {
				for _, e := range []ast.Expr{n.Key, n.Value} {
					if id, ok := e.(*ast.Ident); ok {
						names[id.Name] = true
					}
				}
			}
		case *ast.ValueSpec:
			for _, id := range n.Names {
				names[id.Name] = true
			}
		case *ast.TypeSpec:
			names[n.Name.Name] = true
		}
		return true
	})
	return names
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
