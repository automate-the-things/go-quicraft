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
// does not count) and feed what they name to the production reader: a call of
// a function the package declares in a non-test file, or of a method such a
// file declares on the package's own type called on a local value of that
// type, takes as an argument the kept file's name or a local variable
// assigned from it, directly or through other local variables (the bytes
// os.ReadFile or the shared fixture loader returns for it, a path built from
// it; keptReachesReader). A call of another package's function that shares the
// reader's name does not count, nor does a reader fed other bytes. And it is
// a test that can start no subtest of its own (no Run call, no helper of the package
// that can start one, and no call of another package handed a t but the
// shared fixture loader's). A test that starts subtests passes when
// they skip, so only a leaf can prove the decode ran: the kept bytes fed
// through a table into subtests with computed names are found by no test.
// The gate then runs exactly those tests and requires each one's own PASS
// line, so a test's full name must identify it. Every name is compared in the
// one form go test -v reports and the gate matches, the full '/'-joined name,
// so a subtest named "B/C" and a subtest "C" nested under "B" are the same
// name. A decoding test is refused when another test of the package's test
// binary (internal or external test package) can take its full name
// or the full name of a test above it first (a repeated name at any depth, a
// test in a loop or function literal, or a subtest with a computed name or
// body above or beside it, or a call to a helper of the package that can
// start a subtest anywhere in the test), or when its literal name, or a '/'-separated part
// of it, ends like the "#NN" suffix go test gives a repeated name (a parent's
// generated suffix sits in the middle of a reported name). That the test checks the decoded
// result is the test's own assertion, which a passing run proves it made.
// Exit status 2 means the arguments are wrong, the package could not be parsed
// or a decoding test's name is ambiguous.
package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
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
	rd := readers{funcs: map[string]bool{}, methods: map[string]map[string]bool{}}
	var tests []*ast.File
	// A directory holds a package and its external _test package: each is
	// resolved against its own declarations.
	byPkg := map[string][]*ast.File{}
	for _, p := range paths {
		f, err := parser.ParseFile(fset, p, nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		byPkg[f.Name.Name] = append(byPkg[f.Name.Name], f)
		if strings.HasSuffix(p, "_test.go") {
			tests = append(tests, f)
			continue
		}
		for _, d := range f.Decls {
			if fn, ok := d.(*ast.FuncDecl); ok {
				rd.add(fn)
			}
		}
	}
	loader := goldenPath()
	decls := map[string]*pkgDecls{}
	starters := map[string]map[string]bool{}
	for pkg, files := range byPkg {
		decls[pkg] = indexDecls(files)
		starters[pkg] = subtestStarters(files, decls[pkg], loader)
	}
	// The internal and the external test package are compiled into one test
	// binary, and either may declare a test function of the other's name:
	// reported names are counted across every test of the directory, so a
	// test of one package taking a decoding test's name in the other is seen.
	// A file a build constraint leaves out is counted too, which can only
	// refuse more.
	counts := map[string]int{}
	var open []string
	var found []decodingTest
	for _, f := range tests {
		golden, tp := goldenImports(f, loader), testingImports(f)
		pkg := f.Name.Name
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || fn.Body == nil || !isTestName(fn.Name.Name) {
				continue
			}
			sc := newTestScope(fn, starters[pkg], decls[pkg], golden, tp)
			ds, err := decodingTests(fn.Name.Name, nil, fn.Body, kept, rd, sc)
			if err != nil {
				return nil, err
			}
			found = append(found, ds...)
			c, o := reportedNames(fn, sc)
			for n, k := range c {
				counts[n] += k
			}
			open = append(open, o...)
		}
	}
	var names []string
	for _, d := range found {
		if why := ambiguousName(d.chain, counts, open); why != "" {
			return nil, fmt.Errorf("%s, which reads %s, %s: go test may report another test under that name", d.full(), kept, why)
		}
		names = append(names, d.full())
	}
	sort.Strings(names)
	return names, nil
}

// isTestName reports whether name is a go test function name: Test followed
// by nothing or by a rune that is not a lower-case letter ("Testé" is none).
func isTestName(name string) bool {
	rest, ok := strings.CutPrefix(name, "Test")
	if !ok {
		return false
	}
	first, _ := utf8.DecodeRuneInString(rest)
	return rest == "" || !unicode.IsLower(first)
}

// decodingTest is a test found to decode the kept bytes: chain holds the full
// names of the tests that start it, outermost first, then its own.
type decodingTest struct {
	chain []string
}

// full returns the full name go test reports the decoding test under.
func (d decodingTest) full() string { return d.chain[len(d.chain)-1] }

// decodingTests returns name, with above (the full names of the tests that
// start it, outermost first) as its chain, when body, the body of the test or subtest
// name, is a leaf that decodes kept itself (see the file comment), and the
// decoding tests of every subtest body starts with a string literal name and a
// function literal body. It fails when a '/'-separated part of the own name of
// such a subtest that is or starts a decoding test ends like a "#NN" suffix:
// "old#01/layout" is the name go test gives the child
// "layout" of a repeated "old". An empty name passes: only another empty name
// or an explicit "#00" can take its "#00", and ambiguousName refuses both.
func decodingTests(name string, above []string, body *ast.BlockStmt, kept string, rd readers, sc testScope) ([]decodingTest, error) {
	chain := append(slices.Clip(above), name)
	var names []decodingTest
	var walkErr error
	namesKept, startsSubtest := false, false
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
					found, err := decodingTests(full, chain, fn.Body, kept, rd, sc)
					if err != nil {
						walkErr = err
						return false
					}
					// An empty name's own "#00" is no suffix of a repeated name.
					if len(found) > 0 && sub != "" && slices.ContainsFunc(strings.Split(subtestName(sub), "/"), suffixed) {
						walkErr = fmt.Errorf("%s, which reads %s, has a name part ending like the #NN suffix go test gives a repeated name: go test may report another subtest under that name", full, kept)
						return false
					}
					names = append(names, found...)
				}
			}
		}
		return true
	})
	if walkErr != nil {
		return nil, walkErr
	}
	if namesKept && !startsSubtest && keptReachesReader(body, kept, rd, sc) && !sc.mayStartSubtest(body) {
		names = append(names, decodingTest{chain: chain})
	}
	return names, nil
}

// readers holds the package's production readers: the functions and the
// methods, by receiver type, its non-test files declare.
type readers struct {
	funcs   map[string]bool
	methods map[string]map[string]bool
}

// add records fn, a declaration of a non-test file.
func (rd readers) add(fn *ast.FuncDecl) {
	if fn.Recv == nil {
		rd.funcs[fn.Name.Name] = true
		return
	}
	if recv := recvTypeName(fn); recv != "" {
		if rd.methods[recv] == nil {
			rd.methods[recv] = map[string]bool{}
		}
		rd.methods[recv][fn.Name.Name] = true
	}
}

// isReader reports whether call calls a production reader: a function of the
// package the test does not shadow with a local name, or a production method
// called on a local value whose type the test resolves to the package's own
// type. A call through another package's name (pkg.Decode) or on a value of
// unresolved type is not one, whatever the callee's name.
func (rd readers) isReader(call *ast.CallExpr, sc testScope) bool {
	switch fun := call.Fun.(type) {
	case *ast.Ident:
		return rd.funcs[fun.Name] && !sc.bound[fun.Name]
	case *ast.SelectorExpr:
		x, ok := fun.X.(*ast.Ident)
		if !ok {
			return false
		}
		t := strings.TrimPrefix(sc.vars[x.Name], "*")
		return t != "" && rd.methods[t][fun.Sel.Name]
	}
	return false
}

// keptReachesReader reports whether body, outside its function literals,
// feeds kept to a production reader (readers.isReader): an argument of the
// call holds a string literal naming kept, or a local variable that holds
// what was read from it. A variable holds it when it is assigned (=, :=, var,
// const or range) from an expression that holds kept or such a variable,
// through any number of local variables; a field or element assigned so taints
// the variable it belongs to. The flow is by name, not by scope, so it can
// only accept more: the gate then runs the test, and its PASS line proves the
// decode it asserts on ran.
func keptReachesReader(body *ast.BlockStmt, kept string, rd readers, sc testScope) bool {
	held := map[string]bool{}
	var holds func(e ast.Node) bool
	holds = func(e ast.Node) bool {
		found := false
		ast.Inspect(e, func(n ast.Node) bool {
			if found {
				return false
			}
			switch n := n.(type) {
			case *ast.FuncLit:
				return false
			case *ast.SelectorExpr:
				found = holds(n.X)
				return false
			case *ast.BasicLit:
				if n.Kind == token.STRING {
					if s, err := strconv.Unquote(n.Value); err == nil && strings.Contains(s, kept) {
						found = true
					}
				}
			case *ast.Ident:
				found = held[n.Name]
			}
			return !found
		})
		return found
	}
	mark := func(lhs []ast.Expr, rhs []ast.Expr) bool {
		grew := false
		for i, l := range lhs {
			id := rootIdent(l)
			if id == nil || id.Name == "_" || held[id.Name] {
				continue
			}
			src := rhs
			if len(rhs) == len(lhs) {
				src = rhs[i : i+1]
			}
			if slices.ContainsFunc(src, func(e ast.Expr) bool { return holds(e) }) {
				held[id.Name] = true
				grew = true
			}
		}
		return grew
	}
	for grew := true; grew; {
		grew = false
		ast.Inspect(body, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.FuncLit:
				return false
			case *ast.AssignStmt:
				grew = mark(n.Lhs, n.Rhs) || grew
			case *ast.ValueSpec:
				lhs := make([]ast.Expr, len(n.Names))
				for i, id := range n.Names {
					lhs[i] = id
				}
				grew = mark(lhs, n.Values) || grew
			case *ast.RangeStmt:
				var lhs []ast.Expr
				for _, e := range []ast.Expr{n.Key, n.Value} {
					if e != nil {
						lhs = append(lhs, e)
					}
				}
				grew = mark(lhs, []ast.Expr{n.X}) || grew
			}
			return true
		})
	}
	fed := false
	ast.Inspect(body, func(n ast.Node) bool {
		if fed {
			return false
		}
		switch n := n.(type) {
		case *ast.FuncLit:
			return false
		case *ast.CallExpr:
			if rd.isReader(n, sc) && slices.ContainsFunc(n.Args, func(e ast.Expr) bool { return holds(e) }) {
				fed = true
			}
		}
		return !fed
	})
	return fed
}

// isRunCall reports whether call has the shape of t.Run(name, f).
func isRunCall(call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	return ok && sel.Sel.Name == "Run" && len(call.Args) == 2
}

// literalName returns the value of arg when it is a string literal.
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
// name is not a string literal, and of the subtests whose body is not a function
// literal: any name under those can be reported at run time.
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
	w.visit(w.name, tParam(fn.Type, sc.testing), fn.Body, false)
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
		w.visit(full, tParam(fn.Type, w.testing), fn.Body, repeated)
	} else {
		w.open = append(w.open, full)
	}
}

// tParam returns the name of the first parameter of ft when it is a named
// *testing.T or testing.TB, or "" when there is none or it is "_".
func tParam(ft *ast.FuncType, tp testingPkg) string {
	if ft.Params == nil || len(ft.Params.List) == 0 {
		return ""
	}
	first := ft.Params.List[0]
	if !isTestingT(first.Type, tp) || len(first.Names) == 0 || first.Names[0].Name == "_" {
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

// subtestStarters returns the names of the package's functions, methods and
// package-level variables that can start a subtest: their body, function
// literals included, holds a t.Run call, hands a *testing.T to a call it
// cannot resolve to a declaration of the package (see callScope.handsTOff),
// or uses the name of another of them, called or as a value (an argument, an
// assigned value, a table element or a method value), since a function handed
// a starter may call it. A helper that hands its t to another package's
// function, a method of a value of unknown type or a local closure is a
// starter: that call may start a subtest under the t it is handed.
// Names are used alone, without a receiver or package, so a name shared by
// a starter and another function counts as a starter: the gate refuses a test
// it cannot prove identified rather than credit a sibling's PASS.
func subtestStarters(files []*ast.File, decls *pkgDecls, loader string) map[string]bool {
	type body struct {
		node   ast.Node
		fn     *ast.FuncDecl
		golden map[string]bool
		tp     testingPkg
		seed   map[string]map[string]bool
		dirty  bool
		cs     callScope
	}
	bodies := map[string][]*body{}
	for _, f := range files {
		golden, tp := goldenImports(f, loader), testingImports(f)
		for _, d := range f.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				if d.Body != nil {
					name := d.Name.Name
					if recv := recvTypeName(d); recv != "" {
						name = recv + "." + name
					}
					b := &body{node: d.Body, fn: d, golden: golden, tp: tp, seed: map[string]map[string]bool{}}
					b.cs = newSeededCallScope(d, decls, golden, tp, nil)
					bodies[name] = append(bodies[name], b)
				}
			case *ast.GenDecl:
				for _, sp := range d.Specs {
					vs, ok := sp.(*ast.ValueSpec)
					if !ok {
						continue
					}
					for i, n := range vs.Names {
						if i < len(vs.Values) {
							v := vs.Values[i]
							bodies[n.Name] = append(bodies[n.Name], &body{node: v, cs: newCallScope(v, decls, golden, tp)})
						}
					}
				}
			}
		}
	}
	// A t handed to a function or method of the package, as an argument or
	// in its receiver ("h := newHarness(t); h.open(b)"), is followed into
	// its body: the parameter or receiver it lands in may hold a t there, to
	// a fixed point, so a helper that hands it on to another package is a
	// starter.
	for changed := true; changed; {
		changed = false
		for _, bs := range bodies {
			for _, b := range bs {
				ast.Inspect(b.node, func(n ast.Node) bool {
					call, ok := n.(*ast.CallExpr)
					if !ok || !b.cs.declared(call) {
						return true
					}
					for _, cb := range bodies[b.cs.calleeKey(call)] {
						if cb.fn == nil || (len(cb.tp.names) == 0 && !cb.tp.dot) {
							continue
						}
						for _, name := range handedParams(cb.fn, call, b.cs.flow, decls, cb.tp) {
							if fs, ok := cb.seed[name]; !ok || fs != nil {
								cb.seed[name] = nil
								cb.dirty = true
								changed = true
							}
						}
					}
					return true
				})
			}
		}
		for _, bs := range bodies {
			for _, b := range bs {
				if b.dirty {
					b.cs = newSeededCallScope(b.fn, decls, b.golden, b.tp, b.seed)
					b.dirty = false
				}
			}
		}
	}
	starts := map[string]bool{}
	names := map[string]bool{}
	for changed := true; changed; {
		changed = false
		for key, bs := range bodies {
			if starts[key] {
				continue
			}
			for _, b := range bs {
				if startsSubtest(b.node, b.cs, names) {
					starts[key] = true
					names[key[strings.LastIndexByte(key, '.')+1:]] = true
					changed = true
					break
				}
			}
		}
	}
	return names
}

// handedParams returns the names of fn's receiver and parameters that call,
// resolved to fn (see callScope.declared), may hand a *testing.T of fl: the
// receiver when the value the method is selected on may hold one, and each
// parameter an argument that may hold one lands in (the variadic parameter
// for the arguments past the last, every parameter for the one call
// argument "f(g())" spreads).
func handedParams(fn *ast.FuncDecl, call *ast.CallExpr, fl tFlow, decls *pkgDecls, tp testingPkg) []string {
	holds := func(typ ast.Expr) bool { return decls.mayHoldT(typ, tp, false, map[string]bool{}) }
	var out []string
	if sel, ok := call.Fun.(*ast.SelectorExpr); ok && fn.Recv != nil && fl.mayBeT(sel.X) {
		for _, f := range fn.Recv.List {
			if !holds(f.Type) {
				continue
			}
			for _, id := range f.Names {
				out = append(out, id.Name)
			}
		}
	}
	var params []*ast.Ident
	variadic := false
	for _, f := range fn.Type.Params.List {
		_, variadic = f.Type.(*ast.Ellipsis)
		h := holds(f.Type)
		if len(f.Names) == 0 || !h {
			for range max(len(f.Names), 1) {
				params = append(params, nil)
			}
			continue
		}
		params = append(params, f.Names...)
	}
	add := func(id *ast.Ident) {
		if id != nil && id.Name != "_" {
			out = append(out, id.Name)
		}
	}
	if len(call.Args) == 1 && len(params) > 1 && fl.mayBeT(call.Args[0]) {
		if _, spread := call.Args[0].(*ast.CallExpr); spread {
			for _, id := range params {
				add(id)
			}
			return out
		}
	}
	for i, a := range call.Args {
		if !fl.mayBeT(a) {
			continue
		}
		switch {
		case i < len(params):
			add(params[i])
		case variadic && len(params) > 0:
			add(params[len(params)-1])
		}
	}
	return out
}

// startsSubtest reports whether b holds a t.Run call, a call cs cannot resolve
// that is handed a *testing.T, or uses a name in starters.
func startsSubtest(b ast.Node, cs callScope, starters map[string]bool) bool {
	found := false
	ast.Inspect(b, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.CallExpr:
			found = found || isRunCall(n) || cs.handsTOff(n)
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
func testingTNames(fn ast.Node, tp testingPkg) map[string]bool {
	names := map[string]bool{}
	ast.Inspect(fn, func(n ast.Node) bool {
		ft, ok := n.(*ast.FuncType)
		if !ok || ft.Params == nil {
			return true
		}
		for _, field := range ft.Params.List {
			if !isTestingT(field.Type, tp) {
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

// testingPkg holds the names a file imports package testing under: the
// identifiers of its named or default imports, and whether it dot-imports it.
type testingPkg struct {
	names map[string]bool
	dot   bool
}

// testingImports returns the names f imports the package of import path
// "testing" under, so a test whose file renames the import ("tst *tst.T") is
// read as the test it is.
func testingImports(f *ast.File) testingPkg {
	tp := testingPkg{names: map[string]bool{}}
	for _, im := range f.Imports {
		if path, err := strconv.Unquote(im.Path.Value); err != nil || path != "testing" {
			continue
		}
		switch {
		case im.Name == nil:
			tp.names["testing"] = true
		case im.Name.Name == ".":
			tp.dot = true
		case im.Name.Name != "_":
			tp.names[im.Name.Name] = true
		}
	}
	return tp
}

// isTestingT reports whether typ is testing.T, testing.TB or a pointer to
// either, the package testing named as the file tp imports it.
func isTestingT(typ ast.Expr, tp testingPkg) bool {
	if star, ok := typ.(*ast.StarExpr); ok {
		typ = star.X
	}
	isT := func(name string) bool { return name == "T" || name == "TB" }
	switch typ := typ.(type) {
	case *ast.Ident:
		return tp.dot && isT(typ.Name)
	case *ast.SelectorExpr:
		pkg, ok := typ.X.(*ast.Ident)
		return ok && tp.names[pkg.Name] && isT(typ.Sel.Name)
	}
	return false
}

// isTestingTPtr reports whether typ is *testing.T, the one type whose
// methods are proven to be package testing's own. A testing.TB is an
// interface: a type that embeds a *testing.T is one, and can declare a
// Cleanup or Helper of its own that starts a subtest.
func isTestingTPtr(typ ast.Expr, tp testingPkg) bool {
	star, ok := typ.(*ast.StarExpr)
	if !ok {
		return false
	}
	switch x := star.X.(type) {
	case *ast.Ident:
		return tp.dot && x.Name == "T"
	case *ast.SelectorExpr:
		pkg, ok := x.X.(*ast.Ident)
		return ok && tp.names[pkg.Name] && x.Sel.Name == "T"
	}
	return false
}

// tFlow holds what is known of the values of one function that may hold a
// *testing.T: vals, the names that may hold one (see testingTValues);
// aliases, the names proven to hold one (see testingTAliases); and plain,
// which reports whether a call's result is proven to hold none.
type tFlow struct {
	vals    map[string]bool
	aliases map[string]bool
	plain   func(*ast.CallExpr) bool
	// fields holds the non-nil field sets of newSeededCallScope's seed.
	// subtestStarters stores only nil ones (the whole value may hold a
	// *testing.T), so it is always empty: nothing uses this per-field mode.
	fields map[string]map[string]bool
	// tField reports whether x.f is a field the struct type of the local
	// name x declares as *testing.T (see pkgDecls.tPtrField).
	tField func(x, f string) bool
}

// holds reports whether the name may hold a *testing.T of the flow: it is
// in vals, or has fields that may.
func (fl tFlow) holds(name string) bool {
	return fl.vals[name] || len(fl.fields[name]) > 0
}

// fieldHolders returns the names of fields as a set.
func (fl tFlow) fieldHolders() map[string]bool {
	out := map[string]bool{}
	for name, fs := range fl.fields {
		if len(fs) > 0 {
			out[name] = true
		}
	}
	return out
}

// handsT reports whether call can hand on a value that may hold a
// *testing.T of the flow: an argument that may be one (see mayBeT), or a
// receiver that may be one, or a called value that may be one (a stored
// method value such as "f := h.Cleanup"). A call of a method of tbMethods on
// a receiver proven to be a *testing.T (see onT) hands on only its
// arguments that are not function literals: the method starts no subtest,
// and the body of a literal (a t.Cleanup callback, or a literal called
// where it is written) is inspected where it is written.
func (fl tFlow) handsT(call *ast.CallExpr) bool {
	onT := fl.onT(call)
	for _, arg := range call.Args {
		if _, lit := arg.(*ast.FuncLit); lit && onT {
			continue
		}
		if fl.mayBeT(arg) {
			return true
		}
	}
	fun := call.Fun
	for {
		p, ok := fun.(*ast.ParenExpr)
		if !ok {
			break
		}
		fun = p.X
	}
	switch fun := fun.(type) {
	case *ast.SelectorExpr:
		return !onT && fl.mayBeT(fun.X)
	case *ast.FuncLit:
		return false
	}
	return fl.mayBeT(fun)
}

// onT reports whether call selects a method of tbMethods on a receiver
// proven to be a *testing.T: a name in aliases, or a field tField accepts. The method
// name alone proves nothing: a harness that holds a t may declare a Cleanup
// or Helper of its own that starts a subtest.
func (fl tFlow) onT(call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || !tbMethods[sel.Sel.Name] {
		return false
	}
	x := sel.X
	for {
		p, ok := x.(*ast.ParenExpr)
		if !ok {
			break
		}
		x = p.X
	}
	switch x := x.(type) {
	case *ast.Ident:
		return fl.aliases[x.Name]
	case *ast.SelectorExpr:
		id, ok := x.X.(*ast.Ident)
		return ok && fl.tField != nil && fl.tField(id.Name, x.Sel.Name)
	}
	return false
}

// tbMethods holds the methods of *testing.T but Run: none starts a subtest
// or returns a *testing.T.
var tbMethods = map[string]bool{
	"ArtifactDir": true, "Attr": true, "Chdir": true, "Cleanup": true,
	"Context": true, "Deadline": true, "Error": true, "Errorf": true,
	"Fail": true, "FailNow": true, "Failed": true, "Fatal": true,
	"Fatalf": true, "Helper": true, "Log": true, "Logf": true, "Name": true,
	"Output": true, "Parallel": true, "Setenv": true, "Skip": true,
	"SkipNow": true, "Skipf": true, "Skipped": true, "TempDir": true,
}

// mayBeT reports whether e cannot be proven, from its syntax alone, to hold
// no *testing.T of the names in fl.vals: it is one of them, is read from one
// (a field, element, sub-range, dereference or type assertion), is a composite
// literal or a call (a conversion, or a function that may return what it is
// handed) with one in it, or is a function literal or any other expression
// that names one. Only a literal, a binary operator's result, a name not in vals,
// the result of a method of tbMethods called on a proven *testing.T (see onT)
// and the result of a call fl.plain accepts are proven not to be.
func (fl tFlow) mayBeT(e ast.Expr) bool {
	switch e := e.(type) {
	case nil, *ast.BasicLit, *ast.BinaryExpr:
		return false
	case *ast.Ident:
		return fl.holds(e.Name)
	case *ast.ParenExpr:
		return fl.mayBeT(e.X)
	case *ast.StarExpr:
		return fl.mayBeT(e.X)
	case *ast.UnaryExpr:
		return fl.mayBeT(e.X)
	case *ast.SelectorExpr:
		if id, ok := e.X.(*ast.Ident); ok && !fl.vals[id.Name] && fl.fields[id.Name] != nil {
			return fl.fields[id.Name][e.Sel.Name]
		}
		return fl.mayBeT(e.X)
	case *ast.IndexExpr:
		return fl.mayBeT(e.X)
	case *ast.IndexListExpr:
		return fl.mayBeT(e.X)
	case *ast.SliceExpr:
		return fl.mayBeT(e.X)
	case *ast.TypeAssertExpr:
		return fl.mayBeT(e.X)
	case *ast.KeyValueExpr:
		return fl.mayBeT(e.Key) || fl.mayBeT(e.Value)
	case *ast.CompositeLit:
		return slices.ContainsFunc(e.Elts, fl.mayBeT)
	case *ast.CallExpr:
		if fl.plain(e) || fl.onT(e) {
			return false
		}
		return fl.mayBeT(e.Fun) || slices.ContainsFunc(e.Args, fl.mayBeT)
	}
	return namesT(e, fl.vals) || namesT(e, fl.fieldHolders())
}

// namesT reports whether n holds an identifier in tVals.
func namesT(n ast.Node, tVals map[string]bool) bool {
	found := false
	ast.Inspect(n, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok && tVals[id.Name] {
			found = true
		}
		return !found
	})
	return found
}

// testingTAliases returns the names root binds that are proven to hold a
// *testing.T: every binding of the name, in root and its
// function literals, is a parameter or named result of that type, a variable declared with
// that type, or the assignment of another such name ("tt := t", "var tt =
// t", "tt = t"), to a fixed point. A name with any other binding (a
// parameter or variable of another type, a range variable, a multi-value
// assignment, a value of any other expression), or whose address is taken,
// is not. Names are not scoped, which can only prove fewer.
func testingTAliases(root ast.Node, tp testingPkg) map[string]bool {
	bound := map[string]bool{}
	bad := map[string]bool{}
	from := map[string][]string{}
	bind := func(id *ast.Ident, ok bool) {
		if id == nil || id.Name == "_" {
			return
		}
		bound[id.Name] = true
		if !ok {
			bad[id.Name] = true
		}
	}
	edge := func(id *ast.Ident, rhs ast.Expr) {
		for {
			p, ok := rhs.(*ast.ParenExpr)
			if !ok {
				break
			}
			rhs = p.X
		}
		src, ok := rhs.(*ast.Ident)
		bind(id, ok)
		if ok && id != nil && id.Name != "_" {
			from[id.Name] = append(from[id.Name], src.Name)
		}
	}
	ast.Inspect(root, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.FuncDecl:
			if n.Recv != nil {
				for _, f := range n.Recv.List {
					for _, id := range f.Names {
						bind(id, false)
					}
				}
			}
		case *ast.FuncType:
			for _, fl := range []*ast.FieldList{n.Params, n.Results} {
				if fl == nil {
					continue
				}
				for _, f := range fl.List {
					for _, id := range f.Names {
						bind(id, isTestingTPtr(f.Type, tp))
					}
				}
			}
		case *ast.AssignStmt:
			for i, e := range n.Lhs {
				id, _ := e.(*ast.Ident)
				if len(n.Lhs) == len(n.Rhs) {
					edge(id, n.Rhs[i])
				} else {
					bind(id, false)
				}
			}
		case *ast.ValueSpec:
			for i, id := range n.Names {
				switch {
				case n.Type != nil && !isTestingTPtr(n.Type, tp):
					bind(id, false)
				case len(n.Values) == len(n.Names):
					edge(id, n.Values[i])
				default:
					bind(id, n.Type != nil && len(n.Values) == 0)
				}
			}
		case *ast.RangeStmt:
			k, _ := n.Key.(*ast.Ident)
			v, _ := n.Value.(*ast.Ident)
			bind(k, false)
			bind(v, false)
		case *ast.UnaryExpr:
			if id, ok := n.X.(*ast.Ident); ok && n.Op == token.AND {
				bind(id, false)
			}
		}
		return true
	})
	aliases := map[string]bool{}
	for name := range bound {
		if !bad[name] {
			aliases[name] = true
		}
	}
	for changed := true; changed; {
		changed = false
		for name := range aliases {
			for _, src := range from[name] {
				if !aliases[src] {
					delete(aliases, name)
					changed = true
					break
				}
			}
		}
	}
	return aliases
}

// testingTValues returns the tFlow of root: its vals are tNames and every name root binds or assigns a value
// that may hold one of them (see mayBeT), or that may share storage with such a
// name (see shareRoots: "us := ts; us[0] = t" makes ts one too), to a fixed point: a local alias
// ("tt := t", "var tt = t"), a value built from one ("h := harness{t: t}"),
// a variable ranged over one, or a channel one is sent on. A name a field,
// element or dereference of is assigned one counts too. Names are not
// scoped, which can only find more values handed on.
func testingTValues(root ast.Node, tNames map[string]bool, tp testingPkg, plain func(*ast.CallExpr) bool, fields map[string]map[string]bool, tField func(x, f string) bool) tFlow {
	fl := tFlow{vals: maps.Clone(tNames), aliases: testingTAliases(root, tp), plain: plain, fields: fields, tField: tField}
	vals := fl.vals
	changed := false
	mark := func(e ast.Expr) {
		if id := rootIdent(e); id != nil && id.Name != "_" && !vals[id.Name] {
			vals[id.Name] = true
			changed = true
		}
	}
	// shares links two names that may share storage: a value assigned
	// from, or ranged over, an expression read from a name ("b := a",
	// "p := &a", "b := a[:]", "s := []any{a}") can be written through
	// either name, so a t stored through one is held by the other too.
	// Only names root binds are linked: a package name or a predeclared
	// function ("make", "os" in os.Args) shared by two assignments would
	// otherwise link every name assigned from it.
	shares := map[string][]string{}
	local := boundNames(root)
	link := func(lhs ast.Expr, rhs ast.Expr) {
		l := rootIdent(lhs)
		if l == nil || l.Name == "_" || !local[l.Name] {
			return
		}
		for _, r := range fl.shareRoots(rhs) {
			if r != l.Name && local[r] {
				shares[l.Name] = append(shares[l.Name], r)
				shares[r] = append(shares[r], l.Name)
			}
		}
	}
	assign := func(lhs, rhs []ast.Expr) {
		if len(lhs) == len(rhs) {
			for i := range lhs {
				link(lhs[i], rhs[i])
				if fl.mayBeT(rhs[i]) {
					mark(lhs[i])
				}
			}
			return
		}
		for _, e := range lhs {
			for _, r := range rhs {
				link(e, r)
			}
		}
		if slices.ContainsFunc(rhs, fl.mayBeT) {
			for _, e := range lhs {
				mark(e)
			}
		}
	}
	for first := true; first || changed; first = false {
		changed = false
		ast.Inspect(root, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.AssignStmt:
				assign(n.Lhs, n.Rhs)
			case *ast.ValueSpec:
				lhs := make([]ast.Expr, len(n.Names))
				for i, id := range n.Names {
					lhs[i] = id
				}
				assign(lhs, n.Values)
			case *ast.RangeStmt:
				link(n.Key, n.X)
				link(n.Value, n.X)
				if fl.mayBeT(n.X) {
					mark(n.Key)
					mark(n.Value)
				}
			case *ast.SendStmt:
				if fl.mayBeT(n.Value) {
					mark(n.Chan)
				}
			}
			return true
		})
		for name := range vals {
			for _, other := range shares[name] {
				if !vals[other] {
					vals[other] = true
					changed = true
				}
			}
		}
	}
	return fl
}

// rootIdent returns the name e is a field, element, sub-range, dereference or
// unary operation of, or e itself when it is a name; nil otherwise.
func rootIdent(e ast.Expr) *ast.Ident {
	for {
		switch x := e.(type) {
		case *ast.Ident:
			return x
		case *ast.ParenExpr:
			e = x.X
		case *ast.StarExpr:
			e = x.X
		case *ast.UnaryExpr:
			e = x.X
		case *ast.SelectorExpr:
			e = x.X
		case *ast.IndexExpr:
			e = x.X
		case *ast.IndexListExpr:
			e = x.X
		case *ast.SliceExpr:
			e = x.X
		default:
			return nil
		}
	}
}

// shareRoots returns the names whose storage the value of e may share,
// read from its syntax alone, as mayBeT reads what e may hold: the name an
// expression is read from (a field, element, sub-range, dereference, address
// or type assertion of it), and those of the elements of a composite literal
// and of the receiver and arguments of a call that is not proven plain (a
// function may return what it is handed). A literal, a binary operator's
// result and the result of a plain call or of a method of tbMethods on a proven
// *testing.T share none.
func (fl tFlow) shareRoots(e ast.Expr) []string {
	switch e := e.(type) {
	case nil, *ast.BasicLit, *ast.BinaryExpr, *ast.FuncLit:
		return nil
	case *ast.Ident:
		return []string{e.Name}
	case *ast.ParenExpr:
		return fl.shareRoots(e.X)
	case *ast.StarExpr:
		return fl.shareRoots(e.X)
	case *ast.UnaryExpr:
		return fl.shareRoots(e.X)
	case *ast.SelectorExpr:
		return fl.shareRoots(e.X)
	case *ast.IndexExpr:
		return fl.shareRoots(e.X)
	case *ast.IndexListExpr:
		return fl.shareRoots(e.X)
	case *ast.SliceExpr:
		return fl.shareRoots(e.X)
	case *ast.TypeAssertExpr:
		return fl.shareRoots(e.X)
	case *ast.KeyValueExpr:
		return append(fl.shareRoots(e.Key), fl.shareRoots(e.Value)...)
	case *ast.CompositeLit:
		var out []string
		for _, el := range e.Elts {
			out = append(out, fl.shareRoots(el)...)
		}
		return out
	case *ast.CallExpr:
		if fl.plain(e) || fl.onT(e) {
			return nil
		}
		out := fl.shareRoots(e.Fun)
		for _, a := range e.Args {
			out = append(out, fl.shareRoots(a)...)
		}
		return out
	}
	return nil
}

// testScope holds what the walkers of one test need to tell whether a call
// can start a subtest: the names of the package's subtest starters (see
// subtestStarters), the callScope of the test, and the names its file imports
// package testing under (see testingImports).
type testScope struct {
	callScope
	starters map[string]bool
	testing  testingPkg
}

// newTestScope returns the testScope of fn, a test of a file that imports
// pkg/internal/golden under the names in golden and package testing as tp.
func newTestScope(fn *ast.FuncDecl, starters map[string]bool, decls *pkgDecls, golden map[string]bool, tp testingPkg) testScope {
	return testScope{callScope: newCallScope(fn, decls, golden, tp), starters: starters, testing: tp}
}

// pkgDecls indexes what one package of the directory declares, so a call can
// be resolved to the declaration it runs.
type pkgDecls struct {
	// funcs holds the package-level functions (no receiver).
	funcs map[string]bool
	// methods holds the methods declared on each named type.
	methods map[string]map[string]bool
	// types holds the named types a method call on a value of can be
	// resolved through: declared at package level, not generic, not an
	// alias and not an interface (whose method runs whatever the value is).
	types map[string]bool
	// results maps a non-generic function to the type in types (or a
	// pointer to it) its first result is declared with.
	results map[string]string
	// plain holds the functions ("f") and methods ("T.m") whose results are
	// all of plain types (see plainType): their result holds no *testing.T.
	plain map[string]bool
	// declared holds every type name the package declares, generic,
	// alias and interface types included.
	declared map[string]bool
	// specs holds each declaration of every type name the package declares
	// (one per build variant), read by mayHoldT.
	specs map[string][]typeSpec
}

// typeSpec is one declaration of a type of the package: the type spec and
// the names under which its file imports package testing.
type typeSpec struct {
	spec *ast.TypeSpec
	tp   testingPkg
}

// mayHoldT reports whether a parameter or receiver declared with typ, in a
// file that imports package testing as tp, may be handed a *testing.T its
// body can reach, read from the declarations alone. At the top (field false)
// a type of package testing that is one (see isTestingT), an interface
// ("any", "error", an interface the package declares or a literal one) or a
// type parameter may. A struct may when a field's type does, read with field
// true: there only a type of package testing that is one, and a pointer,
// array, slice, map, channel, struct or type of the package built from one,
// may. Not followed (the gate's limit): a type of another package, a
// function type (a function literal's body is inspected where it is
// written), an interface field, and a type the package declares in a file
// that does not import package testing, which cannot name a *testing.T.
func (d *pkgDecls) mayHoldT(typ ast.Expr, tp testingPkg, field bool, seen map[string]bool) bool {
	switch t := typ.(type) {
	case nil:
		return false
	case *ast.Ident:
		if !d.declared[t.Name] {
			if t.Name == "any" || t.Name == "error" {
				return !field
			}
			return !field && !plainTypes[t.Name]
		}
		if seen[t.Name] {
			return false
		}
		seen[t.Name] = true
		for _, ts := range d.specs[t.Name] {
			if len(ts.tp.names) == 0 && !ts.tp.dot {
				continue
			}
			if (ts.spec.TypeParams != nil && !field) || d.mayHoldT(ts.spec.Type, ts.tp, field, seen) {
				return true
			}
		}
		return false
	case *ast.SelectorExpr:
		return isTestingT(t, tp)
	case *ast.InterfaceType:
		return !field
	case *ast.FuncType:
		return false
	case *ast.ParenExpr:
		return d.mayHoldT(t.X, tp, field, seen)
	case *ast.StarExpr:
		return isTestingT(t, tp) || d.mayHoldT(t.X, tp, field, seen)
	case *ast.ArrayType:
		return d.mayHoldT(t.Elt, tp, field, seen)
	case *ast.Ellipsis:
		return d.mayHoldT(t.Elt, tp, field, seen)
	case *ast.ChanType:
		return d.mayHoldT(t.Value, tp, field, seen)
	case *ast.MapType:
		return d.mayHoldT(t.Key, tp, field, seen) || d.mayHoldT(t.Value, tp, field, seen)
	case *ast.StructType:
		for _, f := range t.Fields.List {
			if d.mayHoldT(f.Type, tp, true, seen) {
				return true
			}
		}
		return false
	case *ast.IndexExpr, *ast.IndexListExpr:
		return !field
	}
	return !field
}

// indexDecls returns the declarations of files, the files of one package.
func indexDecls(files []*ast.File) *pkgDecls {
	d := &pkgDecls{funcs: map[string]bool{}, methods: map[string]map[string]bool{}, types: map[string]bool{}, results: map[string]string{}, plain: map[string]bool{}, declared: map[string]bool{}, specs: map[string][]typeSpec{}}
	for _, f := range files {
		for _, decl := range f.Decls {
			gd, ok := decl.(*ast.GenDecl)
			if !ok {
				continue
			}
			for _, sp := range gd.Specs {
				ts, ok := sp.(*ast.TypeSpec)
				if ok {
					d.declared[ts.Name.Name] = true
					d.specs[ts.Name.Name] = append(d.specs[ts.Name.Name], typeSpec{ts, testingImports(f)})
				}
				if !ok || ts.TypeParams != nil || ts.Assign.IsValid() {
					continue
				}
				if _, iface := ts.Type.(*ast.InterfaceType); !iface {
					d.types[ts.Name.Name] = true
				}
			}
		}
	}
	for _, f := range files {
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok {
				continue
			}
			if recv := recvTypeName(fn); recv != "" {
				if d.methods[recv] == nil {
					d.methods[recv] = map[string]bool{}
				}
				d.methods[recv][fn.Name.Name] = true
				d.setPlain(recv+"."+fn.Name.Name, fn.Type)
				continue
			}
			if fn.Recv != nil {
				continue
			}
			d.funcs[fn.Name.Name] = true
			d.setPlain(fn.Name.Name, fn.Type)
			if fn.Type.TypeParams == nil && fn.Type.Results != nil && len(fn.Type.Results.List) > 0 {
				if t := d.typeName(fn.Type.Results.List[0].Type, nil); t != "" {
					d.results[fn.Name.Name] = t
				}
			}
		}
	}
	return d
}

// setPlain records whether the function or method key, declared with type
// ft, has plain results: only when every declaration of key has. The scan
// reads files of every build, so one key can have a declaration per build
// variant, and the variant the test builds with is not known.
func (d *pkgDecls) setPlain(key string, ft *ast.FuncType) {
	ok := d.plainResults(ft)
	if prev, seen := d.plain[key]; seen {
		ok = ok && prev
	}
	d.plain[key] = ok
}

// recvTypeName returns the name of the type fn is a method of, "" when fn
// is a function.
func recvTypeName(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return ""
	}
	typ := fn.Recv.List[0].Type
	if star, ok := typ.(*ast.StarExpr); ok {
		typ = star.X
	}
	switch t := typ.(type) {
	case *ast.IndexExpr:
		typ = t.X
	case *ast.IndexListExpr:
		typ = t.X
	}
	if id, ok := typ.(*ast.Ident); ok {
		return id.Name
	}
	return ""
}

// plainResults reports whether every result ft declares is of a plain type
// (see plainType); a function with no result is plain. Generic functions are
// not: a type parameter can be instantiated with *testing.T.
func (d *pkgDecls) plainResults(ft *ast.FuncType) bool {
	if ft.TypeParams != nil {
		return false
	}
	if ft.Results == nil {
		return true
	}
	for _, f := range ft.Results.List {
		if !d.plainType(f.Type) {
			return false
		}
	}
	return true
}

// plainTypes holds the predeclared types a value of which cannot hold a
// *testing.T: the basic types. error is not one: an implementation of it
// can hold a *testing.T.
var plainTypes = map[string]bool{
	"bool": true, "string": true, "byte": true, "rune": true,
	"int": true, "int8": true, "int16": true, "int32": true, "int64": true,
	"uint": true, "uint8": true, "uint16": true, "uint32": true, "uint64": true,
	"uintptr": true, "float32": true, "float64": true, "complex64": true,
	"complex128": true,
}

// plainType reports whether typ is a predeclared type of plainTypes the
// package does not declare again, or a pointer, array, []T or map of
// plain types.
func (d *pkgDecls) plainType(typ ast.Expr) bool {
	switch t := typ.(type) {
	case *ast.Ident:
		return plainTypes[t.Name] && !d.declared[t.Name]
	case *ast.StarExpr:
		return d.plainType(t.X)
	case *ast.ArrayType:
		return d.plainType(t.Elt)
	case *ast.MapType:
		return d.plainType(t.Key) && d.plainType(t.Value)
	}
	return false
}

// typeName returns the name in d.types that typ, or the pointer type typ, is
// written as, unless bound declares that name again; "" otherwise.
func (d *pkgDecls) typeName(typ ast.Expr, bound map[string]bool) string {
	if star, ok := typ.(*ast.StarExpr); ok {
		typ = star.X
	}
	if id, ok := typ.(*ast.Ident); ok && d.types[id.Name] && !bound[id.Name] {
		return id.Name
	}
	return ""
}

// exprType returns the name in d.types of the type the value e has, read
// from its syntax alone: T{...}, &T{...}, new(T) or a call of a function of
// the package declared to return T or *T. It returns "" otherwise, or when
// bound declares a name it relies on again.
func (d *pkgDecls) exprType(e ast.Expr, bound map[string]bool) string {
	if u, ok := e.(*ast.UnaryExpr); ok && u.Op == token.AND {
		e = u.X
	}
	switch e := e.(type) {
	case *ast.CompositeLit:
		if e.Type != nil {
			return d.typeName(e.Type, bound)
		}
	case *ast.CallExpr:
		fun, ok := e.Fun.(*ast.Ident)
		if !ok || bound[fun.Name] {
			return ""
		}
		if fun.Name == "new" && !d.funcs["new"] && len(e.Args) == 1 {
			return d.typeName(e.Args[0], bound)
		}
		if d.funcs[fun.Name] {
			return d.results[fun.Name]
		}
	}
	return ""
}

// callScope holds what is needed to resolve the calls of one function, a
// test or a helper of the package: the package's declarations, the names the
// function binds (see boundNames), the type each local name is declared with
// (see localTypes), the names it binds a *testing.T to (see testingTNames)
// and the names that may hold one (see testingTValues),
// and the names under which its file imports pkg/internal/golden that it
// does not bind again (see goldenImports).
type callScope struct {
	decls  *pkgDecls
	bound  map[string]bool
	vars   map[string]string
	tNames map[string]bool
	flow   tFlow
	golden map[string]bool
}

// newCallScope returns the callScope of root, a function declaration or a
// package-level value of a file that imports pkg/internal/golden under the
// names in golden and package testing as tp.
func newCallScope(root ast.Node, decls *pkgDecls, golden map[string]bool, tp testingPkg) callScope {
	return newSeededCallScope(root, decls, golden, tp, nil)
}

// newSeededCallScope returns the callScope of root as newCallScope does,
// with the names in seed, a receiver or parameters its callers may hand a
// *testing.T (see handedParams), among the names that may hold one: the
// whole value for a nil field set, else only the fields in the set.
func newSeededCallScope(root ast.Node, decls *pkgDecls, golden map[string]bool, tp testingPkg, seed map[string]map[string]bool) callScope {
	bound := boundNames(root)
	tNames := testingTNames(root, tp)
	own := map[string]bool{}
	for name := range golden {
		if !bound[name] {
			own[name] = true
		}
	}
	cs := callScope{
		decls:  decls,
		bound:  bound,
		vars:   localTypes(root, decls, bound),
		tNames: tNames,
		golden: own,
	}
	vals := maps.Clone(tNames)
	fields := map[string]map[string]bool{}
	for name, fs := range seed {
		if fs == nil {
			vals[name] = true
		} else {
			fields[name] = fs
		}
	}
	tField := func(x, f string) bool {
		t := cs.vars[x]
		return t != "" && decls.tPtrField(t, f)
	}
	cs.flow = testingTValues(root, vals, tp, cs.plainCall, fields, tField)
	return cs
}

// plainCall reports whether the result of call is proven to hold no
// *testing.T: call is the shared fixture loader (see fixtureCall), or is
// resolved like declared to a function or method of the package whose
// results are all of plain types (see pkgDecls.plainResults).
func (cs callScope) plainCall(call *ast.CallExpr) bool {
	if fixtureCall(call, cs.golden) {
		return true
	}
	switch fun := call.Fun.(type) {
	case *ast.Ident:
		return cs.decls.funcs[fun.Name] && !cs.bound[fun.Name] && cs.decls.plain[fun.Name]
	case *ast.SelectorExpr:
		x, ok := fun.X.(*ast.Ident)
		if !ok {
			return false
		}
		t := cs.vars[x.Name]
		return t != "" && cs.decls.plain[t+"."+fun.Sel.Name]
	}
	return false
}

// declared reports whether call is resolved to a function or method the
// package declares: f(...) of a package-level function f the scope does not
// bind again, or x.m(...) where every declaration of the local name x gives
// it the same type T of the package (see localTypes) and m is declared on T.
// Any other call is unresolved: a function of another package, a method of a
// value whose type is not read from the source, a closure, a field or a
// package-level variable may run anything.
func (cs callScope) declared(call *ast.CallExpr) bool {
	switch fun := call.Fun.(type) {
	case *ast.Ident:
		return cs.decls.funcs[fun.Name] && !cs.bound[fun.Name]
	case *ast.SelectorExpr:
		x, ok := fun.X.(*ast.Ident)
		if !ok {
			return false
		}
		t := cs.vars[x.Name]
		return t != "" && cs.decls.methods[t][fun.Sel.Name]
	}
	return false
}

// handsTOff reports whether call is handed a *testing.T of the scope and
// cannot be resolved to a declaration of the package (see declared), so it
// may start a subtest under that test, and is not the shared fixture loader
// (see fixtureCall). A declared function handed a t is followed through
// subtestStarters instead.
func (cs callScope) handsTOff(call *ast.CallExpr) bool {
	return !cs.declared(call) && cs.flow.handsT(call) && !fixtureCall(call, cs.golden)
}

// calleeKey returns the key subtestStarters reads the body of call under,
// for a call declared resolves: the function's name, or "T.m" for a method
// m of the type T of the local name it is selected on.
func (cs callScope) calleeKey(call *ast.CallExpr) string {
	switch fun := call.Fun.(type) {
	case *ast.Ident:
		return fun.Name
	case *ast.SelectorExpr:
		if x, ok := fun.X.(*ast.Ident); ok {
			return cs.vars[x.Name] + "." + fun.Sel.Name
		}
	}
	return ""
}

// localTypes maps each name root binds (its receiver, the parameters and
// results of it and of its function literals, and the names its statements
// declare) to the name in decls.types of the type it is declared with (see
// pkgDecls.exprType), or "" when a declaration of it gives no such type or
// two give different ones. Names are not scoped, which can only leave more
// calls unresolved.
func localTypes(root ast.Node, decls *pkgDecls, bound map[string]bool) map[string]string {
	types := map[string]string{}
	note := func(id *ast.Ident, typ string) {
		if id == nil || id.Name == "_" {
			return
		}
		if prev, seen := types[id.Name]; seen && prev != typ {
			typ = ""
		}
		types[id.Name] = typ
	}
	fields := func(fl *ast.FieldList) {
		if fl == nil {
			return
		}
		for _, f := range fl.List {
			t := decls.typeName(f.Type, bound)
			for _, id := range f.Names {
				note(id, t)
			}
		}
	}
	ast.Inspect(root, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.FuncDecl:
			fields(n.Recv)
		case *ast.FuncType:
			fields(n.Params)
			fields(n.Results)
		case *ast.AssignStmt:
			if n.Tok != token.DEFINE {
				return true
			}
			for i, e := range n.Lhs {
				id, _ := e.(*ast.Ident)
				t := ""
				switch {
				case len(n.Rhs) == len(n.Lhs):
					t = decls.exprType(n.Rhs[i], bound)
				case len(n.Rhs) == 1 && i == 0:
					if call, ok := n.Rhs[0].(*ast.CallExpr); ok {
						t = decls.exprType(call, bound)
					}
				}
				note(id, t)
			}
		case *ast.RangeStmt:
			if n.Tok == token.DEFINE {
				k, _ := n.Key.(*ast.Ident)
				v, _ := n.Value.(*ast.Ident)
				note(k, "")
				note(v, "")
			}
		case *ast.ValueSpec:
			for i, id := range n.Names {
				t := ""
				switch {
				case n.Type != nil:
					t = decls.typeName(n.Type, bound)
				case len(n.Values) == len(n.Names):
					t = decls.exprType(n.Values[i], bound)
				}
				note(id, t)
			}
		}
		return true
	})
	return types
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

// boundNames returns every name fn, a function declaration or a value,
// declares: its receiver, the parameters and results of it and of its
// function literals, and the names its statements declare. A name bound again
// may no longer be the import or the package's declaration.
func boundNames(fn ast.Node) map[string]bool {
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
	ast.Inspect(fn, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.FuncDecl:
			fields(n.Recv)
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
// becomes an underscore and a rune that is not printable is quoted. An empty
// name is reported as "#00", the form an explicit "#00" beside it also has, so
// the two count as one name. A second empty name, reported as "#01", counts as
// a repeat of the first.
func subtestName(s string) string {
	if s == "" {
		return "#00"
	}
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

// tPtrField reports whether every declaration of the package's struct type
// typeName declares field f as a *testing.T. A field so declared holds a
// proven *testing.T or nil.
func (d *pkgDecls) tPtrField(typeName, f string) bool {
	specs := d.specs[typeName]
	if len(specs) == 0 {
		return false
	}
	for _, ts := range specs {
		st, ok := ts.spec.Type.(*ast.StructType)
		if !ok || ts.spec.TypeParams != nil {
			return false
		}
		found := false
		for _, fld := range st.Fields.List {
			for _, id := range fld.Names {
				if id.Name == f {
					if !isTestingTPtr(fld.Type, ts.tp) {
						return false
					}
					found = true
				}
			}
		}
		if !found {
			return false
		}
	}
	return true
}
