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
// line, so a subtest's name must identify it: one that a sibling can take
// first (a repeated name, a sibling in a loop or function literal, or one
// with a computed name) is refused, as is a name ending like the "#NN"
// suffix go test gives a repeated one. That the test checks the decoded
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
	var tests []*ast.File
	for _, p := range paths {
		f, err := parser.ParseFile(fset, p, nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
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
	var names []string
	for _, f := range tests {
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || fn.Body == nil || !isTestName(fn.Name.Name) {
				continue
			}
			found, err := decodingTests(fn.Name.Name, fn.Body, kept, production)
			if err != nil {
				return nil, err
			}
			names = append(names, found...)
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

// decodingTests returns name when body, the body of the test or subtest
// name, is a leaf that decodes kept itself (see the file comment), and the
// decoding tests of every subtest body starts with a string literal name. It
// fails when such a subtest's name does not identify it at run time (see
// ambiguousSubtest).
func decodingTests(name string, body *ast.BlockStmt, kept string, production map[string]bool) ([]string, error) {
	var names []string
	var walkErr error
	namesKept, callsProduction, startsSubtest := false, false, false
	var siblings map[string]int
	computedSibling := false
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
				lit, okName := n.Args[0].(*ast.BasicLit)
				fn, okFn := n.Args[1].(*ast.FuncLit)
				if okName && okFn && lit.Kind == token.STRING {
					if sub, err := strconv.Unquote(lit.Value); err == nil {
						full := name + "/" + subtestName(sub)
						found, err := decodingTests(full, fn.Body, kept, production)
						if err != nil {
							walkErr = err
							return false
						}
						if len(found) > 0 {
							if siblings == nil {
								siblings, computedSibling = siblingRuns(body)
							}
							if why := ambiguousSubtest(subtestName(sub), siblings, computedSibling); why != "" {
								walkErr = fmt.Errorf("%s, which reads %s, %s: go test may report another subtest under that name", full, kept, why)
								return false
							}
						}
						names = append(names, found...)
					}
				}
			}
			switch fun := n.Fun.(type) {
			case *ast.Ident:
				callsProduction = callsProduction || production[fun.Name]
			case *ast.SelectorExpr:
				callsProduction = callsProduction || production[fun.Sel.Name]
			}
		}
		return true
	})
	if walkErr != nil {
		return nil, walkErr
	}
	if namesKept && callsProduction && !startsSubtest {
		names = append(names, name)
	}
	return names, nil
}

// isRunCall reports whether call has the shape of t.Run(name, f).
func isRunCall(call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	return ok && sel.Sel.Name == "Run" && len(call.Args) == 2
}

// siblingRuns counts, by the name package testing reports, the subtests body
// starts: the t.Run calls in body outside the bodies of the subtests
// themselves. A call inside a loop or a function literal can run more than
// once, so it counts twice. computed reports a call whose name is not a
// string literal, which can take any name at run time.
func siblingRuns(body *ast.BlockStmt) (counts map[string]int, computed bool) {
	counts = map[string]int{}
	var visit func(root ast.Node, repeated bool)
	visit = func(root ast.Node, repeated bool) {
		ast.Inspect(root, func(n ast.Node) bool {
			if n == nil || n == root {
				return true
			}
			switch n := n.(type) {
			case *ast.ForStmt, *ast.RangeStmt, *ast.FuncLit:
				visit(n, true)
				return false
			case *ast.CallExpr:
				if !isRunCall(n) {
					return true
				}
				k := 1
				if repeated {
					k = 2
				}
				lit, ok := n.Args[0].(*ast.BasicLit)
				s, err := "", error(nil)
				if ok && lit.Kind == token.STRING {
					s, err = strconv.Unquote(lit.Value)
				}
				if !ok || lit.Kind != token.STRING || err != nil {
					computed = true
				} else {
					counts[subtestName(s)] += k
				}
				visit(n.Fun, repeated)
				visit(n.Args[0], repeated)
				if _, isBody := n.Args[1].(*ast.FuncLit); !isBody {
					visit(n.Args[1], repeated)
				}
				return false
			}
			return true
		})
	}
	visit(body, false)
	return counts, computed
}

// ambiguousSubtest says why the subtest started under the reported name sub
// may not be reported under it, or "" when it is. Package testing gives the
// second subtest of a name, and any whose name is already taken, a "#NN"
// suffix, so the decoding subtest is identified only when no sibling can
// take its name first and its own name cannot be such a suffix.
func ambiguousSubtest(sub string, siblings map[string]int, computed bool) string {
	switch {
	case siblings[sub] > 1:
		return "shares its name with another subtest, or starts in a loop or function literal"
	case computed:
		return "has a sibling subtest with a computed name"
	case suffixed(sub):
		return "has a name ending like the #NN suffix go test gives a repeated name"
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
