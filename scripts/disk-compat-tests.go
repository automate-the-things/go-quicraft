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
// line; that the test checks the decoded result is the test's own assertion,
// which a passing run proves it made. Exit status 2 means the package could
// not be parsed.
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
			names = append(names, decodingTests(fn.Name.Name, fn.Body, kept, production)...)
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
// decoding tests of every subtest body starts with a string literal name.
func decodingTests(name string, body *ast.BlockStmt, kept string, production map[string]bool) []string {
	var names []string
	namesKept, callsProduction, startsSubtest := false, false, false
	ast.Inspect(body, func(n ast.Node) bool {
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
			if sel, ok := n.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "Run" && len(n.Args) == 2 {
				startsSubtest = true
				lit, okName := n.Args[0].(*ast.BasicLit)
				fn, okFn := n.Args[1].(*ast.FuncLit)
				if okName && okFn && lit.Kind == token.STRING {
					if sub, err := strconv.Unquote(lit.Value); err == nil {
						names = append(names, decodingTests(name+"/"+subtestName(sub), fn.Body, kept, production)...)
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
	if namesKept && callsProduction && !startsSubtest {
		names = append(names, name)
	}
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
