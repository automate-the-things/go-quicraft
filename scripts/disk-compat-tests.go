// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

//go:build ignore

// disk-compat-tests.go <package-dir> <kept-file-name>
//
// Helper of scripts/check-disk-format.sh, run with go run. It prints, one per
// line, the name of every test function in <package-dir>'s _test.go files
// that can be the compatibility test of a kept fixture: a func TestXxx whose
// body holds <kept-file-name> inside a string literal (a comment does not
// count) and calls a function or method the package declares in a non-test
// file (the production reader the kept bytes are fed through). The gate then
// runs exactly those tests and requires each to pass; that the test checks
// the decoded result is the test's own assertion, which a passing run
// proves it made. Exit status 2 means the package could not be parsed.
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
			if namesKept(fn.Body, kept) && callsProduction(fn.Body, production) {
				names = append(names, fn.Name.Name)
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

func namesKept(body *ast.BlockStmt, kept string) bool {
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		if lit, ok := n.(*ast.BasicLit); ok && lit.Kind == token.STRING {
			if s, err := strconv.Unquote(lit.Value); err == nil && strings.Contains(s, kept) {
				found = true
			}
		}
		return !found
	})
	return found
}

func callsProduction(body *ast.BlockStmt, production map[string]bool) bool {
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return !found
		}
		switch fun := call.Fun.(type) {
		case *ast.Ident:
			found = found || production[fun.Name]
		case *ast.SelectorExpr:
			found = found || production[fun.Sel.Name]
		}
		return !found
	})
	return found
}
