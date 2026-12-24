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
	"go/ast"
	"go/parser"
	"go/token"
	"sort"
	"strings"
	"testing"
)

// deprecatedAllowlist names exported identifiers, keyed "file: what", that
// carry a Deprecated: paragraph and are not yet removed. The exported API
// promises no deprecated names, so it is empty and only shrinks.
var deprecatedAllowlist = map[string]bool{}

// TestExportedAPIHasNoDeprecatedNames walks the same public trees as the
// doc-comment gate and fails for each exported package, type, function,
// method, constant, variable, struct field or interface method whose doc
// comment has a paragraph that starts with "Deprecated:".
func TestExportedAPIHasNoDeprecatedNames(t *testing.T) {
	parsed, scanned := parseDocCommentRoots(t)
	var found []docGap
	for _, pf := range parsed {
		found = append(found, deprecatedDecls(pf.fset, pf.rel, pf.file)...)
	}
	sort.Slice(found, func(i, j int) bool {
		if found[i].file != found[j].file {
			return found[i].file < found[j].file
		}
		return found[i].line < found[j].line
	})
	hit := map[string]bool{}
	for _, g := range found {
		key := g.file + ": " + g.what
		if deprecatedAllowlist[key] {
			hit[key] = true
			continue
		}
		t.Errorf("%s:%d: %s is marked Deprecated; the exported API carries no deprecated names", g.file, g.line, g.what)
	}
	for key := range deprecatedAllowlist {
		if !hit[key] {
			t.Errorf("deprecatedAllowlist entry %q matches no deprecated name; delete it", key)
		}
	}
	t.Logf("checked %d files for deprecated exported names", scanned)
}

// isDeprecated reports whether any comment group in cgs has a paragraph that
// starts with "Deprecated:", the form go doc and linters recognise.
func isDeprecated(cgs ...*ast.CommentGroup) bool {
	for _, cg := range cgs {
		if cg == nil {
			continue
		}
		for _, para := range strings.Split(cg.Text(), "\n\n") {
			if strings.HasPrefix(strings.TrimSpace(para), "Deprecated:") {
				return true
			}
		}
	}
	return false
}

// deprecatedDecls returns one finding for each exported declaration in file
// whose doc comment marks it deprecated: the package clause, types, functions,
// methods of exported types, constants, variables, and the exported fields and
// methods of exported struct and interface types. The doc comment of a
// grouped declaration applies to every exported name in the group, and an
// embedded field or interface is reported by its type's name.
func deprecatedDecls(fset *token.FileSet, rel string, file *ast.File) []docGap {
	var out []docGap
	add := func(pos token.Pos, what string) {
		out = append(out, docGap{file: rel, line: fset.Position(pos).Line, what: what})
	}
	if isDeprecated(file.Doc) {
		add(file.Package, "package "+file.Name.Name)
	}
	for _, decl := range file.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			if !d.Name.IsExported() || !isDeprecated(d.Doc) {
				continue
			}
			if d.Recv == nil {
				add(d.Pos(), "func "+d.Name.Name)
				continue
			}
			if recv := receiverTypeName(d.Recv); ast.IsExported(recv) {
				add(d.Pos(), "method "+recv+"."+d.Name.Name)
			}
		case *ast.GenDecl:
			for _, spec := range d.Specs {
				switch sp := spec.(type) {
				case *ast.TypeSpec:
					if !sp.Name.IsExported() {
						continue
					}
					if isDeprecated(sp.Doc, d.Doc) {
						add(sp.Pos(), "type "+sp.Name.Name)
					}
					out = append(out, deprecatedMembers(fset, rel, sp)...)
				case *ast.ValueSpec:
					kind := "var "
					if d.Tok == token.CONST {
						kind = "const "
					}
					deprecated := isDeprecated(sp.Doc, sp.Comment, d.Doc)
					if !deprecated {
						continue
					}
					for _, name := range sp.Names {
						if name.IsExported() {
							add(name.Pos(), kind+name.Name)
						}
					}
				}
			}
		}
	}
	return out
}

// deprecatedMembers returns the deprecated exported fields of struct type sp
// and the deprecated methods of interface type sp.
func deprecatedMembers(fset *token.FileSet, rel string, sp *ast.TypeSpec) []docGap {
	var list *ast.FieldList
	kind := "field "
	switch tt := sp.Type.(type) {
	case *ast.StructType:
		list = tt.Fields
	case *ast.InterfaceType:
		list = tt.Methods
		kind = "method "
	}
	if list == nil {
		return nil
	}
	var out []docGap
	for _, f := range list.List {
		if !isDeprecated(f.Doc, f.Comment) {
			continue
		}
		if len(f.Names) == 0 {
			// An embedded field or interface: its name is its type's name.
			if name := embeddedTypeName(f.Type); ast.IsExported(name) {
				out = append(out, docGap{file: rel, line: fset.Position(f.Type.Pos()).Line,
					what: "embedded " + sp.Name.Name + "." + name})
			}
			continue
		}
		for _, name := range f.Names {
			if name.IsExported() {
				out = append(out, docGap{file: rel, line: fset.Position(name.Pos()).Line,
					what: kind + sp.Name.Name + "." + name.Name})
			}
		}
	}
	return out
}

// embeddedTypeName is the name an embedded field or interface is known by:
// its type's name, without a pointer, a package qualifier or type arguments.
func embeddedTypeName(expr ast.Expr) string {
	for {
		switch e := expr.(type) {
		case *ast.StarExpr:
			expr = e.X
		case *ast.IndexExpr:
			expr = e.X
		case *ast.IndexListExpr:
			expr = e.X
		case *ast.ParenExpr:
			expr = e.X
		case *ast.SelectorExpr:
			return e.Sel.Name
		case *ast.Ident:
			return e.Name
		default:
			return ""
		}
	}
}

// TestDeprecatedNamesCheckerFindsEachKind feeds the checker planted sources: one
// deprecated declaration of each kind is found once, while an unexported
// name, a member of an unexported type, and "Deprecated:" in the middle of a
// paragraph are not.
func TestDeprecatedNamesCheckerFindsEachKind(t *testing.T) {
	const src = `// Package planted is a fixture.
//
// Deprecated: use another package.
package planted

// T is a type.
//
// Deprecated: use U.
type T struct {
	// F is a field.
	//
	// Deprecated: use G.
	F int

	// G is a field.
	G int // Deprecated: use H.

	// f is unexported.
	//
	// Deprecated: ignored.
	f int

	// Base is embedded.
	//
	// Deprecated: embed Other.
	*Base

	io.Reader // Deprecated: embed io.ReadCloser.

	// base is embedded and unexported.
	//
	// Deprecated: ignored.
	base
}

// I is an interface.
type I interface {
	// M is a method.
	//
	// Deprecated: use N.
	M()

	// Deprecated: embed Writer.
	Stringer
}

// Fn is a function.
//
// Deprecated: use Gn.
func Fn() {}

// Meth is a method.
//
// Deprecated: use Other.
func (T) Meth() {}

// C is a constant.
//
// Deprecated: use D.
const C = 1

// V is a variable.
//
// Deprecated: use W.
var V = 1

const (
	// E is grouped.
	//
	// Deprecated: use F.
	E = 2
	// Mid mentions the word mid-paragraph. Deprecated: is not at the start.
	Mid = 3
)

// The group's comment applies to each name in it.
//
// Deprecated: use the H constants.
const (
	GA = 4
	GB = 5
	gc = 6
)

// Deprecated: use the new types.
type (
	TA int
	TB int
)

// unexported is not part of the API.
//
// Deprecated: ignored.
func unexported() {}

// u is an unexported type.
type u struct {
	// X is a field of an unexported type, out of the API.
	//
	// Deprecated: ignored.
	X int
}

// Plain says nothing deprecated. It is not Deprecated: in this sentence.
func Plain() {}
`
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "planted.go", src, parser.ParseComments)
	if err != nil {
		t.Fatalf("parse planted source: %v", err)
	}
	got := map[string]int{}
	for _, g := range deprecatedDecls(fset, "planted.go", file) {
		got[g.what]++
	}
	want := []string{
		"package planted", "type T", "field T.F", "field T.G", "method I.M",
		"func Fn", "method T.Meth", "const C", "var V", "const E",
		"embedded T.Base", "embedded T.Reader", "embedded I.Stringer",
		"const GA", "const GB", "type TA", "type TB",
	}
	for _, w := range want {
		if got[w] != 1 {
			t.Errorf("%s: %d findings, want 1", w, got[w])
		}
		delete(got, w)
	}
	for what, n := range got {
		t.Errorf("unexpected finding %s (%d)", what, n)
	}
}
