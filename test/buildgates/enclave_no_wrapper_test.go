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
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const enclaveImportPath = "github.com/jeremyhahn/go-enclave"

// enclaveHandleTypes are the go-enclave types that hold key material. Memory
// was one until go-enclave v0.10; its return would count again.
var enclaveHandleTypes = map[string]bool{"ByteAccess": true, "Sealed": true, "Memory": true}

// enclaveOneFieldRecords are the structs whose only field is an enclave handle
// but that are not wrappers, by file under pkg/ and type name. Credentials is
// the argument record every SealingStrategy takes: it has no methods, and its
// one exported field hands the caller the enclave.Sealed itself.
var enclaveOneFieldRecords = map[string]bool{"seal/strategy.go Credentials": true}

// enclaveWrapper is one type declaration that renames or wraps an enclave
// handle type: its key, "file name" with the file relative to the scanned
// directory, and a description with its position.
type enclaveWrapper struct{ key, desc string }

// enclaveImportName returns the name file uses for go-enclave: "enclave", the
// name the import gives it, or "" when the file does not import it.
func enclaveImportName(file *ast.File) string {
	for _, spec := range file.Imports {
		if p, err := strconv.Unquote(spec.Path.Value); err != nil || p != enclaveImportPath {
			continue
		}
		if spec.Name != nil {
			return spec.Name.Name
		}
		return "enclave"
	}
	return ""
}

// isEnclaveHandle reports whether expr is an enclave handle type, or a pointer
// to one, in a file that imports go-enclave as pkg.
func isEnclaveHandle(expr ast.Expr, pkg string) bool {
	switch e := expr.(type) {
	case *ast.ParenExpr:
		return isEnclaveHandle(e.X, pkg)
	case *ast.StarExpr:
		return isEnclaveHandle(e.X, pkg)
	case *ast.SelectorExpr:
		x, ok := e.X.(*ast.Ident)
		return ok && x.Name == pkg && enclaveHandleTypes[e.Sel.Name]
	case *ast.Ident:
		return pkg == "." && enclaveHandleTypes[e.Name]
	}
	return false
}

// enclaveWrapperKind says how a type declaration renames or wraps an enclave
// handle type: as an alias, as a defined type, or as a struct or interface
// with nothing else in it. It returns "" when it does not.
func enclaveWrapperKind(spec *ast.TypeSpec, pkg string) string {
	var only *ast.FieldList
	var kind string
	switch typ := spec.Type.(type) {
	case *ast.StructType:
		only, kind = typ.Fields, "a struct that only wraps"
	case *ast.InterfaceType:
		only, kind = typ.Methods, "an interface that only embeds"
	default:
		switch {
		case !isEnclaveHandle(spec.Type, pkg):
			return ""
		case spec.Assign.IsValid():
			return "an alias of"
		}
		return "a defined type over"
	}
	if len(only.List) == 1 && len(only.List[0].Names) <= 1 && isEnclaveHandle(only.List[0].Type, pkg) {
		return kind
	}
	return ""
}

// enclaveWrappers returns the type declarations in the non-test Go files under
// dir that rename or wrap an enclave handle type, and the number of those
// files that import go-enclave. Build tags are not evaluated.
func enclaveWrappers(dir string) (found []enclaveWrapper, importers int, err error) {
	fset := token.NewFileSet()
	err = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, p, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		pkg := enclaveImportName(file)
		if pkg == "" {
			return nil
		}
		importers++
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(n ast.Node) bool {
			if spec, ok := n.(*ast.TypeSpec); ok {
				if kind := enclaveWrapperKind(spec, pkg); kind != "" {
					found = append(found, enclaveWrapper{
						key:  filepath.ToSlash(rel) + " " + spec.Name.Name,
						desc: fmt.Sprintf("%s: %s is %s an enclave type", fset.Position(spec.Pos()), spec.Name.Name, kind),
					})
				}
			}
			return true
		})
		return nil
	})
	return found, importers, err
}

// goModNamesMemguard reports whether a go.mod names a memguard module outside
// a comment.
func goModNamesMemguard(goMod string) bool {
	for line := range strings.Lines(goMod) {
		code, _, _ := strings.Cut(line, "//")
		if strings.Contains(strings.ToLower(code), "memguard") {
			return true
		}
	}
	return false
}

// TestEnclaveTypesNeverAliasedOrWrapped: the library uses go-enclave's handle
// types directly, under their own names, and no second enclave library
// (docs/SPEC.md memory-enclave).
func TestEnclaveTypesNeverAliasedOrWrapped(t *testing.T) {
	pkgDir := filepath.Join(repoRoot, "pkg")
	found, importers, err := enclaveWrappers(pkgDir)
	if err != nil {
		t.Fatalf("scan %s: %v", pkgDir, err)
	}
	if importers == 0 {
		t.Fatalf("no file under %s imports %s: the check has nothing to look at", pkgDir, enclaveImportPath)
	}
	records := map[string]bool{}
	for _, w := range found {
		if enclaveOneFieldRecords[w.key] && strings.Contains(w.desc, " is a struct ") {
			records[w.key] = true
			continue
		}
		t.Errorf("%s; use the enclave type directly (docs/SPEC.md memory-enclave)", w.desc)
	}
	for key := range enclaveOneFieldRecords {
		if !records[key] {
			t.Errorf("enclaveOneFieldRecords lists %s, which is no longer a one-field struct; remove it", key)
		}
	}

	goMod := readFile(t, filepath.Join(repoRoot, "go.mod"))
	if !strings.Contains(goMod, enclaveImportPath+" v") {
		t.Fatalf("go.mod does not require %s: this is not the library's module file", enclaveImportPath)
	}
	if goModNamesMemguard(goMod) {
		t.Errorf("go.mod names memguard; key material is held by go-enclave only (docs/SPEC.md memory-enclave)")
	}
	if !goModNamesMemguard(goMod + "\nrequire github.com/awnumar/memguard v0.22.5 // indirect\n") {
		t.Errorf("the check passes a go.mod that requires memguard")
	}

	const plain = "import \"" + enclaveImportPath + "\"\n\n"
	for _, tc := range []struct{ name, src, want string }{
		{"alias", plain + "type K = enclave.Sealed", "K is an alias of"},
		{"defined type", plain + "type K enclave.ByteAccess", "K is a defined type over"},
		{"pointer", plain + "type K = *enclave.Memory", "K is an alias of"},
		{"grouped", plain + "type (\n\tA int\n\tK = enclave.Sealed\n)", "K is an alias of"},
		{"local", plain + "func f() {\n\ttype K = enclave.Sealed\n}", "K is an alias of"},
		{"one-field struct", plain + "type K struct{ v enclave.Sealed }", "K is a struct that only wraps"},
		{"exported field", plain + "type K struct{ V enclave.Sealed }", "K is a struct that only wraps"},
		{"embedding struct", plain + "type K struct{ enclave.ByteAccess }", "K is a struct that only wraps"},
		{"embedding interface", plain + "type K interface{ enclave.Sealed }", "K is an interface that only embeds"},
		{"renamed import", "import mem \"" + enclaveImportPath + "\"\n\ntype K = mem.Sealed", "K is an alias of"},
		{"dot import", "import . \"" + enclaveImportPath + "\"\n\ntype K = Sealed", "K is an alias of"},
		{"direct use", plain + "type K struct {\n\tepoch uint64\n\tkey enclave.Sealed\n}", ""},
		{"two handles", plain + "type K struct{ a, b enclave.Sealed }", ""},
		{"another package's type", plain + "type K = other.Sealed", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeTreeFile(t, dir, "seal/k.go", "package seal\n\n"+tc.src+"\n")
			found, importers, err := enclaveWrappers(dir)
			if err != nil || importers != 1 {
				t.Fatalf("scan of the planted file: %d importers, %v; want 1 and no error", importers, err)
			}
			switch {
			case tc.want == "" && len(found) != 0:
				t.Errorf("the check reports %v for direct use", found)
			case tc.want != "" && (len(found) != 1 || !strings.Contains(found[0].desc, tc.want)):
				t.Errorf("the check reports %v, want one report with %q", found, tc.want)
			}
		})
	}
}
