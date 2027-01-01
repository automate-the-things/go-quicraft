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
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const (
	quicImportPath   = "github.com/quic-go/quic-go"
	shamirImportPath = "github.com/jeremyhahn/go-quicraft/pkg/crypto/shamir"
	sealImportPath   = "github.com/jeremyhahn/go-quicraft/pkg/seal"
	// sealSharesType is the type of package seal that carries Shamir shares.
	sealSharesType = "ShamirInitResult"
)

// protobufImportPaths are the module paths of the Go protobuf runtimes.
var protobufImportPaths = []string{
	"google.golang.org/protobuf",
	"github.com/golang/protobuf",
	"github.com/gogo/protobuf",
}

// embeddedDatabaseNames are names that the module path of a well-known
// embedded database, or of a binding to one, contains.
var embeddedDatabaseNames = []string{
	"pebble", "bbolt", "boltdb", "badger", "leveldb", "rocksdb", "sqlite",
	"lmdb", "buntdb", "nutsdb", "bitcask",
}

// walkLibraryFiles parses each non-test Go file in dir with mode and passes it
// to visit. Build tags are not evaluated, so every platform's files count.
// With recurse false only the files directly in dir are read.
func walkLibraryFiles(dir string, recurse bool, mode parser.Mode, visit func(p string, file *ast.File) error) error {
	fset := token.NewFileSet()
	return filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if p != dir && (!recurse || d.Name() == "testdata") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, p, nil, mode)
		if err != nil {
			return err
		}
		return visit(p, file)
	})
}

// libraryImportersOf returns "file imports path" for each file of
// walkLibraryFiles that imports one of paths or a package below one.
func libraryImportersOf(dir string, recurse bool, paths ...string) ([]string, error) {
	var found []string
	err := walkLibraryFiles(dir, recurse, parser.ImportsOnly, func(p string, file *ast.File) error {
		for _, spec := range file.Imports {
			got, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return err
			}
			for _, want := range paths {
				if got == want || strings.HasPrefix(got, want+"/") {
					found = append(found, filepath.ToSlash(p)+" imports "+got)
				}
			}
		}
		return nil
	})
	return found, err
}

func mustLibraryImportersOf(t *testing.T, dir string, recurse bool, paths ...string) []string {
	t.Helper()
	found, err := libraryImportersOf(dir, recurse, paths...)
	if err != nil {
		t.Fatalf("read the imports under %s: %v", dir, err)
	}
	return found
}

// sealSharesUsersOf returns "file names seal.ShamirInitResult" for each file
// of walkLibraryFiles that names that type, whatever name the file gives the
// import of package seal.
func sealSharesUsersOf(t *testing.T, dir string, recurse bool) []string {
	t.Helper()
	var found []string
	err := walkLibraryFiles(dir, recurse, parser.SkipObjectResolution, func(p string, file *ast.File) error {
		local := ""
		for _, spec := range file.Imports {
			// Unquoted, so that a raw or escaped spelling counts too.
			imported, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return err
			}
			if imported != sealImportPath {
				continue
			}
			local = "seal"
			if spec.Name != nil {
				local = spec.Name.Name
			}
		}
		if local == "" {
			return nil
		}
		used := false
		ast.Inspect(file, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.SelectorExpr:
				if x, ok := n.X.(*ast.Ident); ok && x.Name == local && n.Sel.Name == sealSharesType {
					used = true
				}
			case *ast.Ident:
				// A dot import names the type without a selector.
				if local == "." && n.Name == sealSharesType {
					used = true
				}
			}
			return !used
		})
		if used {
			found = append(found, filepath.ToSlash(p)+" names seal."+sealSharesType)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("read the files under %s: %v", dir, err)
	}
	return found
}

// embeddedDatabasesInGoMod returns each word of a go.mod, comments left out,
// that names an embedded database, so require, replace and tool lines count,
// direct or indirect.
func embeddedDatabasesInGoMod(goMod string) []string {
	var found []string
	for line := range strings.Lines(goMod) {
		code, _, _ := strings.Cut(line, "//")
		for _, word := range strings.Fields(code) {
			if slices.ContainsFunc(embeddedDatabaseNames, func(name string) bool {
				return strings.Contains(strings.ToLower(word), name)
			}) {
				found = append(found, word)
			}
		}
	}
	return found
}

// TestNoProtobufInLibraryPackages: no library package imports a protobuf
// runtime (docs/SPEC.md wire-protocol). go.mod may still list one as an
// indirect requirement of a dependency.
func TestNoProtobufInLibraryPackages(t *testing.T) {
	pkgDir := filepath.Join(repoRoot, "pkg")
	if len(mustLibraryImportersOf(t, pkgDir, true, quicImportPath)) == 0 {
		t.Fatalf("the scan of %s found no import of %s, which the transport uses: it cannot see imports", pkgDir, quicImportPath)
	}
	for _, f := range mustLibraryImportersOf(t, pkgDir, true, protobufImportPaths...) {
		t.Errorf("%s; the wire format uses no protobuf (docs/SPEC.md wire-protocol)", f)
	}

	planted := t.TempDir()
	writeTreeFile(t, planted, "wire/a.go", "package wire\n\nimport _ \"google.golang.org/protobuf/proto\"\n")
	writeTreeFile(t, planted, "wire/b_plan9.go", "//go:build plan9\n\npackage wire\n\nimport _ \"github.com/golang/protobuf/proto\"\n")
	writeTreeFile(t, planted, "wire/a_test.go", "package wire\n\nimport _ \"google.golang.org/protobuf/proto\"\n")
	writeTreeFile(t, planted, "wire/c.go", "package wire\n\nimport _ \"google.golang.org/protobuffer\"\n")
	got := mustLibraryImportersOf(t, planted, true, protobufImportPaths...)
	if len(got) != 2 || !strings.Contains(got[0], "a.go imports ") || !strings.Contains(got[1], "b_plan9.go imports ") {
		t.Errorf("the check reports %q for a planted tree, want a.go and b_plan9.go", got)
	}
}

// TestNoEmbeddedKVDependency: the library's module names none of the
// well-known embedded databases in embeddedDatabaseNames (docs/SPEC.md
// log-storage). It is a list of names, so a store that is not on it passes:
// add the name of any other one here.
func TestNoEmbeddedKVDependency(t *testing.T) {
	goMod := readFile(t, filepath.Join(repoRoot, "go.mod"))
	if !strings.Contains(goMod, quicImportPath+" v") {
		t.Fatalf("go.mod does not require %s: this is not the library's module file", quicImportPath)
	}
	for _, m := range embeddedDatabasesInGoMod(goMod) {
		t.Errorf("go.mod names %s; the log store uses no embedded database (docs/SPEC.md log-storage)", m)
	}

	for _, m := range []string{
		"github.com/cockroachdb/pebble", "go.etcd.io/bbolt", "github.com/boltdb/bolt",
		"github.com/dgraph-io/badger/v4", "github.com/syndtr/goleveldb",
		"github.com/linxGnu/grocksdb", "github.com/mattn/go-sqlite3",
		"github.com/bmatsuo/lmdb-go", "github.com/tidwall/buntdb",
		"github.com/nutsdb/nutsdb", "git.mills.io/prologic/bitcask",
	} {
		for _, planted := range []string{
			goMod + "\nrequire " + m + " v1.0.0\n",
			goMod + "\nrequire (\n\t" + m + " v1.0.0 // indirect\n)\n",
			goMod + "\nreplace example.com/kv => " + m + " v1.0.0\n",
		} {
			if got := embeddedDatabasesInGoMod(planted); !slices.Contains(got, m) {
				t.Errorf("the check reports %q for a go.mod that names %s", got, m)
			}
		}
	}
	if got := embeddedDatabasesInGoMod("// not pebble\nrequire example.com/x v1.0.0 // replaces bbolt\n"); len(got) != 0 {
		t.Errorf("the check reports %q for names in comments only", got)
	}
}

// shamirImportersInEngine returns the non-test files of the host package
// (directly in pkgDir), the engine's internal packages and the log store that
// import the Shamir package.
func shamirImportersInEngine(t *testing.T, pkgDir string) []string {
	t.Helper()
	found := mustLibraryImportersOf(t, pkgDir, false, shamirImportPath)
	for _, dir := range []string{"internal", "logdb"} {
		found = append(found, mustLibraryImportersOf(t, filepath.Join(pkgDir, dir), true, shamirImportPath)...)
	}
	return found
}

// shamirShareUsersInEngine returns the files of shamirImportersInEngine, and
// those in the same directories that name the type of package seal that
// carries shares.
func shamirShareUsersInEngine(t *testing.T, pkgDir string) []string {
	t.Helper()
	found := append(shamirImportersInEngine(t, pkgDir), sealSharesUsersOf(t, pkgDir, false)...)
	for _, dir := range []string{"internal", "logdb"} {
		found = append(found, sealSharesUsersOf(t, filepath.Join(pkgDir, dir), true)...)
	}
	return found
}

// TestShamirNotImportedByEngineOrLogDB: the host, the engine and the log store
// neither import the Shamir package nor name seal.ShamirInitResult, whose
// Shares field carries shares (docs/SPEC.md shamir-primitive).
func TestShamirNotImportedByEngineOrLogDB(t *testing.T) {
	pkgDir := filepath.Join(repoRoot, "pkg")
	if len(mustLibraryImportersOf(t, filepath.Join(pkgDir, "seal"), true, shamirImportPath)) == 0 {
		t.Fatalf("the scan found no import of %s in pkg/seal, which uses it: the check cannot see one elsewhere", shamirImportPath)
	}
	if !strings.Contains(readFile(t, filepath.Join(pkgDir, "seal", "shamir.go")), "\ntype "+sealSharesType+" struct {") {
		t.Fatalf("pkg/seal/shamir.go declares no type %s: the check looks for a name that is gone", sealSharesType)
	}
	for _, f := range shamirShareUsersInEngine(t, pkgDir) {
		t.Errorf("%s; the engine never persists Shamir shares (docs/SPEC.md shamir-primitive)", f)
	}

	const (
		importsShamir = "package p\n\nimport _ \"" + shamirImportPath + "\"\n"
		sealImport    = "\"" + sealImportPath + "\"\n\n"
	)
	planted := t.TempDir()
	for f, src := range map[string]string{
		"host_shares.go":            importsShamir,
		"internal/engine/shares.go": importsShamir,
		"logdb/waldb/shares.go":     importsShamir,
		"seal/shamir.go":            importsShamir,
		"host_result.go":            "package p\n\nimport " + sealImport + "var r seal.ShamirInitResult\n",
		"internal/engine/result.go": "package p\n\nimport s " + sealImport + "func f(r *s.ShamirInitResult) { _ = r.Shares }\n",
		"logdb/waldb/result.go":     "package p\n\nimport . " + sealImport + "var r ShamirInitResult\n",
		"logdb/waldb/raw.go":        "package p\n\nimport `" + sealImportPath + "`\n\nvar r seal.ShamirInitResult\n",
		"logdb/waldb/escaped.go":    "package p\n\nimport \"" + strings.Replace(sealImportPath, "/", `\x2f`, 1) + "\"\n\nvar r seal.ShamirInitResult\n",
		"logdb/waldb/clean.go":      "package p\n\nimport " + sealImport + "var r seal.Other\n",
		"seal/result.go":            "package p\n\nimport " + sealImport + "var r seal.ShamirInitResult\n",
	} {
		writeTreeFile(t, planted, f, src)
	}
	var got []string
	for _, f := range shamirShareUsersInEngine(t, planted) {
		got = append(got, strings.TrimPrefix(f, filepath.ToSlash(planted)+"/"))
	}
	slices.Sort(got)
	want := []string{
		"host_result.go names seal.ShamirInitResult",
		"host_shares.go imports " + shamirImportPath,
		"internal/engine/result.go names seal.ShamirInitResult",
		"internal/engine/shares.go imports " + shamirImportPath,
		"logdb/waldb/escaped.go names seal.ShamirInitResult",
		"logdb/waldb/raw.go names seal.ShamirInitResult",
		"logdb/waldb/result.go names seal.ShamirInitResult",
		"logdb/waldb/shares.go imports " + shamirImportPath,
	}
	if !slices.Equal(got, want) {
		t.Errorf("the check reports %q for a planted tree, want %q", got, want)
	}
}
