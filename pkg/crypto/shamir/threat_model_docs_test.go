package shamir

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// threatModelPath is docs/threat-model.md, relative to this package.
const threatModelPath = "../../../docs/threat-model.md"

// backtickIdent matches a backticked exported Go identifier with no package
// qualifier, such as `SplitBytes`; `enclave.Allocator` and `shamir` do not
// match.
var backtickIdent = regexp.MustCompile("`([A-Z][A-Za-z0-9_]*)`")

// exportedFuncs returns the names of the exported top-level functions declared
// in the package's non-test files: the Shamir functions that exist today.
func exportedFuncs(t *testing.T) map[string]bool {
	t.Helper()
	fset := token.NewFileSet()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("listing package files: %v", err)
	}
	funcs := make(map[string]bool)
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parsing %s: %v", name, err)
		}
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Recv != nil || !fd.Name.IsExported() {
				continue
			}
			funcs[fd.Name.Name] = true
		}
	}
	if len(funcs) == 0 {
		t.Fatal("no exported functions found in package shamir")
	}
	return funcs
}

// threatModelLine returns the one line of the threat model that starts with
// prefix, and fails the test if there is not exactly one.
func threatModelLine(t *testing.T, doc, prefix string) string {
	t.Helper()
	var found []string
	for _, line := range strings.Split(doc, "\n") {
		if strings.HasPrefix(line, prefix) {
			found = append(found, line)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%s: want exactly one line starting %q, found %d", threatModelPath, prefix, len(found))
	}
	return found[0]
}

func namesIn(line string) []string {
	var names []string
	for _, m := range backtickIdent.FindAllStringSubmatch(line, -1) {
		names = append(names, m[1])
	}
	return names
}

func sortedKeys(m map[string]bool) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// TestThreatModelNamesTheShamirFunctionsThatExist checks the threat model's
// "Secret-sharing primitives" property against the code (#1605): every
// function it names is an exported function of this package, and every
// exported function of this package is named there, so the list can neither
// claim a function that is gone nor omit one that was added. The functions the
// Assets table and T10 rely on must exist too.
func TestThreatModelNamesTheShamirFunctionsThatExist(t *testing.T) {
	raw, err := os.ReadFile(threatModelPath)
	if err != nil {
		t.Fatalf("reading the threat model: %v", err)
	}
	doc := string(raw)
	funcs := exportedFuncs(t)

	listed := make(map[string]bool)
	for _, n := range namesIn(threatModelLine(t, doc, "- **Secret-sharing primitives.**")) {
		// "the `With` forms" names the allocator-taking suffix, not a function.
		if n == "With" {
			continue
		}
		listed[n] = true
	}
	for _, n := range sortedKeys(listed) {
		if !funcs[n] {
			t.Errorf("threat model lists `%s`, which package shamir does not export", n)
		}
	}
	for _, n := range sortedKeys(funcs) {
		if !listed[n] {
			t.Errorf("package shamir exports %s, which the threat model's Secret-sharing primitives list omits", n)
		}
	}

	for _, prefix := range []string{"| Correct Shamir primitives |", "| T10 |"} {
		names := namesIn(threatModelLine(t, doc, prefix))
		if len(names) == 0 {
			t.Errorf("threat model line %q names no Shamir function", prefix)
		}
		for _, n := range names {
			if !funcs[n] {
				t.Errorf("threat model line %q names `%s`, which package shamir does not export", prefix, n)
			}
		}
	}
}
