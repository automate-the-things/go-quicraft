package shamir

import (
	"fmt"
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

// backtickName matches a backticked Go identifier, bare or qualified by a
// package name, and written with or without a call's parentheses:
// `SplitBytes`, `combineBytes`, `shamir.Missing`, `Gone()`,
// `SplitBytes(secret, n, k)`, `enclave.Allocator` and `shamir` all match.
var backtickName = regexp.MustCompile("`((?:[A-Za-z_][A-Za-z0-9_]*\\.)?[A-Za-z_][A-Za-z0-9_]*)(?:\\([^`()]*\\))?`")

// notFunctionNames are the backticked words of the checked threat model text
// that are not function names, each with the reason. Any other backticked
// identifier there, unless another package qualifies it, is read as a function
// name and must be an exported function of this package.
var notFunctionNames = map[string]string{
	"shamir": "the package's own name",
	"With":   "the allocator-taking suffix in \"the `With` forms\"",
}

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

// threatModelItem returns the threat model's list item or table row that
// starts with prefix, with the continuation lines of a list item: the lines
// after it up to a heading, a table row or the next unindented list item. A
// blank line ends the item unless the next non-blank line is indented by at
// least two spaces or a tab, which makes it a further paragraph of the item.
// It fails unless exactly one line starts with prefix.
func threatModelItem(doc, prefix string) (string, error) {
	lines := strings.Split(doc, "\n")
	at := -1
	for i, line := range lines {
		if strings.HasPrefix(line, prefix) {
			if at >= 0 {
				return "", fmt.Errorf("%s: more than one line starts %q", threatModelPath, prefix)
			}
			at = i
		}
	}
	if at < 0 {
		return "", fmt.Errorf("%s: no line starts %q", threatModelPath, prefix)
	}
	item := []string{lines[at]}
	if strings.HasPrefix(prefix, "- ") {
		rest := lines[at+1:]
	item:
		for i := 0; i < len(rest); i++ {
			if strings.TrimSpace(rest[i]) == "" {
				next := i + 1
				for next < len(rest) && strings.TrimSpace(rest[next]) == "" {
					next++
				}
				indented := next < len(rest) &&
					(strings.HasPrefix(rest[next], "  ") || strings.HasPrefix(rest[next], "\t"))
				if !indented {
					break item
				}
				i = next
			}
			if listItemStart.MatchString(rest[i]) {
				break
			}
			item = append(item, rest[i])
		}
	}
	return strings.Join(item, "\n"), nil
}

// listItemStart matches a line that ends a list item: a heading, a table row
// or the next unindented list item.
var listItemStart = regexp.MustCompile(`^(#|\||[-*+] |[0-9]+[.)] )`)

// namesIn returns the function names text claims for package shamir: every
// backticked identifier, a `shamir.`-qualified one without its qualifier. An
// identifier qualified by another package, such as `enclave.Allocator`, is
// not a function of this package, and the words of notFunctionNames are not
// function names; both are skipped.
func namesIn(text string) []string {
	var names []string
	for _, m := range backtickName.FindAllStringSubmatch(text, -1) {
		name := m[1]
		if pkg, rest, ok := strings.Cut(name, "."); ok {
			if pkg != "shamir" {
				continue
			}
			name = rest
		} else if _, skip := notFunctionNames[name]; skip {
			continue
		}
		names = append(names, name)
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

// threatModelNameProblems checks doc against funcs, the exported functions
// of this package, and returns every mismatch: a name the Secret-sharing
// primitives item lists that is not one of funcs, a function of funcs it
// omits, and a name of the Correct Shamir primitives row or T10 that is not
// one of funcs.
func threatModelNameProblems(doc string, funcs map[string]bool) []string {
	var problems []string
	item, err := threatModelItem(doc, "- **Secret-sharing primitives.**")
	if err != nil {
		return []string{err.Error()}
	}
	listed := make(map[string]bool)
	for _, n := range namesIn(item) {
		listed[n] = true
	}
	for _, n := range sortedKeys(listed) {
		if !funcs[n] {
			problems = append(problems, fmt.Sprintf("threat model lists `%s`, which package shamir does not export", n))
		}
	}
	for _, n := range sortedKeys(funcs) {
		if !listed[n] {
			problems = append(problems, fmt.Sprintf("package shamir exports %s, which the threat model's Secret-sharing primitives list omits", n))
		}
	}
	for _, prefix := range []string{"| Correct Shamir primitives |", "| T10 |"} {
		row, err := threatModelItem(doc, prefix)
		if err != nil {
			problems = append(problems, err.Error())
			continue
		}
		names := namesIn(row)
		if len(names) == 0 {
			problems = append(problems, fmt.Sprintf("threat model line %q names no Shamir function", prefix))
		}
		for _, n := range names {
			if !funcs[n] {
				problems = append(problems, fmt.Sprintf("threat model line %q names `%s`, which package shamir does not export", prefix, n))
			}
		}
	}
	return problems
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
	for _, p := range threatModelNameProblems(string(raw), exportedFuncs(t)) {
		t.Error(p)
	}
}

// TestThreatModelNameCheckReadsEveryName: the check reads a backticked
// lower-case name, a `shamir.`-qualified name and the continuation lines of
// the list item (#1202), and does not read the package's own name, another
// package's identifier or a word of notFunctionNames as a function name.
func TestThreatModelNameCheckReadsEveryName(t *testing.T) {
	funcs := map[string]bool{"SplitBytes": true, "CombineBytes": true, "VerifyShare": true}
	doc := func(first, more string) string {
		return "# Threat model\n\n- **Secret-sharing primitives.** Package `shamir` provides " + first + "\n" +
			more + "\n- **Next property.** `NotChecked`.\n\n" +
			"| Correct Shamir primitives | Depends on `SplitBytes`. |\n" +
			"| T10 | Tampering | x | `CombineBytes` refuses a zero index. | — | None. |\n"
	}
	for _, tc := range []struct {
		name, first, more string
		want              []string // a substring of each problem, in order
	}{
		{"every name on the first line", "`SplitBytes`, `CombineBytes` and `VerifyShare` (the `With` forms take an `enclave.Allocator`).", "", nil},
		{"a continuation line lists a function", "`SplitBytes` and `CombineBytes`", "  and `shamir.VerifyShare`.", nil},
		{"a lower-case name", "`SplitBytes`, `CombineBytes`, `VerifyShare` and `combineBytes`.", "",
			[]string{"lists `combineBytes`"}},
		{"a package-qualified name", "`SplitBytes`, `CombineBytes`, `VerifyShare` and `shamir.Missing`.", "",
			[]string{"lists `Missing`"}},
		{"a name on a continuation line", "`SplitBytes`, `CombineBytes`, `VerifyShare`", "and `Gone`.",
			[]string{"lists `Gone`"}},
		{"an omitted function", "`SplitBytes` and `CombineBytes`.", "",
			[]string{"exports VerifyShare"}},
		{"an indented second paragraph", "`SplitBytes`, `CombineBytes`, `VerifyShare`.", "\n  A second paragraph names `shamir.Missing`.",
			[]string{"lists `Missing`"}},
		{"an unindented paragraph after a blank line", "`SplitBytes`, `CombineBytes`, `VerifyShare`.", "\nA paragraph after the list names `Absent`.",
			nil},
		{"a name with parentheses", "`SplitBytes`, `CombineBytes`, `VerifyShare` and `Gone()`.", "",
			[]string{"lists `Gone`"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := threatModelNameProblems(doc(tc.first, tc.more), funcs)
			if len(got) != len(tc.want) {
				t.Fatalf("problems = %q, want %d matching %q", got, len(tc.want), tc.want)
			}
			for i, w := range tc.want {
				if !strings.Contains(got[i], w) {
					t.Errorf("problem %d = %q, want it to contain %q", i, got[i], w)
				}
			}
		})
	}
}
