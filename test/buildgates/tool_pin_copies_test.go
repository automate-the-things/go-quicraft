package buildgates

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// govulncheckInstallRe finds an install of govulncheck and its version. The
// version may be empty, so that a quoted or computed one is reported too.
var govulncheckInstallRe = regexp.MustCompile("golang\\.org/x/vuln/cmd/govulncheck@([^\\s\"'`;&|)]*)")

// toolPinCopyValue returns the value of the one KEY=value line of toolPinFile.
func toolPinCopyValue(t *testing.T, key string) string {
	t.Helper()
	lines := regexp.MustCompile(`(?m)^`+regexp.QuoteMeta(key)+`=(.*)$`).
		FindAllStringSubmatch(readFile(t, filepath.Join(repoRoot, toolPinFile)), -1)
	if len(lines) != 1 {
		t.Fatalf("%s has %d lines %s=value, want 1", toolPinFile, len(lines), key)
	}
	if lines[0][1] == "" {
		t.Fatalf("%s: %s is empty", toolPinFile, key)
	}
	return lines[0][1]
}

// govulncheckPinProblems returns one line for every govulncheck install in the
// workflow texts, by file name, that does not name the wanted version, and one
// line when there is no install at all.
func govulncheckPinProblems(workflows map[string]string, want string) []string {
	var problems []string
	found := 0
	for _, name := range slices.Sorted(maps.Keys(workflows)) {
		for _, m := range govulncheckInstallRe.FindAllStringSubmatch(workflows[name], -1) {
			found++
			if m[1] != want {
				problems = append(problems, fmt.Sprintf(
					"%s installs govulncheck@%s, want GOVULNCHECK_VERSION of %s, %s", name, m[1], toolPinFile, want))
			}
		}
	}
	if found == 0 {
		problems = append(problems, "none found: no workflow installs a pinned govulncheck")
	}
	return problems
}

func TestToolPinCopies_GovulncheckInWorkflows(t *testing.T) {
	dir := filepath.Join(repoRoot, ".github", "workflows")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("list the workflows: %v", err)
	}
	workflows := map[string]string{}
	for _, e := range entries {
		if ext := filepath.Ext(e.Name()); !e.IsDir() && (ext == ".yml" || ext == ".yaml") {
			workflows[e.Name()] = readFile(t, filepath.Join(dir, e.Name()))
		}
	}
	for _, p := range govulncheckPinProblems(workflows, toolPinCopyValue(t, "GOVULNCHECK_VERSION")) {
		t.Error(p)
	}

	const want = "v1.2.3"
	install := func(version string) string {
		return "        run: go install golang.org/x/vuln/cmd/govulncheck@" + version + "\n"
	}
	for _, tc := range []struct {
		name, text string
		problem    []string // what the one problem names; nil for no problem
	}{
		{"right version", install(want), nil},
		{"right version in quotes", `run: "go install golang.org/x/vuln/cmd/govulncheck@` + want + `"`, nil},
		{"another version", install("v1.2.2"), []string{"a.yml", "govulncheck@v1.2.2,"}},
		{"latest", install("latest"), []string{"a.yml", "govulncheck@latest,"}},
		{"wanted version as prefix", install(want + "4"), []string{"a.yml", "govulncheck@v1.2.34,"}},
		{"wrong one behind a right one", install(want) + install("v1.2.2"), []string{"a.yml", "govulncheck@v1.2.2,"}},
		{"no pin", "        run: make security\n", []string{"none found"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := govulncheckPinProblems(map[string]string{"a.yml": tc.text}, want)
			if tc.problem == nil {
				if len(got) != 0 {
					t.Fatalf("problems %q, want none", got)
				}
				return
			}
			if len(got) != 1 {
				t.Fatalf("problems %q, want one", got)
			}
			for _, part := range tc.problem {
				if !strings.Contains(got[0], part) {
					t.Errorf("problem %q does not name %q", got[0], part)
				}
			}
		})
	}
}

func TestToolPinCopies_DevcontainerGoImage(t *testing.T) {
	const file = ".devcontainer/devcontainer.json"
	var dc struct {
		Build struct {
			Args struct {
				GoImage string `json:"GO_IMAGE"`
			} `json:"args"`
		} `json:"build"`
	}
	if err := json.Unmarshal([]byte(readFile(t, filepath.Join(repoRoot, file))), &dc); err != nil {
		t.Fatalf("parse %s: %v", file, err)
	}
	got := dc.Build.Args.GoImage
	if got == "" {
		t.Fatalf("%s: build.args.GO_IMAGE is missing or empty", file)
	}
	if !strings.Contains(got, "@sha256:") {
		t.Errorf("%s: build.args.GO_IMAGE %q is not pinned by digest", file, got)
	}
	if want := toolPinCopyValue(t, "GO_IMAGE"); got != want {
		t.Errorf("%s: build.args.GO_IMAGE is %q, but GO_IMAGE of %s is %q; change %s to match",
			file, got, toolPinFile, want, file)
	}
}
