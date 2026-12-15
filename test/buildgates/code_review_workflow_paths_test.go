package buildgates

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"
)

// TestNonCodePathsClassesCIConfigAsNotCode: the template's NON_CODE_PATHS
// (v5.21.0) is the boundary of what no model reads. Workflow, action and
// other CI configuration is not code there (the gate still needs an
// allowlisted approval of a workflow change); source, scripts and data files
// stay code.
func TestNonCodePathsClassesCIConfigAsNotCode(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", "code-review.yml"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^  NON_CODE_PATHS: '([^']*)'$`).FindSubmatch(b)
	if m == nil {
		t.Fatal("code-review.yml has no NON_CODE_PATHS")
	}
	rx := regexp.MustCompile(string(m[1]))
	for _, p := range []string{
		"deploy/values.yaml", "pkg/x/ROADMAP.txt", "pkg/x/x.go", "scripts/release.sh", "internal/a/config.json",
	} {
		if rx.MatchString(p) {
			t.Errorf("%s is classed as non-code", p)
		}
	}
	for _, p := range []string{
		".github/workflows/ci.yml", ".github/workflows/release.yaml",
		".github/actions/setup/action.yml", ".github/actions/setup/action.yaml",
		".devcontainer/devcontainer.json",
		".github/dependabot.yml", ".github/actionlint.yaml", ".github/CODEOWNERS",
		".github/ISSUE_TEMPLATE/bug.md", "README.md", "docs/a.md", "config.toml",
		"CHANGELOG.md", "LICENSE", "changelog.d/1.md", "docs/changelog.d/1.txt",
		".github/CHANGELOG.md", ".gitignore", "pkg/.gitignore", ".env.example", "deploy/app.env.example",
	} {
		if !rx.MatchString(p) {
			t.Errorf("%s is classed as code", p)
		}
	}
}
