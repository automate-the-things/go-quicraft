package upgrade

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestMakeTestUpgrade_RefIsNotShellCode: make test-upgrade hands
// UPGRADE_FROM to build.sh as data. A ref carrying shell syntax is refused
// as a ref that names no commit, and the syntax in it never runs (#1512).
func TestMakeTestUpgrade_RefIsNotShellCode(t *testing.T) {
	makeBin, err := exec.LookPath("make")
	if err != nil {
		t.Fatalf("make is not on PATH: %v", err)
	}
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for name, payload := range map[string]func(marker string) string{
		"quote break":     func(m string) string { return `x";touch ` + m + `;echo "` },
		"backticks":       func(m string) string { return "x`touch " + m + "`" },
		"make reference":  func(m string) string { return "x$(shell touch " + m + ")" },
		"command subst":   func(m string) string { return "x$$(touch " + m + ")" },
		"single quote cl": func(m string) string { return `x' ; touch ` + m + ` ; '` },
	} {
		t.Run(name, func(t *testing.T) {
			marker := filepath.Join(dir, strings.ReplaceAll(name, " ", "-"))
			cmd := exec.Command(makeBin, "-s", "-C", root, "test-upgrade", "UPGRADE_FROM="+payload(marker))
			// No fetch reaches a remote: an unresolved ref fails at once.
			cmd.Env = append(cleanMakeEnv(), "GIT_ALLOW_PROTOCOL=none")
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("make test-upgrade with UPGRADE_FROM=%q passed; want a refusal\n%s", payload(marker), out)
			}
			if _, statErr := os.Stat(marker); statErr == nil {
				t.Fatalf("UPGRADE_FROM=%q ran as shell code: %s exists\n%s", payload(marker), marker, out)
			}
			if !strings.Contains(string(out), "does not name a commit") {
				t.Fatalf("make test-upgrade with UPGRADE_FROM=%q: want build.sh to refuse the ref as data\n%s", payload(marker), out)
			}
		})
	}
}

// cleanMakeEnv is this process's environment without the variables an
// enclosing make passes down, so the child make starts afresh.
func cleanMakeEnv() []string {
	var env []string
	for _, kv := range os.Environ() {
		switch strings.SplitN(kv, "=", 2)[0] {
		case "MAKEFLAGS", "MAKELEVEL", "MFLAGS", "MAKEOVERRIDES", "UPGRADE_FROM", "UPGRADE_REF":
			continue
		}
		env = append(env, kv)
	}
	return env
}
