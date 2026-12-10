package buildgates

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

// goTestPkgsSelection is the GO_TEST_PKGS value the set case passes: two
// root-module packages, as CI template v1.86.0 hands make a PR's packages.
var goTestPkgsSelection = []string{"./pkg/proto/", "./pkg/config/"}

// goTestPkgsEnv is the test process's environment without anything that
// could carry a package selection or a parent make's variables into make.
func goTestPkgsEnv(set bool) []string {
	var env []string
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		switch name {
		case "GO_TEST_PKGS", "SHARD_PKGS", "MAKEFLAGS", "MFLAGS", "MAKELEVEL", "MAKEOVERRIDES":
			continue
		}
		env = append(env, kv)
	}
	if set {
		env = append(env, "GO_TEST_PKGS="+strings.Join(goTestPkgsSelection, " "))
	}
	return env
}

// runMakeForPkgs runs make with args in the repository root, with or without
// GO_TEST_PKGS, and returns its output.
func runMakeForPkgs(t *testing.T, set bool, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "make", append([]string{"--no-print-directory"}, args...)...)
	cmd.Dir = repoRoot
	cmd.Env = goTestPkgsEnv(set)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("make %s (GO_TEST_PKGS set=%v): %v\n%s", strings.Join(args, " "), set, err, out)
	}
	return string(out)
}

// lineWith returns the first output line containing marker, failing the test
// when there is none.
func lineWith(t *testing.T, out, marker string) string {
	t.Helper()
	for line := range strings.SplitSeq(out, "\n") {
		if strings.Contains(line, marker) {
			return line
		}
	}
	t.Fatalf("no line contains %q in:\n%s", marker, out)
	return ""
}

// assertPkgList checks one command line: unset it names ./... and no selected
// package; set it names every selected package and not ./....
func assertPkgList(t *testing.T, line string, set bool) {
	t.Helper()
	fields := strings.Fields(strings.NewReplacer("'", " ", ")", " ", ";", " ").Replace(line))
	has := func(p string) bool {
		for _, f := range fields {
			if f == p {
				return true
			}
		}
		return false
	}
	if set {
		for _, p := range goTestPkgsSelection {
			if !has(p) {
				t.Errorf("GO_TEST_PKGS set: %q does not name %s", line, p)
			}
		}
		if has("./...") {
			t.Errorf("GO_TEST_PKGS set: %q still names ./...", line)
		}
		return
	}
	if !has("./...") {
		t.Errorf("GO_TEST_PKGS unset: %q does not name ./...", line)
	}
	for _, p := range goTestPkgsSelection {
		if has(p) {
			t.Errorf("GO_TEST_PKGS unset: %q names %s", line, p)
		}
	}
}

// TestGoTestPkgsSelectsPackages holds the unit, race, coverage and lint
// targets to GO_TEST_PKGS: set, they run only the selected packages; unset,
// every package, as before the variable existed.
func TestGoTestPkgsSelectsPackages(t *testing.T) {
	for _, set := range []bool{false, true} {
		name := "unset"
		if set {
			name = "set"
		}
		t.Run(name, func(t *testing.T) {
			t.Run("test", func(t *testing.T) {
				assertPkgList(t, lineWith(t, runMakeForPkgs(t, set, "-n", "test"), " test -race "), set)
			})
			t.Run("vet", func(t *testing.T) {
				assertPkgList(t, lineWith(t, runMakeForPkgs(t, set, "-n", "vet"), " vet "), set)
			})
			t.Run("coverage-shard", func(t *testing.T) {
				out := runMakeForPkgs(t, set, "-n", "coverage-shard", "SHARD=0", "SHARDS=1")
				assertPkgList(t, lineWith(t, out, " list "), set)
			})
			t.Run("coverage", func(t *testing.T) {
				out := runMakeForPkgs(t, set, "-n", "coverage")
				assertPkgList(t, lineWith(t, out, " list "), set)
			})
			t.Run("shard-packages", func(t *testing.T) {
				out := runMakeForPkgs(t, set, "-n", "shard-packages")
				assertPkgList(t, lineWith(t, out, " list "), set)
			})
			t.Run("coverage-merge", func(t *testing.T) {
				out := runMakeForPkgs(t, set, "-n", "coverage-merge")
				gate := lineWith(t, out, "scripts/check-coverage-packages.sh")
				guarded := strings.Contains(gate, "grep -q '^github.com/jeremyhahn/go-quicraft/pkg/'")
				if set && !guarded {
					t.Errorf("GO_TEST_PKGS set: the package gate is not skipped when no pkg/ package ran: %q", gate)
				}
				if !set && (guarded || !strings.HasPrefix(gate, "scripts/check-coverage-packages.sh ")) {
					t.Errorf("GO_TEST_PKGS unset: the package gate changed: %q", gate)
				}
			})
			t.Run("lint", func(t *testing.T) {
				// lint's recipe calls $(MAKE), so make -n would run it: run it
				// for real with every tool stubbed by echo instead.
				out := runMakeForPkgs(t, set, "-s", "-o", "check-lint-toolchain", "lint",
					"MAKE=echo", "GOVET=echo vet", "GOLANGCI_BIN=echo")
				assertPkgList(t, lineWith(t, out, "vet "), set)
				var root string
				lines := strings.Split(out, "\n")
				for i, line := range lines {
					if line == "==> ." && i+1 < len(lines) {
						root = lines[i+1]
					}
				}
				if root == "" {
					t.Fatalf("lint did not lint the root module:\n%s", out)
				}
				assertPkgList(t, root, set)
			})
		})
	}
}
