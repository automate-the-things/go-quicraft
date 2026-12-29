package buildgates

import (
	"context"
	"errors"
	"flag"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// depsCheckStub stands in for the go command. It records the arguments of
// `go run` and exits as told; every other call, such as the `go env` the
// Makefile makes while it is parsed, succeeds and prints nothing.
const depsCheckStub = `#!/bin/sh
[ "$1" = run ] || exit 0
printf '%s\n' "$@" > "$DEPS_CHECK_STUB_ARGS" || exit 99
exit "$DEPS_CHECK_STUB_STATUS"
`

// depsCheckCall is what one `make deps-check` handed to scripts/depscheck.
type depsCheckCall struct {
	goPath, base, govulncheck, vulnTags string
	vuln, bump                          bool
	modules                             []string
}

// runDepsCheckRecipe runs `make deps-check` with a stub go command that exits
// with status. It returns the stub's path, the arguments the stub recorded,
// make's output and make's error.
func runDepsCheckRecipe(t *testing.T, status int, vars ...string) (stub string, args []string, out string, err error) {
	t.Helper()
	dir := t.TempDir()
	stub = filepath.Join(dir, "go-stub")
	argsFile := filepath.Join(dir, "args")
	writeFile(t, stub, depsCheckStub, 0o700)

	const limit = 60 * time.Second
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	defer cancel()
	cmd := exec.CommandContext(ctx, "make",
		append([]string{"-s", "--no-print-directory", "deps-check", "GO=" + stub}, vars...)...)
	cmd.Dir = repoRoot
	cmd.WaitDelay = 5 * time.Second
	cmd.Env = append(slices.DeleteFunc(goTestPkgsEnv(false), func(kv string) bool {
		name, _, _ := strings.Cut(kv, "=")
		return slices.Contains([]string{"DEPS_CHECK_MODULES", "DEPS_CHECK_BASE",
			"DEPS_CHECK_VULN_TAGS", "GO", "GOVULNCHECK"}, name)
	}), "DEPS_CHECK_STUB_ARGS="+argsFile, "DEPS_CHECK_STUB_STATUS="+strconv.Itoa(status))
	raw, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("make deps-check did not finish within %s\n%s", limit, raw)
	}
	recorded, readErr := os.ReadFile(argsFile)
	if readErr != nil {
		t.Fatalf("make deps-check did not call `go run`: %v (make: %v)\n%s", readErr, err, raw)
	}
	return stub, strings.Split(strings.TrimSuffix(string(recorded), "\n"), "\n"), string(raw), err
}

// parseDepsCheckCall reads the recorded arguments as scripts/depscheck does:
// flag parsing stops at the first module, so a flag behind it is a module.
func parseDepsCheckCall(t *testing.T, args []string) depsCheckCall {
	t.Helper()
	want := []string{"run", "./scripts/depscheck"}
	if len(args) < len(want) || !slices.Equal(args[:len(want)], want) {
		t.Fatalf("make deps-check ran `go %s`, want it to start with `go %s`",
			strings.Join(args, " "), strings.Join(want, " "))
	}
	var c depsCheckCall
	flags := flag.NewFlagSet("depscheck", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.StringVar(&c.goPath, "go", "go", "")
	flags.String("first-party", "", "")
	flags.StringVar(&c.base, "base", "", "")
	flags.BoolVar(&c.vuln, "vuln", false, "")
	flags.StringVar(&c.govulncheck, "govulncheck", "", "")
	flags.StringVar(&c.vulnTags, "vuln-tags", "", "")
	flags.BoolVar(&c.bump, "bump", false, "")
	if err := flags.Parse(args[len(want):]); err != nil {
		t.Fatalf("scripts/depscheck would refuse the arguments %q: %v", args[len(want):], err)
	}
	c.modules = flags.Args()
	return c
}

// TestDepsCheckRecipe_PassesEveryArgument proves the recipe, not the tool:
// without -vuln or one of the modules, scripts/depscheck passes on what it was
// not asked to look at, and without the base commit it fails on a lag the
// change did not touch.
func TestDepsCheckRecipe_PassesEveryArgument(t *testing.T) {
	if _, err := exec.LookPath("make"); err != nil {
		t.Skipf("make is not on PATH: %v", err)
	}
	modules := makeDepsCheckModules(t)
	if len(modules) == 0 {
		t.Fatal("DEPS_CHECK_MODULES is empty")
	}

	for _, tc := range []struct {
		name           string
		vars           []string
		base, vulnTags string
	}{
		{name: "no_base"},
		{
			name: "base_and_tags",
			vars: []string{"DEPS_CHECK_BASE=abc123", "DEPS_CHECK_VULN_TAGS=one,two"},
			base: "abc123", vulnTags: "one,two",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub, args, out, err := runDepsCheckRecipe(t, 0, tc.vars...)
			if err != nil {
				t.Fatalf("make deps-check failed although the tool passed: %v\n%s", err, out)
			}
			got := parseDepsCheckCall(t, args)
			if !got.vuln {
				t.Error("-vuln is not set: no module is scanned for vulnerabilities")
			}
			if got.bump {
				t.Error("-bump is set: the check would edit go.mod")
			}
			if got.base != tc.base {
				t.Errorf("-base is %q, want %q", got.base, tc.base)
			}
			if got.vulnTags != tc.vulnTags {
				t.Errorf("-vuln-tags is %q, want %q", got.vulnTags, tc.vulnTags)
			}
			if got.govulncheck != "govulncheck" {
				t.Errorf("-govulncheck is %q, want govulncheck", got.govulncheck)
			}
			if got.goPath != stub {
				t.Errorf("-go is %q, want the go command make was given, %q", got.goPath, stub)
			}
			if !slices.Equal(got.modules, modules) {
				t.Errorf("modules are %q, want DEPS_CHECK_MODULES, %q", got.modules, modules)
			}
		})
	}

	t.Run("tool_failure", func(t *testing.T) {
		// runDepsCheckRecipe has already required the recorded arguments, so
		// a failure here is the tool's and not one before it ran.
		_, _, out, err := runDepsCheckRecipe(t, 4)
		if err == nil {
			t.Fatalf("make deps-check passed although the tool exited 4\n%s", out)
		}
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			t.Fatalf("make deps-check did not run to its end: %v\n%s", err, out)
		}
	})
}
