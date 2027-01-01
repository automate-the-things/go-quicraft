package buildgates

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

const benchCompareScript = "scripts/bench-compare.sh"

// benchCurrentRef captures the tree state in the provenance header.
var benchCurrentRef = regexp.MustCompile(`(?m)^# current-ref: .*\[(.*)\]$`)

// benchFakeGo answers the script's go calls: `go test -c -o <file> <pkg>`
// writes a test binary that prints one benchmark sample.
const benchFakeGo = `#!/bin/sh
case "$1" in
version) echo "go version go1.0-fake linux/amd64" ;;
env) echo /nonexistent ;;
test)
	while [ "$1" != -o ]; do shift; done
	printf '#!/bin/sh\necho "BenchmarkFake-1 100 10 ns/op"\n' >"$2"
	chmod +x "$2"
	;;
esac
`

// benchFailingListGit is git with a failing `status`; %REAL% is the real one.
const benchFailingListGit = `#!/bin/sh
for a in "$@"; do
	[ "$a" != status ] || exit 128
done
exec '%REAL%' "$@"
`

// benchDirty is what the script records for a tree that is not its commit.
const benchDirty = "dirty (uncommitted or untracked changes)"

// envWithoutGit is the process environment without any GIT_* variable, plus
// the settings every fixture git runs with.
func envWithoutGit() []string {
	env := slices.DeleteFunc(os.Environ(), func(kv string) bool {
		return strings.HasPrefix(kv, "GIT_")
	})
	return gitFixtureEnv(append(env, "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1"))
}

// benchCompareExec runs one command in dir with env.
func benchCompareExec(t *testing.T, dir string, env []string, name string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir, cmd.Env, cmd.WaitDelay = dir, env, 5*time.Second
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout, cmd.Stderr = &outBuf, &errBuf
	err = cmd.Run()
	if ctx.Err() != nil {
		t.Fatalf("%s %s did not finish within a minute\n%s", name, strings.Join(args, " "), errBuf.String())
	}
	return outBuf.String(), errBuf.String(), err
}

// newBenchCompareTree commits the script and one package to a new repository
// and returns it with a directory of stubs that env puts first on PATH: go is
// fakeGo, and benchstat prints nothing.
func newBenchCompareTree(t *testing.T, fakeGo string) (dir, bin string, env []string) {
	t.Helper()
	dir, bin = t.TempDir(), t.TempDir()
	env = append(slices.DeleteFunc(envWithoutGit(), func(kv string) bool {
		return strings.HasPrefix(kv, "BENCH_") || strings.HasPrefix(kv, "BASELINE") ||
			strings.HasPrefix(kv, "PERF_HOST=")
	}),
		"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
		"BENCH_PKGS=./pkg/", "BENCH_ROUNDS=1", "BASELINE_LABEL=fixture")
	for _, d := range []string{"scripts", "pkg"} {
		if err := os.Mkdir(filepath.Join(dir, d), 0o755); err != nil {
			t.Fatalf("create %s: %v", d, err)
		}
	}
	writeFile(t, filepath.Join(dir, benchCompareScript), readFile(t, filepath.Join(repoRoot, benchCompareScript)), 0o755)
	writeFile(t, filepath.Join(dir, "pkg", "a.go"), "package pkg\n", 0o644)
	writeFile(t, filepath.Join(dir, ".gitignore"), "build/\nskipped.go\n", 0o644)
	for _, args := range [][]string{
		{"init", "-q"},
		{"add", "-A"},
		{"-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false", "commit", "-q", "-m", "tree"},
	} {
		if out, errOut, err := benchCompareExec(t, dir, env, "git", args...); err != nil {
			t.Fatalf("git %s: %v\n%s%s", strings.Join(args, " "), err, out, errOut)
		}
	}
	writeFile(t, filepath.Join(bin, "go"), fakeGo, 0o755)
	writeFile(t, filepath.Join(bin, "benchstat"), "#!/bin/sh\n", 0o755)
	return dir, bin, env
}

// TestBenchCompare_UntrackedFileIsDirty: `go test -c` compiles untracked source
// and embeds or reads other files, so a baseline recorded with one present is
// not the commit it names.
func TestBenchCompare_UntrackedFileIsDirty(t *testing.T) {
	t.Parallel()
	requireTools(t, "bash", "git")
	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Fatalf("find git: %v", err)
	}
	for _, tc := range []struct {
		name, file  string
		failListing bool
		want        string
	}{
		{name: "no untracked file", want: "clean"},
		{name: "untracked Go file", file: "pkg/new_test.go", want: benchDirty},
		{name: "untracked assembly file", file: "pkg/new_amd64.s", want: benchDirty},
		{name: "untracked text file", file: "pkg/notes.txt", want: benchDirty},
		{name: "ignored Go file", file: "pkg/skipped.go", want: "clean"},
		{name: "failed listing", failListing: true, want: benchDirty},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, bin, env := newBenchCompareTree(t, benchFakeGo)
			if tc.failListing {
				writeFile(t, filepath.Join(bin, "git"), strings.ReplaceAll(benchFailingListGit, "%REAL%", realGit), 0o755)
			}
			if tc.file != "" {
				writeFile(t, filepath.Join(dir, filepath.FromSlash(tc.file)), "package pkg\n", 0o644)
			}

			out, errOut, err := benchCompareExec(t, dir, env, "bash", benchCompareScript, "baseline")
			if err != nil {
				t.Fatalf("%s baseline: %v\n%s%s", benchCompareScript, err, out, errOut)
			}
			m := benchCurrentRef.FindStringSubmatch(out)
			if m == nil {
				t.Fatalf("no current-ref line in the output:\n%s", out)
			}
			if m[1] != tc.want {
				t.Errorf("tree state %q, want %q", m[1], tc.want)
			}
		})
	}
}

// TestBenchCompare_RefusesWhatItCannotCompare: with a duration the two sides
// run different iteration counts, and a filter that matches nothing leaves an
// empty comparison that reads as no change.
func TestBenchCompare_RefusesWhatItCannotCompare(t *testing.T) {
	requireTools(t, "bash", "git")
	const sample = "BenchmarkFake-1 100 10 ns/op"
	noMatch := strings.Replace(benchFakeGo, sample, "PASS", 1)
	if noMatch == benchFakeGo {
		t.Fatalf("the go stub does not print %q", sample)
	}
	for _, tc := range []struct {
		name, fakeGo, setting, want string
		started                     bool // whether a benchmark round starts
	}{
		{"duration as iteration count", benchFakeGo, "BENCH_ITERS=1s",
			"BENCH_ITERS must be a fixed iteration count ending in 'x' (got '1s')", false},
		{"filter that matches nothing", noMatch, "BENCH_FILTER=NoSuch",
			"BENCH_FILTER='NoSuch' matched no benchmarks in ./pkg/", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, _, env := newBenchCompareTree(t, tc.fakeGo)
			out, errOut, err := benchCompareExec(t, dir, append(env, tc.setting), "bash", benchCompareScript, "baseline")
			if err == nil {
				t.Errorf("%s baseline succeeded with %s", benchCompareScript, tc.setting)
			}
			if !strings.Contains(errOut, tc.want) {
				t.Errorf("the message does not hold %q:\n%s%s", tc.want, out, errOut)
			}
			if started := strings.Contains(errOut, "==> round "); started != tc.started {
				t.Errorf("a benchmark round started = %v, want %v:\n%s", started, tc.started, errOut)
			}
		})
	}
}
