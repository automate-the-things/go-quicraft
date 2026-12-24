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

// TestBenchCompare_UntrackedFileIsDirty: `go test -c` compiles untracked source
// and embeds or reads other files, so a baseline recorded with one present is
// not the commit it names.
func TestBenchCompare_UntrackedFileIsDirty(t *testing.T) {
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
			dir, bin := t.TempDir(), t.TempDir()
			env := append(slices.DeleteFunc(envWithoutGit(), func(kv string) bool {
				return strings.HasPrefix(kv, "BENCH_") || strings.HasPrefix(kv, "BASELINE") ||
					strings.HasPrefix(kv, "PERF_HOST=")
			}),
				"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
				"BENCH_PKGS=./pkg/", "BENCH_ROUNDS=1", "BASELINE_LABEL=fixture")
			run := func(name string, args ...string) string {
				t.Helper()
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				cmd := exec.CommandContext(ctx, name, args...)
				cmd.Dir, cmd.Env, cmd.WaitDelay = dir, env, 5*time.Second
				var stdout, stderr bytes.Buffer
				cmd.Stdout, cmd.Stderr = &stdout, &stderr
				if err := cmd.Run(); err != nil {
					t.Fatalf("%s %s: %v\n%s%s", name, strings.Join(args, " "), err, stdout.String(), stderr.String())
				}
				return stdout.String()
			}

			for _, d := range []string{"scripts", "pkg"} {
				if err := os.Mkdir(filepath.Join(dir, d), 0o755); err != nil {
					t.Fatalf("create %s: %v", d, err)
				}
			}
			writeFile(t, filepath.Join(dir, benchCompareScript), readFile(t, filepath.Join(repoRoot, benchCompareScript)), 0o755)
			writeFile(t, filepath.Join(dir, "pkg", "a.go"), "package pkg\n", 0o644)
			writeFile(t, filepath.Join(dir, ".gitignore"), "build/\nskipped.go\n", 0o644)
			run("git", "init", "-q")
			run("git", "add", "-A")
			run("git", "-c", "user.name=t", "-c", "user.email=t@example.com",
				"-c", "commit.gpgsign=false", "commit", "-q", "-m", "tree")

			writeFile(t, filepath.Join(bin, "go"), benchFakeGo, 0o755)
			writeFile(t, filepath.Join(bin, "benchstat"), "#!/bin/sh\n", 0o755)
			if tc.failListing {
				writeFile(t, filepath.Join(bin, "git"), strings.ReplaceAll(benchFailingListGit, "%REAL%", realGit), 0o755)
			}
			if tc.file != "" {
				writeFile(t, filepath.Join(dir, filepath.FromSlash(tc.file)), "package pkg\n", 0o644)
			}

			out := run("bash", benchCompareScript, "baseline")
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
