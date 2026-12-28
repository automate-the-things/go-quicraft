package buildgates

import (
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// recordingGo stands in for the go command. It records a start and an end event
// with its arguments, STUB_PAUSE seconds apart, and exits 3 when the arguments
// match the shell pattern STUB_FAIL. The Makefile asks `go env` while it is
// parsed; that call gets an empty answer and is not recorded.
const recordingGo = `#!/bin/sh
[ "$1" != env ] || exit 0
printf 'start %s\n' "$*" >>"$STUB_LOG"
sleep "$STUB_PAUSE"
printf 'end %s\n' "$*" >>"$STUB_LOG"
case "$*" in $STUB_FAIL) exit 3 ;; esac
`

// makeWithRecordingGo runs make in the repository root with recordingGo as GO.
// It returns the recorded events, what make printed and make's error.
func makeWithRecordingGo(t *testing.T, pause, fail string, args ...string) (events []string, output string, err error) {
	t.Helper()
	dir := t.TempDir()
	stub, log := filepath.Join(dir, "go"), filepath.Join(dir, "events.log")
	writeFile(t, log, "", 0o600)
	writeFile(t, stub, recordingGo, 0o755)
	stdout, stderr, err := imageTagExec(t, repoRoot,
		[]string{"LC_ALL=C", "GNUMAKEFLAGS=", "MAKEFILES=", "STUB_LOG=" + log, "STUB_PAUSE=" + pause, "STUB_FAIL=" + fail},
		"make", append([]string{"--no-print-directory", "GO=" + stub}, args...)...)
	events = strings.FieldsFunc(readRepoFile(t, log), func(r rune) bool { return r == '\n' })
	return events, stdout + "\n" + stderr, err
}

// startedRuns returns the arguments of each start event, in order.
func startedRuns(events []string) []string {
	var runs []string
	for _, event := range events {
		if run, ok := strings.CutPrefix(event, "start "); ok {
			runs = append(runs, run)
		}
	}
	return runs
}

// benchTargetPackage returns the value the Makefile gives the package variable a
// bench-<pkg> target is named after: PKG_RAFT for bench-raft.
func benchTargetPackage(makefile, target string) (variable, value string) {
	name := strings.ToUpper(strings.TrimPrefix(target, "bench-"))
	variable = "PKG_" + strings.ReplaceAll(name, "-", "_")
	m := regexp.MustCompile(`(?m)^` + variable + `[ \t]*:=[ \t]*(\S+)`).FindStringSubmatch(makefile)
	if m == nil {
		return variable, ""
	}
	return variable, m[1]
}

// benchPackageTargets returns the bench-<pkg> targets of the Makefile: those
// whose recipe calls $(GOBENCH), and those named after a package variable, so
// that one that lost its benchmark is still in the list.
func benchPackageTargets(t *testing.T) []string {
	t.Helper()
	makefile := readRepoFile(t, makefilePath)
	rule := regexp.MustCompile(`^(bench-[A-Za-z0-9_-]+):([^=]|$)`)
	var targets []string
	current := ""
	for line := range strings.SplitSeq(makefile, "\n") {
		if !strings.HasPrefix(line, "\t") {
			current = ""
			if m := rule.FindStringSubmatch(line); m != nil {
				current = m[1]
			}
		}
		if current == "" || slices.Contains(targets, current) {
			continue
		}
		if _, pkg := benchTargetPackage(makefile, current); pkg != "" || strings.Contains(line, "$(GOBENCH)") {
			targets = append(targets, current)
		}
	}
	if len(targets) < 2 {
		t.Fatalf("the Makefile has the bench-<pkg> targets %q, want several", targets)
	}
	return targets
}

// goTestValueFlags are the `go test` flags whose value may be the next argument.
// The value of a flag missing here counts as a package, so the test fails and
// does not hide a package.
var goTestValueFlags = []string{
	"bench", "benchtime", "blockprofile", "count", "covermode", "coverpkg", "coverprofile", "cpu", "cpuprofile",
	"exec", "gcflags", "ldflags", "memprofile", "mod", "mutexprofile", "o", "outputdir", "p", "parallel", "run",
	"skip", "tags", "timeout", "trace", "vet",
}

// goTestPackages returns the package arguments of a recorded `go test` run: what
// is left after `test`, the flags and the flags' values, up to `-args`, which
// hands everything after it to the test binary.
func goTestPackages(run string) []string {
	args := strings.Fields(run)
	if len(args) == 0 || args[0] != "test" {
		return nil
	}
	var pkgs []string
	for i := 1; i < len(args); i++ {
		if !strings.HasPrefix(args[i], "-") {
			pkgs = append(pkgs, args[i])
			continue
		}
		if args[i] == "-args" || args[i] == "--args" {
			break
		}
		// `-bench=.` holds its value and is not in the list; `-bench .` is.
		if slices.Contains(goTestValueFlags, strings.TrimLeft(args[i], "-")) {
			i++
		}
	}
	return pkgs
}

// TestBenchGoTestPackages checks that goTestPackages finds every package of a run
// and takes no flag value for one.
func TestBenchGoTestPackages(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  string
		want []string
	}{
		{name: "one package", run: "test -run=^$ -bench=. -benchmem ./pkg/a/", want: []string{"./pkg/a/"}},
		{name: "second package after", run: "test -bench=. -benchmem ./pkg/a/ ./pkg/b/", want: []string{"./pkg/a/", "./pkg/b/"}},
		{name: "second package before", run: "test -bench=. -benchmem ./pkg/b/ ./pkg/a/", want: []string{"./pkg/b/", "./pkg/a/"}},
		{name: "no package", run: "test -run=^$ -bench=. -benchmem"},
		{name: "separate flag values", run: "test -run ^$ --bench . -benchmem -count 1 ./pkg/a/", want: []string{"./pkg/a/"}},
		{name: "flag after the package", run: "test -bench=. ./pkg/a/ -benchmem", want: []string{"./pkg/a/"}},
		{name: "separate flag value at the end", run: "test -bench ."},
		{name: "package only after -args", run: "test -bench=. -args ./pkg/a/"},
		{name: "package before -args", run: "test -bench=. ./pkg/a/ -args ./pkg/b/", want: []string{"./pkg/a/"}},
		{name: "package before --args", run: "test -bench=. ./pkg/a/ --args ./pkg/b/", want: []string{"./pkg/a/"}},
		{name: "-args as a flag value", run: "test -run -args ./pkg/a/", want: []string{"./pkg/a/"}},
		{name: "not a test run", run: "build ./pkg/a/"},
		{name: "empty run"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := goTestPackages(tc.run); !slices.Equal(got, tc.want) {
				t.Errorf("goTestPackages(%q) = %q, want %q", tc.run, got, tc.want)
			}
		})
	}
}

// benchRunsByTarget runs each target by itself and returns the go arguments of its
// one benchmark. Those arguments identify the target, because no two targets may
// have the same, and their only package is the one the target is called after.
func benchRunsByTarget(t *testing.T, targets []string) map[string]string {
	t.Helper()
	makefile := readRepoFile(t, makefilePath)
	runOf, targetOf := map[string]string{}, map[string]string{}
	for _, target := range targets {
		events, out, err := makeWithRecordingGo(t, "0", "", target)
		if err != nil {
			t.Fatalf("make %s: %v\n%s", target, err, out)
		}
		runs := startedRuns(events)
		if len(runs) != 1 || !strings.Contains(runs[0], " -bench=") {
			t.Fatalf("make %s called go with %q, want exactly one benchmark", target, runs)
		}
		run := runs[0]
		if other, taken := targetOf[run]; taken {
			t.Errorf("%s and %s both run %q, so one package is measured twice", other, target, run)
		}
		if variable, pkg := benchTargetPackage(makefile, target); pkg == "" || !slices.Equal(goTestPackages(run), []string{pkg}) {
			t.Errorf("make %s runs %q, want only the package of %s, %q", target, run, variable, pkg)
		}
		runOf[target], targetOf[run] = run, target
	}
	return runOf
}

// TestBenchTargetRunsEveryPackageOnceAndAlone runs `make -j8 bench` with a
// stand-in for go (#1904): each bench-<pkg> target runs once, none starts before
// the one before it has ended, and a failed run fails make.
func TestBenchTargetRunsEveryPackageOnceAndAlone(t *testing.T) {
	requireTools(t, "make", "sh", "sleep")
	targets := benchPackageTargets(t)

	t.Run("each package once and alone", func(t *testing.T) {
		// The targets by themselves say which runs `bench` has to make.
		want := benchRunsByTarget(t, targets)

		events, out, err := makeWithRecordingGo(t, "0.1", "", "-j8", "bench")
		if err != nil {
			t.Fatalf("make -j8 bench: %v\n%s", err, out)
		}
		got := startedRuns(events)
		started := map[string]int{}
		for _, run := range got {
			started[run]++
		}
		for _, target := range targets {
			if n := started[want[target]]; n != 1 {
				t.Errorf("make -j8 bench ran %s %d times, want once (%q)", target, n, want[target])
			}
			delete(started, want[target])
		}
		if len(started) != 0 || len(got) != len(targets) {
			t.Errorf("make -j8 bench made %d runs for %d targets; runs of no target: %v\n%s",
				len(got), len(targets), started, strings.Join(got, "\n"))
		}
		for i, event := range events {
			run, isStart := strings.CutPrefix(event, "start ")
			if isStart && (i+1 == len(events) || events[i+1] != "end "+run) {
				t.Fatalf("make -j8 bench did not let %q end before the next event:\n%s", run, strings.Join(events, "\n"))
			}
		}
	})

	t.Run("a failed run fails make", func(t *testing.T) {
		// -k goes on after a failure, so one start shows the result of every target.
		_, out, err := makeWithRecordingGo(t, "0", "*", "-j8", "-k", "bench")
		if err == nil {
			t.Errorf("make bench passed although every run failed:\n%s", out)
		}
		for _, target := range targets {
			if !strings.Contains(out, target+"] Error 3\n") {
				t.Errorf("make bench does not report the failed run of %s:\n%s", target, out)
			}
		}
	})
}

// TestCoverageReportTarget runs `make coverage-report` with a stand-in for go
// (#1904): a missing or empty profile is refused before go is asked, a filled one
// is given to `go tool cover` once per report, and a failed report fails make.
func TestCoverageReportTarget(t *testing.T) {
	requireTools(t, "make", "sh", "sleep")
	const filled = "mode: atomic\nexample.com/m/pkg/a.go:1.1,2.2 1 1\n"
	for _, tc := range []struct {
		name    string
		missing bool // no profile file at all
		profile string
		fail    string // the go calls that fail
		calls   int    // how many of the two go calls are made
		ok      bool
	}{
		{name: "missing profile", missing: true},
		{name: "empty profile"},
		{name: "filled profile", profile: filled, calls: 2, ok: true},
		{name: "failed function report", profile: filled, fail: "tool cover -func=*", calls: 1},
		{name: "failed HTML report", profile: filled, fail: "tool cover -html=*", calls: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			profile, html := filepath.Join(dir, "total.out"), filepath.Join(dir, "total.html")
			if !tc.missing {
				writeFile(t, profile, tc.profile, 0o600)
			}
			events, out, err := makeWithRecordingGo(t, "0", tc.fail, "coverage-report", "COVER_DIR="+dir)
			if (err == nil) != tc.ok {
				t.Errorf("make coverage-report result = %v, want success %v\n%s", err, tc.ok, out)
			}
			want := []string{"tool cover -func=" + profile, "tool cover -html=" + profile + " -o " + html}[:tc.calls]
			if got := startedRuns(events); !slices.Equal(got, want) {
				t.Errorf("make coverage-report called go with %q, want %q", got, want)
			}
			if tc.calls == 0 && (!strings.Contains(out, profile) || !strings.Contains(out, "make coverage'")) {
				t.Errorf("the message does not name %s and 'make coverage':\n%s", profile, out)
			}
			if strings.Contains(out, html) != tc.ok {
				t.Errorf("the output names %s = %v, want %v:\n%s", html, !tc.ok, tc.ok, out)
			}
		})
	}
}
