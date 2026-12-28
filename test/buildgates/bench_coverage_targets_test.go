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

// benchPackageTargets returns the bench-<pkg> targets of the Makefile whose
// recipe calls $(GOBENCH).
func benchPackageTargets(t *testing.T) []string {
	t.Helper()
	rule := regexp.MustCompile(`^(bench-[A-Za-z0-9_-]+):([^=]|$)`)
	var targets []string
	current := ""
	for line := range strings.SplitSeq(readRepoFile(t, makefilePath), "\n") {
		if !strings.HasPrefix(line, "\t") {
			current = ""
			if m := rule.FindStringSubmatch(line); m != nil {
				current = m[1]
			}
			continue
		}
		if current != "" && strings.Contains(line, "$(GOBENCH)") {
			targets = append(targets, current)
			current = ""
		}
	}
	if len(targets) < 2 {
		t.Fatalf("the Makefile has the bench-<pkg> targets %q, want several", targets)
	}
	return targets
}

// TestBenchTargetRunsEveryPackageOnceAndAlone runs `make -j8 bench` with a
// stand-in for go (#1904): each bench-<pkg> target runs once, none starts before
// the one before it has ended, and a failed run fails make.
func TestBenchTargetRunsEveryPackageOnceAndAlone(t *testing.T) {
	requireTools(t, "make", "sh", "sleep")
	targets := benchPackageTargets(t)

	t.Run("each package once and alone", func(t *testing.T) {
		// The targets by themselves say which runs `bench` has to make.
		events, out, err := makeWithRecordingGo(t, "0", "", targets...)
		if err != nil {
			t.Fatalf("make %s: %v\n%s", strings.Join(targets, " "), err, out)
		}
		want := startedRuns(events)
		if len(want) != len(targets) {
			t.Fatalf("the targets %q made %d runs, want one each:\n%s", targets, len(want), strings.Join(want, "\n"))
		}

		events, out, err = makeWithRecordingGo(t, "0.1", "", "-j8", "bench")
		if err != nil {
			t.Fatalf("make -j8 bench: %v\n%s", err, out)
		}
		got := startedRuns(events)
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("make -j8 bench ran\n%s\nwant each bench-<pkg> target once:\n%s",
				strings.Join(got, "\n"), strings.Join(want, "\n"))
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
