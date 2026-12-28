// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build !fips

package seal

import (
	"context"
	"crypto/fips140"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

const (
	resultPass = "PASS"
	resultSkip = "SKIP"
)

// fipsModeTest names a top-level test and the result it reports in FIPS mode.
type fipsModeTest struct {
	name   string
	result string
}

// fipsModeTests are the tests of this package that call FIPSEnabled, directly
// or through a test helper, and so behave differently in FIPS mode. A test that
// gains such a branch belongs here. Tests that only use newTestStrategy or
// testKDFVersion are not listed: the mode changes their KDF, not their claim.
//
// TestRequireFIPS_AcceptsActiveModule asks the module itself. It passes only
// when the module is active, so it also proves that the child ran in FIPS mode.
var fipsModeTests = []fipsModeTest{
	{"TestBarrierConfig_Validate", resultPass},
	{"TestDeriveKeyExactFloors", resultPass},
	{"TestDeriveKeyRejectsWeakArgon2Params", resultPass},
	{"TestDeriveKey_Argon2id_CustomKeyLen", resultPass},
	{"TestDeriveKey_CrossVersionDifferentResults", resultPass},
	{"TestFIPS_ConstrainsKDF", resultPass},
	{"TestHasAESNI_SelectOptimalAlgorithm", resultPass},
	{"TestNewSoftwareStrategyWithParams_Valid", resultPass},
	{"TestRequireFIPS_AcceptsActiveModule", resultPass},
	{"TestSelectOptimal_NoAESNI", resultPass},
	{"TestSoftwareStrategy_CrossKDFUnseal_FIPSMismatch", resultPass},
	{"TestSoftwareStrategy_UnsealKDFVersionAndParams_CrossVersionDefaults", resultPass},

	// The subtests skip, which leaves the test itself passed.
	{"TestBarrier_CallerNonceAEADRoundTrip", resultPass},

	// The subject of these does not exist in FIPS mode, so they must skip.
	{"TestBarrier_CallerNonceEncryptRandFail", resultSkip},
	{"TestBarrier_CallerNonceRejectsMismatchedAlgID", resultSkip},
	{"TestFIPSEnabledOffValue", resultSkip},
}

// TestFIPSModeBranchesInChildProcess runs fipsModeTests in a child process with
// the FIPS 140-3 module switched on. The module is chosen when a process
// starts, so the ordinary run cannot reach those branches itself. A parent that
// already runs with the module on passes its own mode to the child.
func TestFIPSModeBranchesInChildProcess(t *testing.T) {
	// No skip in FIPS mode: FIPSEnabled is also true when only GOFIPS140 is set
	// and the module is off. The child cannot start another child, because its
	// anchored -test.run list does not name this test.
	ctx := t.Context()
	if deadline, ok := t.Deadline(); ok {
		// Stop the child early enough to report its output.
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-childStopMargin(time.Until(deadline))))
		defer cancel()
	}

	names := make([]string, len(fipsModeTests))
	for i, tc := range fipsModeTests {
		names[i] = tc.name
	}
	// The parent's own flags are not passed on, so the child has no coverage
	// file to overwrite.
	cmd := exec.CommandContext(ctx, os.Args[0],
		"-test.run=^("+strings.Join(names, "|")+")$", "-test.v", "-test.count=1")
	cmd.Env = append(os.Environ(),
		"GODEBUG="+fipsChildGODEBUG(os.Getenv("GODEBUG"), fips140.Enabled()))

	out, err := cmd.CombinedOutput()
	if err := checkFIPSModeChild(string(out), err, fipsModeTests); err != nil {
		t.Fatalf("seal tests in FIPS mode: %v\nchild output:\n%s", err, out)
	}
}

// fipsChildGODEBUG returns the GODEBUG value of the child process, given the
// inherited value and whether the FIPS 140-3 module is active in this process.
// An active module keeps the inherited value: the child is the same binary, so
// it starts in the same mode, and fips140=only is not weakened to fips140=on.
func fipsChildGODEBUG(inherited string, active bool) string {
	switch {
	case active:
		return inherited
	case inherited == "":
		return "fips140=on"
	default:
		return inherited + ",fips140=on" // the last value of a setting wins
	}
}

// TestFIPSChildGODEBUG checks that the child gets the module switched on, and
// that a mode the parent already runs in is kept.
func TestFIPSChildGODEBUG(t *testing.T) {
	for _, tc := range []struct {
		name      string
		inherited string
		active    bool
		want      string
	}{
		{"empty, inactive", "", false, "fips140=on"},
		{"other setting, inactive", "madvdontneed=1", false, "madvdontneed=1,fips140=on"},
		{"off, inactive", "fips140=off", false, "fips140=off,fips140=on"},
		{"empty, active by build default", "", true, ""},
		{"other setting, active by build default", "madvdontneed=1", true, "madvdontneed=1"},
		{"on, active", "fips140=on", true, "fips140=on"},
		{"only, active", "fips140=only", true, "fips140=only"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := fipsChildGODEBUG(tc.inherited, tc.active); got != tc.want {
				t.Fatalf("fipsChildGODEBUG(%q, %t) = %q, want %q", tc.inherited, tc.active, got, tc.want)
			}
		})
	}
}

// childStopMargin returns how long before the parent's deadline the child is
// stopped, given the time left until that deadline: a tenth of it, at most 5
// seconds, so that a short -timeout still leaves the child most of its time.
func childStopMargin(left time.Duration) time.Duration {
	return max(0, min(5*time.Second, left/10))
}

// TestChildStopMargin checks the margin for long, short and used-up deadlines.
func TestChildStopMargin(t *testing.T) {
	for _, tc := range []struct {
		name       string
		left, want time.Duration
	}{
		{"long", 10 * time.Minute, 5 * time.Second},
		{"limit", 50 * time.Second, 5 * time.Second},
		{"under 50 seconds", 20 * time.Second, 2 * time.Second},
		{"very short", time.Second, 100 * time.Millisecond},
		{"zero", 0, 0},
		{"past the deadline", -time.Minute, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := childStopMargin(tc.left); got != tc.want {
				t.Fatalf("childStopMargin(%v) = %v, want %v", tc.left, got, tc.want)
			}
		})
	}
}

// checkFIPSModeChild reports a child that failed, and every wanted test whose
// expected result line is missing from the child's verbose output.
func checkFIPSModeChild(output string, runErr error, want []fipsModeTest) error {
	var errs []error
	if runErr != nil {
		errs = append(errs, fmt.Errorf("child process: %w", runErr))
	}
	// Only top-level tests start their result line in the first column:
	// "--- PASS: TestName (0.00s)".
	results := make(map[string]string)
	for line := range strings.Lines(output) {
		fields := strings.Fields(line)
		if strings.HasPrefix(line, "--- ") && len(fields) >= 3 {
			results[fields[2]] = strings.TrimSuffix(fields[1], ":")
		}
	}
	for _, tc := range want {
		switch got, ran := results[tc.name]; {
		case !ran:
			errs = append(errs, fmt.Errorf("%s did not run", tc.name))
		case got != tc.result:
			errs = append(errs, fmt.Errorf("%s reported %s, want %s", tc.name, got, tc.result))
		}
	}
	return errors.Join(errs...)
}

// TestCheckFIPSModeChild checks that a bad child run is reported as an error.
func TestCheckFIPSModeChild(t *testing.T) {
	want := []fipsModeTest{{"TestA", resultPass}, {"TestB", resultSkip}}
	const good = "=== RUN   TestA\n--- PASS: TestA (0.00s)\n=== RUN   TestB\n--- SKIP: TestB (0.00s)\nPASS\n"
	exitErr := errors.New("exit status 1")

	for _, tc := range []struct {
		name    string
		output  string
		runErr  error
		wantErr string // empty: no error
	}{
		{"every test ran", good, nil, ""},
		{"child failed", good, exitErr, "exit status 1"},
		{"name matches no test", "testing: warning: no tests to run\nPASS\n", nil, "TestA did not run"},
		{"one name is missing", "--- PASS: TestA (0.00s)\nPASS\n", nil, "TestB did not run"},
		{"longer name", "--- PASS: TestAB (0.00s)\n--- SKIP: TestB (0.00s)\n", nil, "TestA did not run"},
		{"only a subtest", "    --- PASS: TestA (0.00s)\n--- SKIP: TestB (0.00s)\n", nil, "TestA did not run"},
		{"started, no result", "=== RUN   TestA\n--- SKIP: TestB (0.00s)\n", nil, "TestA did not run"},
		{"test failed", "--- FAIL: TestA (0.00s)\n--- SKIP: TestB (0.00s)\n", exitErr, "TestA reported FAIL"},
		{"skipped instead of passed", "--- SKIP: TestA (0.00s)\n--- SKIP: TestB (0.00s)\n", nil, "TestA reported SKIP"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkFIPSModeChild(tc.output, tc.runErr, want)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("checkFIPSModeChild = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("checkFIPSModeChild = %v, want an error with %q", err, tc.wantErr)
			}
			if tc.runErr != nil && !errors.Is(err, tc.runErr) {
				t.Fatalf("checkFIPSModeChild = %v does not wrap the child's error", err)
			}
		})
	}
}
