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
// starts, so the ordinary run cannot reach those branches itself.
func TestFIPSModeBranchesInChildProcess(t *testing.T) {
	if FIPSEnabled() {
		t.Skip("this process is in FIPS mode: the tests take those branches directly")
	}

	ctx := t.Context()
	if deadline, ok := t.Deadline(); ok {
		// Stop the child early enough to report its output.
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-5*time.Second))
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
	godebug := "fips140=on"
	if inherited := os.Getenv("GODEBUG"); inherited != "" {
		godebug = inherited + "," + godebug // the last value of a setting wins
	}
	cmd.Env = append(os.Environ(), "GODEBUG="+godebug)

	out, err := cmd.CombinedOutput()
	if err := checkFIPSModeChild(string(out), err, fipsModeTests); err != nil {
		t.Fatalf("seal tests in FIPS mode: %v\nchild output:\n%s", err, out)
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
