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

package perfresult

import (
	"strconv"
	"strings"
)

// IncompleteSuiteError reports a suite that cannot be scored: Empty names the
// scenarios with zero operations, Missing the scenarios the system's harness
// always runs that the suite does not have. Either would let a comparison
// score the engines over different rows, or over a row with no samples.
type IncompleteSuiteError struct {
	System  string
	Empty   []string
	Missing []string
}

// Error implements the error interface.
func (e *IncompleteSuiteError) Error() string {
	var parts []string
	if len(e.Empty) > 0 {
		parts = append(parts, "zero operations in "+strings.Join(e.Empty, ", "))
	}
	if len(e.Missing) > 0 {
		parts = append(parts, "missing "+strings.Join(e.Missing, ", "))
	}
	return "incomplete " + e.System + " results: " + strings.Join(parts, "; ")
}

// SystemMismatchError reports a suite that names another system than the one
// it was run or stored for. Its completeness would be checked against the
// wrong set of scenarios (none, for an empty or unknown name), and saving it
// would write over the file of the system it names.
type SystemMismatchError struct {
	Want string
	Got  string
}

// Error implements the error interface.
func (e *SystemMismatchError) Error() string {
	return "results name system " + strconv.Quote(e.Got) + "; want " + strconv.Quote(e.Want)
}

// NoResultsError indicates that no benchmark results were collected.
type NoResultsError struct{}

func (e *NoResultsError) Error() string {
	return "no benchmark results collected"
}

// ParseFailureError indicates that JSON parsing of benchmark output, or
// encoding a suite as JSON, failed.
type ParseFailureError struct {
	Detail string
}

func (e *ParseFailureError) Error() string {
	return "failed to parse benchmark output: " + e.Detail
}

// NoSentinelError indicates that the sentinel markers were not found
// in the benchmark output.
type NoSentinelError struct{}

func (e *NoSentinelError) Error() string {
	return "sentinel markers not found in benchmark output"
}

// UnknownSystemError indicates that the specified benchmark system
// is not registered.
type UnknownSystemError struct {
	System string
}

func (e *UnknownSystemError) Error() string {
	return "unknown benchmark system: " + e.System
}
