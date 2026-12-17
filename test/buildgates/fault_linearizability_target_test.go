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

package buildgates

import (
	"strings"
	"testing"
)

// TestFaultLinearizabilityKeepsSeedsOfPassingRuns pins the verbose flag of
// `make ci-fault-linearizability` (#1535). Without -v (or -json) `go test`
// in package-list mode prints nothing of a passing package, so a green run
// loses the netfault seed and history lines its cases t.Logf: the seeded run
// docs/SPEC.md (consensus-fault-evidence) requires would leave no seed behind.
func TestFaultLinearizabilityKeepsSeedsOfPassingRuns(t *testing.T) {
	mk := readRepoFile(t, makefilePath)
	// Continuation lines belong to one command.
	recipe := strings.ReplaceAll(strings.Join(makeRecipe(t, mk, "ci-fault-linearizability"), " "), "\\", " ")
	if !strings.Contains(recipe, "$(GO) test") {
		t.Fatalf("ci-fault-linearizability runs no go test: %q", recipe)
	}
	for _, f := range strings.Fields(recipe) {
		if f == "-v" || f == "-json" {
			return
		}
	}
	t.Fatalf("ci-fault-linearizability runs %q without -v or -json: a passing "+
		"run hides the netfault seeds it logs", recipe)
}
