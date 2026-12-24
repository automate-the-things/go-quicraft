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
	"slices"
	"strings"
	"testing"
)

// TestDepsCheckRecipePassesModulesAndVuln: TestDepsCheckCoversEveryModule
// proves DEPS_CHECK_MODULES names every module, which is worth nothing when
// the recipe does not hand the list to the checker; and without -vuln the
// checker reports lag only, not a vulnerable requirement (#1202). The recipe
// is expanded by make -n with a probe module list, so the test reads the
// command make would run.
func TestDepsCheckRecipePassesModulesAndVuln(t *testing.T) {
	requireTools(t, "make")
	probe := []string{"probe-module-a", "probe-module/b"}
	out := runMake(t, "deps-check", "DEPS_CHECK_MODULES="+strings.Join(probe, " "), "DEPS_CHECK_BASE=")
	var cmd []string
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, "./scripts/depscheck") {
			if cmd != nil {
				t.Fatalf("deps-check runs scripts/depscheck more than once:\n%s", out)
			}
			cmd = strings.Fields(line)
		}
	}
	if cmd == nil {
		t.Fatalf("make -n deps-check runs no ./scripts/depscheck:\n%s", out)
	}
	if !slices.Contains(cmd, "-vuln") {
		t.Errorf("deps-check runs the checker without -vuln:\n  %s", strings.Join(cmd, " "))
	}
	if slices.Contains(cmd, "-bump") {
		t.Errorf("deps-check runs the checker with -bump, which rewrites go.mod:\n  %s", strings.Join(cmd, " "))
	}
	if len(cmd) < len(probe) || !slices.Equal(cmd[len(cmd)-len(probe):], probe) {
		t.Errorf("deps-check does not end its command with DEPS_CHECK_MODULES (%v):\n  %s",
			probe, strings.Join(cmd, " "))
	}
}
