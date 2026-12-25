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
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// releaseModuleStep is the release-gates.yml step that builds and vets every
// module it discovers. A module with no Go packages (the gotestsum tools
// module) makes `go build ./...` exit 1 there, so its discovery must skip
// the same directories as the Makefile's MODULE_DIRS.
const releaseModuleStep = "Build and vet every module in the tree"

// releaseModuleDiscovery returns the shell command substitution the release
// workflow's module step assigns to MODULES.
func releaseModuleDiscovery(t *testing.T) string {
	t.Helper()
	var wf struct {
		Jobs map[string]struct {
			Steps []struct {
				Name string `yaml:"name"`
				Run  string `yaml:"run"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(readWorkflow(t, "release-gates.yml"), &wf); err != nil {
		t.Fatalf("parse release-gates.yml: %v", err)
	}
	for _, job := range wf.Jobs {
		for _, step := range job.Steps {
			if step.Name != releaseModuleStep {
				continue
			}
			for line := range strings.SplitSeq(step.Run, "\n") {
				line = strings.TrimSpace(line)
				if cmd, ok := strings.CutPrefix(line, `MODULES="$(`); ok {
					if cmd, ok = strings.CutSuffix(cmd, `)"`); ok {
						return cmd
					}
				}
			}
			t.Fatalf("release-gates.yml step %q has no MODULES=\"$(...)\" line", releaseModuleStep)
		}
	}
	t.Fatalf("release-gates.yml has no step named %q", releaseModuleStep)
	return ""
}

// makeModuleDirs returns the Makefile's MODULE_DIRS list.
func makeModuleDirs(t *testing.T) []string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "make", "-s", "--no-print-directory",
		"--eval", "print-module-dirs-for-test: ; @printf '%s\\n' $(MODULE_DIRS)",
		"print-module-dirs-for-test")
	cmd.Dir = repoRoot
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("make: %v\n%s", err, out)
	}
	return strings.Fields(string(out))
}

// TestReleaseModuleDiscoveryMatchesModuleDirs runs release-gates.yml's module
// discovery on this tree and requires it to skip the gotestsum tools module
// and to list exactly the Makefile's MODULE_DIRS.
func TestReleaseModuleDiscoveryMatchesModuleDirs(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), "bash", "-c", "set -o pipefail; "+releaseModuleDiscovery(t))
	cmd.Dir = repoRoot
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("release-gates.yml module discovery: %v", err)
	}
	got := strings.Fields(string(out))
	toolsDir := "./" + filepath.ToSlash(filepath.Dir(gotestsumModfile))
	if slices.Contains(got, toolsDir) {
		t.Errorf("release-gates.yml module discovery lists %s, a tools-only module with no Go "+
			"packages: `go build ./...` fails there and the release gate goes red: %v", toolsDir, got)
	}
	want := makeModuleDirs(t)
	if !slices.Equal(got, want) {
		t.Errorf("release-gates.yml module discovery differs from Makefile MODULE_DIRS:\nrelease-gates.yml: %v\nMakefile:    %v", got, want)
	}
}
