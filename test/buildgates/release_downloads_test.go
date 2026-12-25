// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package buildgates

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
)

// pipedDownload matches a download whose output a shell runs.
var pipedDownload = regexp.MustCompile(`\b(curl|wget)\b[^\n]*\|\s*(sudo\s+)?(\S*/)?(ba|da)?sh\b|\b(ba|da)?sh\b[^\n]*<\(\s*(curl|wget)\b`)

// releaseDownloadProblems lists the steps of a release workflow that run a
// script straight from the network.
func releaseDownloadProblems(t *testing.T, doc string) []string {
	t.Helper()
	var problems []string
	for name, job := range parseCallWorkflow(t, doc).Jobs {
		for _, step := range job.Steps {
			if hit := pipedDownload.FindString(strings.ReplaceAll(step.Run, "\\\n", " ")); hit != "" {
				problems = append(problems, fmt.Sprintf("%s: step %q runs an unchecked download: %s", name, step.Name, hit))
			}
		}
	}
	return problems
}

// TestReleaseWorkflowsRunNoUncheckedDownload: no release workflow pipes a
// download to a shell, and the gate installs trivy with the script that checks
// it (#1961).
func TestReleaseWorkflowsRunNoUncheckedDownload(t *testing.T) {
	for _, file := range []string{"release-gates.yml", "release-on-push.yml", "release.yml"} {
		for _, p := range releaseDownloadProblems(t, string(readWorkflow(t, file))) {
			t.Errorf("%s: %s", file, p)
		}
	}
	const install = "scripts/install-trivy.sh /usr/local/bin"
	if got := workflowStep(t, "release-gates.yml", "trivy", "Install Trivy (Gitea)"); got != install {
		t.Errorf("the trivy gate installs trivy with %q, want %q", got, install)
	}
	doc := string(readWorkflow(t, "release-gates.yml"))
	for _, download := range []string{
		"curl -sfL https://example.test/install.sh | sh -s -- -b /usr/local/bin",
		"wget -qO- https://example.test/install.sh | sudo bash",
		"bash <(curl -s https://example.test/install.sh)",
	} {
		requireProblem(t, releaseDownloadProblems(t, mustEdit(t, doc, "run: "+install, "run: "+download)), "runs an unchecked download")
	}
}
