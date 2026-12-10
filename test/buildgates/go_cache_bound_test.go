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
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// goCacheBoundStep is the ci.yml step that prunes the hosted Go cache
// before it is saved.
const goCacheBoundStep = "Bound the hosted Go cache (v1.85.0)"

// TestGoCacheBoundMakesCacheWritable checks that every "Bound the hosted Go
// cache" step makes the cache writable before it deletes from it: the Go
// module cache stores module directories read-only (0555), and find -delete
// cannot unlink a file in a directory it may not write, even after chown
// (#1432).
func TestGoCacheBoundMakesCacheWritable(t *testing.T) {
	body := readRepoFile(t, filepath.Join(workflowsDir, "ci.yml"))
	var wf buildxWorkflow
	if err := yaml.Unmarshal([]byte(body), &wf); err != nil {
		t.Fatalf("ci.yml: %v", err)
	}
	found := 0
	for name, job := range wf.Jobs {
		for _, s := range job.Steps {
			if s.Name != goCacheBoundStep {
				continue
			}
			found++
			chmod, find := -1, -1
			for i, line := range strings.Split(s.Run, "\n") {
				line = strings.TrimSpace(line)
				if chmod < 0 && strings.Contains(line, `chmod -R u+w "$CI_GO_CACHE_DIR"`) {
					chmod = i
				}
				if find < 0 && strings.HasPrefix(line, `find "$CI_GO_CACHE_DIR"`) {
					find = i
				}
			}
			switch {
			case find < 0:
				t.Errorf("ci.yml job %s: step %q runs no `find \"$CI_GO_CACHE_DIR\"`; "+
					"re-point this test if the bound changed", name, goCacheBoundStep)
			case chmod < 0:
				t.Errorf("ci.yml job %s: step %q has no `chmod -R u+w \"$CI_GO_CACHE_DIR\"`; "+
					"find -delete fails on the read-only module directories (#1432)", name, goCacheBoundStep)
			case chmod > find:
				t.Errorf("ci.yml job %s: step %q runs chmod -R u+w after find; "+
					"it must make the cache writable first (#1432)", name, goCacheBoundStep)
			}
		}
	}
	if found == 0 {
		t.Fatalf("ci.yml has no step named %q; re-point this test if it was renamed", goCacheBoundStep)
	}
}
