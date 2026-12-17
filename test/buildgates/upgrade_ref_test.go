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
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestUpgradeRefIsNotShellCode runs make test-upgrade with an UPGRADE_FROM
// that is shell and make syntax, and requires that none of it runs: the ref
// reaches build.sh as one literal argument, which refuses it as no commit
// (#1512). The tags fetch is refused at once so the run stays offline.
func TestUpgradeRefIsNotShellCode(t *testing.T) {
	for name, payload := range map[string]func(marker string) string{
		"command substitution": func(m string) string { return "$$(touch " + m + ")" },
		"backticks":            func(m string) string { return "`touch " + m + "`" },
		"quote breakout":       func(m string) string { return `"; touch ` + m + `; echo "` },
		"make function":        func(m string) string { return "$(shell touch " + m + ")" },
		"option":               func(m string) string { return "--output=" + m },
	} {
		t.Run(name, func(t *testing.T) {
			marker := filepath.Join(t.TempDir(), "ran")
			ref := payload(marker)
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "make", "-s", "-C", repoRoot, "test-upgrade", "UPGRADE_FROM="+ref)
			cmd.Env = append(os.Environ(), "GIT_ALLOW_PROTOCOL=none", "GIT_TERMINAL_PROMPT=0")
			out, err := cmd.CombinedOutput()
			if ctx.Err() != nil {
				t.Fatalf("make test-upgrade timed out: %v\n%s", ctx.Err(), out)
			}
			if err == nil {
				t.Fatalf("make test-upgrade UPGRADE_FROM=%q passed; want a refusal\n%s", ref, out)
			}
			if _, statErr := os.Stat(marker); statErr == nil {
				t.Fatalf("UPGRADE_FROM=%q ran as code: %s exists\n%s", ref, marker, out)
			}
			if !strings.Contains(string(out), "does not name a commit") {
				t.Fatalf("make test-upgrade UPGRADE_FROM=%q failed without build.sh's refusal of the ref:\n%s", ref, out)
			}
		})
	}
}
