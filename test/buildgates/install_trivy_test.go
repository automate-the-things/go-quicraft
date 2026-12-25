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
	"crypto/sha256"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// trivyArchive makes the release archive the stub curl serves.
func trivyArchive(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "trivy"), "#!/bin/sh\necho fixture trivy\n", 0o755)
	archive := filepath.Join(dir, "trivy.tar.gz")
	if out, err := exec.CommandContext(t.Context(), "tar", "-czf", archive, "-C", dir, "trivy").CombinedOutput(); err != nil {
		t.Fatalf("tar: %v\n%s", err, out)
	}
	return archive
}

// TestInstallTrivy runs scripts/install-trivy.sh with a stub curl. It installs
// only an archive whose SHA-256 the release lists, and a refusal leaves the
// install directory as it was.
func TestInstallTrivy(t *testing.T) {
	script, err := filepath.Abs(filepath.Join(repoRoot, "scripts", "install-trivy.sh"))
	if err != nil {
		t.Fatal(err)
	}
	archive := trivyArchive(t)
	good := fmt.Sprintf("%x", sha256.Sum256([]byte(readFile(t, archive))))
	const name = "trivy_1.2.3_Linux-64bit.tar.gz"
	pin := regexp.MustCompile(`(?m)^TRIVY_VERSION=v(\S+)$`).FindStringSubmatch(readFile(t, filepath.Join(repoRoot, "scripts", "tool-pins.sh")))
	if pin == nil {
		t.Fatal("scripts/tool-pins.sh pins no TRIVY_VERSION")
	}
	for _, tc := range []struct {
		name, version, sums, env string
		want                     string // the refusal, "" when it installs
	}{
		{name: "good", version: "1.2.3", sums: good + "  " + name + "\n" + strings.Repeat("0", 64) + "  other.tar.gz\n"},
		{name: "the pinned version", sums: good + "  trivy_" + pin[1] + "_Linux-64bit.tar.gz\n"},
		{name: "another checksum", version: "1.2.3", sums: strings.Repeat("0", 64) + "  " + name + "\n", want: "CHECKSUM MISMATCH"},
		{name: "not listed", version: "1.2.3", sums: good + "  " + name + ".sig\n", want: "exactly once"},
		{name: "listed twice", version: "1.2.3", sums: strings.Repeat(good+"  "+name+"\n", 2), want: "exactly once"},
		{name: "no checksums", version: "1.2.3", want: "exactly once"},
		{name: "failed archive download", version: "1.2.3", sums: good + "  " + name + "\n", env: "FAIL=.tar.gz", want: "stub curl failed"},
		{name: "failed checksums download", version: "1.2.3", sums: good + "  " + name + "\n", env: "FAIL=_checksums.txt", want: "stub curl failed"},
		{name: "version with a v", version: "v1.2.3", want: "not a bare semantic version"},
		{name: "version with a path", version: "1.2.3/../../x", want: "not a bare semantic version"},
		{name: "version of two lines", version: "1.2.3\n1.2.4", want: "not a bare semantic version"},
		{name: "a branch", version: "main", want: "not a bare semantic version"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			stubs, target, scratch := filepath.Join(root, "bin"), filepath.Join(root, "target"), filepath.Join(root, "scratch")
			for _, dir := range []string{stubs, target, scratch} {
				if err := os.Mkdir(dir, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			writeFile(t, filepath.Join(target, "trivy"), "old", 0o755)
			writeFile(t, filepath.Join(root, "sums"), tc.sums, 0o644)
			writeFile(t, filepath.Join(stubs, "uname"), "#!/bin/sh\n[ \"$1\" = -s ] && echo Linux || echo x86_64\n", 0o755)
			writeFile(t, filepath.Join(stubs, "curl"), `#!/bin/bash
set -eu
[ "$1 $2 $3 $4 $5" = "-sSfL --proto =https --tlsv1.2 -o" ] && [ "$#" = 7 ] || { echo "unexpected call: $*" >&2; exit 2; }
case "$7" in https://github.com/aquasecurity/trivy/releases/download/v*) ;; *) echo "unexpected URL $7" >&2; exit 2 ;; esac
if [ -n "${FAIL:-}" ] && [[ "$7" == *"$FAIL" ]]; then echo "stub curl failed" >&2; exit 22; fi
case "$7" in
*_checksums.txt) cp "$SUMS" "$6" ;;
*.tar.gz) cp "$ARCHIVE" "$6" ;;
*) exit 2 ;;
esac
`, 0o755)
			args := []string{script, target}
			if tc.version != "" {
				args = append(args, tc.version)
			}
			cmd := exec.CommandContext(t.Context(), "sh", args...)
			cmd.Env = append(isolatedEnv(), "PATH="+stubs+":"+os.Getenv("PATH"), "TMPDIR="+scratch,
				"ARCHIVE="+archive, "SUMS="+filepath.Join(root, "sums"), tc.env)
			raw, err := cmd.CombinedOutput()
			out := string(raw)
			if left, dirErr := os.ReadDir(scratch); dirErr != nil || len(left) != 0 {
				t.Errorf("download left behind: %v, %v", left, dirErr)
			}
			installed := readFile(t, filepath.Join(target, "trivy"))
			if tc.want != "" {
				if err == nil || !strings.Contains(out, tc.want) {
					t.Fatalf("got %v, want a refusal with %q\n%s", err, tc.want, out)
				}
				if installed != "old" {
					t.Fatal("a refused download replaced the installed trivy")
				}
				return
			}
			if err != nil || !strings.Contains(installed, "fixture trivy") {
				t.Fatalf("install: %v, installed %q\n%s", err, installed, out)
			}
		})
	}
}
