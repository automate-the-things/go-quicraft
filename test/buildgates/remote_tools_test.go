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
	"slices"
	"strings"
	"testing"
	"time"
)

// The remote targets (#1202): remote-tools must stop when an install fails or
// leaves a tool missing, and remote-sync must ship build/docker, which the
// image targets build from, while leaving the build output behind.

// remoteToolNames are the tools the closing listing of remote-tools checks,
// go aside.
var remoteToolNames = []string{"golangci-lint", "gosec", "govulncheck", "trivy"}

// writeStub writes an executable shell script that exits with code.
func writeStub(t *testing.T, dir, name, code string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(dir, name), "#!/bin/sh\nexit "+code+"\n", 0o755)
}

// runRemoteTools runs `make remote-tools` with ssh replaced by a local `sh
// -c`, HOME in a temporary directory holding a stub go that exits goExit,
// and a PATH of stub go, curl and ssh-keyscan (so nothing reaches the network),
// the stub tools named in present, and /usr/bin:/bin. The stub curl succeeds
// and delivers nothing, so an install through it leaves its tool missing.
//
// The go on PATH is the one the Makefile asks for GOMODCACHE while it is read.
// A host with a /usr/bin/go older than go.mod would otherwise download a
// toolchain into HOME, whose read-only files fail the clean-up of the test.
func runRemoteTools(t *testing.T, goExit string, present ...string) (string, error) {
	t.Helper()
	requireTools(t, "make", "sh")
	for _, tool := range remoteToolNames {
		for _, d := range []string{"/usr/bin", "/bin"} {
			if _, err := os.Stat(filepath.Join(d, tool)); err == nil {
				t.Skipf("%s is in %s, so a missing tool cannot be simulated", tool, d)
			}
		}
	}
	makeBin, err := exec.LookPath("make")
	if err != nil {
		t.Skip("make not on PATH")
	}
	goDirective := makeWords(t, repoRoot, "GO_DIRECTIVE", os.Environ())
	if len(goDirective) != 1 {
		t.Fatalf("GO_DIRECTIVE is %q, want one version", goDirective)
	}
	home := t.TempDir()
	writeStub(t, filepath.Join(home, "sdk", "go"+goDirective[0], "bin"), "go", goExit)
	stubs := t.TempDir()
	writeStub(t, stubs, "go", "1")
	writeStub(t, stubs, "curl", "0")
	writeStub(t, stubs, "ssh-keyscan", "1")
	for _, tool := range present {
		writeStub(t, stubs, tool, "0")
	}

	env := slices.DeleteFunc(os.Environ(), func(kv string) bool {
		return strings.HasPrefix(kv, "HOME=") || strings.HasPrefix(kv, "PATH=") ||
			strings.HasPrefix(kv, "MAKEFLAGS=") || strings.HasPrefix(kv, "REMOTE_")
	})
	env = append(env, "HOME="+home, "PATH="+stubs+":/usr/bin:/bin")

	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, makeBin, "-s", "--no-print-directory", "-C", repoRoot,
		"remote-tools", "REMOTE_HOST=stub-host", "REMOTE_SSH=sh -c")
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("make remote-tools did not finish within 120s:\n%s", out)
	}
	return string(out), err
}

func TestRemoteToolsStopsOnAFailedInstall(t *testing.T) {
	out, err := runRemoteTools(t, "1", remoteToolNames...)
	if err == nil {
		t.Fatalf("remote-tools passed with a go that fails every install:\n%s", out)
	}
	if strings.Contains(out, "remote tools ready") || strings.Contains(out, "known_hosts seeded") {
		t.Fatalf("remote-tools went on after a failed install:\n%s", out)
	}
}

func TestRemoteToolsFailsOnAMissingTool(t *testing.T) {
	out, err := runRemoteTools(t, "0", "golangci-lint", "gosec", "govulncheck")
	if err == nil {
		t.Fatalf("remote-tools passed with trivy missing from PATH:\n%s", out)
	}
	if !strings.Contains(out, "not on the remote PATH: trivy") {
		t.Fatalf("remote-tools failed without naming the missing tool:\n%s", out)
	}
}

func TestRemoteToolsPassesWithEveryTool(t *testing.T) {
	out, err := runRemoteTools(t, "0", remoteToolNames...)
	if err != nil {
		t.Fatalf("remote-tools failed with every install passing and every tool present: %v\n%s", err, out)
	}
	if strings.Contains(out, "MISSING") {
		t.Fatalf("remote-tools listed a tool as missing:\n%s", out)
	}
}

// TestToolchainImageInstallsRsync requires rsync in the toolchain image's
// package step: CI runs this package there, and without rsync
// TestRemoteSyncSendsBuildDocker skips instead of checking the sync rules.
func TestToolchainImageInstallsRsync(t *testing.T) {
	pkgs := toolchainApkPackages(readRepoFile(t, filepath.Join(repoRoot, toolchainDockerfile)))
	for _, p := range pkgs {
		if name, _, _ := strings.Cut(p, "="); name == "rsync" {
			return
		}
	}
	t.Fatalf("the toolchain stage of %s does not install rsync; packages: %v", toolchainDockerfile, pkgs)
}

// TestRemoteSyncSendsBuildDocker dry-runs the remote-sync rsync, with the
// Makefile's RSYNC_EXCLUDE, over a tree holding the devcontainer and some
// build output.
func TestRemoteSyncSendsBuildDocker(t *testing.T) {
	requireTools(t, "make", "rsync")
	src := t.TempDir()
	dst := t.TempDir()
	files := []string{
		"build/docker/devcontainer/Dockerfile",
		"build/docker/devcontainer/compose.yaml",
		"build/coverage/coverage.out",
		"build/bin/quicraft",
		"build/report.txt",
		"pkg/a.go",
		"pkg/a.test",
		".git/HEAD",
	}
	for _, f := range files {
		p := filepath.Join(src, filepath.FromSlash(f))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		writeFile(t, p, "x\n", 0o644)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "make", "-s", "--no-print-directory", "-C", repoRoot,
		"--eval", "rsync-dry-for-test: ; @rsync -an --out-format=%n $(RSYNC_EXCLUDE) $(RSYNC_TEST_SRC)/ $(RSYNC_TEST_DST)/",
		"rsync-dry-for-test", "RSYNC_TEST_SRC="+src, "RSYNC_TEST_DST="+dst)
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("rsync dry run did not finish within 60s")
	}
	if err != nil {
		t.Fatalf("rsync dry run: %v\n%s", err, out)
	}
	sent := map[string]bool{}
	for _, l := range strings.Split(string(out), "\n") {
		sent[strings.TrimSpace(l)] = true
	}
	for _, f := range []string{"build/docker/devcontainer/Dockerfile", "build/docker/devcontainer/compose.yaml", "pkg/a.go"} {
		if !sent[f] {
			t.Errorf("remote-sync leaves out %s:\n%s", f, out)
		}
	}
	for _, f := range []string{"build/coverage/coverage.out", "build/bin/quicraft", "build/report.txt", "pkg/a.test", ".git/HEAD"} {
		if sent[f] {
			t.Errorf("remote-sync sends %s:\n%s", f, out)
		}
	}
}

// TestMakefileInstallsNoLatest: every `go install` and `go get` in a recipe
// names a pinned version, so a host install cannot drift from the image's.
func TestMakefileInstallsNoLatest(t *testing.T) {
	body := readRepoFile(t, filepath.Join(repoRoot, "Makefile"))
	installs := 0
	for i, line := range strings.Split(body, "\n") {
		code := strings.TrimSpace(line)
		if strings.HasPrefix(code, "#") || strings.HasPrefix(code, "@#") {
			continue
		}
		if strings.Contains(code, "install ") {
			installs++
		}
		if strings.Contains(code, "@latest") {
			t.Errorf("Makefile:%d installs @latest; pin the version in scripts/tool-pins.sh:\n  %s", i+1, code)
		}
	}
	if installs == 0 {
		t.Fatal("the Makefile has no install line; the scan is broken")
	}
}
