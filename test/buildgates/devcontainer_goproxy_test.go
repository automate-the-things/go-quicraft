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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestDevcontainerBuildTakesTheModuleProxyAsASecret runs the devcontainer
// builds with a stub docker on PATH and proves the module proxy reaches them
// only as the BuildKit secret goproxy (handbook devcontainer.md §4,
// ci-template v1.85.3): the secret's env source holds GO_BUILD_PROXY, and no
// docker argument carries the value or a GO_BUILD_PROXY build argument, which
// BuildKit would record in the image history.
func TestDevcontainerBuildTakesTheModuleProxyAsASecret(t *testing.T) {
	if _, err := exec.LookPath("make"); err != nil {
		t.Skip("make is not installed")
	}
	const value = "http://module-cache.invalid:3000|https://proxy.golang.org"
	dir := t.TempDir()
	stub := "#!/bin/sh\n" +
		"case \"$1 $2\" in\n" +
		"\"image inspect\") exit 1 ;;\n" +
		"\"buildx build\") printf '%s\\n' \"$@\" > \"$STUB_DIR/args\"; printf '%s' \"${GO_BUILD_PROXY:-}\" > \"$STUB_DIR/env\" ;;\n" +
		"esac\n" +
		"exit 0\n"
	if err := os.WriteFile(filepath.Join(dir, "docker"), []byte(stub), 0o700); err != nil {
		t.Fatalf("write stub docker: %v", err)
	}
	for _, target := range []string{"docker-build-toolchain", "docker-build-it"} {
		_ = os.Remove(filepath.Join(dir, "args"))
		_ = os.Remove(filepath.Join(dir, "env"))
		cmd := exec.CommandContext(t.Context(), "make", "--no-print-directory", target, "GO_BUILD_PROXY="+value) // #nosec G204 -- fixed targets and a fixed value
		cmd.Dir = repoRoot
		cmd.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"), "STUB_DIR="+dir)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("make %s: %v\n%s", target, err, out)
		}
		args, err := os.ReadFile(filepath.Join(dir, "args"))
		if err != nil {
			t.Fatalf("make %s ran no docker buildx build: %v\n%s", target, err, out)
		}
		if !strings.Contains(string(args), "id=goproxy,env=GO_BUILD_PROXY") {
			t.Errorf("make %s does not pass the goproxy secret:\n%s", target, args)
		}
		if strings.Contains(string(args), "module-cache.invalid") || strings.Contains(string(args), "GO_BUILD_PROXY=") {
			t.Errorf("make %s puts the module proxy on the docker command line:\n%s", target, args)
		}
		if env, _ := os.ReadFile(filepath.Join(dir, "env")); string(env) != value {
			t.Errorf("make %s: the goproxy secret's source holds %q, want GO_BUILD_PROXY", target, env)
		}
		if strings.Contains(string(out), "module-cache.invalid") {
			t.Errorf("make %s printed the module proxy:\n%s", target, out)
		}
	}
}

// TestDevcontainerDockerfileDeclaresNoProxy: no line that starts an ARG or ENV
// in the devcontainer or test/performance/quicraft Dockerfile names
// GO_BUILD_PROXY or a DEVCACHE_ variable, or sets GOPROXY from a variable.
func TestDevcontainerDockerfileDeclaresNoProxy(t *testing.T) {
	for _, rel := range []string{"build/docker/devcontainer/Dockerfile", "test/performance/quicraft/Dockerfile"} {
		for i, line := range strings.Split(readFile(t, filepath.Join(repoRoot, rel)), "\n") {
			f := strings.Fields(line)
			if len(f) < 2 || (f[0] != "ARG" && f[0] != "ENV") {
				continue
			}
			if strings.Contains(line, "GO_BUILD_PROXY") || strings.Contains(line, "DEVCACHE_") ||
				strings.Contains(line, "GOPROXY=${") {
				t.Errorf("%s:%d: %s carries a proxy; it must be a BuildKit secret", rel, i+1, f[0])
			}
		}
	}
}
