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
	"strings"
	"testing"
)

// toolchainApkPackages returns the package names of the first `apk add` RUN
// step in the toolchain stage of a devcontainer Dockerfile, with line
// continuations joined. It returns nil when the stage or the step is absent.
func toolchainApkPackages(dockerfile string) []string {
	lines := strings.Split(dockerfile, "\n")
	inStage := false
	for i := 0; i < len(lines); i++ {
		line := strings.TrimSpace(lines[i])
		if strings.HasPrefix(line, "FROM ") {
			inStage = strings.HasSuffix(line, " AS toolchain")
			continue
		}
		if !inStage || !strings.HasPrefix(line, "RUN ") || !strings.Contains(line, "apk add") {
			continue
		}
		step := line
		for strings.HasSuffix(strings.TrimSpace(lines[i]), "\\") && i+1 < len(lines) {
			i++
			step += " " + strings.TrimSpace(lines[i])
		}
		// The package list ends at the first shell separator.
		_, rest, _ := strings.Cut(step, "apk add")
		if end := strings.IndexAny(rest, ";&|"); end >= 0 {
			rest = rest[:end]
		}
		var pkgs []string
		for _, f := range strings.Fields(strings.ReplaceAll(rest, "\\", " ")) {
			if !strings.HasPrefix(f, "-") {
				pkgs = append(pkgs, f)
			}
		}
		return pkgs
	}
	return nil
}

// TestDevcontainerToolchainInstallsPyYAML fails when the devcontainer
// toolchain image stops installing python3 and PyYAML (Alpine py3-yaml) in
// its package step: the build-gate template scripts run in the unit stage
// inside that image, and some of them import yaml.
func TestDevcontainerToolchainInstallsPyYAML(t *testing.T) {
	raw, err := os.ReadFile("../../build/docker/devcontainer/Dockerfile")
	if err != nil {
		t.Fatalf("read Dockerfile: %v", err)
	}
	pkgs := toolchainApkPackages(string(raw))
	if len(pkgs) == 0 {
		t.Fatal("no `apk add` step in the toolchain stage of build/docker/devcontainer/Dockerfile")
	}
	for _, want := range []string{"python3", "py3-yaml"} {
		found := false
		for _, p := range pkgs {
			// A pinned name (py3-yaml=6.0.2-r0, py3-yaml~6) counts.
			name, _, _ := strings.Cut(p, "=")
			name, _, _ = strings.Cut(name, "~")
			if name == want {
				found = true
			}
		}
		if !found {
			t.Errorf("toolchain stage package step does not install %s; packages: %v", want, pkgs)
		}
	}
}

func TestToolchainApkPackagesParse(t *testing.T) {
	const df = "FROM a AS base\nRUN apk add --no-cache gcc\nFROM base AS toolchain\n" +
		"RUN apk add --no-cache bash \\\n      python3 py3-yaml=6.0-r0; \\\n    git config x\n"
	got := strings.Join(toolchainApkPackages(df), " ")
	if got != "bash python3 py3-yaml=6.0-r0" {
		t.Fatalf("packages = %q", got)
	}
	if toolchainApkPackages("FROM a AS base\nRUN apk add gcc\n") != nil {
		t.Fatal("packages found outside the toolchain stage")
	}
}
