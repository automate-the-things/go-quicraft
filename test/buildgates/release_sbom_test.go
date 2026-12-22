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
	"archive/zip"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestReleaseSBOMAssets(t *testing.T) {
	var workflow struct {
		Jobs map[string]struct {
			Environment string    `yaml:"environment"`
			Needs       yaml.Node `yaml:"needs"`
			Steps       []struct {
				Name string            `yaml:"name"`
				Env  map[string]string `yaml:"env"`
				Run  string            `yaml:"run"`
				With map[string]string `yaml:"with"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal([]byte(readFile(t, filepath.Join(repoRoot, ".github/workflows/release.yml"))), &workflow); err != nil {
		t.Fatal(err)
	}
	build := workflow.Jobs["release-build"]
	publisher := workflow.Jobs["release"]
	if publisher.Environment != "release" || build.Environment != "" {
		t.Fatal("signing and publication require an isolated release environment")
	}
	var publishNeeds []string
	if err := publisher.Needs.Decode(&publishNeeds); err != nil || !slices.Contains(publishNeeds, "release-build") {
		t.Fatal("publication must depend on the completed unsigned SBOM build")
	}
	generated := false
	for _, step := range build.Steps {
		if strings.Contains(step.Run, "release-sbom.py generate") {
			generated = true
		}
	}
	if !generated {
		t.Fatal("unsigned build does not invoke the SBOM builder")
	}
	for jobName, job := range workflow.Jobs {
		for _, step := range job.Steps {
			if _, ok := step.Env["RELEASE_SIGNING_KEY"]; ok && (jobName != "release" || step.Name != "Sign and verify release SBOMs") {
				t.Fatalf("release signing secret exposed in %s/%s", jobName, step.Name)
			}
		}
	}
	sign, guard, publish := -1, -1, -1
	for i, step := range workflow.Jobs["release"].Steps {
		switch step.Name {
		case "Sign and verify release SBOMs":
			sign = i
			if !strings.Contains(step.Run, "release-sbom.py sign") {
				t.Fatal("signing does not invoke the SBOM signer")
			}
		case "Refuse a tag that moved after validation":
			guard = i
		case "Create GitHub Release":
			publish = i
			files := step.With["files"]
			if !strings.Contains(files, "*.cdx.json") || !strings.Contains(files, "*.cdx.json.sig") || !strings.Contains(files, "sbom-allowed-signers") || step.With["fail_on_unmatched_files"] != "true" {
				t.Fatalf("release must require both SBOM and signature assets: %v", step.With)
			}
		}
	}
	if sign < 0 || guard <= sign || publish != guard+1 {
		t.Fatal("release must generate and sign SBOMs before its final tag guard and publication")
	}
}

func TestReleaseSBOMBuildAndSign(t *testing.T) {
	script, err := filepath.Abs(filepath.Join(repoRoot, "scripts/release-sbom.py"))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	proxy := t.TempDir()
	publishModule := func(path, version, requirements, source string) {
		t.Helper()
		dir := filepath.Join(proxy, path, "@v")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		mod := "module " + path + "\n\ngo 1.23.0\n" + requirements
		writeFile(t, filepath.Join(dir, version+".mod"), mod, 0o644)
		writeFile(t, filepath.Join(dir, version+".info"), `{"Version":"`+version+`","Time":"2026-01-01T00:00:00Z"}`, 0o644)
		file, err := os.Create(filepath.Join(dir, version+".zip"))
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		archive := zip.NewWriter(file)
		for name, content := range map[string]string{"go.mod": mod, "fixture.go": source} {
			entry, err := archive.Create(path + "@" + version + "/" + name)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := entry.Write([]byte(content)); err != nil {
				t.Fatal(err)
			}
		}
		if err := archive.Close(); err != nil {
			t.Fatal(err)
		}
	}
	publishModule("example.test/leaf", "v1.0.0", "", "package leaf\n")
	publishModule("example.test/leaf", "v1.1.0", "", "package leaf\n")
	publishModule("example.test/dependency", "v1.0.0", "require example.test/leaf v1.0.0\n", "package dependency\nimport _ \"example.test/leaf\"\n")
	t.Setenv("GOPROXY", "file://"+proxy)
	t.Setenv("GOSUMDB", "off")
	t.Setenv("GOMODCACHE", t.TempDir())
	t.Setenv("GOFLAGS", "-modcacherw")
	run := func(name string, args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), name, args...)
		cmd.Dir = root
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s %v: %v\n%s", name, args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	dirs := []string{".", "contrib/dragonboat", "test/performance", "test/performance/dragonboat", "test/performance/etcd", "test/performance/quicraft", "tools/gotestsum"}
	for _, dir := range dirs {
		path := filepath.Join(root, dir)
		if err := os.MkdirAll(path, 0o755); err != nil {
			t.Fatal(err)
		}
		module := "example.test/quicraft"
		if dir != "." {
			module += "/" + dir
		}
		mod := "module " + module + "\n\ngo 1.23.0\n"
		source := "package fixture\n"
		if dir == "contrib/dragonboat" {
			mod += "require example.test/quicraft v1.0.0\nreplace example.test/quicraft => ../..\n"
			source += "import _ \"example.test/quicraft\"\n"
		}
		if dir == "test/performance/etcd" {
			mod += "require (\nexample.test/dependency v1.0.0\nexample.test/leaf v1.1.0\n)\n"
			source += "import (\n_ \"example.test/dependency\"\n_ \"example.test/leaf\"\n)\n"
		}
		if dir == "tools/gotestsum" {
			mod += "require example.test/quicraft/test/performance v1.0.0\nreplace example.test/quicraft/test/performance => ../../test/performance\ntool example.test/quicraft/test/performance\n"
		} else {
			if dir == "test/performance" {
				source = "package main\nfunc main() {}\n"
			}
			writeFile(t, filepath.Join(path, "fixture.go"), source, 0o644)
		}
		writeFile(t, filepath.Join(path, "go.mod"), mod, 0o644)
	}
	run("go", "-C", "test/performance/etcd", "mod", "tidy")
	// A source module can also contain packages with tests only, which
	// go build ./... skips but explicit go build package paths reject.
	testOnly := filepath.Join(root, "test-only")
	if err := os.Mkdir(testOnly, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(testOnly, "fixture_test.go"), "package testonly\n", 0o644)
	key, pub := newSigningKey(t)
	allowedSigners := "go-quicraft-release " + pub + "\n"
	run("git", "init", "-q")
	run("git", "add", ".")
	run("git", "-c", "user.name=fixture", "-c", "user.email=fixture@example.test", "-c", "commit.gpgsign=false", "commit", "-qm", "fixture")
	commit := run("git", "rev-parse", "HEAD")
	output := filepath.Join(t.TempDir(), "sboms")
	refuse := func(args ...string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "python3", append([]string{script}, args...)...)
		cmd.Dir = root
		if err := cmd.Run(); err == nil {
			t.Fatalf("release SBOM accepted invalid input: %v", args)
		}
	}
	refuse("generate", output, "v1.2.3", "unapproved")
	if _, err := os.Stat(output); !os.IsNotExist(err) {
		t.Fatalf("unapproved checkout created an asset directory: %v", err)
	}
	run("python3", script, "generate", output, "v1.2.3", commit)
	for _, dir := range dirs {
		name := "root"
		module := "example.test/quicraft"
		if dir != "." {
			name = strings.ReplaceAll(dir, "/", "-")
			module += "/" + dir
		}
		var bom struct {
			BOMFormat string `json:"bomFormat"`
			Metadata  struct {
				Component struct {
					Name    string `json:"name"`
					Version string `json:"version"`
					Ref     string `json:"bom-ref"`
				} `json:"component"`
			} `json:"metadata"`
			Components []struct {
				Name    string `json:"name"`
				Version string `json:"version"`
				Ref     string `json:"bom-ref"`
			} `json:"components"`
			Dependencies []struct {
				Ref       string   `json:"ref"`
				DependsOn []string `json:"dependsOn"`
			} `json:"dependencies"`
		}
		p := filepath.Join(output, name+".cdx.json")
		if err := json.Unmarshal([]byte(readFile(t, p)), &bom); err != nil {
			t.Fatal(err)
		}
		if bom.BOMFormat != "CycloneDX" || bom.Metadata.Component.Name != module || bom.Metadata.Component.Version != "v1.2.3" {
			t.Fatalf("%s: incorrect BOM identity: %+v", dir, bom.Metadata)
		}
		if dir == "contrib/dragonboat" || dir == "tools/gotestsum" {
			dependency := "example.test/quicraft"
			if dir == "tools/gotestsum" {
				dependency += "/test/performance"
			}
			if len(bom.Components) != 1 || bom.Components[0].Name != dependency || bom.Components[0].Version != "v1.2.3" {
				t.Fatalf("%s: incorrect local replacement inventory: %+v", dir, bom.Components)
			}
		}
		ref := func(path, version string) string {
			return "pkg:golang/" + path + "@" + version + "?type=module"
		}
		subject := ref(module, "v1.2.3")
		expectedComponents := map[string]string{}
		expectedEdges := map[string][]string{subject: {}}
		switch dir {
		case "contrib/dragonboat", "tools/gotestsum":
			dependency := "example.test/quicraft"
			if dir == "tools/gotestsum" {
				dependency += "/test/performance"
			}
			dependencyRef := ref(dependency, "v1.2.3")
			expectedComponents[dependencyRef] = "v1.2.3"
			expectedEdges[subject] = []string{dependencyRef}
			expectedEdges[dependencyRef] = []string{}
		case "test/performance/etcd":
			dependency := ref("example.test/dependency", "v1.0.0")
			leaf := ref("example.test/leaf", "v1.1.0")
			expectedComponents[dependency] = "v1.0.0"
			expectedComponents[leaf] = "v1.1.0"
			expectedEdges[subject] = []string{dependency, leaf}
			expectedEdges[dependency] = []string{leaf}
			expectedEdges[leaf] = []string{}
		}
		actualComponents := map[string]string{}
		for _, component := range bom.Components {
			actualComponents[component.Ref] = component.Version
			if component.Ref != ref(component.Name, component.Version) {
				t.Fatalf("%s: component identity differs from its reference: %+v", dir, component)
			}
		}
		if bom.Metadata.Component.Ref != subject || len(actualComponents) != len(bom.Components) || !reflect.DeepEqual(actualComponents, expectedComponents) {
			t.Fatalf("%s: incorrect resolved components: %v, expected %v", dir, actualComponents, expectedComponents)
		}
		actualEdges := map[string][]string{}
		for _, edge := range bom.Dependencies {
			actualEdges[edge.Ref] = edge.DependsOn
		}
		if len(actualEdges) != len(bom.Dependencies) || !reflect.DeepEqual(actualEdges, expectedEdges) {
			t.Fatalf("%s: incorrect selected dependency edges: %v, expected %v", dir, actualEdges, expectedEdges)
		}
	}
	sign := func(signingKey, signers string) error {
		cmd := exec.CommandContext(t.Context(), "python3", script, "sign", output)
		cmd.Dir = root
		keyContent := ""
		if signingKey != "" {
			keyContent = readFile(t, signingKey)
		}
		cmd.Env = append(os.Environ(), "RELEASE_SIGNING_KEY="+keyContent, "RELEASE_SBOM_ALLOWED_SIGNERS="+signers)
		return cmd.Run()
	}
	if err := sign("", allowedSigners); err == nil {
		t.Fatal("missing release key accepted")
	}
	if err := sign(key, ""); err == nil {
		t.Fatal("missing public release verifier accepted")
	}
	otherKey, _ := newSigningKey(t)
	if err := sign(otherKey, allowedSigners); err == nil {
		t.Fatal("untrusted release key signed SBOMs")
	}
	rootAsset := filepath.Join(output, "root.cdx.json")
	rootBOM := readFile(t, rootAsset)
	if err := os.Remove(rootAsset); err != nil {
		t.Fatal(err)
	}
	if err := sign(key, allowedSigners); err == nil {
		t.Fatal("incomplete SBOM asset set accepted")
	}
	writeFile(t, rootAsset, rootBOM, 0o644)
	writeFile(t, rootAsset, "not JSON", 0o644)
	if err := sign(key, allowedSigners); err == nil {
		t.Fatal("malformed SBOM accepted")
	}
	writeFile(t, rootAsset, rootBOM, 0o644)
	signatures, err := filepath.Glob(filepath.Join(output, "*.sig"))
	if err != nil || len(signatures) != 0 {
		t.Fatalf("failed signing published signatures: %v, %v", signatures, err)
	}
	if err := sign(key, allowedSigners); err != nil {
		t.Fatal(err)
	}
	for _, dir := range dirs {
		name := "root"
		if dir != "." {
			name = strings.ReplaceAll(dir, "/", "-")
		}
		p := filepath.Join(output, name+".cdx.json")
		cmd := exec.CommandContext(t.Context(), "ssh-keygen", "-Y", "verify", "-f", filepath.Join(output, "sbom-allowed-signers"), "-I", "go-quicraft-release", "-n", "go-quicraft-sbom", "-s", p+".sig")
		data := readFile(t, p)
		cmd.Stdin = strings.NewReader(data)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: signature verification: %v\n%s", dir, err, out)
		}
	}

	// A failure in the actual module build must stop generation.
	writeFile(t, filepath.Join(root, "fixture.go"), "package fixture\nfunc invalid() { missingFunction() }\n", 0o644)
	run("git", "add", "fixture.go")
	run("git", "-c", "user.name=fixture", "-c", "user.email=fixture@example.test", "-c", "commit.gpgsign=false", "commit", "-qm", "broken build")
	brokenCommit := run("git", "rev-parse", "HEAD")
	refuse("generate", filepath.Join(t.TempDir(), "broken"), "v1.2.3", brokenCommit)
}
