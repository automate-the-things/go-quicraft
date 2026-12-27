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
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestReleaseSBOMAssets(t *testing.T) {
	var workflow struct {
		Env  map[string]string `yaml:"env"`
		Jobs map[string]struct {
			Environment string            `yaml:"environment"`
			Permissions map[string]string `yaml:"permissions"`
			Env         map[string]string `yaml:"env"`
			Needs       yaml.Node         `yaml:"needs"`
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
	if _, ok := workflow.Env["RELEASE_SIGNING_KEY"]; ok {
		t.Fatal("release signing secret exposed at workflow scope")
	}
	build := workflow.Jobs["release-build"]
	publisher := workflow.Jobs["release"]
	if publisher.Environment != "release" || build.Environment != "" {
		t.Fatal("signing and publication require an isolated release environment")
	}
	if !reflect.DeepEqual(build.Permissions, map[string]string{"contents": "read"}) ||
		!reflect.DeepEqual(publisher.Permissions, map[string]string{"contents": "write", "packages": "write"}) {
		t.Fatal("unsigned build and protected publisher must have only their required permissions")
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
		if _, ok := job.Env["RELEASE_SIGNING_KEY"]; ok {
			t.Fatalf("release signing secret exposed at job scope in %s", jobName)
		}
		for _, step := range job.Steps {
			if _, ok := step.Env["RELEASE_SIGNING_KEY"]; ok && (jobName != "release" || step.Name != "Sign and verify release SBOMs") {
				t.Fatalf("release signing secret exposed in %s/%s", jobName, step.Name)
			}
		}
	}
	// The secret under another variable name, or in a script or an input,
	// is as exposed as under its own: every value of the workflow is searched.
	if uses := signingSecretUses(t, readFile(t, filepath.Join(repoRoot, ".github/workflows/release.yml"))); !reflect.DeepEqual(uses, []string{signingSecretPath}) {
		t.Fatalf("release signing secret used outside the signing step: %v", uses)
	}
	scan, sign, push, guard, publish := -1, -1, -1, -1, -1
	for i, step := range publisher.Steps {
		switch step.Name {
		case "Scan and inventory release images":
			scan = i
		case "Sign and verify release SBOMs":
			sign = i
			if !strings.Contains(step.Run, "release-sbom.py sign") {
				t.Fatal("signing does not invoke the SBOM signer")
			}
			for key, want := range map[string]string{
				"RELEASE_SIGNING_KEY":          "$" + "{{ secrets.RELEASE_SIGNING_KEY }}",
				"RELEASE_SBOM_ALLOWED_SIGNERS": "$" + "{{ vars.RELEASE_SBOM_ALLOWED_SIGNERS }}",
				"RELEASE_ALLOWED_SIGNERS":      "$" + "{{ vars.RELEASE_ALLOWED_SIGNERS }}",
			} {
				if step.Env[key] != want {
					t.Fatalf("signing step lacks release environment setting %s", key)
				}
			}
		case "Push release images", "Refuse a tag that moved after validation":
			if step.Name == "Push release images" {
				push = i
			} else {
				guard = i
			}
			for key, want := range map[string]string{
				"GH_TOKEN":         "$" + "{{ secrets.GITHUB_TOKEN }}",
				"GIT_CONFIG_COUNT": "2", "GIT_CONFIG_KEY_0": "credential.helper",
				"GIT_CONFIG_KEY_1": "credential.helper", "GIT_CONFIG_VALUE_1": "!gh auth git-credential",
				"GIT_TERMINAL_PROMPT": "0",
			} {
				if step.Env[key] != want {
					t.Fatalf("%s: missing authenticated remote tag lookup setting %s", step.Name, key)
				}
			}
			if value, ok := step.Env["GIT_CONFIG_VALUE_0"]; !ok || value != "" {
				t.Fatal("remote tag lookup must reset inherited credential helpers")
			}
		case "Create GitHub Release":
			publish = i
			files := step.With["files"]
			if !strings.Contains(files, "*.cdx.json") || !strings.Contains(files, "*.cdx.json.sig") || !strings.Contains(files, "sbom-allowed-signers") || step.With["fail_on_unmatched_files"] != "true" {
				t.Fatalf("release must require both SBOM and signature assets: %v", step.With)
			}
			// Updating an existing release, the action keeps its draft state
			// unless the input is set: a retry of a release whose draft
			// exists would end with the draft still unpublished.
			if step.With["draft"] != "false" {
				t.Fatalf("the publish step must set draft: false, so a retry publishes an existing draft: %v", step.With)
			}
			for _, family := range []string{"toolchain", "integration"} {
				asset := "/release-image-sboms/" + family + ".cdx.json"
				if !strings.Contains(files, asset+"\n") || !strings.Contains(files, asset+".sig") {
					t.Fatalf("release lacks the SBOM or signature for %s: %s", family, files)
				}
			}
		}
	}
	if scan < 0 || sign <= scan || push <= sign || guard <= push || publish != guard+1 {
		t.Fatal("release must sign module and image SBOMs before uploads and final publication")
	}
}

// signingSecretPath is the only place the release signing secret may appear.
const signingSecretPath = ".jobs.release.steps[Sign and verify release SBOMs].env.RELEASE_SIGNING_KEY"

// signingSecretRef matches an expression that reads the release signing
// secret, or every secret at once.
var signingSecretRef = regexp.MustCompile(`(?i)secrets\s*(\.|\[\s*['"])\s*RELEASE_SIGNING_KEY\b|toJSON\(\s*secrets\s*\)`)

// signingSecretUses returns the path of every value in a workflow that reads
// the release signing secret, whatever the key that receives it. A step is
// named by its name, other sequence items by their index.
func signingSecretUses(t *testing.T, doc string) []string {
	t.Helper()
	var root yaml.Node
	if err := yaml.Unmarshal([]byte(doc), &root); err != nil {
		t.Fatal(err)
	}
	var uses []string
	var walk func(n *yaml.Node, path string)
	walk = func(n *yaml.Node, path string) {
		switch n.Kind {
		case yaml.DocumentNode:
			for _, c := range n.Content {
				walk(c, path)
			}
		case yaml.MappingNode:
			for i := 0; i+1 < len(n.Content); i += 2 {
				walk(n.Content[i+1], path+"."+n.Content[i].Value)
			}
		case yaml.SequenceNode:
			for i, c := range n.Content {
				label := strconv.Itoa(i)
				if c.Kind == yaml.MappingNode {
					for j := 0; j+1 < len(c.Content); j += 2 {
						if c.Content[j].Value == "name" {
							label = c.Content[j+1].Value
						}
					}
				}
				walk(c, path+"["+label+"]")
			}
		case yaml.ScalarNode:
			if signingSecretRef.MatchString(n.Value) {
				uses = append(uses, path)
			}
		case yaml.AliasNode:
			walk(n.Alias, path)
		}
	}
	walk(&root, "")
	return uses
}

func TestReleaseSigningSecretScope(t *testing.T) {
	const signing = `jobs:
  release:
    steps:
      - name: Sign and verify release SBOMs
        env:
          RELEASE_SIGNING_KEY: ${{ secrets.RELEASE_SIGNING_KEY }}
`
	if uses := signingSecretUses(t, signing); !reflect.DeepEqual(uses, []string{signingSecretPath}) {
		t.Fatalf("signing step alone: %v", uses)
	}
	for name, tc := range map[string]struct{ extra, path string }{
		"renamed-variable": {`      - name: Push release images
        env:
          SIGNER: ${{ secrets.RELEASE_SIGNING_KEY }}
`, ".jobs.release.steps[Push release images].env.SIGNER"},
		"script": {`      - name: Push release images
        run: echo "${{ secrets.RELEASE_SIGNING_KEY }}" > key
`, ".jobs.release.steps[Push release images].run"},
		"action-input": {`      - name: Create GitHub Release
        with:
          token: ${{ secrets[ 'RELEASE_SIGNING_KEY' ] }}
`, ".jobs.release.steps[Create GitHub Release].with.token"},
		"other-casing": {`      - name: Push release images
        env:
          SIGNER: ${{ Secrets.release_signing_key }}
`, ".jobs.release.steps[Push release images].env.SIGNER"},
		"all-secrets-other-casing": {`      - name: Push release images
        env:
          ALL: ${{ tojson(SECRETS) }}
`, ".jobs.release.steps[Push release images].env.ALL"},
		"all-secrets": {`      - name: Push release images
        env:
          ALL: ${{ toJSON(secrets) }}
`, ".jobs.release.steps[Push release images].env.ALL"},
	} {
		t.Run(name, func(t *testing.T) {
			uses := signingSecretUses(t, signing+tc.extra)
			if !reflect.DeepEqual(uses, []string{signingSecretPath, tc.path}) {
				t.Fatalf("signing secret uses = %v, want also %s", uses, tc.path)
			}
		})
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
		cmd.Env = gitFixtureEnv(os.Environ())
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
	writeFile(t, filepath.Join(root, ".release-allowed-signers"), "fixture@example.test "+pub+"\n", 0o644)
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
	otherKey, otherPub := newSigningKey(t)
	t.Setenv("RELEASE_ALLOWED_SIGNERS", "unrelated@example.test "+otherPub)
	if err := sign(otherKey, "go-quicraft-release "+otherPub); err == nil {
		t.Fatal("unrelated private key and matching verifier bypassed the release trust anchor")
	}
	twoSigners := allowedSigners + "go-quicraft-release " + otherPub
	if err := sign(key, twoSigners); err == nil {
		t.Fatal("published verifier accepted an additional untrusted key")
	}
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

	// A public export omits the tracked Git trust anchor. Its independently
	// configured canonical release verifier is required.
	run("git", "rm", ".release-allowed-signers")
	run("git", "-c", "user.name=fixture", "-c", "user.email=fixture@example.test", "-c", "commit.gpgsign=false", "commit", "-qm", "public export")
	for _, dir := range dirs {
		name := "root"
		if dir != "." {
			name = strings.ReplaceAll(dir, "/", "-")
		}
		if err := os.Remove(filepath.Join(output, name+".cdx.json.sig")); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Remove(filepath.Join(output, "sbom-allowed-signers")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RELEASE_ALLOWED_SIGNERS", "")
	if err := sign(key, allowedSigners); err == nil {
		t.Fatal("public export accepted signing without a canonical release verifier")
	}
	t.Setenv("RELEASE_ALLOWED_SIGNERS", "fixture@example.test "+pub)
	if err := sign(otherKey, "go-quicraft-release "+otherPub); err == nil {
		t.Fatal("public export accepted an unrelated release key")
	}
	if err := sign(key, allowedSigners); err != nil {
		t.Fatalf("public export refused canonical release key: %v", err)
	}

	// A failure in the actual module build must stop generation.
	writeFile(t, filepath.Join(root, "fixture.go"), "package fixture\nfunc invalid() { missingFunction() }\n", 0o644)
	run("git", "add", "fixture.go")
	run("git", "-c", "user.name=fixture", "-c", "user.email=fixture@example.test", "-c", "commit.gpgsign=false", "commit", "-qm", "broken build")
	brokenCommit := run("git", "rev-parse", "HEAD")
	refuse("generate", filepath.Join(t.TempDir(), "broken"), "v1.2.3", brokenCommit)
}

func releaseWorkflowStep(t *testing.T, job, name string) string {
	return workflowStep(t, "release.yml", job, name)
}

func workflowStep(t *testing.T, file, job, name string) string {
	t.Helper()
	var workflow struct {
		Jobs map[string]struct {
			Steps []struct {
				Name string `yaml:"name"`
				Run  string `yaml:"run"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal([]byte(readFile(t, filepath.Join(repoRoot, ".github/workflows", file))), &workflow); err != nil {
		t.Fatal(err)
	}
	for _, step := range workflow.Jobs[job].Steps {
		if step.Name == name {
			return step.Run
		}
	}
	t.Fatalf("release workflow has no %s step in %s", name, job)
	return ""
}

// TestReleaseAutomaticAlphaProvenance runs release-gates.yml's validate step
// for an alpha: only a successful push run of ci.yml on main, in this
// repository and for that very commit, lets the gates start.
func TestReleaseAutomaticAlphaProvenance(t *testing.T) {
	step := workflowStep(t, "release-gates.yml", "validate", "Validate version and commit")
	root := t.TempDir()
	writeFile(t, filepath.Join(root, "go"), "#!/bin/sh\necho example.test/quicraft\n", 0o755)
	writeFile(t, filepath.Join(root, "gh"), `#!/bin/sh
set -eu
[ "$1" = api ] && [ "$2" = --method ] && [ "$3" = GET ] || exit 2
[ "$4" = "repos/$GITHUB_REPOSITORY/actions/workflows/ci.yml/runs" ] || exit 2
[ "$5" = -f ] && [ "$6" = "head_sha=$APPROVED" ] || exit 2
[ "$EXIT_API" = 0 ] || exit 1
printf '%s\n' "$RUNS"
`, 0o755)
	writeFile(t, filepath.Join(root, "git"), "#!/bin/sh\n[ \"$*\" = \"rev-parse HEAD\" ] || exit 2\necho \"$HEAD_COMMIT\"\n", 0o755)
	sha := strings.Repeat("a", 40)
	repo := "example/quicraft"
	run := func(event, branch, conclusion, head, owner, exitAPI string, overrides ...string) error {
		t.Helper()
		doc := map[string]any{"workflow_runs": []map[string]any{{
			"event": event, "head_branch": branch, "conclusion": conclusion,
			"status": "completed", "head_sha": head,
			"head_repository": map[string]string{"full_name": owner},
		}}}
		if event == "" {
			doc["workflow_runs"] = []any{}
		}
		raw, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), "bash", "-c", step)
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "PATH="+root+":"+os.Getenv("PATH"),
			"VERSION=1.2.3-alpha", "APPROVED="+sha, "HEAD_COMMIT="+sha, "GITHUB_REPOSITORY="+repo,
			"RUNS="+string(raw), "EXIT_API="+exitAPI)
		cmd.Env = append(cmd.Env, overrides...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Logf("validation refused: %s", out)
		}
		return err
	}
	if err := run("push", "main", "success", sha, repo, "0"); err != nil {
		t.Fatalf("valid successful main CI run refused: %v", err)
	}
	for _, override := range []string{"HEAD_COMMIT=" + strings.Repeat("b", 40), "APPROVED=", "APPROVED=main", "VERSION=", "RUNS=not JSON"} {
		t.Run(override, func(t *testing.T) {
			if err := run("push", "main", "success", sha, repo, "0", override); err == nil {
				t.Fatal("validation accepted missing or malformed provenance")
			}
		})
	}
	for _, tc := range []struct {
		name, event, branch, conclusion, head, owner, exitAPI string
	}{
		{"pull request", "pull_request", "main", "success", sha, repo, "0"},
		{"other branch", "push", "feature", "success", sha, repo, "0"},
		{"failed CI", "push", "main", "failure", sha, repo, "0"},
		{"different commit", "push", "main", "success", strings.Repeat("b", 40), repo, "0"},
		{"other repository", "push", "main", "success", sha, "other/quicraft", "0"},
		{"no CI runs", "", "main", "success", sha, repo, "0"},
		{"API failure", "push", "main", "success", sha, repo, "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := run(tc.event, tc.branch, tc.conclusion, tc.head, tc.owner, tc.exitAPI); err == nil {
				t.Fatal("automatic alpha accepted without matching successful main push CI")
			}
		})
	}
}

// TestReleaseValidateTag runs release.yml's own check of a pushed tag. The tag,
// the VERSION file and the changelog must agree, and an alpha tag made by hand
// is refused with the workflow that makes alphas named.
func TestReleaseValidateTag(t *testing.T) {
	step := releaseWorkflowStep(t, "validate", "Validate tag")
	for _, tc := range []struct {
		name, version, ref, file, changelog, refusal string
	}{
		{name: "candidate", version: "1.2.3-rc.1"},
		{name: "final", version: "1.2.3"},
		{name: "hand-made alpha", version: "1.2.3-alpha", refusal: "release-on-push.yml makes every alpha release"},
		{name: "numbered alpha", version: "1.2.3-alpha.1", refusal: "release-on-push.yml makes every alpha release"},
		{name: "a branch", version: "1.2.3", ref: "refs/heads/main", refusal: "releases require a version tag"},
		{name: "no semantic version", version: "1.2", refusal: "is not a semantic version"},
		{name: "another VERSION", version: "1.2.3", file: "1.2.4\n", refusal: "does not match the tag byte for byte"},
		{name: "no newline in VERSION", version: "1.2.3", file: "1.2.3", refusal: "does not match the tag byte for byte"},
		{name: "no changelog section", version: "1.2.3", changelog: "## [1.2.2]\n", refusal: "CHANGELOG.md has no '## [1.2.3]' section"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			or := func(value, otherwise string) string {
				if value == "" {
					return otherwise
				}
				return value
			}
			writeFile(t, filepath.Join(root, "VERSION"), or(tc.file, tc.version+"\n"), 0o644)
			writeFile(t, filepath.Join(root, "CHANGELOG.md"), or(tc.changelog, "## ["+tc.version+"]\n\nFixture release.\n"), 0o644)
			cmd := exec.CommandContext(t.Context(), "bash", "-c", step)
			cmd.Dir = root
			cmd.Env = append(os.Environ(), "VERSION="+tc.version, "GITHUB_REF="+or(tc.ref, "refs/tags/v"+tc.version))
			out, err := cmd.CombinedOutput()
			if tc.refusal == "" {
				if err != nil {
					t.Fatalf("v%s refused: %v\n%s", tc.version, err, out)
				}
				return
			}
			if err == nil || !strings.Contains(string(out), tc.refusal) {
				t.Fatalf("v%s: %v, want a refusal with %q\n%s", tc.version, err, tc.refusal, out)
			}
		})
	}
}

// TestReleaseSBOMImagePublication runs the step that scans and inventories the
// release images, with the real scripts/release-sbom.py on a recorded image. A
// failure of any part, a component without a source address included, fails the
// step before the push, and the step leaves neither files nor containers.
func TestReleaseSBOMImagePublication(t *testing.T) {
	step := releaseWorkflowStep(t, "release", "Scan and inventory release images")
	inventory, packages := recordedImage(t)
	for _, failure := range []string{"", "missing-approved", "inspect", "invalid-id", "history", "save", "scan", "inventory", "bad-inventory",
		"container", "package-database", "sources"} {
		t.Run(failure, func(t *testing.T) {
			root := t.TempDir()
			if err := os.Mkdir(filepath.Join(root, "scripts"), 0o755); err != nil {
				t.Fatal(err)
			}
			writeFile(t, filepath.Join(root, "docker"), `#!/bin/bash
set -eu
case "$1" in
image)
    [ "$FAILURE" != inspect ]
    if [ "$FAILURE" = invalid-id ]; then printf "unknown\n"; exit 0; fi
    case "$5" in
      local-toolchain) printf 'sha256:%064d\n' 1 ;;
      local-integration) printf 'sha256:%064d\n' 2 ;;
      *) exit 2 ;;
    esac
    ;;
save) [ "$FAILURE" != save ]; printf 'save %s\n' "$4" >> "$TRACE"; touch "$3" ;;
create)
    [ "$FAILURE" != container ]
    [ "$#" = 2 ]
    printf 'create box-%s\n' "$2" >> "$TRACE"
    printf 'box-%s\n' "$2"
    ;;
cp)
    printf 'cp %s\n' "$2" >> "$TRACE"
    case "$2" in
      box-sha256:*:/lib/apk/db/installed)
        [ "$FAILURE" != package-database ]
        if [ "$FAILURE" = sources ]; then sed '/^c:/d' "$RECORDED/packages" > "$3"; else cp "$RECORDED/packages" "$3"; fi
        ;;
      box-sha256:*:/etc/apk/repositories) cp "$RECORDED/repositories" "$3" ;;
      *) exit 2 ;;
    esac
    ;;
rm)
    [ "$2 $3" = "-f -v" ]
    shift 3
    printf 'rm %s\n' "$@" >> "$TRACE"
    ;;
*) exit 2 ;;
esac
`, 0o755)
			writeFile(t, filepath.Join(root, "scripts", "release-sbom.py"),
				readFile(t, filepath.Join(repoRoot, "scripts", "release-sbom.py")), 0o755)
			recorded := filepath.Join(root, "recorded")
			if err := os.Mkdir(recorded, 0o755); err != nil {
				t.Fatal(err)
			}
			writeFile(t, filepath.Join(recorded, "inventory"), inventory, 0o644)
			writeFile(t, filepath.Join(recorded, "packages"), packages, 0o644)
			writeFile(t, filepath.Join(recorded, "repositories"), serveApkIndexes(t, recordedOrigins()), 0o644)
			writeFile(t, filepath.Join(root, "scripts", "ci-image-history.sh"), `#!/bin/bash
printf 'history %s\n' "$1" >> "$TRACE"
[ "$FAILURE" != history ]
`, 0o755)
			writeFile(t, filepath.Join(root, "scripts", "in-toolchain-image.sh"), `#!/bin/bash
set -eu
printf '%s\n' "$*" >> "$TRACE"
case "$*" in
*--exit-code*) [ "$FAILURE" != scan ] ;;
*--format\ cyclonedx*)
    [ "$FAILURE" != inventory ]
    if [ "$FAILURE" = bad-inventory ]; then printf "{}\n"; exit 0; fi
    cat "$RECORDED/inventory"
    ;;
*) exit 2 ;;
esac
`, 0o755)
			trace := filepath.Join(root, "trace")
			cmd := exec.CommandContext(t.Context(), "bash", "-c", step)
			cmd.Dir = root
			cmd.Env = append(os.Environ(), "PATH="+root+":"+os.Getenv("PATH"),
				"TOOLCHAIN_IMAGE=local-toolchain", "IT_IMAGE=local-integration",
				"RUNNER_TEMP="+root, "GITHUB_ENV="+filepath.Join(root, "env"),
				"APPROVED="+strings.Repeat("a", 40), "TRACE="+trace, "FAILURE="+failure, "RECORDED="+recorded)
			if failure == "missing-approved" {
				cmd.Env = append(cmd.Env, "APPROVED=")
			}
			out, err := cmd.CombinedOutput()
			if paths, globErr := filepath.Glob(filepath.Join(root, ".release-images.*")); globErr != nil || len(paths) != 0 {
				t.Fatalf("image scan scratch left behind: %v, %v", paths, globErr)
			}
			var calls string
			if _, statErr := os.Stat(trace); statErr == nil {
				calls = readFile(t, trace)
			}
			created := regexp.MustCompile(`(?m)^create (.*)$`).FindAllStringSubmatch(calls, -1)
			for _, box := range created {
				if strings.Count(calls, "rm "+box[1]+"\n") != 1 {
					t.Errorf("the step did not remove its container %s:\n%s", box[1], calls)
				}
			}
			if failure != "" {
				if err == nil {
					t.Fatal("image publication checks accepted a failed tool")
				}
				switch failure {
				case "package-database":
					if !strings.Contains(calls, "cp ") {
						t.Fatalf("the step failed before it read the package database: %v\n%s", err, out)
					}
				case "sources":
					if !strings.Contains(string(out), "release SBOM image failed: gmp: ") {
						t.Fatalf("the step did not name the component without a source: %v\n%s", err, out)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("check images: %v\n%s", err, out)
			}
			if len(created) != 2 {
				t.Fatalf("the step read the packages of %d images, want 2:\n%s", len(created), calls)
			}
			if strings.Count(calls, "history ") != 2 || strings.Count(calls, "--exit-code 1") != 2 || strings.Count(calls, "--format cyclonedx") != 2 {
				t.Fatalf("both release images require history, vulnerability and inventory checks: %s", calls)
			}
			for i, family := range []string{"toolchain", "integration"} {
				asset := filepath.Join(root, "release-image-sboms", family+".cdx.json")
				id := "sha256:" + strings.Repeat("0", 63) + string(rune('1'+i))
				if !strings.Contains(readFile(t, asset), id) || !strings.Contains(calls, "save "+id+"\n") {
					t.Fatalf("inventory of %s does not describe its scanned image ID %s", family, id)
				}
				if !strings.Contains(calls, "cp box-"+id+":/lib/apk/db/installed\n") {
					t.Fatalf("the package database of %s is not the one of its scanned image ID %s:\n%s", family, id, calls)
				}
				if sources, _ := takeSources(t, readFile(t, asset)); len(sources) != 6 {
					t.Fatalf("inventory of %s names the sources of %d components, want 6: %v", family, len(sources), sources)
				}
			}
		})
	}
}

func TestReleaseSBOMImagePushGuard(t *testing.T) {
	step := releaseWorkflowStep(t, "release", "Push release images")
	for _, tc := range []struct {
		name   string
		pushes int
	}{
		{"success", 2},
		{"missing", 0},
		{"moved", 0},
		{"remote-error", 0},
		{"move-during-push", 1},
		{"move-during-second", 2},
		{"wrong-head", 0},
		{"missing-tag", 0},
		{"missing-approved", 0},
		{"missing-token", 0},
		{"login-error", 0},
		{"tag-error", 0},
		{"push-error", 4},
		{"missing-image", 0},
		{"denied-once", 3},
		{"move-between-attempts", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			writeFile(t, filepath.Join(root, "git"), `#!/bin/bash
set -eu
case "$1" in
rev-parse)
    if [ "$MODE" = wrong-head ]; then printf '%s\n' "$OTHER"; else printf '%s\n' "$APPROVED"; fi
    ;;
ls-remote)
    case "$MODE" in
      remote-error) exit 1 ;;
      missing) exit 0 ;;
      moved) printf '%s\t%s\n' "$OTHER" "$4"; exit 0 ;;
      move-during-push|move-between-attempts) if [ -e "$TRACE" ]; then printf '%s\t%s\n' "$OTHER" "$4"; exit 0; fi ;;
      move-during-second) if [ -e "$TRACE" ] && [ "$(wc -l < "$TRACE")" = 2 ]; then printf '%s\t%s\n' "$OTHER" "$4"; exit 0; fi ;;
    esac
    printf '%s\t%s\n' "$APPROVED" "$4"
    ;;
*) exit 2 ;;
esac
`, 0o755)
			writeFile(t, filepath.Join(root, "docker"), `#!/bin/bash
set -eu
case "$1" in
login) cat >/dev/null; [ "$MODE" != login-error ] ;;
logout) touch "$TRACE.logout" ;;
tag) [ "$MODE" != tag-error ] ;;
push)
    printf '%s\n' "$2" >> "$TRACE"
    case "$MODE" in
      push-error|move-between-attempts) exit 1 ;;
      denied-once) [ "$(wc -l < "$TRACE")" != 1 ] ;;
    esac
    ;;
*) exit 2 ;;
esac
`, 0o755)
			trace := filepath.Join(root, "pushed")
			image := "sha256:" + strings.Repeat("1", 64)
			if tc.name == "missing-image" {
				image = ""
			}
			cmd := exec.CommandContext(t.Context(), "bash", "-c", step)
			cmd.Dir = root
			cmd.Env = append(os.Environ(), "PATH="+root+":"+os.Getenv("PATH"),
				"TAG=v1.2.3-rc.1", "APPROVED="+strings.Repeat("a", 40), "OTHER="+strings.Repeat("b", 40),
				"GHCR_TOKEN=fixture", "GH_TOKEN=fixture", "GITHUB_ACTOR=fixture", "IMAGE_NAMESPACE=ghcr.io/Example/Quicraft",
				"TOOLCHAIN_IMAGE_ID="+image, "IT_IMAGE_ID=sha256:"+strings.Repeat("2", 64),
				"MODE="+tc.name, "TRACE="+trace, "RELEASE_PUSH_WAIT=0")
			switch tc.name {
			case "missing-tag":
				cmd.Env = append(cmd.Env, "TAG=")
			case "missing-approved":
				cmd.Env = append(cmd.Env, "APPROVED=")
			case "missing-token":
				cmd.Env = append(cmd.Env, "GH_TOKEN=")
			}
			out, err := cmd.CombinedOutput()
			if (err == nil) != (tc.name == "success" || tc.name == "denied-once") {
				t.Fatalf("publish result = %v, output: %s", err, out)
			}
			pushed, err := os.ReadFile(trace)
			if err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
			if n := strings.Count(string(pushed), "\n"); n != tc.pushes {
				t.Fatalf("pushed %d images, want %d: %s", n, tc.pushes, pushed)
			}
			if tc.pushes > 0 || tc.name == "tag-error" {
				if _, err := os.Stat(trace + ".logout"); err != nil {
					t.Fatalf("registry login not cleaned up: %v", err)
				}
			}
			if tc.name == "success" {
				want := "ghcr.io/example/quicraft/toolchain:v1.2.3-rc.1\nghcr.io/example/quicraft/integration:v1.2.3-rc.1\n"
				if string(pushed) != want {
					t.Fatalf("pushed %q, want %q", pushed, want)
				}
			}
			if tc.name == "denied-once" {
				want := "ghcr.io/example/quicraft/toolchain:v1.2.3-rc.1\nghcr.io/example/quicraft/toolchain:v1.2.3-rc.1\nghcr.io/example/quicraft/integration:v1.2.3-rc.1\n"
				if string(pushed) != want {
					t.Fatalf("pushed %q, want the denied image retried once: %q", pushed, want)
				}
			}
		})
	}
}

func TestReleaseSBOMFinalTagGuard(t *testing.T) {
	step := releaseWorkflowStep(t, "release", "Refuse a tag that moved after validation")
	for _, mode := range []string{"success", "no-token", "auth-failure", "moved", "missing", "ambiguous"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			writeFile(t, filepath.Join(root, "git"), `#!/bin/bash
set -eu
[ "$1" = ls-remote ] && [ "$2" = --tags ] && [ "$3" = origin ] || exit 2
[ "$GH_TOKEN" = fixture ] || exit 2
case "$MODE" in
  auth-failure) exit 1 ;;
  missing) exit 0 ;;
  moved) printf '%s\t%s\n' "$OTHER" "$4" ;;
  ambiguous) printf '%s\t%s\n' "$APPROVED" "$4" "$OTHER" "$4" ;;
  *) printf '%s\t%s\n' "$APPROVED" "$4" ;;
esac
`, 0o755)
			token := "fixture"
			if mode == "no-token" {
				token = ""
			}
			cmd := exec.CommandContext(t.Context(), "bash", "-c", step)
			cmd.Dir = root
			cmd.Env = append(os.Environ(), "PATH="+root+":"+os.Getenv("PATH"),
				"TAG=v1.2.3-rc.1", "APPROVED="+strings.Repeat("a", 40), "OTHER="+strings.Repeat("b", 40),
				"GH_TOKEN="+token, "MODE="+mode)
			out, err := cmd.CombinedOutput()
			if (err == nil) != (mode == "success") {
				t.Fatalf("final tag guard result = %v, output: %s", err, out)
			}
			if mode == "no-token" && !strings.Contains(string(out), "missing GitHub token") {
				t.Fatalf("missing token did not stop the remote lookup: %s", out)
			}
		})
	}
}

func TestReleaseSBOMImageSignatures(t *testing.T) {
	step := releaseWorkflowStep(t, "release", "Sign and verify release SBOMs")
	for _, mode := range []string{"success", "missing", "malformed", "untrusted", "no-verifier"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			// The module signer has its own build-and-sign test. Exercise the
			// image part of the same workflow step with a real signing key.
			writeFile(t, filepath.Join(root, "python3"), "#!/bin/sh\nexit 0\n", 0o755)
			key, pub := newSigningKey(t)
			// The publish job receives its verifier from the release
			// environment, the same one the module signer publishes.
			signers := "go-quicraft-release " + pub
			writeFile(t, filepath.Join(root, "allowed-signers"), signers+"\n", 0o644)
			if mode == "no-verifier" {
				signers = ""
			}
			if mode == "untrusted" {
				key, _ = newSigningKey(t)
			}
			assets := filepath.Join(root, "release-image-sboms")
			if err := os.Mkdir(assets, 0o755); err != nil {
				t.Fatal(err)
			}
			bom := `{"bomFormat":"CycloneDX","metadata":{"component":{"type":"container"}}}`
			writeFile(t, filepath.Join(assets, "toolchain.cdx.json"), bom, 0o644)
			if mode != "missing" {
				if mode == "malformed" {
					bom = "{}"
				}
				writeFile(t, filepath.Join(assets, "integration.cdx.json"), bom, 0o644)
			}
			cmd := exec.CommandContext(t.Context(), "bash", "-c", step)
			cmd.Dir = root
			cmd.Env = append(os.Environ(), "PATH="+root+":"+os.Getenv("PATH"),
				"RUNNER_TEMP="+root, "TMPDIR="+root, "RELEASE_SIGNING_KEY="+readFile(t, key), "RELEASE_SBOM_ALLOWED_SIGNERS="+signers)
			out, err := cmd.CombinedOutput()
			if paths, globErr := filepath.Glob(filepath.Join(root, "tmp.*")); globErr != nil || len(paths) != 0 {
				t.Fatalf("temporary signing key left behind: %v, %v", paths, globErr)
			}
			if (err == nil) != (mode == "success") {
				t.Fatalf("sign image SBOMs: %v\n%s", err, out)
			}
			if mode != "success" {
				return
			}
			for _, family := range []string{"toolchain", "integration"} {
				asset := filepath.Join(assets, family+".cdx.json")
				verify := exec.CommandContext(t.Context(), "ssh-keygen", "-Y", "verify", "-f", filepath.Join(root, "allowed-signers"),
					"-I", "go-quicraft-release", "-n", "go-quicraft-sbom", "-s", asset+".sig")
				verify.Stdin = strings.NewReader(readFile(t, asset))
				if out, err := verify.CombinedOutput(); err != nil {
					t.Fatalf("%s: signature verification failed: %v\n%s", family, err, out)
				}
			}
		})
	}
}
