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
	"fmt"
	"maps"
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

// tokenLookup is the environment that lets a step read the remote tag with the
// job's token and no other credential.
var tokenLookup = map[string]string{
	"GH_TOKEN":         "${{ secrets.GITHUB_TOKEN }}",
	"GIT_CONFIG_COUNT": "2", "GIT_CONFIG_KEY_0": "credential.helper", "GIT_CONFIG_VALUE_0": "",
	"GIT_CONFIG_KEY_1": "credential.helper", "GIT_CONFIG_VALUE_1": "!gh auth git-credential",
	"GIT_TERMINAL_PROMPT": "0",
}

// taggedReleaseProblems lists every way doc, release.yml, breaks the order
// gates, build, sign, verify, image tags, release, or gives a job more than its
// part of it needs.
func taggedReleaseProblems(t *testing.T, doc string) []string {
	t.Helper()
	wf := parseCallWorkflow(t, doc)
	problems := signingProblems(t, doc, wf, taggedRelease)
	add := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }

	const commit = "${{ needs.validate.outputs.approved_sha }}"
	type artifact struct{ action, name, path string }
	assets, signatures := "${{ runner.temp }}/release-assets", "${{ runner.temp }}/release-signatures"
	for name, want := range map[string]struct {
		needs       []string
		permissions map[string]string
		steps       []string
		artifacts   []artifact
	}{
		"release-build": {
			needs: []string{"validate", "gates"}, permissions: map[string]string{"contents": "read", "packages": "write"},
			steps: []string{
				"actions/checkout", "Free runner disk", "actions/setup-go", "Build modules and generate CycloneDX SBOMs",
				"Build release artifacts and checksums", "Build release images", "Scan and inventory release images",
				"Collect the assets and their checksums", "Name the release images", "Push release images",
				"Record the pushed images", "actions/upload-artifact",
			},
			artifacts: []artifact{{"actions/upload-artifact", "release-assets", "build/release/"}},
		},
		"sign": {
			needs: []string{"validate", "gates", "release-build"}, permissions: map[string]string{}, steps: signJobSteps,
			artifacts: []artifact{
				{"actions/download-artifact", "release-assets", assets},
				{"actions/upload-artifact", "release-signatures", signatures + "/"},
			},
		},
		"release": {
			needs:       []string{"validate", "gates", "release-build", "sign"},
			permissions: map[string]string{"contents": "write", "packages": "write"},
			steps: []string{
				"actions/checkout", "actions/download-artifact", "actions/download-artifact", checkAssetsStep, joinSignaturesStep,
				"Extract changelog section", tagImagesStep, "Refuse a tag that moved after validation", "softprops/action-gh-release",
			},
			artifacts: []artifact{
				{"actions/download-artifact", "release-assets", assets},
				{"actions/download-artifact", "release-signatures", signatures},
			},
		},
	} {
		job := wf.Jobs[name]
		if got := jobNeeds(t, job.Needs); !slices.Equal(got, want.needs) {
			add("%s needs %v, want %v", name, got, want.needs)
		}
		if job.If != "" || job.ContinueOnError != nil {
			add("%s has if: %q, continue-on-error: %v, want neither", name, job.If, job.ContinueOnError)
		}
		if job.Permissions == nil || !maps.Equal(job.Permissions, want.permissions) {
			add("%s has permissions %v, want %v", name, job.Permissions, want.permissions)
		}
		if got := stepLabels(job.Steps); !slices.Equal(got, want.steps) {
			add("%s has the steps %q, want %q", name, got, want.steps)
		}
		var artifacts []artifact
		for _, step := range job.Steps {
			if step.If != "" || step.ContinueOnError != nil {
				add("%s: step %q has if: %q, continue-on-error: %v, want neither", name, step.Name, step.If, step.ContinueOnError)
			}
			if strings.Contains(step.Run, "${{") {
				add("%s: step %q puts an expression into its script; a value reaches a script through env", name, step.Name)
			}
			action, _, _ := strings.Cut(step.Uses, "@")
			switch {
			case strings.HasSuffix(action, "load-artifact"):
				artifacts = append(artifacts, artifact{action, step.With["name"], step.With["path"]})
			case action == "actions/checkout" && (step.With["ref"] != commit || step.With["persist-credentials"] != "false"):
				add("%s checks out %v, want ref %s without the job's token", name, step.With, commit)
			}
		}
		if !slices.Equal(artifacts, want.artifacts) {
			add("%s hands over %v, want %v", name, artifacts, want.artifacts)
		}
	}

	build := wf.Jobs["release-build"]
	for _, family := range []string{"toolchain", "integration"} {
		if got := build.Outputs[family]; got != "${{ steps.images.outputs."+family+" }}" {
			add("release-build gives %q as the pushed %s image", got, family)
		}
	}
	for _, step := range build.Steps {
		if strings.Contains(step.Run, "docker push") && (!strings.Contains(step.Run, `ref="$image:sha-$SHA"`) || step.Env["SHA"] != commit) {
			add("release-build: step %q pushes an image not only as :sha-<commit>", step.Name)
		}
	}
	for _, step := range wf.Jobs["release"].Steps {
		env := map[string]string{}
		switch step.Name {
		case joinSignaturesStep:
			env = map[string]string{"RELEASE_IMAGES": "toolchain integration", "RELEASE_ALLOWED_SIGNERS": "${{ vars.RELEASE_ALLOWED_SIGNERS }}"}
		case tagImagesStep:
			env = maps.Clone(tokenLookup)
			env["APPROVED"], env["TAG"] = commit, "${{ github.ref_name }}"
			env["TOOLCHAIN"] = "${{ needs.release-build.outputs.toolchain }}"
			env["INTEGRATION"] = "${{ needs.release-build.outputs.integration }}"
		case "Refuse a tag that moved after validation":
			env = maps.Clone(tokenLookup)
			env["APPROVED"], env["TAG"] = commit, "${{ github.ref_name }}"
		case "Create GitHub Release":
			files := strings.Fields(strings.ReplaceAll(step.With["files"], assets+"/", ""))
			// Each file is named once: the action uploads a file twice that two
			// patterns match.
			if want := []string{"*.a", "SHA256SUMS", "*.cdx.json", "*.cdx.json.sig", "sbom-allowed-signers"}; !slices.Equal(files, want) {
				add("the release holds %q, want %q of the verified assets", files, want)
			}
			if step.With["fail_on_unmatched_files"] != "true" {
				add("the release can be made without one of its assets")
			}
			// Updating an existing release, the action keeps its draft state
			// unless the input is set: a retry of a release whose draft exists
			// would end with the draft still unpublished.
			if step.With["draft"] != "false" {
				add("the publish step must set draft: false, so a retry publishes an existing draft")
			}
		}
		for key, value := range env {
			if got, ok := step.Env[key]; !ok || got != value {
				add("release: step %q has %s=%q, want %q", step.Name, key, got, value)
			}
		}
	}
	return problems
}

// TestReleaseSBOMAssets: a pushed tag is gated, built, signed, verified and only
// then published, and only the signing job can read the signing key (#1961).
func TestReleaseSBOMAssets(t *testing.T) {
	doc := string(readWorkflow(t, "release.yml"))
	for _, p := range taggedReleaseProblems(t, doc) {
		t.Error(p)
	}
	const (
		buildName  = "    name: Build the release\n"
		signName   = "    name: Sign the SBOMs\n"
		signHeader = "    environment: release\n    timeout-minutes: 10\n    permissions: {}\n    steps:\n"
		publish    = "    name: Publish\n"
		needsAll   = "    needs: [validate, gates, release-build, sign]\n"
		check      = "      - name: " + checkAssetsStep + "\n"
		sign       = "      - name: " + signSBOMsStep + "\n        env:\n"
		join       = "      - name: " + joinSignaturesStep + "\n"
		tag        = "      - name: " + tagImagesStep + "\n"
		secret     = "          K: ${{ secrets.RELEASE_SIGNING_KEY }}\n"
	)
	// The release job's copy of the digest check, after the second download.
	_, publisher, _ := strings.Cut(doc, "\n  release:\n")
	for name, tc := range map[string]struct{ from, to, want string }{
		"build in the environment":    {buildName, buildName + "    environment: release\n", "release-build runs in environment"},
		"release in the environment":  {publish, publish + "    environment: release\n", "release runs in environment"},
		"gates in the environment":    {"    name: Validate tag\n", "    name: Validate tag\n    environment: release\n", "validate runs in environment"},
		"sign without environment":    {"    environment: release\n", "", "sign runs in environment"},
		"key in the build":            {"      - name: Free runner disk\n", "      - name: Free runner disk\n        env:\n" + secret, "the release signing secret is read at"},
		"key in the release job":      {tag + "        env:\n", tag + "        env:\n" + secret, "the release signing secret is read at"},
		"key for the whole job":       {publish, publish + "    env:\n      K: ${{ secrets.RELEASE_SIGNING_KEY }}\n", "the release signing secret is read at"},
		"key for the whole workflow":  {"  GOWORK: \"off\"\n", "  GOWORK: \"off\"\n  K: ${{ secrets.RELEASE_SIGNING_KEY }}\n", "the release signing secret is read at"},
		"checkout in sign":            {signHeader, signHeader + "      - uses: actions/checkout@x\n", "sign has the steps"},
		"setup action in sign":        {signHeader, signHeader + "      - uses: actions/setup-go@x\n", "sign has the steps"},
		"repository script in sign":   {"          for sbom in", "          python3 scripts/release-sbom.py sign x\n          for sbom in", "the signing job runs no code but ssh-keygen"},
		"another variable in sign":    {sign, sign + "          GH_TOKEN: ${{ github.token }}\n", "has the environment"},
		"sign with a token":           {signHeader, strings.Replace(signHeader, "permissions: {}", "permissions:\n      contents: write", 1), "sign has permissions"},
		"sign after a failure":        {signName, signName + "    if: ${{ always() }}\n", "sign has if:"},
		"sign without the build":      {"    needs: [validate, gates, release-build]\n", "    needs: [validate, gates]\n", "sign needs"},
		"release without sign":        {needsAll, "    needs: [validate, gates, release-build]\n", "release needs"},
		"release without the build":   {needsAll, "    needs: [validate, gates, sign]\n", "release needs"},
		"release after a failure":     {publish, publish + "    if: ${{ !cancelled() }}\n", "release has if:"},
		"build without the gates":     {"    needs: [validate, gates]\n", "    needs: [validate]\n", "release-build needs"},
		"sign checks no digest":       {check, "      - name: Look at the assets\n", "sign has the steps"},
		"sign skips the digest":       {check, check + "        if: ${{ false }}\n", "sign: step"},
		"digest of another job":       {"SUMS_DIGEST: ${{ needs.release-build.outputs.sums }}", "SUMS_DIGEST: ${{ needs.validate.outputs.version }}", "sign compares the assets with"},
		"build without its digest":    {"      sums: ${{ steps.collect.outputs.sums }}\n", "", "as the digest of its assets"},
		"release checks no digest":    {publisher, strings.Replace(publisher, check, "      - name: Other\n", 1), "release has the steps"},
		"release checks no signature": {join, "      - name: Other\n", "release has the steps"},
		"signature check can fail":    {join, join + "        continue-on-error: true\n", "continue-on-error"},
		"tag before the signatures":   {join, "      - name: Early\n        run: docker push x\n" + join, "release has the steps"},
		"step after the tag guard":    {"      - name: Create GitHub Release\n", "      - name: Late\n        run: sleep 1\n      - name: Create GitHub Release\n", "release has the steps"},
		"version tag in the build":    {`ref="$image:sha-$SHA"`, `ref="$image:$VERSION"`, "not only as :sha-<commit>"},
		"build of another commit":     {"          SHA: ${{ needs.validate.outputs.approved_sha }}\n", "          SHA: ${{ github.sha }}\n", "not only as :sha-<commit>"},
		"checkout of another commit":  {"          ref: ${{ needs.validate.outputs.approved_sha }}\n", "", "release-build checks out"},
		"checkout keeps the token":    {"          persist-credentials: false\n", "", "release-build checks out"},
		"image of another output":     {"          TOOLCHAIN: ${{ needs.release-build.outputs.toolchain }}\n", "          TOOLCHAIN: ${{ needs.release-build.outputs.integration }}\n", "has TOOLCHAIN="},
		"image not from the build":    {"      integration: ${{ steps.images.outputs.integration }}\n", "", "as the pushed integration image"},
		"unverified files":            {"            ${{ runner.temp }}/release-assets/*.a\n", "            build/release/*.a\n", "the release holds"},
		"missing files pass":          {"          fail_on_unmatched_files: true\n", "", "without one of its assets"},
		"draft left as it is":         {"          draft: false\n", "", "must set draft: false"},
		"signatures of another run":   {"          name: release-signatures\n", "          name: other\n", "sign hands over"},
		"expression in a script":      {"          for sbom in", "          echo ${{ github.ref_name }}\n          for sbom in", "puts an expression into its script"},
	} {
		t.Run(name, func(t *testing.T) {
			requireProblem(t, taggedReleaseProblems(t, mustEdit(t, doc, tc.from, tc.to)), tc.want)
		})
	}
}

// signingSecretPath is the only place the release signing secret may appear, in
// release.yml and in release-on-push.yml.
const signingSecretPath = ".jobs.sign.steps[" + signSBOMsStep + "].env.RELEASE_SIGNING_KEY"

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
  sign:
    steps:
      - name: Sign the SBOMs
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
`, ".jobs.sign.steps[Push release images].env.SIGNER"},
		"script": {`      - name: Push release images
        run: echo "${{ secrets.RELEASE_SIGNING_KEY }}" > key
`, ".jobs.sign.steps[Push release images].run"},
		"action-input": {`      - name: Create GitHub Release
        with:
          token: ${{ secrets[ 'RELEASE_SIGNING_KEY' ] }}
`, ".jobs.sign.steps[Create GitHub Release].with.token"},
		"other-casing": {`      - name: Push release images
        env:
          SIGNER: ${{ Secrets.release_signing_key }}
`, ".jobs.sign.steps[Push release images].env.SIGNER"},
		"all-secrets-other-casing": {`      - name: Push release images
        env:
          ALL: ${{ tojson(SECRETS) }}
`, ".jobs.sign.steps[Push release images].env.ALL"},
		"all-secrets": {`      - name: Push release images
        env:
          ALL: ${{ toJSON(secrets) }}
`, ".jobs.sign.steps[Push release images].env.ALL"},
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
	step := releaseWorkflowStep(t, "release-build", "Scan and inventory release images")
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

// TestReleaseNamesItsImages: the images go to the repository that runs the
// workflow, in lower case.
func TestReleaseNamesItsImages(t *testing.T) {
	root := t.TempDir()
	cmd := exec.CommandContext(t.Context(), "bash", "-c", releaseWorkflowStep(t, "release-build", "Name the release images"))
	cmd.Env = append(isolatedEnv(), "PATH="+os.Getenv("PATH"), "GITHUB_ENV="+filepath.Join(root, "env"), "IMAGE_NAMESPACE=ghcr.io/Example/Quicraft")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("name the images: %v\n%s", err, out)
	}
	want := "RELEASE_IMAGES=ghcr.io/example/quicraft/toolchain ghcr.io/example/quicraft/integration\n"
	if got := readFile(t, filepath.Join(root, "env")); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

// TestReleaseRecordsPushedImages: the build hands on, for each scanned image,
// its ID and the one digest it was pushed under in the release's repository.
func TestReleaseRecordsPushedImages(t *testing.T) {
	step := releaseWorkflowStep(t, "release-build", "Record the pushed images")
	id := func(c string) string { return "sha256:" + strings.Repeat(c, 64) }
	const namespace = "ghcr.io/example/quicraft/"
	for _, tc := range []struct{ name, digests, images, want string }{
		{name: "pushed", digests: namespace + "%s@" + id("a"), want: "toolchain=" + id("1") + " " + id("a") + "\nintegration=" + id("2") + " " + id("a") + "\n"},
		{
			name: "also in another repository", digests: "ghcr.io/other/%s@" + id("b") + "\n" + namespace + "%[1]s@" + id("a"),
			want: "toolchain=" + id("1") + " " + id("a") + "\nintegration=" + id("2") + " " + id("a") + "\n",
		},
		{name: "only in another repository", digests: "ghcr.io/other/%s@" + id("b")},
		{name: "not pushed"},
		{name: "two digests", digests: namespace + "%s@" + id("a") + "\n" + namespace + "%[1]s@" + id("b")},
		{name: "no digest", digests: namespace + "%s@latest"},
		{name: "unknown image", digests: namespace + "%s@" + id("a"), images: namespace + "other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			for family, image := range map[string]string{"toolchain": id("1"), "integration": id("2")} {
				digests := tc.digests
				if digests != "" {
					digests = fmt.Sprintf(digests, family)
				}
				writeFile(t, filepath.Join(root, image), digests+"\n", 0o644)
			}
			writeFile(t, filepath.Join(root, "docker"), "#!/bin/bash\nset -eu\n[ \"$1 $2 $3\" = 'image inspect --format' ] || exit 2\ncat \"${0%/*}/$5\"\n", 0o755)
			images := tc.images
			if images == "" {
				images = namespace + "toolchain " + namespace + "integration"
			}
			output := filepath.Join(root, "output")
			cmd := exec.CommandContext(t.Context(), "bash", "-c", step)
			cmd.Env = append(isolatedEnv(), "PATH="+root+":"+os.Getenv("PATH"), "GITHUB_OUTPUT="+output, "RELEASE_IMAGES="+images,
				"TOOLCHAIN_IMAGE_ID="+id("1"), "IT_IMAGE_ID="+id("2"))
			out, err := cmd.CombinedOutput()
			if (err == nil) != (tc.want != "") {
				t.Fatalf("record the images: %v\n%s", err, out)
			}
			if tc.want != "" {
				if got := readFile(t, output); got != tc.want {
					t.Fatalf("got %q, want %q", got, tc.want)
				}
			}
		})
	}
}

// TestReleaseSBOMImagePushGuard runs the release job's image step: each version
// tag names the scanned image by its digest, and only while the release tag
// names the approved commit.
func TestReleaseSBOMImagePushGuard(t *testing.T) {
	step := releaseWorkflowStep(t, "release", tagImagesStep)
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
		{"inspect-error", 0},
		{"other-image", 0},
		{"no-config", 0},
		{"digest-is-id", 2},
		{"push-error", 4},
		{"missing-image", 0},
		{"missing-digest", 0},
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
buildx)
    if [ "$2 $3 $4" = "imagetools inspect --raw" ]; then
      case "$MODE" in
        inspect-error|digest-is-id) exit 1 ;;
        other-image) printf '{"config":{"digest":"%s"}}\n' "$DIGEST" ;;
        no-config) printf '{"manifests":[]}\n' ;;
        *) case "$5" in
             ghcr.io/example/quicraft/toolchain@"$DIGEST") printf '{"config":{"digest":"%s"}}\n' "${TOOLCHAIN% *}" ;;
             ghcr.io/example/quicraft/integration@"$DIGEST") printf '{"config":{"digest":"%s"}}\n' "${INTEGRATION% *}" ;;
             *) exit 2 ;;
           esac ;;
      esac
      exit 0
    fi
    [ "$2 $3 $4 $5" = "imagetools create --prefer-index=false --tag" ] && [ "$#" = 7 ] || exit 2
    [ "$7" = "${6%:*}@$DIGEST" ] || exit 2
    printf '%s\n' "$6" >> "$TRACE"
    case "$MODE" in
      push-error|move-between-attempts) exit 1 ;;
      denied-once) [ "$(wc -l < "$TRACE")" != 1 ] ;;
    esac
    ;;
*) exit 2 ;;
esac
`, 0o755)
			trace := filepath.Join(root, "pushed")
			digest := "sha256:" + strings.Repeat("d", 64)
			toolchain, integration := "sha256:"+strings.Repeat("1", 64)+" "+digest, "sha256:"+strings.Repeat("2", 64)+" "+digest
			switch tc.name {
			case "missing-image":
				toolchain = ""
			case "missing-digest":
				integration = strings.Fields(integration)[0]
			case "digest-is-id":
				toolchain, integration = digest+" "+digest, digest+" "+digest
			}
			writeFile(t, filepath.Join(root, "release-notes.md"), "Notes.\n", 0o644)
			cmd := exec.CommandContext(t.Context(), "bash", "-c", step)
			cmd.Dir = root
			cmd.Env = append(os.Environ(), "PATH="+root+":"+os.Getenv("PATH"),
				"TAG=v1.2.3-rc.1", "APPROVED="+strings.Repeat("a", 40), "OTHER="+strings.Repeat("b", 40),
				"GHCR_TOKEN=fixture", "GH_TOKEN=fixture", "GITHUB_ACTOR=fixture", "IMAGE_NAMESPACE=ghcr.io/Example/Quicraft",
				"TOOLCHAIN="+toolchain, "INTEGRATION="+integration, "DIGEST="+digest,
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
			if (err == nil) != slices.Contains([]string{"success", "denied-once", "digest-is-id"}, tc.name) {
				t.Fatalf("publish result = %v, output: %s", err, out)
			}
			pushed, err := os.ReadFile(trace)
			if err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
			if n := strings.Count(string(pushed), "\n"); n != tc.pushes {
				t.Fatalf("tagged %d images, want %d: %s", n, tc.pushes, pushed)
			}
			if tc.pushes > 0 || tc.name == "other-image" {
				if _, err := os.Stat(trace + ".logout"); err != nil {
					t.Fatalf("registry login not cleaned up: %v", err)
				}
			}
			if tc.name == "success" {
				want := "ghcr.io/example/quicraft/toolchain:v1.2.3-rc.1\nghcr.io/example/quicraft/integration:v1.2.3-rc.1\n"
				if string(pushed) != want {
					t.Fatalf("tagged %q, want %q", pushed, want)
				}
				notes := "Notes.\n\nContainer images:\n" +
					"- ghcr.io/example/quicraft/toolchain:v1.2.3-rc.1 (image ID sha256:" + strings.Repeat("1", 64) + ")\n" +
					"- ghcr.io/example/quicraft/integration:v1.2.3-rc.1 (image ID sha256:" + strings.Repeat("2", 64) + ")\n"
				if got := readFile(t, filepath.Join(root, "release-notes.md")); got != notes {
					t.Fatalf("the release notes are %q, want %q", got, notes)
				}
			}
			if tc.name == "denied-once" {
				want := "ghcr.io/example/quicraft/toolchain:v1.2.3-rc.1\nghcr.io/example/quicraft/toolchain:v1.2.3-rc.1\nghcr.io/example/quicraft/integration:v1.2.3-rc.1\n"
				if string(pushed) != want {
					t.Fatalf("tagged %q, want the denied image retried once: %q", pushed, want)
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

// TestReleaseSBOMImageSignatures runs release.yml from the built files to the
// published set, with a real key and the image names its own step has.
func TestReleaseSBOMImageSignatures(t *testing.T) {
	var images string
	for _, step := range parseCallWorkflow(t, string(readWorkflow(t, taggedRelease.file))).Jobs[taggedRelease.publish].Steps {
		if step.Name == joinSignaturesStep {
			images = step.Env["RELEASE_IMAGES"]
		}
	}
	for _, mode := range []string{"success", "missing", "malformed", "changed", "unsigned", "untrusted", "other-verifier", "no-verifier"} {
		t.Run(mode, func(t *testing.T) {
			r := newSigningRelease(t, taggedRelease)
			r.env = []string{"RELEASE_IMAGES=" + images}
			key, signers := r.key, "go-quicraft-release "+r.pub
			image := filepath.Join(r.temp, "release-image-sboms", "integration.cdx.json")
			switch mode {
			case "malformed":
				writeFile(t, image, "{}", 0o644)
			case "untrusted":
				key, _ = newSigningKey(t)
			case "other-verifier":
				_, pub := newSigningKey(t)
				signers = "go-quicraft-release " + pub
			case "no-verifier":
				signers = ""
			}
			r.collect(t)
			r.mustStep(t, "sign", checkAssetsStep)
			out, err := r.step(t, "sign", signSBOMsStep, "RELEASE_SIGNING_KEY="+readFile(t, key), "RELEASE_SBOM_ALLOWED_SIGNERS="+signers)
			if (err == nil) != (mode != "no-verifier") {
				t.Fatalf("sign the SBOMs: %v\n%s", err, out)
			}
			if left, err := os.ReadDir(r.scratch); err != nil || len(left) != 0 {
				t.Fatalf("temporary signing key left behind: %v, %v", left, err)
			}
			if mode == "no-verifier" {
				return
			}
			switch mode {
			case "changed":
				appendFile(t, r.asset("integration.cdx.json"), " ")
				if out, err := r.step(t, "release", checkAssetsStep); err == nil {
					t.Fatalf("a changed SBOM passed the digest check:\n%s", out)
				}
			case "missing":
				removeFile(t, r.asset("integration.cdx.json"))
			case "unsigned":
				removeFile(t, r.signature("integration.cdx.json.sig"))
			}
			out, err = r.step(t, "release", joinSignaturesStep)
			if (err == nil) != (mode == "success") {
				t.Fatalf("verify the signatures: %v\n%s", err, out)
			}
			if mode == "success" {
				r.requirePublished(t)
			}
		})
	}
}
