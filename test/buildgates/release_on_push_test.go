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
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// TestReleasePublishScript runs the tests of release-publish.sh: the script
// against a local bare remote and stub gh and docker.
func TestReleasePublishScript(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), "python3", "-I", filepath.Join("testdata", "release-publish-tests.py"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("release-publish-tests.py: %v\n%s", err, out)
	}
}

// publishesByHand matches a command that makes a tag or a release, or starts a
// workflow. Only scripts/release-publish.sh does any of it.
var publishesByHand = regexp.MustCompile(`git push|git tag|gh release|gh workflow|imagetools|action-gh-release`)

// recipeTagModules are the nested modules the Makefile's release recipe tags
// beside the root, sorted. An alpha carries the same set of tags.
func recipeTagModules(t *testing.T) []string {
	t.Helper()
	var modules []string
	for _, m := range regexp.MustCompile(`relgit tag -a "([^"$]+)/\$\$REL_VERSION"`).FindAllStringSubmatch(readFile(t, filepath.Join(repoRoot, "Makefile")), -1) {
		modules = append(modules, m[1])
	}
	if len(modules) == 0 {
		t.Fatal("the Makefile's release recipe tags no nested module: the pattern here no longer matches it")
	}
	slices.Sort(modules)
	return modules
}

// releaseOnPushProblems lists every way doc breaks the order plan, gates,
// build, tags, release: a tag may exist only for a commit that passed every
// gate and whose assets are built.
func releaseOnPushProblems(t *testing.T, doc string) []string {
	t.Helper()
	wf := parseCallWorkflow(t, doc)
	var problems []string
	add := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }

	if got := slices.Sorted(maps.Keys(wf.On)); !slices.Equal(got, []string{"workflow_run"}) {
		add("runs on %v, want only workflow_run", got)
	}
	modules := strings.Fields(wf.Env["RELEASE_MODULES"])
	if slices.Sort(modules); !slices.Equal(modules, recipeTagModules(t)) {
		add("RELEASE_MODULES names %v, want the nested modules the Makefile's release recipe tags: %v", modules, recipeTagModules(t))
	}
	want := []string{"build", "cut-off", "failure-issue", "gates", "plan", "publish"}
	if got := slices.Sorted(maps.Keys(wf.Jobs)); !slices.Equal(got, want) {
		add("jobs %v, want %v", got, want)
	}
	for name, needs := range map[string][]string{
		"gates": {"plan"}, "build": {"plan", "gates"}, "publish": {"plan", "gates", "build"},
	} {
		if got := jobNeeds(t, wf.Jobs[name].Needs); !slices.Equal(got, needs) {
			add("%s needs %v, want %v", name, got, needs)
		}
	}
	for name, condition := range map[string]string{
		"gates": "${{ needs.plan.outputs.tag != '' }}", "build": "", "publish": "",
	} {
		if got := wf.Jobs[name].If; got != condition {
			add("%s has if: %q, want %q: a condition can run a job past a failed gate", name, got, condition)
		}
	}
	// What each job may do. Only plan (an interrupted release) and publish
	// hold a token that can push a tag.
	for name, permissions := range map[string]map[string]string{
		"plan":    {"contents": "write", "packages": "write"},
		"build":   {"contents": "read", "packages": "write"},
		"publish": {"contents": "write", "packages": "write"},
		"cut-off": {}, "failure-issue": {"issues": "write"},
	} {
		if got := wf.Jobs[name].Permissions; got == nil || !maps.Equal(got, permissions) {
			add("%s has permissions %v, want %v", name, got, permissions)
		}
	}
	commit := "${{ needs.plan.outputs.sha }}"
	for _, name := range slices.Sorted(maps.Keys(wf.Jobs)) {
		job := wf.Jobs[name]
		for _, step := range job.Steps {
			if job.ContinueOnError != nil || step.ContinueOnError != nil {
				add("%s: step %q can fail without failing the release", name, step.Name)
			}
			if hit := publishesByHand.FindString(step.Run + step.Uses); hit != "" {
				add("%s: step %q runs %q; only release-publish.sh tags and publishes", name, step.Name, hit)
			}
			if strings.Contains(step.Run, "release-publish.sh publish") && name != "publish" {
				add("%s: step %q publishes; only the publish job may", name, step.Name)
			}
			if strings.HasPrefix(step.Uses, "actions/checkout@") && name != "plan" && step.With["ref"] != commit {
				add("%s checks out ref %q, want %s", name, step.With["ref"], commit)
			}
			if strings.Contains(step.Run, "docker push") {
				if name != "build" || !strings.Contains(step.Run, `ref="$image:sha-$SHA"`) || strings.Contains(step.Run, "$TAG") {
					add("%s: step %q pushes an image before the tag and not only as :sha-<commit>", name, step.Name)
				}
				if step.Env["SHA"] != commit {
					add("%s: step %q pushes images for %q, want %s", name, step.Name, step.Env["SHA"], commit)
				}
			}
		}
	}
	if env := wf.Jobs["build"].Environment; env != "release" {
		add("build runs in environment %q, want release: it holds the signing key", env)
	}
	if uses := signingSecretUses(t, doc); !slices.Equal(uses, []string{buildSigningSecretPath}) {
		add("the release signing secret is read at %v, want only %s", uses, buildSigningSecretPath)
	}
	for _, step := range wf.Jobs["build"].Steps {
		if strings.HasPrefix(step.Uses, "actions/checkout@") && step.With["persist-credentials"] != "false" {
			add("the build checkout keeps the job's token")
		}
	}
	return problems
}

// buildSigningSecretPath is the only place release-on-push.yml may read the
// release signing secret.
const buildSigningSecretPath = ".jobs.build.steps[Sign and verify release SBOMs].env.RELEASE_SIGNING_KEY"

// TestReleaseOnPushOrder: an alpha is planned, gated, built, and only then
// tagged and published. Every change that would tag or publish a commit before
// its gates and its build passed is a problem (#1961).
func TestReleaseOnPushOrder(t *testing.T) {
	doc := string(readWorkflow(t, "release-on-push.yml"))
	for _, p := range releaseOnPushProblems(t, doc) {
		t.Error(p)
	}
	const checksums = "      - name: Collect the assets and their checksums\n"
	for name, tc := range map[string]struct{ from, to, want string }{
		"publish without the gates": {"needs: [plan, gates, build]\n    runs-on", "needs: [plan, build]\n    runs-on", "publish needs"},
		"publish without the build": {"needs: [plan, gates, build]\n    runs-on", "needs: [plan, gates]\n    runs-on", "publish needs"},
		"build without the gates":   {"needs: [plan, gates]\n", "needs: [plan]\n", "build needs"},
		"publish after a failure":   {"    name: Publish the release\n", "    name: Publish the release\n    if: ${{ !cancelled() }}\n", "publish has if:"},
		"build after a failure":     {"    name: Build the release\n", "    name: Build the release\n    if: ${{ always() }}\n", "build has if:"},
		"tag pushed by the plan":    {"        run: scripts/release-publish.sh plan\n", "        run: scripts/release-publish.sh plan && git push origin \"$TAG\"\n", `plan: step "Choose the commit and its version" runs "git push"`},
		"tag pushed by the build":   {checksums, "      - name: Tag\n        run: git tag v1\n" + checksums, `build: step "Tag" runs "git tag"`},
		"published by the build":    {checksums, "      - name: Early\n        run: scripts/release-publish.sh publish build/release\n" + checksums, `build: step "Early" publishes`},
		"build may write tags":      {"      contents: read\n      packages: write ", "      contents: write\n      packages: write ", "build has permissions"},
		"version tag on an image":   {`ref="$image:sha-$SHA"`, `ref="$image:$VERSION"`, "pushes an image before the tag"},
		"build of another commit":   {"          ref: ${{ needs.plan.outputs.sha }}\n", "          ref: ${{ github.sha }}\n", "build checks out ref"},
		"module without its tag":    {`"contrib/dragonboat test/performance"`, `"contrib/dragonboat"`, "RELEASE_MODULES names"},
		"key in another step":       {checksums, checksums + "        env:\n          K: ${{ secrets.RELEASE_SIGNING_KEY }}\n", "the release signing secret is read at"},
	} {
		t.Run(name, func(t *testing.T) {
			requireProblem(t, releaseOnPushProblems(t, mustEdit(t, doc, tc.from, tc.to)), tc.want)
		})
	}
}

// TestReleaseBuildsShareTheirSteps: release-on-push.yml's build scans, signs
// and builds with the steps of release.yml, so the tests that run those steps
// hold for both.
func TestReleaseBuildsShareTheirSteps(t *testing.T) {
	for _, step := range []string{
		"Build release artifacts and checksums", "Free runner disk", "Build release images",
		"Scan and inventory release images", "Sign and verify release SBOMs",
	} {
		if workflowStep(t, "release-on-push.yml", "build", step) != workflowStep(t, "release.yml", "release", step) {
			t.Errorf("the step %q differs between release-on-push.yml and release.yml", step)
		}
	}
	const sboms = "Build modules and generate CycloneDX SBOMs"
	if workflowStep(t, "release-on-push.yml", "build", sboms) != workflowStep(t, "release.yml", "release-build", sboms) {
		t.Errorf("the step %q differs between release-on-push.yml and release.yml", sboms)
	}
	onPush := parseCallWorkflow(t, string(readWorkflow(t, "release-on-push.yml")))
	tagged := parseCallWorkflow(t, string(readWorkflow(t, "release.yml")))
	for _, key := range []string{"GO_VERSION", "GOWORK"} {
		if onPush.Env[key] == "" || onPush.Env[key] != tagged.Env[key] {
			t.Errorf("%s is %q in release-on-push.yml and %q in release.yml", key, onPush.Env[key], tagged.Env[key])
		}
	}
}

// TestReleaseOnPushAssets runs the build's last file step: every asset is a
// plain file at the top of build/release and SHA256SUMS covers each of them,
// or the step fails.
func TestReleaseOnPushAssets(t *testing.T) {
	step := workflowStep(t, "release-on-push.yml", "build", "Collect the assets and their checksums")
	for _, tc := range []struct {
		name    string
		prepare func(t *testing.T, release, temp string)
		fails   bool
	}{
		{name: "complete", prepare: func(*testing.T, string, string) {}},
		{name: "no archive", fails: true, prepare: func(t *testing.T, release, _ string) {
			removeFile(t, filepath.Join(release, "lib.a"))
		}},
		{name: "no signature", fails: true, prepare: func(t *testing.T, _, temp string) {
			removeFile(t, filepath.Join(temp, "release-image-sboms", "toolchain.cdx.json.sig"))
		}},
		{name: "no verifier", fails: true, prepare: func(t *testing.T, _, temp string) {
			removeFile(t, filepath.Join(temp, "release-sboms", "sbom-allowed-signers"))
		}},
		{name: "two assets of one name", fails: true, prepare: func(t *testing.T, _, temp string) {
			writeFile(t, filepath.Join(temp, "release-image-sboms", "root.cdx.json"), "x", 0o644)
			writeFile(t, filepath.Join(temp, "release-image-sboms", "root.cdx.json.sig"), "x", 0o644)
		}},
		{name: "a directory", fails: true, prepare: func(t *testing.T, release, _ string) {
			if err := os.Mkdir(filepath.Join(release, "more"), 0o755); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			release, temp := filepath.Join(root, "build", "release"), filepath.Join(root, "temp")
			for path, content := range map[string]string{
				filepath.Join(release, "lib.a"):                                      "archive",
				filepath.Join(release, "SHA256SUMS"):                                 "stale",
				filepath.Join(temp, "release-sboms", "root.cdx.json"):                "bom",
				filepath.Join(temp, "release-sboms", "root.cdx.json.sig"):            "sig",
				filepath.Join(temp, "release-sboms", "sbom-allowed-signers"):         "signers",
				filepath.Join(temp, "release-image-sboms", "toolchain.cdx.json"):     "bom",
				filepath.Join(temp, "release-image-sboms", "toolchain.cdx.json.sig"): "sig",
			} {
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				writeFile(t, path, content, 0o644)
			}
			tc.prepare(t, release, temp)
			cmd := exec.CommandContext(t.Context(), "bash", "-c", step)
			cmd.Dir = root
			cmd.Env = append(isolatedEnv(), "PATH="+os.Getenv("PATH"), "RUNNER_TEMP="+temp)
			out, err := cmd.CombinedOutput()
			if (err != nil) != tc.fails {
				t.Fatalf("collect the assets: %v\n%s", err, out)
			}
			if tc.fails {
				return
			}
			check := exec.CommandContext(t.Context(), "sha256sum", "--check", "--strict", "SHA256SUMS")
			check.Dir = release
			verified, err := check.CombinedOutput()
			if err != nil {
				t.Fatalf("SHA256SUMS does not match: %v\n%s", err, verified)
			}
			var got []string
			for line := range strings.Lines(string(verified)) {
				got = append(got, strings.TrimSuffix(strings.TrimSpace(line), ": OK"))
			}
			want := []string{"lib.a", "root.cdx.json", "root.cdx.json.sig", "sbom-allowed-signers", "toolchain.cdx.json", "toolchain.cdx.json.sig"}
			if slices.Sort(got); !slices.Equal(got, want) {
				t.Fatalf("SHA256SUMS covers %q, want %q", got, want)
			}
		})
	}
}

func removeFile(t *testing.T, path string) {
	t.Helper()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
}

// TestReleaseOnPushImages runs the build's image push: only the scanned image
// IDs leave the runner, only under the commit, and a denied push is tried a
// bounded number of times.
func TestReleaseOnPushImages(t *testing.T) {
	step := workflowStep(t, "release-on-push.yml", "build", "Push release images")
	sha := strings.Repeat("a", 40)
	toolchain := "ghcr.io/example/quicraft/toolchain:sha-" + sha
	integration := "ghcr.io/example/quicraft/integration:sha-" + sha
	for _, tc := range []struct {
		name  string
		env   []string
		want  []string
		fails bool
	}{
		{name: "success", want: []string{toolchain, integration}},
		{name: "denied once", env: []string{"DENY=1"}, want: []string{toolchain, toolchain, integration}},
		{name: "always denied", env: []string{"DENY=9"}, want: []string{toolchain, toolchain, toolchain, toolchain}, fails: true},
		{name: "another checkout", env: []string{"HEAD_COMMIT=" + strings.Repeat("b", 40)}, fails: true},
		{name: "no commit", env: []string{"SHA="}, fails: true},
		{name: "no scanned image", env: []string{"IT_IMAGE_ID="}, fails: true},
		{name: "unknown image", env: []string{"RELEASE_IMAGES=ghcr.io/example/quicraft/other"}, fails: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			trace := filepath.Join(root, "pushed")
			writeFile(t, trace, "", 0o644)
			writeFile(t, filepath.Join(root, "git"), "#!/bin/sh\n[ \"$*\" = \"rev-parse HEAD\" ] || exit 2\necho \"$HEAD_COMMIT\"\n", 0o755)
			writeFile(t, filepath.Join(root, "docker"), `#!/bin/bash
set -eu
case "$1" in
login) cat >/dev/null ;;
logout|tag) ;;
push) printf '%s\n' "$2" >> "$TRACE"; [ "$(wc -l < "$TRACE")" -gt "$DENY" ] ;;
*) exit 2 ;;
esac
`, 0o755)
			cmd := exec.CommandContext(t.Context(), "bash", "-c", step)
			cmd.Dir = root
			cmd.Env = append(isolatedEnv(), "PATH="+root+":"+os.Getenv("PATH"), "TRACE="+trace, "DENY=0",
				"SHA="+sha, "HEAD_COMMIT="+sha, "GHCR_TOKEN=fixture", "GITHUB_ACTOR=fixture", "RELEASE_PUSH_WAIT=0",
				"TOOLCHAIN_IMAGE_ID=sha256:"+strings.Repeat("1", 64), "IT_IMAGE_ID=sha256:"+strings.Repeat("2", 64),
				"RELEASE_IMAGES=ghcr.io/example/quicraft/toolchain ghcr.io/example/quicraft/integration")
			cmd.Env = append(cmd.Env, tc.env...)
			out, err := cmd.CombinedOutput()
			if (err != nil) != tc.fails {
				t.Fatalf("push images: %v\n%s", err, out)
			}
			if got := strings.Fields(readFile(t, trace)); !slices.Equal(got, tc.want) {
				t.Fatalf("pushed %q, want %q", got, tc.want)
			}
		})
	}
}
