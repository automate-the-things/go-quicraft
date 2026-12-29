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

// The steps that carry the SBOM signatures from the build to the release, in
// release-on-push.yml and in release.yml.
const (
	checkAssetsStep    = "Check the assets against the build's digest"
	signSBOMsStep      = "Sign the SBOMs"
	joinSignaturesStep = "Verify and add the SBOM signatures"
	publishStep        = "Draft, tag, publish"
	tagImagesStep      = "Tag release images"
)

// signedRelease names the jobs of a release workflow around its sign job, and
// the step that first publishes something.
type signedRelease struct{ file, build, publish, first string }

var (
	alphaRelease  = signedRelease{"release-on-push.yml", "build", "publish", publishStep}
	taggedRelease = signedRelease{"release.yml", "release-build", "release", tagImagesStep}
)

// signJobSteps are all the steps of the signing job, an action by its name
// without the pin.
var signJobSteps = []string{"actions/download-artifact", checkAssetsStep, signSBOMsStep, "actions/upload-artifact"}

// repositoryCode matches a command that could run code of the repository or
// of the network in the signing job.
var repositoryCode = regexp.MustCompile(`scripts/|\.sh\b|\b(python3?|make|git|bash|sudo|apt-get|curl|wget|docker|npm)\b|\bgo (run|build|install|tool)\b`)

// stepLabels names each step: an action by its name without the pin, a script
// by the step's name.
func stepLabels(steps []callStep) []string {
	labels := make([]string, 0, len(steps))
	for _, step := range steps {
		label := step.Name
		if step.Uses != "" {
			label, _, _ = strings.Cut(step.Uses, "@")
		}
		labels = append(labels, label)
	}
	return labels
}

// signingProblems lists every way the workflow lets the release signing key
// out of the one job that signs, or publishes an SBOM whose signature nobody
// checked.
func signingProblems(t *testing.T, doc string, wf callWorkflow, release signedRelease) []string {
	t.Helper()
	var problems []string
	add := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }

	for _, name := range slices.Sorted(maps.Keys(wf.Jobs)) {
		want := ""
		if name == "sign" {
			want = "release"
		}
		if got := wf.Jobs[name].Environment; got != want {
			add("%s runs in environment %q, want %q: only the signing job may reach the signing key", name, got, want)
		}
	}
	if uses := signingSecretUses(t, doc); !slices.Equal(uses, []string{signingSecretPath}) {
		add("the release signing secret is read at %v, want only %s", uses, signingSecretPath)
	}
	if got := stepLabels(wf.Jobs["sign"].Steps); !slices.Equal(got, signJobSteps) {
		add("sign has the steps %q, want exactly %q", got, signJobSteps)
	}
	for _, step := range wf.Jobs["sign"].Steps {
		if hit := repositoryCode.FindString(step.Run); hit != "" {
			add("sign: step %q runs %q; the signing job runs no code but ssh-keygen", step.Name, hit)
		}
		if want := map[string]string{
			"RELEASE_SIGNING_KEY":          "${{ secrets.RELEASE_SIGNING_KEY }}",
			"RELEASE_SBOM_ALLOWED_SIGNERS": "${{ vars.RELEASE_SBOM_ALLOWED_SIGNERS }}",
		}; step.Name == signSBOMsStep && !maps.Equal(step.Env, want) {
			add("sign: step %q has the environment %v, want %v", step.Name, step.Env, want)
		}
	}
	if got := wf.Jobs[release.build].Outputs["sums"]; got != "${{ steps.collect.outputs.sums }}" {
		add("%s gives %q as the digest of its assets", release.build, got)
	}
	digest := "${{ needs." + release.build + ".outputs.sums }}"
	for _, name := range []string{"sign", release.publish} {
		steps := wf.Jobs[name].Steps
		for _, step := range steps {
			if step.If != "" && step.Name != "Log in to the image registry" {
				add("%s: step %q has if: %q; a skipped step checks nothing", name, step.Name, step.If)
			}
			if step.Name == checkAssetsStep && step.Env["SUMS_DIGEST"] != digest {
				add("%s compares the assets with %q, not with the build's digest", name, step.Env["SUMS_DIGEST"])
			}
		}
	}
	labels := stepLabels(wf.Jobs[release.publish].Steps)
	check, join, first := slices.Index(labels, checkAssetsStep), slices.Index(labels, joinSignaturesStep), slices.Index(labels, release.first)
	if check < 0 || join <= check || first <= join {
		add("%s has the steps %q, want the digest check, then the signature check, then %q", release.publish, labels, release.first)
	}
	return problems
}

// releaseOnPushProblems lists every way doc breaks the order plan, gates,
// build, sign, tags, release: a tag may exist only for a commit that passed
// every gate and whose assets are built and signed.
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
	want := []string{"build", "cut-off", "failure-issue", "gates", "plan", "publish", "sign"}
	if got := slices.Sorted(maps.Keys(wf.Jobs)); !slices.Equal(got, want) {
		add("jobs %v, want %v", got, want)
	}
	for name, needs := range map[string][]string{
		"gates": {"plan"}, "build": {"plan", "gates"}, "sign": {"plan", "gates", "build"},
		"publish":       {"plan", "gates", "build", "sign"},
		"cut-off":       {"plan", "gates", "build", "sign", "publish"},
		"failure-issue": {"plan", "gates", "build", "sign", "publish", "cut-off"},
	} {
		if got := jobNeeds(t, wf.Jobs[name].Needs); !slices.Equal(got, needs) {
			add("%s needs %v, want %v", name, got, needs)
		}
	}
	for name, condition := range map[string]string{
		"gates": "${{ needs.plan.outputs.tag != '' }}", "build": "", "sign": "", "publish": "",
	} {
		if got := wf.Jobs[name].If; got != condition {
			add("%s has if: %q, want %q: a condition can run a job past a failed gate", name, got, condition)
		}
	}
	// What each job may do. Only plan (an interrupted release) and publish
	// hold a token that can push a tag.
	for name, permissions := range map[string]map[string]string{
		"plan":    {"actions": "read", "contents": "write", "packages": "write"},
		"build":   {"contents": "read", "packages": "write"},
		"sign":    {},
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
			if strings.Contains(step.Run, "${{") {
				add("%s: step %q puts an expression into its script; a value reaches a script through env", name, step.Name)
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
	for _, step := range wf.Jobs["build"].Steps {
		if strings.HasPrefix(step.Uses, "actions/checkout@") && step.With["persist-credentials"] != "false" {
			add("the build checkout keeps the job's token")
		}
	}
	return append(problems, signingProblems(t, doc, wf, alphaRelease)...)
}

// TestReleaseOnPushOrder: an alpha is planned, gated, built, signed, and only
// then tagged and published. Every change that would tag or publish a commit
// before that, or let another job reach the signing key, is a problem (#1961).
func TestReleaseOnPushOrder(t *testing.T) {
	doc := string(readWorkflow(t, "release-on-push.yml"))
	for _, p := range releaseOnPushProblems(t, doc) {
		t.Error(p)
	}
	const (
		checksums   = "      - name: Collect the assets and their checksums\n"
		signHeader  = "    needs: [plan, gates, build]\n    runs-on: ubuntu-latest\n    environment: release\n    timeout-minutes: 10\n    permissions: {}\n    steps:\n"
		publishName = "    name: Publish the release\n"
		signKey     = "      - name: Sign the SBOMs\n        env:\n"
		joinHeader  = "      - name: Verify and add the SBOM signatures\n        env:\n"
		secret      = "          K: ${{ secrets.RELEASE_SIGNING_KEY }}\n"
	)
	for name, tc := range map[string]struct{ from, to, want string }{
		"publish without the gates": {"needs: [plan, gates, build, sign]\n", "needs: [plan, build, sign]\n", "publish needs"},
		"publish without the build": {"needs: [plan, gates, build, sign]\n", "needs: [plan, gates, sign]\n", "publish needs"},
		"publish without sign":      {"needs: [plan, gates, build, sign]\n", "needs: [plan, gates, build]\n", "publish needs"},
		"sign without the build":    {signHeader, strings.Replace(signHeader, ", build]", "]", 1), "sign needs"},
		"sign without the gates":    {signHeader, strings.Replace(signHeader, "gates, ", "", 1), "sign needs"},
		"sign after a failure":      {signHeader, "    if: ${{ always() }}\n" + signHeader, "sign has if:"},
		"sign with a token":         {signHeader, strings.Replace(signHeader, "permissions: {}", "permissions:\n      contents: write", 1), "sign has permissions"},
		"sign without environment":  {signHeader, strings.Replace(signHeader, "    environment: release\n", "", 1), "sign runs in environment"},
		"build in the environment":  {"    name: Build the release\n", "    name: Build the release\n    environment: release\n", "build runs in environment"},
		"publish in environment":    {publishName, publishName + "    environment: release\n", "publish runs in environment"},
		"key in the build":          {"      - name: Free runner disk\n", "      - name: Free runner disk\n        env:\n" + secret, "the release signing secret is read at"},
		"key in publish":            {joinHeader, joinHeader + secret, "the release signing secret is read at"},
		"checkout in sign":          {signHeader, signHeader + "      - uses: actions/checkout@x\n        with:\n          ref: ${{ needs.plan.outputs.sha }}\n", "sign has the steps"},
		"setup action in sign":      {signHeader, signHeader + "      - uses: actions/setup-go@x\n", "sign has the steps"},
		"another script in sign":    {signKey, "      - name: More\n        run: echo more\n" + signKey, "sign has the steps"},
		"repository script in sign": {"          for sbom in", "          python3 scripts/release-sbom.py sign x\n          for sbom in", "the signing job runs no code but ssh-keygen"},
		"sign checks no digest":     {"      - name: " + checkAssetsStep + "\n", "      - name: Look at the assets\n", "sign has the steps"},
		"sign skips the digest":     {"      - name: " + checkAssetsStep + "\n", "      - name: " + checkAssetsStep + "\n        if: ${{ false }}\n", "sign: step"},
		"digest of another job":     {"SUMS_DIGEST: ${{ needs.build.outputs.sums }}", "SUMS_DIGEST: ${{ needs.plan.outputs.sums }}", "sign compares the assets with"},
		"build without its digest":  {"      sums: ${{ steps.collect.outputs.sums }}\n", "      sums: none\n", "as the digest of its assets"},
		"publish checks no signer":  {"      - name: " + joinSignaturesStep + "\n", "      - name: Other\n", "publish has the steps"},
		"expression in a script":    {"          for sbom in", "          echo ${{ needs.plan.outputs.tag }}\n          for sbom in", "puts an expression into its script"},
		"sign cut off unseen":       {"needs: [plan, gates, build, sign, publish]\n", "needs: [plan, gates, build, publish]\n", "cut-off needs"},
		"failed sign unreported":    {"needs: [plan, gates, build, sign, publish, cut-off]\n", "needs: [plan, gates, build, publish, cut-off]\n", "failure-issue needs"},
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
		"key in another step":       {checksums, checksums + "        env:\n" + secret, "the release signing secret is read at"},
	} {
		t.Run(name, func(t *testing.T) {
			requireProblem(t, releaseOnPushProblems(t, mustEdit(t, doc, tc.from, tc.to)), tc.want)
		})
	}
}

// TestReleaseBuildsShareTheirSteps: release-on-push.yml and release.yml build,
// sign and verify with the same steps, so the tests that run those steps hold
// for both.
func TestReleaseBuildsShareTheirSteps(t *testing.T) {
	for _, shared := range []struct {
		alpha, tagged string
		steps         []string
	}{
		{alphaRelease.build, taggedRelease.build, []string{
			"Free runner disk", "Build modules and generate CycloneDX SBOMs", "Build release artifacts and checksums",
			"Build release images", "Scan and inventory release images", "Collect the assets and their checksums",
			"Push release images",
		}},
		{"sign", "sign", []string{checkAssetsStep, signSBOMsStep}},
		{alphaRelease.publish, taggedRelease.publish, []string{checkAssetsStep, joinSignaturesStep}},
	} {
		for _, step := range shared.steps {
			if workflowStep(t, alphaRelease.file, shared.alpha, step) != workflowStep(t, taggedRelease.file, shared.tagged, step) {
				t.Errorf("the step %q differs between %s and %s", step, alphaRelease.file, taggedRelease.file)
			}
		}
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
		{name: "no SBOM", fails: true, prepare: func(t *testing.T, _, temp string) {
			removeFile(t, filepath.Join(temp, "release-sboms", "root.cdx.json"))
			removeFile(t, filepath.Join(temp, "release-image-sboms", "toolchain.cdx.json"))
		}},
		{name: "two assets of one name", fails: true, prepare: func(t *testing.T, _, temp string) {
			writeFile(t, filepath.Join(temp, "release-image-sboms", "root.cdx.json"), "x", 0o644)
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
				filepath.Join(release, "lib.a"):                                  "archive",
				filepath.Join(release, "SHA256SUMS"):                             "stale",
				filepath.Join(temp, "release-sboms", "root.cdx.json"):            "bom",
				filepath.Join(temp, "release-image-sboms", "toolchain.cdx.json"): "bom",
			} {
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				writeFile(t, path, content, 0o644)
			}
			tc.prepare(t, release, temp)
			cmd := exec.CommandContext(t.Context(), "bash", "-c", step)
			cmd.Dir = root
			output := filepath.Join(root, "output")
			cmd.Env = append(isolatedEnv(), "PATH="+os.Getenv("PATH"), "RUNNER_TEMP="+temp, "GITHUB_OUTPUT="+output)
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
			want := []string{"lib.a", "root.cdx.json", "toolchain.cdx.json"}
			if slices.Sort(got); !slices.Equal(got, want) {
				t.Fatalf("SHA256SUMS covers %q, want %q", got, want)
			}
			digest := fmt.Sprintf("sums=%x\n", sha256.Sum256([]byte(readFile(t, filepath.Join(release, "SHA256SUMS")))))
			if got := readFile(t, output); got != digest {
				t.Fatalf("the job's output is %q, want %q", got, digest)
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

// signingRelease is one release between its build and its publication: a
// checkout with the seven modules and a trust anchor, and the artifacts the
// jobs hand over, made by the real steps of its workflow.
type signingRelease struct {
	signedRelease
	checkout, temp, scratch string
	digest                  string
	key, pub                string
	env                     []string
}

// alphaSBOMs are the SBOMs of the fixture commit: its modules and its images.
var alphaSBOMs = []string{
	"contrib-dragonboat.cdx.json", "integration.cdx.json", "root.cdx.json", "test-performance-dragonboat.cdx.json",
	"test-performance-etcd.cdx.json", "test-performance-quicraft.cdx.json", "test-performance.cdx.json",
	"toolchain.cdx.json", "tools-gotestsum.cdx.json",
}

func newSigningRelease(t *testing.T, release signedRelease) *signingRelease {
	t.Helper()
	root := t.TempDir()
	r := &signingRelease{
		signedRelease: release,
		checkout:      filepath.Join(root, "checkout"), temp: filepath.Join(root, "temp"), scratch: filepath.Join(root, "scratch"),
	}
	r.key, r.pub = newSigningKey(t)
	files := map[string]string{
		"build/release/lib.a":      "archive",
		".release-allowed-signers": "fixture@example.test " + r.pub + "\n",
		"scripts/release-sbom.py":  readFile(t, filepath.Join(repoRoot, "scripts", "release-sbom.py")),
		"go.mod":                   "module example.test/quicraft\n",
	}
	for _, module := range []string{
		"contrib/dragonboat", "test/performance", "test/performance/dragonboat", "test/performance/etcd",
		"test/performance/quicraft", "tools/gotestsum",
	} {
		files[module+"/go.mod"] = "module example.test/quicraft/" + module + "\n"
	}
	for path, content := range files {
		r.write(t, filepath.Join(r.checkout, path), content)
	}
	if err := os.MkdirAll(r.scratch, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range alphaSBOMs {
		if family := strings.TrimSuffix(name, ".cdx.json"); family == "toolchain" || family == "integration" {
			r.write(t, filepath.Join(r.temp, "release-image-sboms", name), `{"bomFormat":"CycloneDX","metadata":{"component":{"type":"container"}},"name":"`+family+`"}`)
		} else {
			r.write(t, filepath.Join(r.temp, "release-sboms", name), `{"bomFormat":"CycloneDX","name":"`+family+`"}`)
		}
	}
	r.git(t, "init", "-q")
	r.commit(t)
	return r
}

func (r *signingRelease) write(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, content, 0o644)
}

func (r *signingRelease) git(t *testing.T, args ...string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "git", args...)
	cmd.Dir = r.checkout
	cmd.Env = gitFixtureEnv(os.Environ())
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
}

func (r *signingRelease) commit(t *testing.T) {
	t.Helper()
	r.git(t, "add", "--all", "--", ".", ":!build")
	r.git(t, "-c", "user.name=fixture", "-c", "user.email=fixture@example.test", "-c", "commit.gpgsign=false", "commit", "-qm", "fixture")
}

// step runs one step of the release's workflow in the checkout.
func (r *signingRelease) step(t *testing.T, job, name string, env ...string) (string, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "bash", "-c", workflowStep(t, r.file, job, name))
	cmd.Dir = r.checkout
	cmd.Env = append(isolatedEnv(), "PATH="+os.Getenv("PATH"), "RUNNER_TEMP="+r.temp, "TMPDIR="+r.scratch,
		"GITHUB_OUTPUT="+filepath.Join(r.scratch, "output"), "SUMS_DIGEST="+r.digest,
		"RELEASE_IMAGES=ghcr.io/example/quicraft/toolchain ghcr.io/example/quicraft/integration", "RELEASE_ALLOWED_SIGNERS=",
		"RELEASE_SBOMS="+strings.Join(alphaSBOMs, " "))
	cmd.Env = append(append(cmd.Env, r.env...), env...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func (r *signingRelease) mustStep(t *testing.T, job, name string, env ...string) {
	t.Helper()
	if out, err := r.step(t, job, name, env...); err != nil {
		t.Fatalf("%s: %s: %v\n%s", job, name, err, out)
	}
}

func (r *signingRelease) asset(name string) string {
	return filepath.Join(r.temp, "release-assets", name)
}

func (r *signingRelease) signature(name string) string {
	return filepath.Join(r.temp, "release-signatures", name)
}

// collect runs the build's last file step and hands its files over.
func (r *signingRelease) collect(t *testing.T) {
	t.Helper()
	r.mustStep(t, r.build, "Collect the assets and their checksums")
	r.digest = strings.TrimSpace(strings.TrimPrefix(readFile(t, filepath.Join(r.scratch, "output")), "sums="))
	removeFile(t, filepath.Join(r.scratch, "output"))
	if err := os.CopyFS(filepath.Join(r.temp, "release-assets"), os.DirFS(filepath.Join(r.checkout, "build", "release"))); err != nil {
		t.Fatal(err)
	}
}

// sign runs the signing job with the key file and the public signer line.
func (r *signingRelease) sign(t *testing.T, key, signers string) {
	t.Helper()
	r.mustStep(t, "sign", checkAssetsStep)
	r.mustStep(t, "sign", signSBOMsStep, "RELEASE_SIGNING_KEY="+readFile(t, key), "RELEASE_SBOM_ALLOWED_SIGNERS="+signers)
}

// TestReleaseOnPushSignatures runs the real steps from the build's files to
// the set that release-publish.sh publishes. The set holds every SBOM with a
// signature that the documented command verifies, and SHA256SUMS covers it.
func TestReleaseOnPushSignatures(t *testing.T) {
	r := newSigningRelease(t, alphaRelease)
	r.collect(t)
	r.sign(t, r.key, "go-quicraft-release "+r.pub)
	r.mustStep(t, "publish", checkAssetsStep)
	r.mustStep(t, "publish", joinSignaturesStep)
	r.requirePublished(t)
	left, err := os.ReadDir(r.scratch)
	if err != nil || len(left) != 0 {
		t.Fatalf("temporary signing files left behind: %v, %v", left, err)
	}
}

// requirePublished checks the joined assets as a user of the release does.
func (r *signingRelease) requirePublished(t *testing.T) {
	t.Helper()
	want := []string{"SHA256SUMS", "lib.a", "sbom-allowed-signers"}
	for _, name := range alphaSBOMs {
		want = append(want, name, name+".sig")
		verify := exec.CommandContext(t.Context(), "ssh-keygen", "-Y", "verify", "-f", r.asset("sbom-allowed-signers"),
			"-I", "go-quicraft-release", "-n", "go-quicraft-sbom", "-s", r.asset(name+".sig"))
		verify.Stdin = strings.NewReader(readFile(t, r.asset(name)))
		if out, err := verify.CombinedOutput(); err != nil {
			t.Errorf("%s: %v\n%s", name, err, out)
		}
	}
	entries, err := os.ReadDir(filepath.Join(r.temp, "release-assets"))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, entry := range entries {
		got = append(got, entry.Name())
	}
	slices.Sort(want)
	if slices.Sort(got); !slices.Equal(got, want) {
		t.Fatalf("the release holds %q, want %q", got, want)
	}
	check := exec.CommandContext(t.Context(), "sha256sum", "--check", "--strict", "--quiet", "SHA256SUMS")
	check.Dir = filepath.Join(r.temp, "release-assets")
	if out, err := check.CombinedOutput(); err != nil {
		t.Fatalf("SHA256SUMS: %v\n%s", err, out)
	}
	if lines := strings.Count(readFile(t, r.asset("SHA256SUMS")), "\n"); lines != len(want)-1 {
		t.Fatalf("SHA256SUMS lists %d files, want %d", lines, len(want)-1)
	}
}

// TestReleaseOnPushDigestCheck: the signing job and the publish job take only
// the files the build job listed, unchanged, none missing and none added.
func TestReleaseOnPushDigestCheck(t *testing.T) {
	for name, change := range map[string]func(t *testing.T, r *signingRelease){
		"changed SBOM":    func(t *testing.T, r *signingRelease) { appendFile(t, r.asset("root.cdx.json"), " ") },
		"changed archive": func(t *testing.T, r *signingRelease) { appendFile(t, r.asset("lib.a"), " ") },
		"missing SBOM":    func(t *testing.T, r *signingRelease) { removeFile(t, r.asset("toolchain.cdx.json")) },
		"extra SBOM": func(t *testing.T, r *signingRelease) {
			writeFile(t, r.asset("extra.cdx.json"), `{"bomFormat":"CycloneDX"}`, 0o644)
		},
		"extra SBOM that is listed": func(t *testing.T, r *signingRelease) {
			writeFile(t, r.asset("extra.cdx.json"), "x", 0o644)
			appendFile(t, r.asset("SHA256SUMS"), fmt.Sprintf("%x  extra.cdx.json\n", sha256.Sum256([]byte("x"))))
		},
		"wrong digest": func(_ *testing.T, r *signingRelease) { r.digest = strings.Repeat("0", 64) },
		"no digest":    func(_ *testing.T, r *signingRelease) { r.digest = "" },
		"no sums":      func(t *testing.T, r *signingRelease) { removeFile(t, r.asset("SHA256SUMS")) },
		"a link": func(t *testing.T, r *signingRelease) {
			removeFile(t, r.asset("root.cdx.json"))
			if err := os.Symlink(filepath.Join(r.temp, "release-sboms", "root.cdx.json"), r.asset("root.cdx.json")); err != nil {
				t.Fatal(err)
			}
		},
		"a directory": func(t *testing.T, r *signingRelease) {
			if err := os.Mkdir(r.asset("more.cdx.json"), 0o755); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newSigningRelease(t, alphaRelease)
			r.collect(t)
			change(t, r)
			for _, job := range []string{"sign", "publish"} {
				if out, err := r.step(t, job, checkAssetsStep); err == nil {
					t.Errorf("%s accepted the assets:\n%s", job, out)
				}
			}
		})
	}
}

// TestReleaseOnPushSigningStep: the step fails without its inputs, and the key
// is neither in the environment of ssh-keygen nor left on the disk.
func TestReleaseOnPushSigningStep(t *testing.T) {
	r := newSigningRelease(t, alphaRelease)
	r.collect(t)
	key, signers := "RELEASE_SIGNING_KEY="+readFile(t, r.key), "RELEASE_SBOM_ALLOWED_SIGNERS=go-quicraft-release "+r.pub
	real, err := exec.LookPath("ssh-keygen")
	if err != nil {
		t.Fatal(err)
	}
	stubs := t.TempDir()
	writeFile(t, filepath.Join(stubs, "ssh-keygen"), `#!/bin/bash
set -eu
[ -z "${RELEASE_SIGNING_KEY:-}" ] || { echo "the key is in the environment" >&2; exit 1; }
[ "$1 $2 $3 $5 $6" = "-Y sign -f -n go-quicraft-sbom" ] && [ "$#" = 6 ] || { echo "unexpected call: $*" >&2; exit 1; }
[ "$(stat -c %a "$4")" = 600 ] || { echo "the key file is readable by others" >&2; exit 1; }
exec "$REAL" "$@"
`, 0o755)
	for _, tc := range []struct {
		name  string
		env   []string
		fails bool
	}{
		{"no key", []string{signers, "RELEASE_SIGNING_KEY="}, true},
		{"blank key", []string{signers, "RELEASE_SIGNING_KEY= \n"}, true},
		{"no key at all", []string{signers, "RELEASE_SIGNING_KEY=not a key"}, true},
		{"no signer line", []string{key, "RELEASE_SBOM_ALLOWED_SIGNERS="}, true},
		{"signed", []string{key, signers}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.RemoveAll(filepath.Join(r.temp, "release-signatures")); err != nil {
				t.Fatal(err)
			}
			out, err := r.step(t, "sign", signSBOMsStep, append(tc.env, "REAL="+real, "PATH="+stubs+":"+os.Getenv("PATH"))...)
			if (err != nil) != tc.fails {
				t.Fatalf("sign: %v\n%s", err, out)
			}
			if left, err := os.ReadDir(r.scratch); err != nil || len(left) != 0 {
				t.Fatalf("temporary signing key left behind: %v, %v", left, err)
			}
		})
	}
}

// TestReleaseSigningStepTakesOnlyTheExpectedSBOMs: a build with an SBOM too
// many or too few gets no signature at all, although its digest matches: the
// signing job refuses before ssh-keygen runs (#1961).
func TestReleaseSigningStepTakesOnlyTheExpectedSBOMs(t *testing.T) {
	stubs := t.TempDir()
	writeFile(t, filepath.Join(stubs, "ssh-keygen"), "#!/bin/sh\necho called >> \"$TRACE\"\n", 0o755)
	addSBOM := func(name string) func(*testing.T, *signingRelease) {
		return func(t *testing.T, r *signingRelease) {
			writeFile(t, filepath.Join(r.temp, "release-sboms", name), `{"bomFormat":"CycloneDX"}`, 0o644)
		}
	}
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, r *signingRelease)
		env    string
		signed int
	}{
		{name: "the expected set", change: func(*testing.T, *signingRelease) {}, signed: len(alphaSBOMs)},
		{name: "one more", change: addSBOM("extra.cdx.json")},
		{name: "one more that sorts first", change: addSBOM("a.cdx.json")},
		{name: "one more with a space", change: addSBOM("root.cdx.json integration.cdx.json")},
		{name: "a module missing", change: func(t *testing.T, r *signingRelease) {
			removeFile(t, filepath.Join(r.temp, "release-sboms", "tools-gotestsum.cdx.json"))
		}},
		{name: "an image missing", change: func(t *testing.T, r *signingRelease) {
			removeFile(t, filepath.Join(r.temp, "release-image-sboms", "toolchain.cdx.json"))
		}},
		{name: "another name", change: func(t *testing.T, r *signingRelease) {
			removeFile(t, filepath.Join(r.temp, "release-sboms", "root.cdx.json"))
			addSBOM("other.cdx.json")(t, r)
		}},
		{name: "no list", change: func(*testing.T, *signingRelease) {}, env: "RELEASE_SBOMS="},
	} {
		for _, release := range []signedRelease{alphaRelease, taggedRelease} {
			t.Run(release.file+"/"+tc.name, func(t *testing.T) {
				r := newSigningRelease(t, release)
				tc.change(t, r)
				r.collect(t)
				r.mustStep(t, "sign", checkAssetsStep)
				trace := filepath.Join(t.TempDir(), "trace")
				writeFile(t, trace, "", 0o644)
				out, err := r.step(t, "sign", signSBOMsStep, "PATH="+stubs+":"+os.Getenv("PATH"), "TRACE="+trace,
					"RELEASE_SIGNING_KEY=fixture", "RELEASE_SBOM_ALLOWED_SIGNERS=fixture", tc.env)
				if got := strings.Count(readFile(t, trace), "called"); got != tc.signed {
					t.Errorf("ssh-keygen ran %d times, want %d", got, tc.signed)
				}
				if tc.signed > 0 {
					if err != nil {
						t.Fatalf("the expected set was refused: %v\n%s", err, out)
					}
					return
				}
				if err == nil || !strings.Contains(out, "nothing is signed") {
					t.Fatalf("got %v, want a refusal before signing\n%s", err, out)
				}
				if _, err := os.Stat(filepath.Join(r.temp, "release-signatures")); !os.IsNotExist(err) {
					t.Errorf("a refused build left a directory of signatures: %v", err)
				}
			})
		}
	}
}

// TestReleaseSBOMList: RELEASE_SBOMS is what this tree releases, its modules
// as release-sbom.py names them and its images. A new module without its name
// there would stop every release at the signing job.
func TestReleaseSBOMList(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), "python3", "-I", "-c",
		`import runpy; m = runpy.run_path("scripts/release-sbom.py"); print("\n".join(m["asset_name"](d) for d in m["module_dirs"]()))`)
	cmd.Dir = repoRoot
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("list the modules: %v", err)
	}
	want := strings.Fields(string(out))
	images := strings.Fields(parseCallWorkflow(t, string(readWorkflow(t, alphaRelease.file))).Env["RELEASE_IMAGES"])
	if len(images) == 0 {
		t.Fatalf("%s names no release image", alphaRelease.file)
	}
	for _, image := range images {
		want = append(want, image[strings.LastIndex(image, "/")+1:]+".cdx.json")
	}
	slices.Sort(want)
	for _, file := range []string{alphaRelease.file, taggedRelease.file} {
		got := strings.Fields(parseCallWorkflow(t, string(readWorkflow(t, file))).Env["RELEASE_SBOMS"])
		if slices.Sort(got); !slices.Equal(got, want) {
			t.Errorf("%s: RELEASE_SBOMS names %q, want %q", file, got, want)
		}
	}
}

// TestReleaseOnPushSignatureCheck: the publish job refuses a release whose
// SBOMs are not this commit's complete set, each signed by a key of the trust
// anchor that is also the published signer.
func TestReleaseOnPushSignatureCheck(t *testing.T) {
	for _, tc := range []struct {
		name string
		// before changes the release ahead of its build, after once it is
		// signed. signed gives the key file and the signer line, when they
		// are not the release's own.
		before, after func(t *testing.T, r *signingRelease)
		signed        func(t *testing.T, r *signingRelease) (key, signers string)
		want          string // "" when the release is good
	}{
		{name: "changed SBOM", want: "does not hold under", after: func(t *testing.T, r *signingRelease) {
			appendFile(t, r.asset("root.cdx.json"), " ")
		}},
		{name: "changed image SBOM", want: "does not hold under", after: func(t *testing.T, r *signingRelease) {
			appendFile(t, r.asset("integration.cdx.json"), " ")
		}},
		{name: "module without its SBOM", want: "not the complete set", after: func(t *testing.T, r *signingRelease) {
			removeFile(t, r.asset("tools-gotestsum.cdx.json"))
		}},
		{name: "image without its SBOM", want: "not the complete set", after: func(t *testing.T, r *signingRelease) {
			removeFile(t, r.asset("toolchain.cdx.json"))
		}},
		{name: "extra SBOM", want: "not the complete set", after: func(t *testing.T, r *signingRelease) {
			writeFile(t, r.asset("extra.cdx.json"), `{"bomFormat":"CycloneDX"}`, 0o644)
		}},
		{name: "module the signing job does not know", want: "not the complete set", before: func(t *testing.T, r *signingRelease) {
			r.write(t, filepath.Join(r.checkout, "tools", "new", "go.mod"), "module example.test/quicraft/tools/new\n")
			r.commit(t)
		}},
		{name: "missing signature", want: "exactly one signature", after: func(t *testing.T, r *signingRelease) {
			removeFile(t, r.signature("root.cdx.json.sig"))
		}},
		{name: "extra signature", want: "exactly one signature", after: func(t *testing.T, r *signingRelease) {
			writeFile(t, r.signature("extra.cdx.json.sig"), "x", 0o644)
		}},
		{name: "no signer line", want: "exactly one signature", after: func(t *testing.T, r *signingRelease) {
			removeFile(t, r.signature("sbom-allowed-signers"))
		}},
		{name: "signature of another SBOM", want: "does not hold under", after: func(t *testing.T, r *signingRelease) {
			writeFile(t, r.signature("root.cdx.json.sig"), readFile(t, r.signature("toolchain.cdx.json.sig")), 0o644)
		}},
		{name: "signature that is none", want: "outside the release trust anchor", after: func(t *testing.T, r *signingRelease) {
			writeFile(t, r.signature("root.cdx.json.sig"), "x", 0o644)
		}},
		{name: "signature by another key", want: "outside the release trust anchor", signed: func(t *testing.T, r *signingRelease) (string, string) {
			key, _ := newSigningKey(t)
			return key, "go-quicraft-release " + r.pub
		}},
		{name: "another key with its own signer line", want: "outside the release trust anchor", signed: func(t *testing.T, _ *signingRelease) (string, string) {
			key, pub := newSigningKey(t)
			return key, "go-quicraft-release " + pub
		}},
		{name: "signer line not in the anchor", want: "does not hold under the published signer", signed: func(t *testing.T, r *signingRelease) (string, string) {
			_, pub := newSigningKey(t)
			return r.key, "go-quicraft-release " + pub
		}},
		{name: "two signers", want: "exactly one release public key", signed: func(t *testing.T, r *signingRelease) (string, string) {
			_, pub := newSigningKey(t)
			return r.key, "go-quicraft-release " + r.pub + "\ngo-quicraft-release " + pub
		}},
		{name: "signer with a comment", want: "exactly one release public key", signed: func(_ *testing.T, r *signingRelease) (string, string) {
			return r.key, "go-quicraft-release " + r.pub + " comment"
		}},
		{name: "another principal", want: "exactly one release public key", signed: func(_ *testing.T, r *signingRelease) (string, string) {
			return r.key, "someone " + r.pub
		}},
		{name: "signature for another use", want: "does not hold under", after: func(t *testing.T, r *signingRelease) {
			cmd := exec.CommandContext(t.Context(), "ssh-keygen", "-Y", "sign", "-f", r.key, "-n", "git")
			cmd.Stdin = strings.NewReader(readFile(t, r.asset("root.cdx.json")))
			sig, err := cmd.Output()
			if err != nil {
				t.Fatal(err)
			}
			writeFile(t, r.signature("root.cdx.json.sig"), string(sig), 0o644)
		}},
		{name: "module SBOM that is none", want: "not a CycloneDX SBOM", before: func(t *testing.T, r *signingRelease) {
			writeFile(t, filepath.Join(r.temp, "release-sboms", "root.cdx.json"), "{}", 0o644)
		}},
		{name: "image SBOM of no image", want: "not a CycloneDX SBOM", before: func(t *testing.T, r *signingRelease) {
			writeFile(t, filepath.Join(r.temp, "release-image-sboms", "toolchain.cdx.json"), `{"bomFormat":"CycloneDX"}`, 0o644)
		}},
		{name: "build that brings a signature", want: "already holds", before: func(t *testing.T, r *signingRelease) {
			writeFile(t, filepath.Join(r.checkout, "build", "release", "root.cdx.json.sig"), "x", 0o644)
		}},
		{name: "build that brings the signer", want: "already holds", before: func(t *testing.T, r *signingRelease) {
			writeFile(t, filepath.Join(r.checkout, "build", "release", "sbom-allowed-signers"), "x", 0o644)
		}},
		{name: "variable against a tracked anchor", want: "outside the release trust anchor", signed: func(t *testing.T, r *signingRelease) (string, string) {
			key, pub := newSigningKey(t)
			r.env = []string{"RELEASE_ALLOWED_SIGNERS=fixture@example.test " + pub}
			return key, "go-quicraft-release " + pub
		}},
		{name: "no anchor", want: "allowed-signers is missing", before: func(t *testing.T, r *signingRelease) {
			removeFile(t, filepath.Join(r.checkout, ".release-allowed-signers"))
			r.commit(t)
		}},
		{name: "export with the variable", before: func(t *testing.T, r *signingRelease) {
			removeFile(t, filepath.Join(r.checkout, ".release-allowed-signers"))
			r.commit(t)
			r.env = []string{"RELEASE_ALLOWED_SIGNERS=fixture@example.test " + r.pub}
		}},
		{name: "blank lines around the signer", signed: func(_ *testing.T, r *signingRelease) (string, string) {
			return r.key, "go-quicraft-release " + r.pub + "\n\n"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newSigningRelease(t, alphaRelease)
			if tc.before != nil {
				tc.before(t, r)
			}
			r.collect(t)
			key, signers := r.key, "go-quicraft-release "+r.pub
			if tc.signed != nil {
				key, signers = tc.signed(t, r)
			}
			r.sign(t, key, signers)
			if tc.after != nil {
				tc.after(t, r)
			}
			out, err := r.step(t, "publish", joinSignaturesStep)
			if tc.want == "" {
				if err != nil {
					t.Fatalf("a good release was refused: %v\n%s", err, out)
				}
				r.requirePublished(t)
				return
			}
			if err == nil || !strings.Contains(out, tc.want) {
				t.Fatalf("got %v, want a refusal with %q\n%s", err, tc.want, out)
			}
		})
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
