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
	"go/version"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// The FIPS 140-3 gate cannot be weakened quietly
//
// The gate's whole value is that it FAILS when a regulated path executes a
// non-approved primitive. Every way of making it stop doing that is a one-line
// edit that leaves CI green and looks like a fix:
//
//   * GODEBUG=fips140=only -> fips140=on. `on` loads the Go Cryptographic
//     Module but still permits MD5, SHA-1 and arbitrary-IV AES-GCM, so the job
//     passes on exactly the thing it exists to catch.
//   * another `grep -v` in verify-fips, moving whichever package went red out
//     of the gate.
//   * WIDENING the single exclusion. The deny-list is one Makefile variable
//     matched as a path PREFIX, so appending `/..`-worth of parent directory to
//     it removes a whole subtree while the list still holds exactly one entry.
//   * dropping the step that covers the one tree already exempt from
//     approved-only, which would turn a documented exemption into no coverage
//     at all.
//   * dropping the run under the certified module version, or the one under
//     `latest`, or naming a second certified version somewhere.
//   * running verify-fips on an empty package list, which tests the current
//     directory only.
//
// These tests are cheap: they read the Makefile, the workflows, the toolchain
// pins and the pages as text, one runs verify-fips with a stub in place of the
// go command, and one lists a package under the certified module. They compile
// nothing, and they say nothing about whether the gate passes -- only that what
// CI runs is still the gate.
// ---------------------------------------------------------------------------

var (
	makefilePath = filepath.Join("..", "..", "Makefile")

	// The FIPS job runs in ci.yml's full tier (#293; ci-template v1.67): the
	// merge queue, a push to main, a schedule run, a dispatch on main or
	// ci/deps-bump and a pull request labelled ci:full. CI Gate checks it as `full`.
	fipsWorkflow = filepath.Join("..", "..", ".github", "workflows", "ci.yml")

	// fipsModePattern captures the GODEBUG=fips140 mode as a WHOLE WORD. The
	// word boundary is load-bearing: "on" is a prefix of "only", so a substring
	// test cannot tell the weakened mode from the enforcing one.
	fipsModePattern = regexp.MustCompile(`GODEBUG=fips140=([a-z]+)\b`)

	// fipsTargetRow matches a page's table row for a target that runs under both
	// modules.
	fipsTargetRow = regexp.MustCompile("^\\| `make (build-fips|verify-fips|verify-fips-exempt)` \\|")

	// fipsModulePattern captures the module a run selects with GOFIPS140.
	fipsModulePattern = regexp.MustCompile(`\bGOFIPS140=(\S+)`)

	// frozenModulePattern captures a frozen module named by GOFIPS140 in shell
	// or YAML form. `certified` and `inprocess` are the go command's aliases for
	// a version it chooses, so they name one too.
	frozenModulePattern = regexp.MustCompile(`\bGOFIPS140\s*[:=]\s*["']?(v[0-9]+(?:\.[0-9]+)*|certified|inprocess)`)
)

// certifiedModule is the Makefile's reference to the one certified version.
const certifiedModule = "$(FIPS_MODULE)"

// init gives the go commands this package's tests start GOFIPS140=latest when
// the package runs under a frozen module version, so in the run under the
// certified module those commands use latest, not the certified module. The
// aliases certified and inprocess select a frozen version too. GOFIPS140 is a
// build setting: this binary is already linked with the frozen module, and
// GODEBUG is left as it is. Those commands build throwaway trees, some with a module cache in
// t.TempDir; the go command unpacks a frozen module there read-only, and the
// test then fails when it removes the directory.
func init() {
	switch os.Getenv("GOFIPS140") {
	case "", "off", "latest":
		return
	}
	if err := os.Setenv("GOFIPS140", "latest"); err != nil {
		panic(err)
	}
}

// readRepoFile reads a repository file, failing rather than skipping if it has
// moved: a gate test that silently passes when its subject is gone is worse
// than no test.
func readRepoFile(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v. If it moved, re-point this test rather than "+
			"deleting it -- it is the only thing standing between the FIPS gate "+
			"and a one-line weakening.", path, err)
	}
	return string(raw)
}

// makeRecipe returns the recipe lines of a Makefile target: every line after
// `name:` that begins with a tab, comments and @echo lines dropped. It fails if the target is
// absent, so a renamed target fails here instead of vacuously passing.
func makeRecipe(t *testing.T, makefile, name string) []string {
	t.Helper()

	lines := strings.Split(makefile, "\n")
	start := -1
	for i, line := range lines {
		if line == name+":" || strings.HasPrefix(line, name+": ") {
			start = i + 1
			break
		}
	}
	if start < 0 {
		t.Fatalf("Makefile has no target %q. It is what CI runs for the FIPS "+
			"gate; if it was renamed, re-point this test.", name)
	}

	var recipe []string
	for _, line := range lines[start:] {
		if !strings.HasPrefix(line, "\t") {
			break
		}
		body := strings.TrimSpace(line)
		if strings.HasPrefix(body, "#") || strings.HasPrefix(body, "@echo") {
			continue
		}
		recipe = append(recipe, body)
	}
	if len(recipe) == 0 {
		t.Fatalf("Makefile target %q has an empty recipe; it runs nothing.", name)
	}
	return recipe
}

// fipsTestRuns returns each `go test` command of a Makefile target.
func fipsTestRuns(t *testing.T, makefile, name string) []string {
	t.Helper()
	return fipsRuns(t, makefile, name, "test")
}

// fipsRuns returns each command of a Makefile target that runs the go
// subcommand verb, as one line, continuations joined. Every run is judged on its
// own: a check over the whole recipe would accept a weakened run beside a
// correct one.
func fipsRuns(t *testing.T, makefile, name, verb string) []string {
	t.Helper()

	recipe := strings.Join(makeRecipe(t, makefile, name), "\n")
	recipe = strings.ReplaceAll(recipe, "\\\n", "")
	var runs []string
	for _, command := range strings.Split(recipe, "\n") {
		if strings.Contains(command, "$(GO) "+verb+" ") {
			runs = append(runs, command)
		}
	}
	if len(runs) == 0 {
		t.Fatalf("Makefile target %q runs no `$(GO) %s`:\n%s", name, verb, recipe)
	}
	return runs
}

// TestFIPSTestTargetsRunBothModules pins that each FIPS test target runs once
// under the certified module version and once under latest. The certified run
// covers the module a deployment names; the latest run covers the source the
// toolchain ships.
func TestFIPSTestTargetsRunBothModules(t *testing.T) {
	makefile := readRepoFile(t, makefilePath)

	for _, target := range []string{"verify-fips", "verify-fips-exempt"} {
		runs := fipsTestRuns(t, makefile, target)
		var modules []string
		for _, run := range runs {
			module := "(none)"
			if m := fipsModulePattern.FindStringSubmatch(run); m != nil {
				module = m[1]
			}
			modules = append(modules, module)
		}
		slices.Sort(modules)
		if want := []string{certifiedModule, "latest"}; !slices.Equal(modules, want) {
			t.Errorf("%s runs under GOFIPS140 modules %v, want one run under each of %v:\n%s",
				target, modules, want, strings.Join(runs, "\n"))
		}
	}
}

// TestFIPSBuildTargetCompilesBothModules pins the four builds of build-fips:
// untagged and with -tags fips, each under the certified module version and
// under latest, over the whole module.
func TestFIPSBuildTargetCompilesBothModules(t *testing.T) {
	tagsPattern := regexp.MustCompile(`\s-tags[ =](\S+)`)
	runs := fipsRuns(t, readRepoFile(t, makefilePath), "build-fips", "build")

	var got []string
	for _, run := range runs {
		module, tags := "(none)", "untagged"
		if m := fipsModulePattern.FindStringSubmatch(run); m != nil {
			module = m[1]
		}
		if m := tagsPattern.FindStringSubmatch(run); m != nil {
			tags = m[1]
		}
		got = append(got, module+" "+tags)
		if !strings.HasSuffix(run, " ./...") {
			t.Errorf("build-fips does not build ./... as the last argument:\n%s", run)
		}
	}
	slices.Sort(got)
	want := []string{
		certifiedModule + " fips", certifiedModule + " untagged",
		"latest fips", "latest untagged",
	}
	if !slices.Equal(got, want) {
		t.Errorf("build-fips builds %q, want one build for each of %q:\n%s",
			got, want, strings.Join(runs, "\n"))
	}
}

// TestVerifyFIPSFailsWithoutPackages runs verify-fips with a stub go command and
// checks that each run fails, and tests nothing, when the package list cannot be
// read or is empty. make runs with -i, so the first failure does not hide the
// second run.
func TestVerifyFIPSFailsWithoutPackages(t *testing.T) {
	requireTools(t, "make", "sh", "grep")

	excluded := fipsExcluded(t, readRepoFile(t, makefilePath))
	const pkg = "example.com/m/pkg"
	for _, tc := range []struct {
		name, list, exit string
		wantTests        int
	}{
		{"packages", pkg + "\n" + excluded, "0", 2},
		{"list fails", "", "1", 0},
		{"list fails after a package", pkg, "1", 0},
		{"list is empty", "", "0", 0},
		{"only the excluded tree", excluded, "0", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			stub, log := filepath.Join(dir, "go"), filepath.Join(dir, "tests.log")
			writeFile(t, log, "", 0o600)
			writeFile(t, stub, `#!/bin/sh
case "$1" in
list) [ -z "$STUB_LIST" ] || printf '%s\n' "$STUB_LIST"; exit "$STUB_LIST_EXIT" ;;
test) echo "$*" >>"$STUB_LOG" ;;
esac
`, 0o755)

			_, stderr, err := imageTagExec(t, repoRoot,
				[]string{"LC_ALL=C", "STUB_LIST=" + tc.list, "STUB_LIST_EXIT=" + tc.exit, "STUB_LOG=" + log},
				"make", "-i", "--no-print-directory", "verify-fips", "GO="+stub)
			if err != nil {
				t.Fatalf("make -i verify-fips: %v\n%s", err, stderr)
			}
			tests := strings.Split(strings.TrimSuffix(readRepoFile(t, log), "\n"), "\n")
			tests = slices.DeleteFunc(tests, func(line string) bool { return line == "" })
			if len(tests) != tc.wantTests {
				t.Errorf("verify-fips started %d go test runs, want %d:\n%s",
					len(tests), tc.wantTests, strings.Join(tests, "\n"))
			}
			for _, line := range tests {
				if !strings.HasSuffix(line, " "+pkg) || strings.Contains(line, excluded) {
					t.Errorf("verify-fips ran go %s, want only the package %s", line, pkg)
				}
			}
			if failed, want := strings.Count(stderr, "(ignored)"), 2-tc.wantTests; failed != want {
				t.Errorf("%d runs of verify-fips failed, want %d:\n%s", failed, want, stderr)
			}
		})
	}
}

// fipsModuleVersion returns the certified module version FIPS_MODULE holds.
func fipsModuleVersion(t *testing.T) string {
	t.Helper()
	m := regexp.MustCompile(`(?m)^FIPS_MODULE\s*:?=\s*(v[0-9]+\.[0-9]+\.[0-9]+)\s*$`).
		FindStringSubmatch(readRepoFile(t, makefilePath))
	if m == nil {
		t.Fatal("Makefile defines no FIPS_MODULE holding a vX.Y.Z version; the " +
			"certified module is no longer stated in one place.")
	}
	return m[1]
}

// workflowFiles returns the path of every workflow.
func workflowFiles(t *testing.T) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(filepath.Dir(fipsWorkflow), "*.y*ml"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("no workflow found beside %s (err %v)", fipsWorkflow, err)
	}
	return paths
}

// shipsFIPSModule reports whether the Go release goVersion ships the frozen
// module v1.26.0: Go 1.26.12, Go 1.27.5 and Go 1.28 do, and so does each later
// release of those lines (https://go.dev/doc/security/fips140).
func shipsFIPSModule(goVersion string) bool {
	v := "go" + goVersion
	switch version.Lang(v) {
	case "go1.26":
		return version.Compare(v, "go1.26.12") >= 0
	case "go1.27":
		return version.Compare(v, "go1.27.5") >= 0
	}
	return version.Compare(v, "go1.28.0") >= 0
}

// TestGoPinsShipFIPSModule pins that every Go version the repository builds
// with (go.mod, the image pin, the devcontainer and each workflow) ships the
// certified module. An older one refuses GOFIPS140=$(FIPS_MODULE).
func TestGoPinsShipFIPSModule(t *testing.T) {
	if got := fipsModuleVersion(t); got != "v1.26.0" {
		t.Fatalf("FIPS_MODULE is %s, but shipsFIPSModule describes v1.26.0; update it.", got)
	}
	for goVersion, want := range map[string]bool{
		"1.25.20": false, "1.26.11": false, "1.26.12": true, "1.27": false,
		"1.27.4": false, "1.27.5": true, "1.28rc1": false, "1.28.0": true,
		"": false, "stable": false,
	} {
		if got := shipsFIPSModule(goVersion); got != want {
			t.Errorf("shipsFIPSModule(%q) = %v, want %v", goVersion, got, want)
		}
	}

	check := func(path string, pattern *regexp.Regexp) int {
		pins := pattern.FindAllStringSubmatch(readRepoFile(t, path), -1)
		for _, pin := range pins {
			if !shipsFIPSModule(pin[1]) {
				t.Errorf("%s pins Go %q, which does not ship the certified FIPS module: %s",
					path, pin[1], strings.TrimSpace(pin[0]))
			}
		}
		return len(pins)
	}

	image := regexp.MustCompile(`\bgolang:([0-9][0-9a-z.]*)`)
	for path, pattern := range map[string]*regexp.Regexp{
		filepath.Join(repoRoot, "go.mod"):                             regexp.MustCompile(`(?m)^go (\S+)$`),
		filepath.Join(repoRoot, "scripts", "tool-pins.sh"):            image,
		filepath.Join(repoRoot, ".devcontainer", "devcontainer.json"): image,
	} {
		if check(path, pattern) == 0 {
			t.Errorf("%s pins no Go version; re-point this test.", path)
		}
	}

	// A setup-go step takes its version from GO_VERSION or from go.mod, both
	// checked here, or names one, which is then checked itself.
	envPin := regexp.MustCompile(`(?m)^\s*GO_VERSION:\s*["']?([^"'\s#]*)`)
	stepPin := regexp.MustCompile(`(?m)^\s*(?:-\s+)?(go-version(?:-file)?):[ \t]*["']?(\$\{\{[^}]*\}\}|[^"'\s#]*)`)
	steps := 0
	for _, path := range workflowFiles(t) {
		envPins := check(path, envPin)
		check(path, image)
		for _, pin := range stepPin.FindAllStringSubmatch(readRepoFile(t, path), -1) {
			steps++
			switch key, value := pin[1], pin[2]; {
			case key == "go-version-file" && value == "go.mod":
			case key == "go-version" && value == "${{ env.GO_VERSION }}" && envPins > 0:
			case key == "go-version" && shipsFIPSModule(value):
			default:
				t.Errorf("%s sets %s to %q, which is not a Go version known to ship "+
					"the certified FIPS module.", path, key, value)
			}
		}
	}
	if steps == 0 {
		t.Error("no workflow sets up Go; re-point this test.")
	}
}

// TestFIPSModuleResolvesOffline checks that the toolchain itself holds the
// certified module: with an empty module cache and no proxy, as in the
// toolchain image, the go command still unpacks it.
func TestFIPSModuleResolvesOffline(t *testing.T) {
	requireTools(t, "go")

	certified, cache := fipsModuleVersion(t), t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "list", "-f", "{{.Dir}}", "crypto/internal/fips140/sha256")
	cmd.Dir = t.TempDir()
	cmd.Env = append(envWithoutGit(), "GOFIPS140="+certified, "GOPROXY=off",
		"GOMODCACHE="+cache, "GOFLAGS=-modcacherw", "GOWORK=off", "GOTOOLCHAIN=local")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list under GOFIPS140=%s with GOPROXY=off: %v\n%s", certified, err, out)
	}
	if want := filepath.Join(cache, "golang.org", "fips140@"+certified+"-"); !strings.HasPrefix(string(out), want) {
		t.Errorf("the FIPS package resolves to %q, want it under %s*", out, want)
	}
}

// TestFIPSPagesNameBothModules pins that a page which gives the GOFIPS140 value
// of a two-run FIPS target names the certified version and latest.
func TestFIPSPagesNameBothModules(t *testing.T) {
	certified := fipsModuleVersion(t)
	for _, page := range []string{
		"multi-group-host/cli.md", "quic-transport/cli.md",
		"seal-barrier/cli.md", "seal-barrier/engineering.md",
	} {
		rows := 0
		for _, line := range strings.Split(readRepoFile(t, filepath.Join(repoRoot, "docs", page)), "\n") {
			if !fipsTargetRow.MatchString(line) || !strings.Contains(line, "GOFIPS140=") {
				continue
			}
			rows++
			if !strings.Contains(line, "GOFIPS140="+certified) || !strings.Contains(line, "`latest`") {
				t.Errorf("docs/%s does not name both module runs (%s and latest):\n%s", page, certified, line)
			}
		}
		if rows == 0 {
			t.Errorf("docs/%s describes no FIPS target; re-point this test.", page)
		}
	}
}

// TestOneCertifiedFIPSModule pins that the Makefile and the workflows name no
// frozen module version but the one FIPS_MODULE holds.
func TestOneCertifiedFIPSModule(t *testing.T) {
	certified := fipsModuleVersion(t)
	for _, path := range append([]string{makefilePath}, workflowFiles(t)...) {
		for i, line := range strings.Split(readRepoFile(t, path), "\n") {
			for _, m := range frozenModulePattern.FindAllStringSubmatch(line, -1) {
				if m[1] != certified {
					t.Errorf("%s:%d names GOFIPS140 module %s, want only the Makefile's FIPS_MODULE (%q):\n%s",
						path, i+1, m[1], certified, strings.TrimSpace(line))
				}
			}
		}
	}
}

// TestVerifyFIPSRunsApprovedOnly pins the mode string in the compliance target.
// fips140=on would leave the job green on a non-approved primitive, which is
// the regression the target exists to prevent.
func TestVerifyFIPSRunsApprovedOnly(t *testing.T) {
	for _, run := range fipsTestRuns(t, readRepoFile(t, makefilePath), "verify-fips") {
		// Matched as a whole word rather than by substring: "fips140=on" is a
		// PREFIX of "fips140=only", so a Contains check for the weakened mode
		// reports every correct recipe as broken.
		mode := fipsModePattern.FindStringSubmatch(run)
		if mode == nil {
			t.Fatalf("verify-fips sets no GODEBUG=fips140 mode:\n%s\n\n"+
				"Without one the module is not enforcing, and the target tests "+
				"nothing a plain `go test` does not.", run)
		}
		if mode[1] != "only" {
			t.Errorf("verify-fips runs GODEBUG=fips140=%s, want only:\n%s\n\n"+
				"Anything short of `only` permits non-approved algorithms -- MD5, "+
				"SHA-1 and arbitrary-IV AES-GCM all succeed -- so the compliance gate "+
				"would report green on exactly what it exists to catch.", mode[1], run)
		}
		if !strings.Contains(run, "test -tags fips") {
			t.Errorf("verify-fips does not pass -tags fips:\n%s\n\n"+
				"Untagged, the non-approved algorithms are still compiled in and the "+
				"gate proves only that nothing happened to call one.", run)
		}
	}
}

// fipsExcluded returns the single package tree named by FIPS_EXCLUDED, failing
// if the variable is gone or names anything other than exactly one tree.
func fipsExcluded(t *testing.T, makefile string) string {
	t.Helper()

	assign := regexp.MustCompile(`(?m)^FIPS_EXCLUDED\s*:?=\s*(.*)$`).FindStringSubmatch(makefile)
	if assign == nil {
		t.Fatal("Makefile no longer defines FIPS_EXCLUDED; the approved-only gate's " +
			"scope is no longer stated in one place.")
	}
	got := strings.Fields(assign[1])
	if len(got) != 1 {
		t.Fatalf("FIPS_EXCLUDED names %d package trees (%v), want exactly 1.\n\n"+
			"Every entry is a tree the approved-only gate does not judge. Adding "+
			"one because a package failed is the forbidden fix; the failure is "+
			"the finding.", len(got), got)
	}
	return got[0]
}

// TestFIPSExclusionIsOneDocumentedTree pins the SIZE of the approved-only
// deny-list at one.
//
// The exclusion is legitimate and cited: the OCSP CertID (RFC 6960 s4.1.1) is
// SHA-1 by protocol definition, inside golang.org/x/crypto/ocsp. What must not
// happen is a second entry appearing because some package went red -- that is
// route-around-the-failure, and it is indistinguishable from the first entry
// once both are in the file.
func TestFIPSExclusionIsOneDocumentedTree(t *testing.T) {
	makefile := readRepoFile(t, makefilePath)

	fipsExcluded(t, makefile)

	// The deny-list is applied with grep -v. A second filter would shrink the
	// gate just as effectively as a second FIPS_EXCLUDED entry, and would not
	// show up in the assignment above.
	for _, run := range fipsTestRuns(t, makefile, "verify-fips") {
		if n := strings.Count(run, "grep -v"); n != 1 {
			t.Errorf("verify-fips applies %d `grep -v` filters in one run, want exactly 1:\n%s\n\n"+
				"One filter, one documented exemption. A second one narrows the gate "+
				"without touching FIPS_EXCLUDED.", n, run)
		}
	}
}

// TestQUICTransportIsInsideApprovedOnly checks the excluded prefix does not cover the QUIC transport.
func TestQUICTransportIsInsideApprovedOnly(t *testing.T) {
	const (
		transportPkg  = "github.com/jeremyhahn/go-quicraft/pkg/internal/transport"
		revocationPkg = transportPkg + "/revocation"
	)

	excluded := fipsExcluded(t, readRepoFile(t, makefilePath))

	if excluded != revocationPkg {
		t.Errorf("FIPS_EXCLUDED is %q, want %q.\n\n"+
			"The exemption is the OCSP CertID's SHA-1 (RFC 6960 s4.1.1) in "+
			"golang.org/x/crypto/ocsp, reached only from revocation.Checker's OCSP "+
			"path. Nothing else in pkg/internal/transport needs to be outside the "+
			"approved-only gate, and quic-go >= v0.60.0 is why.", excluded, revocationPkg)
	}

	// Stated separately from the equality above so a failure says WHICH mistake
	// was made, and this is the one that matters most.
	//
	// verify-fips applies the deny-list as `grep -v '^$(FIPS_EXCLUDED)'`, a path
	// PREFIX. So the QUIC transport is outside the gate exactly when
	// FIPS_EXCLUDED is a prefix of the transport's own import path -- which is
	// true of the transport tree itself and of every parent of it, and false of
	// the revocation subpackage. Testing the prefix relation rather than
	// inequality keeps this from firing on an unrelated wrong value (say
	// pkg/seal), which would report a regression that had not happened.
	if strings.HasPrefix(transportPkg, excluded) {
		t.Errorf("FIPS_EXCLUDED (%q) is a path prefix of %q, so the QUIC transport "+
			"is filtered out of the approved-only gate.\n\n"+
			"Packet protection stopped being an exemption at quic-go v0.60.0. The "+
			"transport passes under GODEBUG=fips140=only and must be judged there.",
			excluded, transportPkg)
	}
}

// TestExcludedTreeIsStillGated pins that the one tree outside approved-only is
// covered by a target of its own, at fips140=on.
//
// Without this, "excluded from the approved-only gate" and "not tested under
// the module at all" are the same file. They are not the same claim: `on` still
// loads the validated module, so it proves the exempt tree's cryptography is
// approved APART from the one cited primitive, and that a `-tags fips` build of
// it still passes its suite.
func TestExcludedTreeIsStillGated(t *testing.T) {
	makefile := readRepoFile(t, makefilePath)
	for _, run := range fipsTestRuns(t, makefile, "verify-fips-exempt") {
		if !strings.Contains(run, "$(FIPS_EXCLUDED)") {
			t.Errorf("verify-fips-exempt does not run $(FIPS_EXCLUDED):\n%s\n\n"+
				"It must name the same variable verify-fips excludes, so the two "+
				"targets are a partition by construction rather than by coincidence.",
				run)
		}
		// `on` is what this tree is expected to run at today and `only` is where it
		// would go if x/crypto/ocsp ever stopped needing the exemption -- or if the
		// OCSP path were excluded from the run some other way -- so both pass. Anything else -- no mode, or fips140=off -- means the
		// excluded tree is not gated at all.
		switch mode := fipsModePattern.FindStringSubmatch(run); {
		case mode == nil:
			t.Errorf("verify-fips-exempt sets no GODEBUG=fips140 mode:\n%s\n\n"+
				"Then it is an ordinary `go test` run and the excluded tree is not "+
				"gated at all.", run)
		case mode[1] != "on" && mode[1] != "only":
			t.Errorf("verify-fips-exempt runs GODEBUG=fips140=%s:\n%s\n\n"+
				"Only `on` or `only` load the Go Cryptographic Module; anything else "+
				"leaves this tree ungated.", mode[1], run)
		}
		if !strings.Contains(run, "test -tags fips") {
			t.Errorf("verify-fips-exempt does not pass -tags fips:\n%s\n\n"+
				"The tagged build of the transport would then never run its tests "+
				"anywhere, and the FIPS curve list could break unnoticed.", run)
		}
	}
}

// TestCIRunsTheFIPSGate pins that ci.yml actually invokes the targets
// above. A target no workflow calls protects nothing.
func TestCIRunsTheFIPSGate(t *testing.T) {
	workflow := readRepoFile(t, fipsWorkflow)

	// Comments in this workflow quote the mode strings to explain them, so the
	// search is over run: lines only -- otherwise deleting the job while
	// leaving its comment block would pass.
	var runs []string
	for _, line := range strings.Split(workflow, "\n") {
		body := strings.TrimSpace(line)
		if strings.HasPrefix(body, "#") {
			continue
		}
		if strings.HasPrefix(body, "run:") {
			runs = append(runs, strings.TrimSpace(strings.TrimPrefix(body, "run:")))
		}
	}

	for _, target := range []string{"make build-fips", "make verify-fips", "make verify-fips-exempt"} {
		var found bool
		for _, run := range runs {
			// CI runs each target in the toolchain image (ci-template v1.21).
			if run == target || run == `scripts/in-toolchain-image.sh "$TOOLCHAIN_IMAGE" `+target {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("no step in %s runs %q.\n\n"+
				"The FIPS gate is only a gate if some workflow executes it; a "+
				"Makefile target nothing calls is documentation.", fipsWorkflow, target)
		}
	}
}
