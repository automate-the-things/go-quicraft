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
	"archive/tar"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
)

// toolchainCallers names, for each package of the toolchain image's install
// line, what runs in that image and calls it: a make target or a test of this
// package, and the file with the call. A package nothing calls does not belong
// in an image the project publishes (#1721).
var toolchainCallers = map[string]struct{ by, file, call string }{
	"bash":           {"TestReleaseValidateTag", "test/buildgates/release_sbom_test.go", `"bash", "-c", step`},
	"make":           {"TestImageTagsHashEveryCopiedFile", "test/buildgates/image_inputs_test.go", `exec.CommandContext(ctx, "make"`},
	"git":            {"TestIntegrationTagFollowsWhatDockerCopies", "test/buildgates/image_inputs_test.go", `exec.CommandContext(ctx, "git"`},
	"jq":             {"TestReleaseSBOMImagePublication", ".github/workflows/release.yml", `jq -e --arg id "$id"`},
	"shellcheck":     {"make actionlint", "Makefile", "command -v shellcheck"},
	"coreutils":      {"make it-image", "Makefile", `| sha256sum | cut -c1-16`},
	"grep":           {"make ci-netfault", "Makefile", "grep -rl --include='*_test.go'"},
	"sed":            {"make check-lint-toolchain", "Makefile", "| sed -n 's/.*has version"},
	"gawk":           {"make it-shard-packages", "Makefile", "awk -v s=$(SHARD) -v n=$(SHARDS)"},
	"findutils":      {"make it-shard-packages", "Makefile", `find $(IT_TEST_DIRS) -name '*_test.go' -printf`},
	"diffutils":      {"TestReleaseValidateTag", ".github/workflows/release.yml", "cmp -s - VERSION"},
	"tar":            {"TestRemoteToolsInstallsTrivyThroughTheScript", "scripts/install-trivy.sh", "tar -xzf"},
	"openssh-keygen": {"TestReleaseAllowedSignersVerifiesRC2", "test/buildgates/release_signers_test.go", `"ssh-keygen", "-Y", "verify"`},
	"rsync":          {"TestRemoteSync_SendsTheDevcontainer", "Makefile", "rsync -az --delete $(RSYNC_EXCLUDE)"},
	"python3":        {"TestReleaseSBOMBuildAndSign", "test/buildgates/release_sbom_test.go", `"python3", script, "sign"`},
	"py3-yaml":       {"TestRunnerTemplateScripts", "test/buildgates/testdata/code-review-v5230-tests.py", "import yaml"},
}

// TestToolchainImageInstallsOnlyCalledTools keeps programs nothing calls out
// of the published toolchain image: each package of its install line has a
// caller in toolchainCallers, and the named call is there.
func TestToolchainImageInstallsOnlyCalledTools(t *testing.T) {
	pkgs := toolchainApkPackages(readRepoFile(t, filepath.Join(repoRoot, toolchainDockerfile)))
	if len(pkgs) == 0 {
		t.Fatalf("the toolchain stage of %s has no package install line", toolchainDockerfile)
	}
	sources, err := filepath.Glob("*_test.go")
	if err != nil {
		t.Fatal(err)
	}
	var tests strings.Builder
	for _, f := range sources {
		tests.WriteString(readFile(t, f))
	}
	makefile := readRepoFile(t, filepath.Join(repoRoot, "Makefile"))
	var names []string
	for _, p := range pkgs {
		name := p
		if i := strings.IndexAny(p, "=~<>@"); i >= 0 {
			name = p[:i]
		}
		names = append(names, name)
		if name == "curl" || name == "xz" {
			t.Errorf("the toolchain image installs %s, which nothing that runs in the image calls", name)
			continue
		}
		caller, ok := toolchainCallers[name]
		if !ok {
			t.Errorf("the toolchain image installs %s, which has no caller in toolchainCallers; name one or drop the package", name)
			continue
		}
		if !strings.Contains(readRepoFile(t, filepath.Join(repoRoot, filepath.FromSlash(caller.file))), caller.call) {
			t.Errorf("%s: %s no longer holds the call %q", name, caller.file, caller.call)
		}
		if target, isMake := strings.CutPrefix(caller.by, "make "); isMake {
			if !regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(target) + `:`).MatchString(makefile) {
				t.Errorf("%s: the Makefile has no target %s", name, target)
			}
		} else if !strings.Contains(tests.String(), "\nfunc "+caller.by+"(t *testing.T) {") {
			t.Errorf("%s: this package has no test %s", name, caller.by)
		}
	}
	for name := range toolchainCallers {
		if !slices.Contains(names, name) {
			t.Errorf("toolchainCallers names %s, which the toolchain image does not install", name)
		}
	}
}

// imageCopy is one path of the build context that a COPY puts into the image.
type imageCopy struct {
	src, dest string
	intoDir   bool // dest is a directory by its form, so a file keeps its name in it
}

// integrationCopies returns what the integration stage of a Dockerfile copies
// from the build context: one entry for each source of each COPY.
func integrationCopies(dockerfile string) []imageCopy {
	var copies []imageCopy
	for _, in := range dockerInstructions(dockerfile) {
		srcs := contextCopies([]dockerInstruction{in}, map[string]bool{"integration": true})
		if len(srcs) == 0 {
			continue
		}
		words := strings.Fields(in.args)
		dest := words[len(words)-1]
		// path.Clean removes the slash that makes dest a directory.
		intoDir := len(srcs) > 1 || strings.HasSuffix(dest, "/")
		for _, src := range srcs {
			copies = append(copies, imageCopy{src: src, dest: path.Clean(dest), intoDir: intoDir})
		}
	}
	return copies
}

// repoIntegrationCopies returns the integrationCopies of the project's image.
func repoIntegrationCopies(t *testing.T) []imageCopy {
	t.Helper()
	copies := integrationCopies(readRepoFile(t, filepath.Join(repoRoot, toolchainDockerfile)))
	if len(copies) == 0 {
		t.Fatalf("the integration stage of %s copies no path; the check proves nothing", toolchainDockerfile)
	}
	return copies
}

// TestIntegrationImageHoldsNoBenchmark keeps test/performance, which no
// integration suite uses, out of the integration image, and every other
// directory of test in it. Each has a COPY of its own: one COPY of several
// directories would put their files into one.
func TestIntegrationImageHoldsNoBenchmark(t *testing.T) {
	const benchmark = "test/performance"
	copies := repoIntegrationCopies(t)
	for _, c := range copies {
		src := c.src
		if strings.ContainsAny(src, "*?[") {
			t.Errorf("the integration image copies the pattern %s; name each path", src)
		}
		if src == "." || src == benchmark || strings.HasPrefix(benchmark, src+"/") || strings.HasPrefix(src, benchmark+"/") {
			t.Errorf("the integration image copies %s, which takes %s along", src, benchmark)
		}
	}
	entries, err := os.ReadDir(filepath.Join(repoRoot, "test"))
	if err != nil {
		t.Fatal(err)
	}
	seen := false
	for _, e := range entries {
		dir := "test/" + e.Name()
		if dir == benchmark {
			seen = true
			continue
		}
		if e.IsDir() && !slices.ContainsFunc(copies, func(c imageCopy) bool { return c.src == dir && c.dest == dir }) {
			t.Errorf("the integration image does not copy %s to ./%s", dir, dir)
		}
	}
	if !seen {
		t.Fatalf("%s is not in the tree; the check proves nothing", benchmark)
	}
}

// inventorySuffix returns the ending that makes the image scanner read a file
// of that name as an inventory, or "" when the name has none.
func inventorySuffix(name string) string {
	for _, suffix := range []string{".cdx", ".cdx.json", ".spdx", ".spdx.json"} {
		if strings.HasSuffix(name, suffix) {
			return suffix
		}
	}
	return ""
}

// inventoryNames returns the names of an inventory that c brings into the
// image, and how many files of the build context it copies. It judges the name
// of each file and, when c copies one file to a name, that name too.
func inventoryNames(buildContext fs.FS, c imageCopy) (names []string, files int, err error) {
	err = fs.WalkDir(buildContext, c.src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		files++
		if inventorySuffix(p) != "" {
			names = append(names, p)
		}
		if p == c.src && !c.intoDir && inventorySuffix(c.dest) != "" {
			names = append(names, c.dest)
		}
		return nil
	})
	return names, files, err
}

// TestIntegrationImageHoldsNoInventory keeps files with the name of an
// inventory out of the integration image. The image scanner reads such a file
// as an inventory of the image it lies in, so the packages it lists count as
// installed there, and the release stops at one that is not (#2369).
func TestIntegrationImageHoldsNoInventory(t *testing.T) {
	for _, c := range repoIntegrationCopies(t) {
		names, files, err := inventoryNames(os.DirFS(repoRoot), c)
		if err != nil {
			t.Fatalf("walk %s, which the integration image copies: %v", c.src, err)
		}
		for _, name := range names {
			t.Errorf("the COPY of %s to %s in the integration image names %s, which the image scanner reads as an inventory of the image; give it a name that does not end in %s", c.src, c.dest, name, inventorySuffix(name))
		}
		if files == 0 {
			t.Errorf("%s, which the integration image copies, holds no file; the check proves nothing", c.src)
		}
	}
}

// TestIntegrationImageInventoryNames proves the rule of
// TestIntegrationImageHoldsNoInventory on small Dockerfiles.
func TestIntegrationImageInventoryNames(t *testing.T) {
	t.Parallel()
	buildContext := fstest.MapFS{
		"image.json":            {},
		"go.mod":                {},
		"recorded.cdx.json":     {},
		"plain/image.json":      {},
		"mixed/image.json":      {},
		"mixed/deep/a.spdx":     {},
		"mixed/deep/image.cdxs": {},
	}
	for _, tc := range []struct {
		name, copies string
		want         []string
	}{
		{"file to .cdx", "COPY image.json ./image.cdx", []string{"image.cdx"}},
		{"file to .cdx.json", "COPY --chown=root:root image.json ./out/image.cdx.json", []string{"out/image.cdx.json"}},
		{"file to .spdx", "COPY image.json /src/image.spdx", []string{"/src/image.spdx"}},
		{"file to .spdx.json", "COPY image.json image.spdx.json", []string{"image.spdx.json"}},
		{"file to a plain name", "COPY image.json ./out/image.json", nil},
		{"file with the name of an inventory", "COPY recorded.cdx.json ./", []string{"recorded.cdx.json"}},
		{"file into a directory", "COPY image.json ./image.cdx/", nil},
		{"files into a directory", "COPY image.json go.mod ./image.cdx/", nil},
		{"one of several files", "COPY go.mod recorded.cdx.json ./out/", []string{"recorded.cdx.json"}},
		{"directory", "COPY plain ./plain.cdx", nil},
		{"directory with an inventory", "COPY mixed ./mixed", []string{"mixed/deep/a.spdx"}},
		{"one file twice, plain name last", "COPY image.json ./image.cdx\nCOPY image.json ./image.json", []string{"image.cdx"}},
		{"another stage", "COPY go.mod ./\nFROM base AS other\nCOPY image.json ./image.cdx", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			copies := integrationCopies("FROM base AS integration\n" + tc.copies + "\n")
			if len(copies) == 0 {
				t.Fatal("no COPY found; the case proves nothing")
			}
			var got []string
			for _, c := range copies {
				names, files, err := inventoryNames(buildContext, c)
				if err != nil {
					t.Fatal(err)
				}
				if files == 0 {
					t.Errorf("%s holds no file", c.src)
				}
				got = append(got, names...)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("inventory names %q, want %q", got, tc.want)
			}
		})
	}
}

// recordedImage returns the inventory and the package database in
// testdata/licences: a few packages and programs of a real toolchain image.
func recordedImage(t *testing.T) (inventory, packages string) {
	t.Helper()
	dir := filepath.Join("testdata", "licences")
	return readFile(t, filepath.Join(dir, "image-inventory.json")), readFile(t, filepath.Join(dir, "apk-installed"))
}

// recordedOrigins are the source packages of recordedImage by the Alpine
// repository that holds them.
func recordedOrigins() map[string][]string {
	return map[string][]string{
		"main":      {"gmp", "make", "mpfr4", "musl", "xz"},
		"community": {"shellcheck"},
	}
}

// serveApkIndexes serves an x86_64 package index for each repository in
// origins and returns the image's repositories file that names them. A
// repository without packages has no index there.
func serveApkIndexes(t *testing.T, origins map[string][]string) string {
	t.Helper()
	mux := http.NewServeMux()
	for repository, names := range origins {
		if len(names) == 0 {
			continue
		}
		var index strings.Builder
		for _, name := range names {
			index.WriteString("P:" + name + "-libs\nV:1-r0\nA:x86_64\no:" + name + "\n\n")
		}
		var body bytes.Buffer
		zip := gzip.NewWriter(&body)
		archive := tar.NewWriter(zip)
		for _, file := range []struct{ name, text string }{{"DESCRIPTION", "v3.24\n"}, {"APKINDEX", index.String()}} {
			if err := archive.WriteHeader(&tar.Header{Name: file.name, Mode: 0o644, Size: int64(len(file.text))}); err != nil {
				t.Fatal(err)
			}
			if _, err := archive.Write([]byte(file.text)); err != nil {
				t.Fatal(err)
			}
		}
		if err := archive.Close(); err != nil {
			t.Fatal(err)
		}
		if err := zip.Close(); err != nil {
			t.Fatal(err)
		}
		mux.HandleFunc("/alpine/v3.24/"+repository+"/x86_64/APKINDEX.tar.gz", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write(body.Bytes())
		})
	}
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server.URL + "/alpine/v3.24/main\n" + server.URL + "/alpine/v3.24/community\n"
}

// replaceOnce replaces the one occurrence of old in text.
func replaceOnce(t *testing.T, text, old, replacement string) string {
	t.Helper()
	if n := strings.Count(text, old); n != 1 {
		t.Fatalf("the recorded input holds %q %d times, want once", old, n)
	}
	return strings.Replace(text, old, replacement, 1)
}

// nameImageSources runs the command `image` of release-sbom.py on the given
// inputs. It returns what the command printed and the inventory it wrote,
// empty when it failed; a failure must leave no file.
func nameImageSources(t *testing.T, inventory, packages, repositories string) (printed, written string, err error) {
	t.Helper()
	requireTools(t, "python3")
	in, out := t.TempDir(), t.TempDir()
	args := []string{filepath.Join(repoRoot, "scripts", "release-sbom.py"), "image"}
	for _, f := range []struct{ name, text string }{{"inventory", inventory}, {"packages", packages}, {"repositories", repositories}} {
		p := filepath.Join(in, f.name)
		writeFile(t, p, f.text, 0o644)
		args = append(args, p)
	}
	target := filepath.Join(out, "image.cdx.json")
	cmd := exec.CommandContext(t.Context(), "python3", append(args, target)...)
	raw, err := cmd.CombinedOutput()
	files, readErr := os.ReadDir(out)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if err != nil {
		if len(files) != 0 {
			t.Errorf("the failed command left %v", files)
		}
		return string(raw), "", err
	}
	if len(files) != 1 {
		t.Errorf("the command wrote %v, want only %s", files, filepath.Base(target))
	}
	return string(raw), readFile(t, target), nil
}

// withoutComponent returns an inventory without the component of that name
// and without every mention of it in the dependencies.
func withoutComponent(t *testing.T, inventory, name string) string {
	t.Helper()
	var bom map[string]any
	if err := json.Unmarshal([]byte(inventory), &bom); err != nil {
		t.Fatal(err)
	}
	var ref any
	components := bom["components"].([]any)
	kept := slices.DeleteFunc(slices.Clone(components), func(c any) bool {
		component := c.(map[string]any)
		if component["name"] != name {
			return false
		}
		ref = component["bom-ref"]
		return true
	})
	if len(kept) != len(components)-1 {
		t.Fatalf("the recorded inventory holds %s %d times, want once", name, len(components)-len(kept))
	}
	bom["components"] = kept
	dependencies := slices.DeleteFunc(bom["dependencies"].([]any), func(d any) bool {
		return d.(map[string]any)["ref"] == ref
	})
	for _, d := range dependencies {
		dependency := d.(map[string]any)
		dependency["dependsOn"] = slices.DeleteFunc(dependency["dependsOn"].([]any), func(on any) bool { return on == ref })
	}
	bom["dependencies"] = dependencies
	changed, err := json.Marshal(bom)
	if err != nil {
		t.Fatal(err)
	}
	return string(changed)
}

// takeSources removes the source addresses from an inventory and returns them
// by component name, with the rest of the document.
func takeSources(t *testing.T, inventory string) (sources map[string][]string, rest map[string]any) {
	t.Helper()
	if err := json.Unmarshal([]byte(inventory), &rest); err != nil {
		t.Fatal(err)
	}
	sources = map[string][]string{}
	for _, c := range rest["components"].([]any) {
		component := c.(map[string]any)
		refs, _ := component["externalReferences"].([]any)
		for _, r := range refs {
			ref := r.(map[string]any)
			if ref["type"] != "source-distribution" {
				t.Errorf("%v has an external reference of type %v", component["name"], ref["type"])
			}
			name := component["name"].(string)
			sources[name] = append(sources[name], ref["url"].(string))
		}
		delete(component, "externalReferences")
	}
	return sources, rest
}

// TestReleaseImageSBOMNamesSources runs the command that names the sources of
// a release image on a recorded image: every GPL and LGPL component gets one
// address at the exact commit or version, and no other Alpine package gets
// one. An input that gives no such address fails the command and writes
// nothing.
func TestReleaseImageSBOMNamesSources(t *testing.T) {
	t.Parallel()
	const (
		aports = "https://gitlab.alpinelinux.org/alpine/aports/-/tree/"
		linter = "github.com/golangci/golangci-lint/v2"
	)
	inventory, packages := recordedImage(t)
	want := map[string][]string{
		"gmp":        {aports + "206e7b39f7884d62a174aba4d33a42454518c1c2/main/gmp"},
		"make":       {aports + "9368161bd37f74fb11747ba79197f8480aaca7dc/main/make"},
		"mpfr4":      {aports + "011955c827a3e7545ea82225e1f20c6a06617c7a/main/mpfr4"},
		"shellcheck": {aports + "576fd168c132a9a4b5ff2c3c2c288af447d4d3f7/community/shellcheck"},
		"xz-libs":    {aports + "5504df8c8b316d71b6c1aa4eae2d6f9665326536/main/xz"},
		linter:       {"https://proxy.golang.org/github.com/golangci/golangci-lint/v2/@v/v2.15.0.zip"},
	}

	t.Run("recorded image", func(t *testing.T) {
		t.Parallel()
		printed, written, err := nameImageSources(t, inventory, packages, serveApkIndexes(t, recordedOrigins()))
		if err != nil {
			t.Fatalf("name the sources: %v\n%s", err, printed)
		}
		got, rest := takeSources(t, written)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("source addresses:\n got %v\nwant %v", got, want)
		}
		if _, before := takeSources(t, inventory); !reflect.DeepEqual(rest, before) {
			t.Error("the command changed more of the inventory than the source addresses")
		}
	})

	t.Run("upper case in a module path", func(t *testing.T) {
		t.Parallel()
		changed := replaceOnce(t, inventory, `"name": "`+linter+`"`, `"name": "github.com/BurntSushi/Lint"`)
		printed, written, err := nameImageSources(t, changed, packages, serveApkIndexes(t, recordedOrigins()))
		if err != nil {
			t.Fatalf("name the sources: %v\n%s", err, printed)
		}
		got, _ := takeSources(t, written)
		if url := "https://proxy.golang.org/github.com/!burnt!sushi/!lint/@v/v2.15.0.zip"; !slices.Equal(got["github.com/BurntSushi/Lint"], []string{url}) {
			t.Errorf("module address %v, want %s", got["github.com/BurntSushi/Lint"], url)
		}
	})

	const (
		// The end of the entry of make in the inventory, from its licence on.
		makePurl    = "      ],\n      \"purl\": \"pkg:apk/alpine/make@"
		makeLicence = "            \"id\": \"GPL-3.0-or-later\"\n          }\n        }\n" + makePurl
	)
	t.Run("GPL licence in one record only", func(t *testing.T) {
		t.Parallel()
		// make is under the GPL in the package database alone, mpfr4 in the
		// inventory alone, and the AGPL of musl does not count.
		inv := replaceOnce(t, inventory, makeLicence, strings.Replace(makeLicence, "GPL-3.0-or-later", "MIT", 1))
		pkgs := replaceOnce(t, packages, "L:LGPL-3.0-or-later\n", "L:MPL-2.0\n")
		pkgs = replaceOnce(t, pkgs, "L:MIT\n", "L:AGPL-3.0-or-later\n")
		printed, written, err := nameImageSources(t, inv, pkgs, serveApkIndexes(t, recordedOrigins()))
		if err != nil {
			t.Fatalf("name the sources: %v\n%s", err, printed)
		}
		if got, _ := takeSources(t, written); !reflect.DeepEqual(got, want) {
			t.Errorf("source addresses:\n got %v\nwant %v", got, want)
		}
	})

	const (
		licences  = "      \"licenses\": [\n        {\n          \"license\": {\n"
		readline  = "P:readline\nV:8.3.3-r1\nA:x86_64\nL:GPL-3.0-or-later\no:readline\nc:5504df8c8b316d71b6c1aa4eae2d6f9665326536\n\n"
		xzCommit  = "c:5504df8c8b316d71b6c1aa4eae2d6f9665326536\n"
		srcName   = "\"name\": \"aquasecurity:trivy:SrcName\",\n          \"value\": "
		linterRef = `"pkg:golang/` + linter + `@v2.15.0"`
	)
	for _, tc := range []struct {
		name      string
		inventory [2]string // text of the recorded input, and what replaces it
		packages  [2]string
		origins   func(map[string][]string)
		want      []string
	}{
		{name: "package without a commit", packages: [2]string{xzCommit, ""}, want: []string{"xz-libs", "commit"}},
		{name: "commit that is no hash", packages: [2]string{xzCommit, "c:5504df8-dirty\n"}, want: []string{"xz-libs", "commit"}},
		{name: "another version in the database", packages: [2]string{"V:6.3.0-r4\n", "V:6.3.0-r5\n"}, want: []string{"gmp", "6.3.0-r4", "6.3.0-r5"}},
		{name: "another version of a package under another licence", packages: [2]string{"V:1.2.6-r3\n", "V:1.2.6-r4\n"}, want: []string{"musl", "1.2.6-r4"}},
		{name: "package not in the database", packages: [2]string{"P:make\n", "P:remake\n"}, want: []string{"make", "package database"}},
		{name: "another source package in the database", packages: [2]string{"o:xz\n", "o:zx\n"}, want: []string{"xz-libs", "source package"}},
		{name: "package twice in the database", packages: [2]string{"P:make\n", "P:gmp\n"}, want: []string{"gmp", "twice"}},
		{name: "empty database", packages: [2]string{packages, ""}, want: []string{"package database"}},
		{name: "database that is no database", packages: [2]string{packages, "<html></html>\n"}, want: []string{"package database"}},
		{name: "source package in no repository", origins: func(o map[string][]string) { o["community"] = []string{"other"} }, want: []string{"shellcheck", "no repository"}},
		{name: "source package in two repositories", origins: func(o map[string][]string) { o["community"] = append(o["community"], "gmp") }, want: []string{"gmp", "community", "main"}},
		{name: "repository without an index", origins: func(o map[string][]string) { o["community"] = nil }, want: []string{"community/x86_64/APKINDEX.tar.gz"}},
		{name: "component without a source package", inventory: [2]string{srcName + `"mpfr4"`, srcName + `""`}, want: []string{"mpfr4", "SrcName"}},
		{name: "GPL component of no package and no program", inventory: [2]string{`"name": "github.com/BurntSushi/toml",`, `"name": "github.com/BurntSushi/toml", "licenses": [{"expression": "MIT OR GPL-3.0-only"}],`}, want: []string{"github.com/BurntSushi/toml", "source address"}},
		{name: "licence entry without a licence", inventory: [2]string{`"id": "MIT"`, `"url": "MIT"`}, want: []string{"musl", "licence"}},
		{name: "GPL package without a licence in the inventory", inventory: [2]string{licences + makeLicence, strings.TrimPrefix(makePurl, "      ],\n")}, want: []string{"make", "licence", "inventory"}},
		{name: "package without a licence in the database", packages: [2]string{"L:MIT\n", ""}, want: []string{"musl", "licence", "package database"}},
		{name: "package with an empty licence in the database", packages: [2]string{"L:MIT\n", "L:\n"}, want: []string{"musl", "licence", "package database"}},
		{name: "GPL package the inventory does not list", packages: [2]string{packages, readline + packages}, want: []string{"readline", "not in the inventory"}},
		{name: "package under another licence the inventory does not list", inventory: [2]string{inventory, withoutComponent(t, inventory, "musl")}, want: []string{"musl", "not in the inventory"}},
		{name: "source address already there", inventory: [2]string{`"name": "make",`, `"name": "make", "externalReferences": [{"type": "source-distribution", "url": "https://example.test/"}],`}, want: []string{"make", "already"}},
		{name: "program without a main module", inventory: [2]string{"\"dependsOn\": [\n        " + linterRef + "\n      ]", `"dependsOn": []`}, want: []string{"usr/local/bin/golangci-lint", "main module"}},
		{name: "program of no released version", inventory: [2]string{`"version": "v2.15.0"`, `"version": "(devel)"`}, want: []string{linter, "(devel)"}},
		{name: "no JSON", inventory: [2]string{inventory, "scan failed\n"}, want: []string{"inventory"}},
		{name: "another kind of document", inventory: [2]string{`"bomFormat": "CycloneDX"`, `"bomFormat": "SPDX"`}, want: []string{"inventory", "CycloneDX"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			inv, pkgs, origins := inventory, packages, recordedOrigins()
			if tc.inventory[0] != "" {
				inv = replaceOnce(t, inv, tc.inventory[0], tc.inventory[1])
			}
			if tc.packages[0] != "" {
				pkgs = replaceOnce(t, pkgs, tc.packages[0], tc.packages[1])
			}
			if tc.origins != nil {
				tc.origins(origins)
			}
			printed, _, err := nameImageSources(t, inv, pkgs, serveApkIndexes(t, origins))
			if err == nil {
				t.Fatalf("the command accepted the input\n%s", printed)
			}
			if !strings.HasPrefix(printed, "release SBOM image failed: ") {
				t.Errorf("the command did not refuse the input itself:\n%s", printed)
			}
			for _, w := range tc.want {
				if !strings.Contains(printed, w) {
					t.Errorf("the refusal does not name %q:\n%s", w, printed)
				}
			}
		})
	}
}
