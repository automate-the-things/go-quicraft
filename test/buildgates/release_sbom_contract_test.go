// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package buildgates

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// sbomRequiredModules are the module directories release-sbom.py requires.
var sbomRequiredModules = []string{".", "contrib/dragonboat", "test/performance", "test/performance/dragonboat", "test/performance/etcd", "test/performance/quicraft", "tools/gotestsum"}

// sbomRepo is a throwaway checkout with one small module in each required
// directory, for release-sbom.py generate.
type sbomRepo struct {
	t   *testing.T
	dir string
	env []string
}

func newSBOMRepo(t *testing.T) *sbomRepo {
	t.Helper()
	r := &sbomRepo{t: t, dir: t.TempDir()}
	r.env = append(gitIsolatedEnv(), "GOPROXY=off", "GOSUMDB=off", "GOWORK=off",
		"GOFLAGS=-modcacherw", "GOMODCACHE="+t.TempDir())
	for _, dir := range sbomRequiredModules {
		r.module(dir, "")
	}
	r.exec("git", "init", "-q")
	return r
}

// module writes the module in dir: a go.mod with the given requirements and
// one package.
func (r *sbomRepo) module(dir, requirements string) {
	r.t.Helper()
	path := "example.test/quicraft"
	if dir != "." {
		path += "/" + dir
	}
	r.write(dir+"/go.mod", "module "+path+"\n\ngo 1.23.0\n"+requirements)
	r.write(dir+"/fixture.go", "package fixture\n")
}

func (r *sbomRepo) write(rel, content string) {
	r.t.Helper()
	p := filepath.Join(r.dir, rel)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		r.t.Fatal(err)
	}
	writeFile(r.t, p, content, 0o644)
}

// run runs a command in the checkout and returns its two outputs.
func (r *sbomRepo) run(name string, args ...string) (stdout, stderr string, err error) {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(r.t.Context(), 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = r.dir
	cmd.Env = r.env
	cmd.WaitDelay = 5 * time.Second
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	err = cmd.Run()
	if ctx.Err() != nil {
		r.t.Fatalf("%s %q did not end within three minutes\n%s", name, args, &errOut)
	}
	return out.String(), errOut.String(), err
}

func (r *sbomRepo) exec(name string, args ...string) string {
	r.t.Helper()
	stdout, stderr, err := r.run(name, args...)
	if err != nil {
		r.t.Fatalf("%s %q: %v\n%s", name, args, err, stderr)
	}
	return strings.TrimSpace(stdout)
}

func (r *sbomRepo) commit() {
	r.t.Helper()
	r.exec("git", "add", "-A")
	r.exec("git", "-c", "user.name=fixture", "-c", "user.email=fixture@example.test", "-c", "commit.gpgsign=false", "commit", "-qm", "fixture")
}

// generate runs release-sbom.py generate at HEAD into a new directory.
func (r *sbomRepo) generate(tag string) (output, stderr string, err error) {
	r.t.Helper()
	script, err := filepath.Abs(filepath.Join(repoRoot, "scripts/release-sbom.py"))
	if err != nil {
		r.t.Fatal(err)
	}
	output = filepath.Join(r.t.TempDir(), "sboms")
	_, stderr, err = r.run("python3", script, "generate", output, tag, r.exec("git", "rev-parse", "HEAD"))
	return output, stderr, err
}

// refuse runs generate and requires a failure that names want and leaves no
// output directory.
func (r *sbomRepo) refuse(tag, want string) {
	r.t.Helper()
	output, stderr, err := r.generate(tag)
	if err == nil {
		r.t.Fatalf("generate accepted tag %q in a checkout it must refuse", tag)
	}
	if !strings.Contains(stderr, want) {
		r.t.Errorf("the refusal lacks %q:\n%s", want, stderr)
	}
	if _, err := os.Stat(output); !os.IsNotExist(err) {
		r.t.Errorf("the refused generate left an output directory: %v", err)
	}
}

// TestReleaseSBOMNamesReplacementModule requires a module replaced by a
// version of another one to be listed as the module that is built, with the
// one it stands in for as a property.
func TestReleaseSBOMNamesReplacementModule(t *testing.T) {
	t.Parallel()
	r := newSBOMRepo(t)
	proxy := t.TempDir()
	r.env = append(r.env, "GOPROXY=file://"+proxy)
	// Only the fork is published: nothing may need the module it replaces.
	const fork, version = "example.test/fork", "v1.0.0"
	mod := "module " + fork + "\n\ngo 1.23.0\n"
	published := filepath.Join(proxy, fork, "@v")
	if err := os.MkdirAll(published, 0o755); err != nil {
		t.Fatal(err)
	}
	var archive bytes.Buffer
	z := zip.NewWriter(&archive)
	for _, f := range [][2]string{{"go.mod", mod}, {"fixture.go", "package leaf\n"}} {
		w, err := z.Create(fork + "@" + version + "/" + f[0])
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(f[1])); err != nil {
			t.Fatal(err)
		}
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(published, version+".mod"), mod, 0o644)
	writeFile(t, filepath.Join(published, version+".info"), `{"Version":"`+version+`","Time":"2026-01-01T00:00:00Z"}`, 0o644)
	writeFile(t, filepath.Join(published, version+".zip"), archive.String(), 0o644)

	r.module("test/performance/etcd", "require example.test/leaf v1.1.0\nreplace example.test/leaf => example.test/fork v1.0.0\n")
	r.write("test/performance/etcd/fixture.go", "package fixture\n\nimport _ \"example.test/leaf\"\n")
	r.exec("go", "-C", "test/performance/etcd", "mod", "tidy")
	r.commit()
	output, stderr, err := r.generate("v1.2.3")
	if err != nil {
		t.Fatalf("generate: %v\n%s", err, stderr)
	}

	type property struct{ Name, Value string }
	type component struct {
		Name, Version, Purl string
		Ref                 string `json:"bom-ref"`
		Properties          []property
	}
	var bom struct {
		Metadata     struct{ Component component }
		Components   []component
		Dependencies []struct {
			Ref       string
			DependsOn []string
		}
	}
	if err := json.Unmarshal([]byte(readFile(t, filepath.Join(output, "test-performance-etcd.cdx.json"))), &bom); err != nil {
		t.Fatal(err)
	}
	const ref = "pkg:golang/example.test/fork@v1.0.0?type=module"
	want := []component{{
		Name: fork, Version: version, Purl: ref, Ref: ref,
		Properties: []property{{"go-quicraft:replaces", "example.test/leaf@v1.1.0"}},
	}}
	if !reflect.DeepEqual(bom.Components, want) {
		t.Errorf("components = %+v, want %+v", bom.Components, want)
	}
	edges := map[string][]string{}
	for _, d := range bom.Dependencies {
		edges[d.Ref] = d.DependsOn
	}
	if got := edges[bom.Metadata.Component.Ref]; !slices.Equal(got, []string{ref}) {
		t.Errorf("the module depends on %q, want the replacement %s", got, ref)
	}
}

// TestReleaseSBOMRefusesDirtyTreeAndBadTag requires the inventory to describe
// the released commit: no edit before the build, none by the build, and a
// version tag.
func TestReleaseSBOMRefusesDirtyTreeAndBadTag(t *testing.T) {
	t.Parallel()
	const diffFailed = "'git', 'diff', '--quiet', 'HEAD'"
	r := newSBOMRepo(t)
	r.write("README.md", "fixture\n")
	r.commit()
	for _, tag := range []string{"1.2.3", "v"} {
		r.refuse(tag, "missing release tag")
	}
	r.write("README.md", "edited\n")
	r.refuse("v1.2.3", diffFailed)
	r.write("README.md", "fixture\n")

	// A go first on PATH whose build edits a tracked file.
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	writeFile(t, filepath.Join(bin, "go"), `#!/bin/sh
[ "$1" != build ] || echo built >> "$FIXTURE_TRACKED"
exec "$FIXTURE_GO" "$@"
`, 0o755)
	r.env = append(r.env, "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"), "FIXTURE_GO="+goTool)
	// The same build that leaves the checkout alone is accepted.
	if _, stderr, err := (&sbomRepo{t: t, dir: r.dir, env: append(slices.Clone(r.env), "FIXTURE_TRACKED="+os.DevNull)}).generate("v1.2.3"); err != nil {
		t.Fatalf("generate in a clean checkout: %v\n%s", err, stderr)
	}
	r.env = append(r.env, "FIXTURE_TRACKED="+filepath.Join(r.dir, "README.md"))
	_, stderr, err := r.generate("v1.2.3")
	if err == nil {
		t.Fatal("generate accepted a build that changed a tracked file")
	}
	if !strings.Contains(stderr, diffFailed) {
		t.Errorf("the refusal lacks %q:\n%s", diffFailed, stderr)
	}
	if got := readFile(t, filepath.Join(r.dir, "README.md")); !strings.Contains(got, "built") {
		t.Errorf("the build did not change the tracked file: %q", got)
	}
}

// TestReleaseSBOMRefusesOutsideLocalReplace requires a local replacement to be
// a module of the release: any other directory has no released version.
func TestReleaseSBOMRefusesOutsideLocalReplace(t *testing.T) {
	r := newSBOMRepo(t)
	r.module("_outside", "")
	r.module("contrib/dragonboat", "require example.test/quicraft/_outside v1.0.0\nreplace example.test/quicraft/_outside => ../../_outside\n")
	r.commit()
	_, stderr, err := r.generate("v1.2.3")
	if err == nil {
		t.Fatal("generate accepted a local replacement outside the release modules")
	}
	if want := "example.test/quicraft/_outside is outside the release modules"; !strings.Contains(stderr, want) {
		t.Errorf("the refusal lacks %q:\n%s", want, stderr)
	}
}

// TestReleaseSBOMModuleDiscovery requires an asset for every tracked module
// that is no fixture, and a refusal when two would share an asset name.
func TestReleaseSBOMModuleDiscovery(t *testing.T) {
	t.Parallel()
	r := newSBOMRepo(t)
	for _, dir := range []string{"extra", "testdata/m", "_skip", ".hidden/m"} {
		r.module(dir, "")
	}
	r.commit()
	output, stderr, err := r.generate("v1.2.3")
	if err != nil {
		t.Fatalf("generate: %v\n%s", err, stderr)
	}
	entries, err := os.ReadDir(output)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, e := range entries {
		got = append(got, e.Name())
	}
	want := []string{
		"contrib-dragonboat.cdx.json", "extra.cdx.json", "root.cdx.json",
		"test-performance-dragonboat.cdx.json", "test-performance-etcd.cdx.json",
		"test-performance-quicraft.cdx.json", "test-performance.cdx.json", "tools-gotestsum.cdx.json",
	}
	if !slices.Equal(got, want) {
		t.Errorf("assets = %q, want %q", got, want)
	}

	r.module("a-b", "")
	r.module("a/b", "")
	r.commit()
	r.refuse("v1.2.3", "module paths collide in release asset names")
}
