package buildgates

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	imageTagDockerfile = "build/docker/devcontainer/Dockerfile"
	gotestsumModFile   = "tools/gotestsum/go.mod"
	gotestsumSumFile   = "tools/gotestsum/go.sum"

	imageTagGoMod = "module example.com/tree\n\ngo 1.21\n"
)

var (
	integrationTagForm = regexp.MustCompile(`^go-quicraft-ci-it:[0-9a-f]{16}$`)
	toolchainTagForm   = regexp.MustCompile(`^go-quicraft-toolchain:[0-9a-f]{16}$`)
)

// imageTags is the pair of content-hashed image names of one tree.
type imageTags struct{ integration, toolchain string }

// imageTagExec runs one command in dir, without the variables that would change
// a tag or hand a parent make's settings down, and with env added.
func imageTagExec(t *testing.T, dir string, env []string, name string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	const limit = 60 * time.Second
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	cmd.WaitDelay = 5 * time.Second
	cmd.Env = append(slices.DeleteFunc(envWithoutGit(), func(kv string) bool {
		key, _, _ := strings.Cut(kv, "=")
		return slices.Contains([]string{"MAKEFLAGS", "MFLAGS", "MAKELEVEL",
			"MAKEOVERRIDES", "APK_INDEX_SUM", "GO_IMAGE", "IT_TAG"}, key)
	}), env...)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout, cmd.Stderr = &outBuf, &errBuf
	err = cmd.Run()
	if ctx.Err() != nil {
		t.Fatalf("%s %s did not finish within %s\n%s", name, strings.Join(args, " "), limit, errBuf.String())
	}
	return strings.TrimSpace(outBuf.String()), errBuf.String(), err
}

// imageTagRun is imageTagExec for a command that must succeed; it returns the
// trimmed stdout.
func imageTagRun(t *testing.T, dir, name string, args ...string) string {
	t.Helper()
	stdout, stderr, err := imageTagExec(t, dir, nil, name, args...)
	if err != nil {
		t.Fatalf("%s %s: %v\n%s%s", name, strings.Join(args, " "), err, stdout, stderr)
	}
	return stdout
}

// readImageTags asks the Makefile in dir for both image names.
func readImageTags(t *testing.T, dir string, vars ...string) imageTags {
	t.Helper()
	ask := func(target string, form *regexp.Regexp) string {
		tag := imageTagRun(t, dir, "make",
			append([]string{"-s", "--no-print-directory", target}, vars...)...)
		if !form.MatchString(tag) {
			t.Fatalf("make %s printed %q, want the form %s", target, tag, form)
		}
		return tag
	}
	return imageTags{
		integration: ask("it-image", integrationTagForm),
		toolchain:   ask("toolchain-image", toolchainTagForm),
	}
}

// newImageTagTree writes a small git tree with the repository's own Makefile
// and pin file and one file for each kind of input. The go.mod names an old Go
// version, so the go command never looks for another toolchain.
func newImageTagTree(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range map[string]string{
		"Makefile":         readFile(t, filepath.Join(repoRoot, "Makefile")),
		toolPinFile:        readFile(t, filepath.Join(repoRoot, toolPinFile)),
		imageTagDockerfile: "FROM scratch\n",
		"go.mod":           imageTagGoMod,
		"go.sum":           "",
		gotestsumModFile:   "module example.com/tools\n\ngo 1.21\n",
		gotestsumSumFile:   "",
		"pkg/a.go":         "package pkg\n",
		"test/b_test.go":   "package test\n",
		"README.md":        "tree\n",
		".gitignore":       "*.ignored\n",
		".dockerignore":    "pkg/*.skipped\n",
	} {
		p := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatalf("create the directory of %s: %v", name, err)
		}
		writeFile(t, p, content, 0o644)
	}
	imageTagRun(t, dir, "git", "init", "-q")
	imageTagRun(t, dir, "git", "add", "-A")
	return dir
}

// TestImageTags_FollowTheContentTheyHash: a held image with the wanted tag is
// used without a build, so a tag that misses a changed input runs the tests on
// old source, and one that follows an unrelated file rebuilds for nothing.
func TestImageTags_FollowTheContentTheyHash(t *testing.T) {
	t.Parallel()
	for _, tool := range []string{"make", "git"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is not on PATH: %v", tool, err)
		}
	}

	t.Run("unchanged tree", func(t *testing.T) {
		t.Parallel()
		dir := newImageTagTree(t)
		if first, second := readImageTags(t, dir), readImageTags(t, dir); first != second {
			t.Fatalf("two runs on one tree gave %+v and %+v", first, second)
		}
	})

	add := func(name, content string) func(*testing.T, string) {
		return func(t *testing.T, dir string) {
			t.Helper()
			appendFile(t, filepath.Join(dir, filepath.FromSlash(name)), content)
		}
	}
	create := func(name string) func(*testing.T, string) {
		return func(t *testing.T, dir string) {
			t.Helper()
			writeFile(t, filepath.Join(dir, filepath.FromSlash(name)), "package pkg\n", 0o644)
		}
	}
	for _, tc := range []struct {
		name                   string
		change                 func(*testing.T, string)
		vars                   []string
		integration, toolchain bool // whether the tag must change
	}{
		{name: "changed pkg/a.go", change: add("pkg/a.go", "// more\n"), integration: true},
		{name: "changed test/b_test.go", change: add("test/b_test.go", "// more\n"), integration: true},
		{name: "deleted pkg/a.go", change: func(t *testing.T, dir string) {
			t.Helper()
			if err := os.Remove(filepath.Join(dir, "pkg", "a.go")); err != nil {
				t.Fatalf("delete pkg/a.go: %v", err)
			}
		}, integration: true},
		{name: "new untracked pkg/new.go", change: create("pkg/new.go"), integration: true},
		{name: "changed Dockerfile", change: add(imageTagDockerfile, "# more\n"), integration: true, toolchain: true},
		{name: "changed tool pins", change: add(toolPinFile, "# more\n"), integration: true, toolchain: true},
		{name: "changed go.mod", change: add("go.mod", "// more\n"), integration: true, toolchain: true},
		{name: "changed go.sum", change: add("go.sum", "example.com/m v1.0.0 h1:x\n"), integration: true, toolchain: true},
		{name: "given GO_IMAGE", vars: []string{"GO_IMAGE=example.com/go:other"}, integration: true, toolchain: true},
		{name: "changed gotestsum go.mod", change: add(gotestsumModFile, "// more\n"), integration: true, toolchain: true},
		{name: "changed gotestsum go.sum", change: add(gotestsumSumFile, "example.com/m v1.0.0 h1:x\n"), integration: true, toolchain: true},
		{name: "given APK_INDEX_SUM", vars: []string{"APK_INDEX_SUM=abc"}, integration: true},
		{name: "changed README.md", change: add("README.md", "more\n")},
		// Docker copies a file git ignores, but not one .dockerignore excludes.
		{name: "new git-ignored pkg/x.ignored", change: create("pkg/x.ignored"), integration: true},
		{name: "new docker-ignored pkg/x.skipped", change: create("pkg/x.skipped")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := newImageTagTree(t)
			before := readImageTags(t, dir)
			if tc.change != nil {
				tc.change(t, dir)
			}
			after := readImageTags(t, dir, tc.vars...)
			for _, c := range []struct {
				image, before, after string
				want                 bool
			}{
				{"integration", before.integration, after.integration, tc.integration},
				{"toolchain", before.toolchain, after.toolchain, tc.toolchain},
			} {
				switch changed := c.before != c.after; {
				case c.want && !changed:
					t.Errorf("the %s image keeps the tag %s: an image built before the change would be used", c.image, c.before)
				case !c.want && changed:
					t.Errorf("the %s image tag went from %s to %s, but the image does not depend on the change", c.image, c.before, c.after)
				}
			}
		})
	}
}

// TestImageTags_FailedListingFails: the hash of a partial listing is a valid
// looking tag that no source change moves. Only the targets that use the tag
// may stop.
func TestImageTags_FailedListingFails(t *testing.T) {
	t.Parallel()
	requireTools(t, "make", "git")
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, dir string)
	}{
		{"no repository", func(*testing.T, string) {}},
		{"missing input directory", func(t *testing.T, dir string) {
			t.Helper()
			imageTagRun(t, dir, "git", "init", "-q")
			if err := os.RemoveAll(filepath.Join(dir, "test")); err != nil {
				t.Fatalf("remove test: %v", err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := newImageTagTree(t)
			if err := os.RemoveAll(filepath.Join(dir, ".git")); err != nil {
				t.Fatalf("remove the fixture's repository: %v", err)
			}
			tc.change(t, dir)
			env := []string{"GIT_CEILING_DIRECTORIES=" + filepath.Dir(dir)}

			stdout, stderr, err := imageTagExec(t, dir, env, "make", "-s", "--no-print-directory", "it-image")
			if err == nil {
				t.Error("make it-image succeeded without a file listing")
			}
			if strings.Contains(stdout, "go-quicraft-ci-it:") {
				t.Errorf("make it-image printed the tag %q without a file listing", stdout)
			}
			if !strings.Contains(stderr, "the integration image tag needs git") {
				t.Errorf("make it-image does not say why it stopped:\n%s", stderr)
			}
			for _, target := range []string{"help", "toolchain-image"} {
				if _, stderr, err := imageTagExec(t, dir, env, "make", "-s", target); err != nil {
					t.Errorf("make %s, which does not use the tag: %v\n%s", target, err, stderr)
				}
			}
		})
	}
}
