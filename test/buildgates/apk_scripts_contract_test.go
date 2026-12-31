// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package buildgates

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

// stubbedScript runs one repository script with a stub command first on PATH.
type stubbedScript struct {
	shell, script string            // the interpreter and the script's name under scripts/
	name, stub    string            // the stubbed command and its body
	files         map[string]string // files the stub reads from $STUB_DIR
	env           []string          // added to PATH, STUB_DIR and TMPDIR, the whole environment
	args          []string
}

// stubbedResult is how a stubbedScript ended. dir is its $STUB_DIR and tmp
// its $TMPDIR.
type stubbedResult struct {
	stdout, stderr string
	code           int
	dir, tmp       string
}

func (s stubbedScript) run(t *testing.T) stubbedResult {
	t.Helper()
	bin := t.TempDir()
	r := stubbedResult{dir: t.TempDir(), tmp: t.TempDir()}
	writeFile(t, filepath.Join(bin, s.name), s.stub, 0o755)
	for name, body := range s.files {
		writeFile(t, filepath.Join(r.dir, name), body, 0o644)
	}
	script, err := filepath.Abs(filepath.Join(repoRoot, "scripts", s.script))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, s.shell, append([]string{script}, s.args...)...)
	cmd.Dir = r.dir
	cmd.WaitDelay = 5 * time.Second
	cmd.Env = append([]string{
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
		"STUB_DIR=" + r.dir, "TMPDIR=" + r.tmp,
	}, s.env...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err = cmd.Run()
	r.stdout, r.stderr = stdout.String(), stderr.String()
	if ctx.Err() != nil {
		t.Fatalf("%s did not end within a minute\n%s%s", s.script, r.stdout, r.stderr)
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		r.code = exit.ExitCode()
	} else if err != nil {
		t.Fatalf("run %s: %v", s.script, err)
	}
	return r
}

// lines returns the lines the stub wrote to a file of $STUB_DIR, none when it
// never wrote it.
func (r stubbedResult) lines(t *testing.T, name string) []string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(r.dir, name))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if len(b) == 0 {
		return nil
	}
	return strings.Split(strings.TrimSuffix(string(b), "\n"), "\n")
}

// TestAPKMirror runs scripts/apk-mirror.sh with a stub apk that records its
// arguments and the repositories file it is given. A mirror stands in for the
// public host while apk runs only, however apk ends.
func TestAPKMirror(t *testing.T) {
	const (
		stub = `#!/bin/sh
for a in "$@"; do printf '%s\n' "$a"; done > "$STUB_DIR/args"
cat "$STUB_DIR/repositories" > "$STUB_DIR/seen"
exit "${STUB_EXIT:-0}"
`
		public = "https://dl-cdn.alpinelinux.org/alpine/v3.20/main\n" +
			"http://dl-cdn.alpinelinux.org/alpine/v3.20/community\n" +
			"# local packages\nhttps://packages.example/alpine"
		mirrored = "http://mirror.example:3142/alpine/v3.20/main\n" +
			"http://mirror.example:3142/alpine/v3.20/community\n" +
			"# local packages\nhttps://packages.example/alpine"
	)
	args := []string{"add", "--no-cache", "two words", ""}
	for _, tc := range []struct {
		name string
		env  []string
		code int
		seen string // the repositories apk reads; "" when apk must not run
	}{
		{"mirror", []string{"APK_MIRROR=http://mirror.example:3142/alpine"}, 0, mirrored},
		{"mirror with a trailing slash", []string{"APK_MIRROR=http://mirror.example:3142/alpine/"}, 0, mirrored},
		{"apk fails", []string{"APK_MIRROR=http://mirror.example:3142/alpine/", "STUB_EXIT=1"}, 1, mirrored},
		{"not an http URL", []string{"APK_MIRROR=ftp://mirror.example/alpine"}, 2, ""},
		{"unset", nil, 0, public},
		{"empty secret", []string{"APK_MIRROR="}, 0, public},
		{"unset and apk fails", []string{"STUB_EXIT=3"}, 3, public},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The script runs in $STUB_DIR, so the relative path names the
			// copy the stub reads.
			r := stubbedScript{
				shell: "sh", script: "apk-mirror.sh", name: "apk", stub: stub,
				files: map[string]string{"repositories": public},
				env:   append([]string{"APK_REPOSITORIES=repositories"}, tc.env...),
				args:  args,
			}.run(t)
			if r.code != tc.code {
				t.Fatalf("exit %d, want %d\n%s", r.code, tc.code, r.stderr)
			}
			if got := readFile(t, filepath.Join(r.dir, "repositories")); got != public {
				t.Errorf("the repositories file was left as\n%s\nwant\n%s", got, public)
			}
			if left, err := os.ReadDir(r.tmp); err != nil || len(left) != 0 {
				t.Errorf("temporary files left behind: %v, %v", left, err)
			}
			if tc.seen == "" {
				if got := r.lines(t, "args"); got != nil {
					t.Errorf("apk ran with %q", got)
				}
				if !strings.Contains(r.stderr, "is not an http(s) URL") {
					t.Errorf("the refusal does not name its reason: %q", r.stderr)
				}
				return
			}
			if got := r.lines(t, "args"); !slices.Equal(got, args) {
				t.Errorf("apk got the arguments %q, want %q", got, args)
			}
			if got := strings.Join(r.lines(t, "seen"), "\n"); got != tc.seen {
				t.Errorf("apk read the repositories\n%s\nwant\n%s", got, tc.seen)
			}
		})
	}
}

// TestAPKIndexSumDockerfileAndFailures runs scripts/apk-index-sum.sh on a
// Dockerfile, with a stub docker that records the image of every run. Each
// external base image is read once, and one that cannot be named or read
// fails the script.
func TestAPKIndexSumDockerfileAndFailures(t *testing.T) {
	const stub = `#!/bin/sh
[ "$1" = run ] || exit 9
image=
for a in "$@"; do
	[ "$a" != -c ] || break
	image=$a
done
cat >/dev/null
printf '%s\n' "$image" >> "$STUB_DIR/images"
[ "$image" != "${STUB_FAIL:-}" ] || exit 7
cat "$STUB_DIR/index"
`
	index := "https://dl-cdn.alpinelinux.org/alpine/v3.20/main\n" + strings.Repeat("a", 64) + "\n"
	const dockerfile = `# FROM comment.example/image:1
ARG BASE="alpine:3.20"
ARG GO_VERSION=1.25 UNUSED
FROM --platform=linux/amd64 ${BASE} AS Base
ARG BASE=stage.example/image:1
FROM golang:$GO_VERSION-alpine as build
FROM scratch AS empty
FROM base AS again
FROM ${OTHER:-alpine:3.21} \
  AS other
FROM ${BASE}
COPY --from=build /out /out
`
	images := []string{"alpine:3.20", "golang:1.25-alpine", "alpine:3.21"}
	sum := regexp.MustCompile(`^[0-9a-f]{64}\n$`)
	for _, tc := range []struct {
		name, dockerfile, index string
		env                     []string
		code                    int
		images                  []string
		stdout                  *regexp.Regexp
		stderr                  string
	}{
		{name: "base images", dockerfile: dockerfile, index: index, images: images, stdout: sum},
		{name: "no image has apk", dockerfile: dockerfile, index: "none\n", images: images, stdout: regexp.MustCompile(`^none\n$`)},
		{
			name: "docker fails", dockerfile: dockerfile, index: index, env: []string{"STUB_FAIL=golang:1.25-alpine"},
			code: 1, images: images[:2], stdout: regexp.MustCompile(`^$`),
			stderr: "reading the Alpine package index of golang:1.25-alpine failed",
		},
		{
			name: "argument without a default", dockerfile: "ARG BASE\nFROM ${BASE}\n", index: index,
			code: 1, stdout: regexp.MustCompile(`^$`), stderr: "names $BASE, which has no global ARG default",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := stubbedScript{
				shell: "bash", script: "apk-index-sum.sh", name: "docker", stub: stub,
				files: map[string]string{"Dockerfile": tc.dockerfile, "index": tc.index},
				env:   tc.env, args: []string{"Dockerfile"},
			}.run(t)
			if r.code != tc.code {
				t.Fatalf("exit %d, want %d\n%s", r.code, tc.code, r.stderr)
			}
			if got := r.lines(t, "images"); !slices.Equal(got, tc.images) {
				t.Errorf("docker ran the images %q, want %q", got, tc.images)
			}
			if !tc.stdout.MatchString(r.stdout) {
				t.Errorf("printed %q, want a match of %s", r.stdout, tc.stdout)
			}
			if !strings.Contains(r.stderr, tc.stderr) {
				t.Errorf("stderr lacks %q:\n%s", tc.stderr, r.stderr)
			}
		})
	}
}
