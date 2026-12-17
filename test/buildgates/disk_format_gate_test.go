// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package buildgates

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// diskGateScript is the release gate for the persisted disk layouts.
const diskGateScript = "scripts/check-disk-format.sh"

// diskGateHelper lists the compatibility tests the disk gate runs.
const diskGateHelper = "scripts/disk-compat-tests.go"

// diskGateCodec is the fixture package's production reader: Decode accepts
// bytes that start with "old" or "new".
const diskGateCodec = `package proto

import (
	"errors"
	"strings"
)

func Decode(b []byte) (string, error) {
	if s := string(b); strings.HasPrefix(s, "old") || strings.HasPrefix(s, "new") {
		return s, nil
	}
	return "", errors.New("unknown layout")
}
`

// Compatibility tests of the kept bytes, as the gate cases write them.
const (
	// readsKept feeds the kept bytes through Decode and checks the result.
	readsKept = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if got != "old bytes\x00\x01" {
		t.Fatalf("decoded %q", got)
	}
}
`
	// rejectsOldCodec is a production reader that no longer accepts the
	// kept bytes.
	rejectsOldCodec = `package proto

import (
	"errors"
	"strings"
)

func Decode(b []byte) (string, error) {
	if s := string(b); strings.HasPrefix(s, "new") {
		return s, nil
	}
	return "", errors.New("unknown layout")
}
`
	// commentOnly names the kept file in a comment only.
	commentOnly = "package proto\n\n// reads testdata/golden/entry." + diskGateBaseline + ".bin\n"
	// skipsKept names the kept file and Decode but skips.
	skipsKept = `package proto

import "testing"

func TestDecodesPrevious(t *testing.T) {
	t.Skip("later")
	_, _ = Decode([]byte("testdata/golden/entry.` + diskGateBaseline + `.bin"))
}
`
	// readsKeptNoDecode reads the kept file but never calls the package.
	readsKeptNoDecode = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	if _, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin"); err != nil {
		t.Fatal(err)
	}
}
`
)

// diskGateBaseline is the tag every disk gate fixture repository is cut at.
const diskGateBaseline = "v1.0.0-rc.2"

// diskGateFixture is the fixture the gate cases change; diskGateKept is where
// the gate's naming rule keeps its bytes at diskGateBaseline.
const (
	diskGateFixture = "pkg/proto/testdata/golden/entry.bin"
	diskGateKept    = "pkg/proto/testdata/golden/entry." + diskGateBaseline + ".bin"
)

// diskGateRepo is a throwaway git repository holding a copy of the disk gate
// script, one fixture committed and tagged at diskGateBaseline, and a HEAD
// commit on top.
type diskGateRepo struct {
	t   *testing.T
	dir string
}

func newDiskGateRepo(t *testing.T) *diskGateRepo {
	t.Helper()
	r := &diskGateRepo{t: t, dir: t.TempDir()}
	r.write(diskGateScript, readFile(t, filepath.Join(repoRoot, diskGateScript)))
	r.write(diskGateHelper, readFile(t, filepath.Join(repoRoot, diskGateHelper)))
	r.write("go.mod", "module example.invalid/diskgate\n\ngo 1.22\n")
	r.write(diskGateFixture, "old bytes\x00\x01")
	r.write("pkg/proto/codec.go", diskGateCodec)
	r.git("init", "-q", "-b", "main", ".")
	r.commit("baseline")
	r.git("-c", "tag.gpgsign=false", "tag", diskGateBaseline)
	return r
}

func (r *diskGateRepo) write(rel, content string) {
	r.t.Helper()
	p := filepath.Join(r.dir, rel)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		r.t.Fatalf("mkdir %s: %v", rel, err)
	}
	writeFile(r.t, p, content, 0o644)
}

func (r *diskGateRepo) git(args ...string) string {
	r.t.Helper()
	cmd := exec.CommandContext(r.t.Context(), "git", args...)
	cmd.Dir = r.dir
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		r.t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return string(out)
}

func (r *diskGateRepo) commit(msg string) {
	r.t.Helper()
	r.git("add", "-A")
	r.git("-c", "commit.gpgsign=false", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", msg)
}

// gate runs the disk gate against diskGateBaseline for the release version.
func (r *diskGateRepo) gate(version string) (string, error) {
	r.t.Helper()
	cmd := exec.CommandContext(r.t.Context(), "bash", diskGateScript, diskGateBaseline, version)
	cmd.Dir = r.dir
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// change rewrites the fixture; keep stores its old bytes under the kept name;
// a non-empty test is written as a _test.go file of the owning package.
func (r *diskGateRepo) change(keep bool, test string) {
	r.t.Helper()
	r.write(diskGateFixture, "new bytes\x00\x02")
	if keep {
		r.write(diskGateKept, "old bytes\x00\x01")
	}
	if test != "" {
		r.write("pkg/proto/golden_previous_test.go", test)
	}
	r.commit("change the entry layout")
}

func TestDiskFormatGate_FailsOnUnreadableChange(t *testing.T) {
	const version = "1.0.0-rc.3"
	for _, tc := range []struct {
		name     string
		change   bool
		keep     bool
		test     string
		codec    string
		wantPass bool
	}{
		{"unchanged tree passes", false, false, "", "", true},
		{"changed fixture without a kept copy fails", true, false, "", "", false},
		{"kept copy read by no test fails", true, true, "", "", false},
		{"kept copy decoded and checked by a test passes", true, true, readsKept, "", true},
		{"kept copy named only in a comment fails", true, true, commentOnly, "", false},
		{"kept copy read without the package's reader fails", true, true, readsKeptNoDecode, "", false},
		{"skipped compatibility test fails", true, true, skipsKept, "", false},
		{"reader that rejects the kept copy fails", true, true, readsKept, rejectsOldCodec, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newDiskGateRepo(t)
			if tc.codec != "" {
				r.write("pkg/proto/codec.go", tc.codec)
			}
			if tc.change {
				r.change(tc.keep, tc.test)
			} else {
				r.commit("no layout change")
			}
			out, err := r.gate(version)
			if tc.wantPass && err != nil {
				t.Fatalf("gate failed, want pass: %v\n%s", err, out)
			}
			if !tc.wantPass && err == nil {
				t.Fatalf("gate passed, want failure:\n%s", out)
			}
			if !tc.wantPass && !strings.Contains(out, diskGateFixture) {
				t.Errorf("failure does not name %s:\n%s", diskGateFixture, out)
			}
		})
	}

	t.Run("kept copy with other bytes fails", func(t *testing.T) {
		r := newDiskGateRepo(t)
		r.write(diskGateFixture, "new bytes\x00\x02")
		r.write(diskGateKept, "not the old bytes")
		r.write("pkg/proto/golden_previous_test.go", readsKept)
		r.commit("change the entry layout")
		if out, err := r.gate(version); err == nil {
			t.Fatalf("gate passed with a kept copy that is not the tag's bytes:\n%s", out)
		}
	})

	t.Run("removed fixture without a kept copy fails", func(t *testing.T) {
		r := newDiskGateRepo(t)
		r.git("rm", "-q", diskGateFixture)
		r.commit("drop the entry fixture")
		if out, err := r.gate(version); err == nil {
			t.Fatalf("gate passed with a removed fixture:\n%s", out)
		}
	})

	t.Run("missing tag is refused", func(t *testing.T) {
		r := newDiskGateRepo(t)
		r.git("tag", "-d", diskGateBaseline)
		if out, err := r.gate(version); err == nil {
			t.Fatalf("gate passed without its baseline tag:\n%s", out)
		}
	})
}

func TestDiskFormatGate_FrozenFromV1(t *testing.T) {
	for _, tc := range []struct {
		version  string
		wantPass bool
	}{
		{"1.0.0", false},
		{"v1.0.0", false},
		{"1.1.0", false},
		{"1.0.1-rc.1", false},
		{"2.0.0-rc.1", false},
		{"1.0.0-rc.3", true},
		{"0.9.5", true},
	} {
		t.Run(tc.version, func(t *testing.T) {
			r := newDiskGateRepo(t)
			r.change(true, readsKept)
			out, err := r.gate(tc.version)
			if tc.wantPass && err != nil {
				t.Fatalf("gate failed for %s with the old bytes kept and read: %v\n%s", tc.version, err, out)
			}
			if !tc.wantPass && err == nil {
				t.Fatalf("gate passed a changed disk layout for frozen version %s:\n%s", tc.version, out)
			}
		})
	}

	t.Run("unchanged tree passes when frozen", func(t *testing.T) {
		r := newDiskGateRepo(t)
		r.commit("no layout change")
		if out, err := r.gate("1.0.0"); err != nil {
			t.Fatalf("gate failed on an unchanged tree: %v\n%s", err, out)
		}
	})

	t.Run("version defaults to VERSION", func(t *testing.T) {
		r := newDiskGateRepo(t)
		r.write("VERSION", "1.0.0\n")
		r.change(true, readsKept)
		cmd := exec.CommandContext(t.Context(), "bash", diskGateScript, diskGateBaseline)
		cmd.Dir = r.dir
		if out, err := cmd.CombinedOutput(); err == nil {
			t.Fatalf("gate passed a changed layout with VERSION 1.0.0:\n%s", out)
		}
	})
}

// wireOnlyFixtures are the pinned layouts only the wire gate guards: they are
// never persisted.
var wireOnlyFixtures = []string{
	"pkg/proto/testdata/golden/message.bin",
	"pkg/proto/testdata/golden/messagebatch.bin",
	"pkg/proto/testdata/golden/snapshotchunk.bin",
}

const wireOnlyFixtureDir = "pkg/internal/transport/testdata/golden/"

// TestDiskFormatGate_ListMatchesPinnedLayouts pins that the gate's fixture
// list is exactly the non-wire rows of the pinned layouts table, and that
// every listed fixture exists.
func TestDiskFormatGate_ListMatchesPinnedLayouts(t *testing.T) {
	doc := readFile(t, filepath.Join(repoRoot, "docs/compatibility/engineering.md"))
	_, section, ok := strings.Cut(doc, "## Pinned layouts and their golden fixtures")
	if !ok {
		t.Fatal("engineering.md has no pinned layouts table")
	}
	if end := strings.Index(section, "\n#"); end >= 0 {
		section = section[:end]
	}
	var want []string
	for _, m := range regexp.MustCompile("(?m)^\\|.*\\| `([^`]+\\.bin)` \\|$").FindAllStringSubmatch(section, -1) {
		if slices.Contains(wireOnlyFixtures, m[1]) || strings.HasPrefix(m[1], wireOnlyFixtureDir) {
			continue
		}
		want = append(want, m[1])
	}
	if len(want) == 0 {
		t.Fatal("no disk fixtures parsed from engineering.md")
	}

	cmd := exec.CommandContext(t.Context(), "bash", diskGateScript, "--list")
	cmd.Dir = repoRoot
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s --list: %v", diskGateScript, err)
	}
	got := strings.Fields(string(out))
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("%s lists:\n%s\nengineering.md's non-wire rows are:\n%s", diskGateScript, strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	for _, f := range got {
		if _, err := os.Stat(filepath.Join(repoRoot, f)); err != nil {
			t.Errorf("listed fixture %s: %v", f, err)
		}
	}
}

// TestDiskFormatGate_ReleaseWireGateRunsIt pins that release-wire-gate runs
// the disk gate right after the wire gate, against the same baseline tag.
func TestDiskFormatGate_ReleaseWireGateRunsIt(t *testing.T) {
	mk := readFile(t, filepath.Join(repoRoot, "Makefile"))
	_, body, ok := strings.Cut(mk, "\nrelease-wire-gate = ")
	if !ok {
		t.Fatal("Makefile defines no release-wire-gate")
	}
	if end := strings.Index(body, "\n\n"); end >= 0 {
		body = body[:end]
	}
	wire := regexp.MustCompile(`bash scripts/check-wire-version\.sh "\$\$tag"`).FindStringIndex(body)
	disk := regexp.MustCompile(`bash scripts/check-disk-format\.sh "\$\$tag"`).FindStringIndex(body)
	if wire == nil {
		t.Fatal("release-wire-gate does not run check-wire-version.sh against $$tag")
	}
	if disk == nil {
		t.Fatal("release-wire-gate does not run check-disk-format.sh against $$tag, the wire gate's baseline")
	}
	if disk[0] < wire[1] {
		t.Error("release-wire-gate runs the disk gate before the wire gate")
	}
}

// TestFormatVersioningDocsAgree pins that the architecture page and the
// upgrade guide follow the one format versioning rule (#1505): neither pins
// the wire version until v1.0.0 or the first stable release, and the upgrade
// procedure keeps the data directories across a v1.0.0-rc.2 or later upgrade
// from the release before it, citing the rule.
func TestFormatVersioningDocsAgree(t *testing.T) {
	for _, tc := range []struct{ doc, stale string }{
		{"docs/compatibility/architecture.md", "every format version stays at its current value"},
		{"docs/compatibility/architecture.md", "The pinning rule above ends when v1 ships"},
	} {
		if strings.Contains(readFile(t, filepath.Join(repoRoot, tc.doc)), tc.stale) {
			t.Errorf("%s still says %q, against the format versioning rule", tc.doc, tc.stale)
		}
	}

	arch := readFile(t, filepath.Join(repoRoot, "docs/compatibility/architecture.md"))
	_, rule, ok := strings.Cut(arch, "\n## Format versioning\n")
	if !ok {
		t.Fatal("architecture.md has no Format versioning section")
	}
	rule, _, _ = strings.Cut(rule, "\n## ")
	for _, want := range []string{"since v1.0.0-rc.1", "From v1.0.0-rc.2 on, the next candidate reads what the last one wrote", "keeps every node's data directories"} {
		if !strings.Contains(rule, want) {
			t.Errorf("the format versioning rule does not say %q", want)
		}
	}

	user := readFile(t, filepath.Join(repoRoot, "docs/compatibility/user.md"))
	_, steps, ok := strings.Cut(user, "Every upgrade is a whole-cluster cold upgrade:")
	if !ok {
		t.Fatal("user.md has no upgrade procedure")
	}
	steps, _, _ = strings.Cut(steps, "\n6. ")
	_, keep, ok := strings.Cut(steps, "\n4. ")
	if !ok {
		t.Fatal("user.md's upgrade procedure has no step 4")
	}
	keep, _, _ = strings.Cut(keep, "\n5. ")
	for _, want := range []string{"Keep the data directories", "v1.0.0-rc.2", "architecture.md#format-versioning"} {
		if !strings.Contains(keep, want) {
			t.Errorf("user.md step 4 does not say %q:\n%s", want, keep)
		}
	}
}
