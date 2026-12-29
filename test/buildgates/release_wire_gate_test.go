// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package buildgates

import (
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// TestReleaseWireGateFetchesItsBaseline pins that the wire version gate of
// make release and make release-candidate reads its baseline from the release
// remote, not only from the local tags: a --no-tags or single-branch clone
// must not skip the gate, and an unreachable remote is not an absent baseline.
func TestReleaseWireGateFetchesItsBaseline(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ target, version string }{
		{"release", "v0.9.5"},
		{"release-candidate", "v0.9.5-rc.1"},
	} {
		t.Run(tc.target, func(t *testing.T) {
			t.Parallel()
			for _, sc := range []struct {
				name, localTag string
				// pruneTags sets these git config keys to true in the fixture
				// clone. git adds refs/tags/*:refs/tags/* to a pruning fetch
				// only when no refspec is named on the command line (the
				// baseline fetches always name one, and also turn tag pruning
				// off), so the local-only tag must survive the gate; a
				// refspec-less fetch afterwards proves the config is live.
				pruneTags []string
			}{
				{"remote-only baseline is used", "", nil},
				// A local tag the remote never advertised must not become the
				// baseline, even when it sorts above every remote tag.
				{"higher local-only tag is ignored", "v0.9.9-rc.1", nil},
				{"fetch.pruneTags keeps local-only tags", "v0.9.9-rc.1", []string{"fetch.pruneTags", "fetch.prune"}},
				{"remote pruneTags keeps local-only tags", "v0.9.9-rc.1", []string{"remote." + fixtureRemote + ".pruneTags", "remote." + fixtureRemote + ".prune"}},
			} {
				t.Run(sc.name, func(t *testing.T) {
					t.Parallel()
					key, pub := newSigningKey(t)
					const maintainer = "release@example.invalid"
					f := newReleaseFixture(t, true)
					f.signWith(maintainer, key, true, true)
					signers := writeSigners(t, maintainer+" "+pub)

					const baseline = "v0.9.4-rc.1"
					f.git("-c", "tag.gpgsign=false", "tag", baseline)
					f.git("push", "-q", fixtureRemote, "refs/tags/"+baseline)
					f.git("tag", "-d", baseline)

					golden := filepath.Join(f.dir, "pkg/proto/testdata/wire_layout.golden")
					moved := regexp.MustCompile(`(?m)^sha256 .*$`).ReplaceAllString(readFile(t, golden), "sha256 "+strings.Repeat("0", 64))
					writeFile(t, golden, moved, 0o644)
					f.git("-c", "commit.gpgsign=false", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qam", "move the wire layout")
					if sc.localTag != "" {
						f.git("-c", "tag.gpgsign=false", "tag", sc.localTag)
					}
					for _, key := range sc.pruneTags {
						f.git("config", key, "true")
					}
					// release-preflight refuses a main the remote does not hold
					// before the gate runs (#1465).
					f.pushMain()
					pushed := f.remoteRefs()
					before := f.version()

					out, err := f.make(tc.target, "VERSION="+tc.version, "RELEASE_REMOTE="+fixtureRemote, "RELEASE_ALLOWED_SIGNERS="+signers)
					if err == nil {
						t.Fatalf("%s succeeded with the wire layout moved since %s on the remote:\n%s", tc.target, baseline, out)
					}
					if !strings.Contains(out, "WireVersion did not") || strings.Contains(out, "skipping the wire version gate") {
						t.Errorf("%s did not compare against the remote's %s:\n%s", tc.target, baseline, out)
					}
					if got := f.version(); got != before {
						t.Errorf("VERSION = %q after a refused release, want %q", got, before)
					}
					if refs := f.remoteRefs(); refs != pushed {
						t.Errorf("the remote changed after a refused release:\n%s\nwant:\n%s", refs, pushed)
					}
					if sc.localTag != "" {
						if got := strings.TrimSpace(f.git("tag", "-l", sc.localTag)); got != sc.localTag {
							t.Errorf("local-only tag %s was deleted by the baseline fetch (config %v)", sc.localTag, sc.pruneTags)
						}
					}
					if len(sc.pruneTags) > 0 {
						f.git("fetch", "--quiet", "--no-tags", fixtureRemote)
						if got := strings.TrimSpace(f.git("tag", "-l", sc.localTag)); got != "" {
							t.Errorf("config %v did not make a refspec-less fetch prune local-only tag %s; the case above proves nothing", sc.pruneTags, sc.localTag)
						}
					}
				})
			}
			t.Run("unreachable remote is refused", func(t *testing.T) {
				t.Parallel()
				key, pub := newSigningKey(t)
				const maintainer = "release@example.invalid"
				f := newReleaseFixture(t, true)
				f.signWith(maintainer, key, true, true)
				signers := writeSigners(t, maintainer+" "+pub)
				f.git("remote", "set-url", fixtureRemote, filepath.Join(t.TempDir(), "absent.git"))
				before := f.version()

				out, err := f.make(tc.target, "VERSION="+tc.version, "RELEASE_REMOTE="+fixtureRemote, "RELEASE_ALLOWED_SIGNERS="+signers)
				if err == nil {
					t.Fatalf("%s succeeded against an unreachable remote:\n%s", tc.target, out)
				}
				// release-preflight fetches main first (#1465), so it refuses
				// before the wire gate's own fetch.
				if !strings.Contains(out, "could not fetch main from "+fixtureRemote) || !strings.Contains(out, "Nothing has been written") {
					t.Errorf("%s was not refused by the fetch of the remote's main:\n%s", tc.target, out)
				}
				if got := f.version(); got != before {
					t.Errorf("VERSION = %q after a refused release, want %q", got, before)
				}
			})
			// With no non-alpha v* tag on the remote there is no baseline to
			// compare against. A tree that holds the wire layout golden has a
			// wire format to protect, so the gate refuses rather than skips.
			t.Run("no baseline with the golden is refused", func(t *testing.T) {
				t.Parallel()
				key, pub := newSigningKey(t)
				const maintainer = "release@example.invalid"
				f := newReleaseFixture(t, true)
				f.signWith(maintainer, key, true, true)
				signers := writeSigners(t, maintainer+" "+pub)
				f.pushMain()
				pushed := f.remoteRefs()
				before := f.version()

				out, err := f.make(tc.target, "VERSION="+tc.version, "RELEASE_REMOTE="+fixtureRemote, "RELEASE_ALLOWED_SIGNERS="+signers)
				if err == nil {
					t.Fatalf("%s succeeded with no wire version baseline on the remote:\n%s", tc.target, out)
				}
				if !strings.Contains(out, "ERROR: "+fixtureRemote+" advertises no non-alpha v* release tag") ||
					!strings.Contains(out, "pkg/proto/testdata/wire_layout.golden") ||
					strings.Contains(out, "skipping the wire version gate") {
					t.Errorf("%s was not refused by the missing wire version baseline:\n%s", tc.target, out)
				}
				if got := f.version(); got != before {
					t.Errorf("VERSION = %q after a refused release, want %q", got, before)
				}
				if refs := f.remoteRefs(); refs != pushed {
					t.Errorf("the remote changed after a refused release:\n%s\nwant:\n%s", refs, pushed)
				}
			})
			// A tree without the golden has no wire layout to compare, so the
			// gate is skipped.
			t.Run("no baseline without the golden is skipped", func(t *testing.T) {
				t.Parallel()
				key, pub := newSigningKey(t)
				const maintainer = "release@example.invalid"
				f := newReleaseFixture(t, true)
				f.signWith(maintainer, key, true, true)
				signers := writeSigners(t, maintainer+" "+pub)
				f.git("-c", "commit.gpgsign=false", "-c", "user.name=t", "-c", "user.email=t@t", "rm", "-q", "pkg/proto/testdata/wire_layout.golden")
				f.git("-c", "commit.gpgsign=false", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "drop the wire layout golden")
				f.pushMain()

				out, _ := f.make(tc.target, "VERSION="+tc.version, "RELEASE_REMOTE="+fixtureRemote, "RELEASE_ALLOWED_SIGNERS="+signers)
				if !strings.Contains(out, "skipping the wire version gate") || strings.Contains(out, "advertises no non-alpha v* release tag") {
					t.Errorf("%s did not skip the wire version gate without the golden:\n%s", tc.target, out)
				}
			})
			// A configured remote.<name>.fetch mapping still updates matching
			// local refs when a refspec is named on the command line, unless
			// the fetch passes --refmap=. A forced tag mapping must not
			// overwrite a local baseline tag that differs from the remote's.
			t.Run("forced tag mapping keeps a clashing local tag", func(t *testing.T) {
				t.Parallel()
				key, pub := newSigningKey(t)
				const maintainer = "release@example.invalid"
				f := newReleaseFixture(t, true)
				f.signWith(maintainer, key, true, true)
				signers := writeSigners(t, maintainer+" "+pub)

				const baseline = "v0.9.4"
				f.git("-c", "tag.gpgsign=false", "tag", baseline)
				f.git("push", "-q", fixtureRemote, "refs/tags/"+baseline)
				f.git("tag", "-d", baseline)
				f.git("-c", "commit.gpgsign=false", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "diverge")
				f.pushMain()
				pushed := f.remoteRefs()
				f.git("-c", "tag.gpgsign=false", "tag", baseline)
				local := strings.TrimSpace(f.git("rev-parse", "refs/tags/"+baseline))
				f.git("config", "--add", "remote."+fixtureRemote+".fetch", "+refs/tags/*:refs/tags/*")
				before := f.version()

				out, err := f.make(tc.target, "VERSION="+tc.version, "RELEASE_REMOTE="+fixtureRemote, "RELEASE_ALLOWED_SIGNERS="+signers)
				if err == nil {
					t.Fatalf("%s succeeded with a local %s that differs from the remote's:\n%s", tc.target, baseline, out)
				}
				if !strings.Contains(out, "could not fetch the wire version baseline tag "+baseline) {
					t.Errorf("%s was not refused by the clashing baseline tag:\n%s", tc.target, out)
				}
				if got := strings.TrimSpace(f.git("rev-parse", "refs/tags/"+baseline)); got != local {
					t.Errorf("local tag %s = %s after the gate, want %s: the configured forced mapping overwrote it", baseline, got, local)
				}
				if got := f.version(); got != before {
					t.Errorf("VERSION = %q after a refused release, want %q", got, before)
				}
				if refs := f.remoteRefs(); refs != pushed {
					t.Errorf("the remote changed after a refused release:\n%s\nwant:\n%s", refs, pushed)
				}
			})
		})
	}
}

// pushWireBaseline tags the fixture's HEAD as a non-alpha release, pushes
// the tag to the fixture remote and deletes it locally, so the wire version
// gate has a baseline (the unchanged golden) and a test that drives a
// release past the gate does not trip its no-baseline refusal.
func (f *releaseFixture) pushWireBaseline(tag string) {
	f.t.Helper()
	f.git("-c", "tag.gpgsign=false", "tag", tag)
	f.git("push", "-q", fixtureRemote, "refs/tags/"+tag)
	f.git("tag", "-d", tag)
}

// TestReleaseChecksMainBeforeAnyGate pins the order of make release and make
// release-candidate (#1465): the version form, the branch, a clean tree and a
// local main equal to the release remote's main are checked before any gate
// runs a script from the checkout. The fixture's gate scripts write a marker
// file when they run, so a refused release must leave no marker. When the
// checks pass, the gate scripts run in a detached temporary worktree of the
// checked commit, not in the checkout, and the worktree is gone afterwards.
func TestReleaseChecksMainBeforeAnyGate(t *testing.T) {
	t.Parallel()
	const maintainer = "release@example.invalid"
	key, pub := newSigningKey(t)

	for _, tc := range []struct{ target, version, heading string }{
		{"release", "v0.9.5", "\n## [0.9.5] - 2026-01-02\n\n- fixture stable\n"},
		{"release-candidate", "v0.9.5-rc.2", "\n## [0.9.5-rc.2] - 2026-01-02\n\n- fixture rc\n"},
	} {
		for _, sc := range []struct {
			name string
			want string // "" when the checks pass and the gate must run
			prep func(f *releaseFixture)
		}{
			{"dirty tree", "working tree not clean", func(f *releaseFixture) {
				f.pushMain()
				// An uncommitted edit to a gate script: it must never run.
				appendFile(f.t, filepath.Join(f.dir, "scripts/check-wire-version.sh"), "echo edited >> \"$marker\"\n")
			}},
			{"main the remote does not hold", "is not " + fixtureRemote + "'s main", func(f *releaseFixture) {
				f.pushMain()
				appendFile(f.t, filepath.Join(f.dir, "scripts/check-wire-version.sh"), "echo local >> \"$marker\"\n")
				f.git("add", ".")
				f.git("commit", "-qm", "a gate script change that never landed")
			}},
			{"checked main runs the gate in a worktree", "", func(f *releaseFixture) {
				f.pushMain()
			}},
		} {
			t.Run(tc.target+"/"+sc.name, func(t *testing.T) {
				t.Parallel()
				f := newReleaseFixture(t, true)
				f.signWith(maintainer, key, true, true)
				signers := writeSigners(t, maintainer+" "+pub)
				marker := filepath.Join(t.TempDir(), "marker")
				gate := func(name string, rc int) string {
					return "#!/usr/bin/env bash\nmarker=" + strconv.Quote(marker) + "\n" +
						"printf '%s %s %s\\n' " + name + " \"$(pwd -P)\" \"$(git rev-parse HEAD)\" >> \"$marker\"\n" +
						"test \"$#\" -gt 0 || exit 1\n" +
						"[ " + strconv.Itoa(rc) + " -eq 0 ] || exit " + strconv.Itoa(rc) + "\n"
				}
				writeFile(t, filepath.Join(f.dir, "scripts/check-wire-version.sh"), gate("wire", 0), 0o755)
				writeFile(t, filepath.Join(f.dir, "scripts/check-disk-format.sh"), gate("disk", 1), 0o755)
				writeFile(t, filepath.Join(f.dir, "test/upgrade/previous-candidate.sh"), gate("upgrade", 1), 0o755)
				appendFile(t, filepath.Join(f.dir, "CHANGELOG.md"), tc.heading)
				f.git("add", ".")
				f.git("commit", "-qm", "gate scripts that leave a marker")
				f.pushWireBaseline("v0.9.4")
				sc.prep(f)
				pushed := f.remoteRefs()
				before := f.version()
				main := strings.TrimSpace(f.git("rev-parse", "refs/heads/main"))

				out, err := f.make(tc.target, "VERSION="+tc.version, "RELEASE_REMOTE="+fixtureRemote, "RELEASE_ALLOWED_SIGNERS="+signers)
				if err == nil {
					t.Fatalf("%s SUCCEEDED; every case here must be refused:\n%s", tc.target, out)
				}
				ran, rerr := os.ReadFile(marker)
				if sc.want != "" {
					if !strings.Contains(out, sc.want) || !strings.Contains(out, "Nothing has been written") {
						t.Errorf("%s was not refused by the check (want %q):\n%s", tc.target, sc.want, out)
					}
					if rerr == nil {
						t.Errorf("%s ran a gate script before refusing:\n%s\noutput:\n%s", tc.target, ran, out)
					}
				} else {
					if rerr != nil {
						t.Fatalf("%s did not run the gate scripts: %v\n%s", tc.target, rerr, out)
					}
					lines := strings.Split(strings.TrimSpace(string(ran)), "\n")
					if len(lines) != 2 || !strings.HasPrefix(lines[0], "wire ") || !strings.HasPrefix(lines[1], "disk ") {
						t.Errorf("gate scripts ran as %q, want the wire gate then the disk gate", lines)
					}
					dir, err := filepath.EvalSymlinks(f.dir)
					if err != nil {
						t.Fatal(err)
					}
					for _, l := range lines {
						fields := strings.Fields(l)
						if len(fields) != 3 || fields[1] == dir || fields[2] != main {
							t.Errorf("gate script ran as %q, want it in a worktree other than %s, at main %s", l, dir, main)
						}
						if len(fields) == 3 {
							if _, err := os.Stat(fields[1]); !errors.Is(err, fs.ErrNotExist) {
								t.Errorf("the gate's worktree %s is still there after the release stopped (%v)", fields[1], err)
							}
						}
					}
					if wt := strings.Count(f.git("worktree", "list", "--porcelain"), "worktree "); wt != 1 {
						t.Errorf("git lists %d worktrees after the release stopped, want the checkout alone", wt)
					}
				}
				if got := f.version(); got != before {
					t.Errorf("VERSION = %q after a refused release, want %q", got, before)
				}
				if refs := f.remoteRefs(); refs != pushed {
					t.Errorf("the remote changed after a refused release:\n%s\nwant:\n%s", refs, pushed)
				}
			})
		}
	}
}

// TestReleaseWireGateFailureStopsTheRelease pins that a failed wire gate stops
// make release and make release-candidate even when the disk gate, which runs
// after it, passes (#1505). The fixture carries the disk gate and every disk
// fixture, unchanged since the baseline, and is otherwise releasable: the
// remote holds main and the CHANGELOG names the version. Only the moved wire
// layout stands between it and a published tag.
func TestReleaseWireGateFailureStopsTheRelease(t *testing.T) {
	t.Parallel()
	const maintainer = "release@example.invalid"
	key, pub := newSigningKey(t)

	list := exec.CommandContext(t.Context(), "bash", diskGateScript, "--list")
	list.Dir = repoRoot
	listed, err := list.Output()
	if err != nil {
		t.Fatalf("%s --list: %v", diskGateScript, err)
	}
	carried := append([]string{diskGateScript}, strings.Fields(string(listed))...)

	for _, tc := range []struct{ target, version, heading string }{
		{"release", "v0.9.5", "\n## [0.9.5] - 2026-01-02\n\n- fixture stable\n"},
		{"release-candidate", "v0.9.5-rc.2", "\n## [0.9.5-rc.2] - 2026-01-02\n\n- fixture rc\n"},
	} {
		t.Run(tc.target, func(t *testing.T) {
			t.Parallel()
			f := newReleaseFixture(t, true)
			f.signWith(maintainer, key, true, true)
			signers := writeSigners(t, maintainer+" "+pub)
			for _, name := range carried {
				p := filepath.Join(f.dir, name)
				if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
					t.Fatalf("mkdir %s: %v", name, err)
				}
				writeFile(t, p, readFile(t, filepath.Join(repoRoot, name)), 0o644)
			}
			f.git("add", ".")
			f.git("commit", "-qm", "carry the disk gate and its fixtures")
			f.pushWireBaseline("v0.9.4")

			golden := filepath.Join(f.dir, "pkg/proto/testdata/wire_layout.golden")
			moved := regexp.MustCompile(`(?m)^sha256 .*$`).ReplaceAllString(readFile(t, golden), "sha256 "+strings.Repeat("0", 64))
			writeFile(t, golden, moved, 0o644)
			appendFile(t, filepath.Join(f.dir, "CHANGELOG.md"), tc.heading)
			f.git("add", ".")
			f.git("commit", "-qm", "move the wire layout without a version bump")
			f.git("push", "-q", fixtureRemote, "refs/heads/main:refs/heads/main")
			pushed := f.remoteRefs()
			before := f.version()

			out, err := f.make(tc.target, "VERSION="+tc.version, "RELEASE_REMOTE="+fixtureRemote, "RELEASE_ALLOWED_SIGNERS="+signers)
			if err == nil {
				t.Fatalf("%s SUCCEEDED with the wire layout moved and the disk layouts unchanged:\n%s\nremote:\n%s", tc.target, out, f.remoteRefs())
			}
			if !strings.Contains(out, "WireVersion did not") {
				t.Errorf("%s failed, but not at the wire gate:\n%s", tc.target, out)
			}
			if strings.Contains(out, "check-disk-format:") {
				t.Errorf("%s ran the disk gate after the wire gate failed:\n%s", tc.target, out)
			}
			if got := f.version(); got != before {
				t.Errorf("VERSION = %q after a refused release, want %q", got, before)
			}
			if refs := f.remoteRefs(); refs != pushed {
				t.Errorf("the remote changed after a refused release:\n%s\nwant:\n%s", refs, pushed)
			}
		})
	}
}
