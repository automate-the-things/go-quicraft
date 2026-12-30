// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package buildgates

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// commitGateScripts commits gate scripts that succeed, after running disk
// (in the disk format gate) and selector (in the upgrade gate's selector) as
// extra script text with $checkout set to the fixture, adds heading to
// CHANGELOG.md, and publishes the wire baseline v0.9.4 and main. The selector
// prints no base line, so the upgrade gate records the commit without
// building anything.
func (f *releaseFixture) commitGateScripts(heading, disk, selector string) {
	f.t.Helper()
	script := func(extra string) string {
		return "#!/usr/bin/env bash\ncheckout=" + strconv.Quote(f.dir) + "\n" + extra + "exit 0\n"
	}
	writeFile(f.t, filepath.Join(f.dir, "scripts/check-wire-version.sh"), script(""), 0o755)
	writeFile(f.t, filepath.Join(f.dir, "scripts/check-disk-format.sh"), script(disk), 0o755)
	writeFile(f.t, filepath.Join(f.dir, "test/upgrade/previous-candidate.sh"), script(selector), 0o755)
	appendFile(f.t, filepath.Join(f.dir, "CHANGELOG.md"), heading)
	f.git("add", ".")
	f.git("-c", "commit.gpgsign=false", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "gate scripts that succeed")
	f.gated = true
	f.pushWireBaseline("v0.9.4")
	f.pushMain()
}

// TestReleaseUsesOneCheckedCommit pins that make release and make
// release-candidate publish on top of the one main commit release-preflight
// recorded (#1465). The fixture's gate scripts succeed, and while one of them
// runs, main moves (locally and on the release remote, so the remote check
// alone cannot see it) or the record disappears. Each case must stop the
// release before VERSION is written, before any commit or tag. The control
// case changes nothing and must publish, so a refusal means something.
func TestReleaseUsesOneCheckedCommit(t *testing.T) {
	t.Parallel()
	const maintainer = "release@example.invalid"
	key, pub := newSigningKey(t)

	// advance commits on the checkout's main and lands it on the remote, as
	// a merge landing while the gates run would.
	const advance = "git -C \"$checkout\" -c commit.gpgsign=false -c user.name=t -c user.email=t@t commit -q --allow-empty -m 'landed while the gates ran' || exit 1\n" +
		"git -C \"$checkout\" push -q " + fixtureRemote + " refs/heads/main:refs/heads/main || exit 1\n"
	const dropRecord = "rm -f \"$checkout/.git/quicraft-release-validated\" || exit 1\n"

	for _, tc := range []struct{ target, version, heading string }{
		{"release", "v0.9.5", "\n## [0.9.5] - 2026-01-02\n\n- fixture stable\n"},
		{"release-candidate", "v0.9.5-rc.2", "\n## [0.9.5-rc.2] - 2026-01-02\n\n- fixture rc\n"},
	} {
		for _, sc := range []struct {
			name     string
			want     string // "" when the release must publish
			disk     string // extra script text run by the disk format gate
			selector string // extra script text run by the upgrade gate's selector
			rcOnly   bool
		}{
			{name: "nothing changes"},
			{name: "main advances during the disk gate", want: "release-preflight checked", disk: advance},
			{name: "the record disappears during the disk gate", want: "none recorded", disk: dropRecord},
			{name: "main advances during the upgrade gate", want: "main changed while the upgrade gate", selector: advance, rcOnly: true},
			{name: "the record disappears during the upgrade gate", want: "release-preflight checked and the release gates ran on (none recorded)", selector: dropRecord, rcOnly: true},
		} {
			if sc.rcOnly && tc.target != "release-candidate" {
				continue
			}
			t.Run(tc.target+"/"+sc.name, func(t *testing.T) {
				t.Parallel()
				f := newReleaseFixture(t, true)
				f.signWith(maintainer, key, true, true)
				signers := writeSigners(t, maintainer+" "+pub)
				f.commitGateScripts(tc.heading, sc.disk, sc.selector)
				before := f.version()

				out, err := f.make(tc.target, "VERSION="+tc.version, "RELEASE_REMOTE="+fixtureRemote, "RELEASE_ALLOWED_SIGNERS="+signers)
				// A release that ends, published or refused, leaves no lock.
				if _, serr := os.Stat(filepath.Join(f.dir, ".git", releaseLock)); !os.IsNotExist(serr) {
					t.Errorf("%s left the release lock behind (%v):\n%s", tc.target, serr, out)
				}
				if sc.want == "" {
					if err != nil {
						t.Fatalf("%s failed with nothing changed while the gates ran:\n%s", tc.target, out)
					}
					if !strings.Contains(f.remoteRefs(), "refs/tags/"+tc.version) {
						t.Fatalf("%s succeeded but the remote has no tag %s:\n%s", tc.target, tc.version, out)
					}
					return
				}
				if err == nil {
					t.Fatalf("%s SUCCEEDED although %s:\n%s", tc.target, sc.name, out)
				}
				if !strings.Contains(out, sc.want) || !strings.Contains(out, "Nothing has been written") {
					t.Errorf("%s was not refused for the one-commit rule (want %q):\n%s", tc.target, sc.want, out)
				}
				if got := f.version(); got != before {
					t.Errorf("VERSION = %q after a refused release, want %q", got, before)
				}
				if tags := strings.TrimSpace(f.git("tag", "-l", tc.version)); tags != "" {
					t.Errorf("a refused release made the local tag %s", tags)
				}
				if refs := f.remoteRefs(); strings.Contains(refs, "refs/tags/"+tc.version) {
					t.Errorf("a refused release published %s:\n%s", tc.version, refs)
				}
				if subject := strings.TrimSpace(f.git("log", "-1", "--format=%s", "refs/heads/main")); strings.HasPrefix(subject, "chore(release)") {
					t.Errorf("a refused release committed on main: %q", subject)
				}
			})
		}
	}
}

// TestReleaseAlphaRefuses pins that no alpha is cut by hand: release-alpha
// refuses every version, names the workflow that makes the alpha releases, and
// writes nothing to the checkout or the remote.
func TestReleaseAlphaRefuses(t *testing.T) {
	const maintainer = "release@example.invalid"
	key, pub := newSigningKey(t)
	f := newReleaseFixture(t, true)
	f.signWith(maintainer, key, true, true)
	signers := writeSigners(t, maintainer+" "+pub)
	f.commitGateScripts("\n## [0.9.5-alpha] - 2026-01-02\n\n- fixture alpha\n", "", "")
	refs, head := f.remoteRefs(), f.git("rev-parse", "HEAD")

	for _, version := range []string{"", "VERSION=v0.9.5-alpha", "VERSION=v0.9.5"} {
		args := []string{"RELEASE_REMOTE=" + fixtureRemote, "RELEASE_ALLOWED_SIGNERS=" + signers}
		if version != "" {
			args = append(args, version)
		}
		out, err := f.make("release-alpha", args...)
		if err == nil || !strings.Contains(out, "release-on-push.yml") {
			t.Errorf("release-alpha %s: got %v, want a refusal that names release-on-push.yml:\n%s", version, err, out)
		}
	}
	if got := f.remoteRefs(); got != refs {
		t.Errorf("a refused release-alpha changed the remote:\n%s\nbefore:\n%s", got, refs)
	}
	if got := f.git("rev-parse", "HEAD"); got != head {
		t.Errorf("a refused release-alpha moved HEAD from %s to %s", head, got)
	}
	if got := f.git("tag", "-l"); strings.Contains(got, "v0.9.5") {
		t.Errorf("a refused release-alpha made a tag:\n%s", got)
	}
}

// TestReleaseIgnoresAnInheritedUpgradeGate pins that release, which runs no
// upgrade gate, clears a REL_UPGRADE_GATE it inherits from the environment:
// with REL_UPGRADE_GATE=1 set, it still publishes to the fixture remote and
// does not ask for the upgrade gate's record of a tested commit.
func TestReleaseIgnoresAnInheritedUpgradeGate(t *testing.T) {
	t.Parallel()
	const maintainer = "release@example.invalid"
	const version = "v0.9.5"
	key, pub := newSigningKey(t)
	f := newReleaseFixture(t, true)
	f.signWith(maintainer, key, true, true)
	signers := writeSigners(t, maintainer+" "+pub)
	f.commitGateScripts("\n## [0.9.5] - 2026-01-02\n\n- fixture stable\n", "", "")
	out, err := f.makeEnv([]string{"REL_UPGRADE_GATE=1"}, "release",
		"VERSION="+version, "RELEASE_REMOTE="+fixtureRemote, "RELEASE_ALLOWED_SIGNERS="+signers)
	if err != nil {
		t.Fatalf("release failed with REL_UPGRADE_GATE=1 in the environment:\n%s", out)
	}
	if !strings.Contains(f.remoteRefs(), "refs/tags/"+version) {
		t.Fatalf("release succeeded but the remote has no tag %s:\n%s", version, out)
	}
}

// TestReleasePreflightRemovesTheOldRecordFirst pins that release-preflight
// removes the record of an earlier run before any check, in release and
// release-candidate: a release refused by release-entry-checks (a VERSION of
// the wrong form, a missing allowed-signers file) or for a dirty tree leaves
// no record behind, so no later run reads it.
func TestReleasePreflightRemovesTheOldRecordFirst(t *testing.T) {
	t.Parallel()
	for _, target := range []struct{ name, version, wrongForm, heading string }{
		{"release", "v0.9.5", "v0.9.5-rc.2", "\n## [0.9.5] - 2026-01-02\n\n- fixture stable\n"},
		{"release-candidate", "v0.9.5-rc.2", "v0.9.5", "\n## [0.9.5-rc.2] - 2026-01-02\n\n- fixture rc\n"},
	} {
		for _, tc := range []struct {
			name           string
			version        string
			missingSigners bool
			dirty          bool
			want           string
		}{
			{name: "VERSION of the wrong form", version: target.wrongForm, want: "VERSION is not of the form"},
			{name: "missing allowed-signers file", version: target.version, missingSigners: true, want: "is missing or unreadable"},
			{name: "dirty tree", version: target.version, dirty: true, want: "working tree not clean"},
		} {
			t.Run(target.name+"/"+tc.name, func(t *testing.T) {
				t.Parallel()
				f := newReleaseFixture(t, true)
				appendFile(t, filepath.Join(f.dir, "CHANGELOG.md"), target.heading)
				f.git("add", ".")
				f.git("-c", "commit.gpgsign=false", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "changelog")
				f.pushMain()
				record := filepath.Join(f.dir, ".git/quicraft-release-validated")
				writeFile(t, record, f.git("rev-parse", "refs/heads/main"), 0o644)
				signers := writeSigners(t)
				if tc.missingSigners {
					signers = filepath.Join(t.TempDir(), "absent")
				}
				if tc.dirty {
					writeFile(t, filepath.Join(f.dir, "untracked.txt"), "dirty\n", 0o644)
				}
				before := f.version()

				out, err := f.make(target.name, "VERSION="+tc.version, "RELEASE_REMOTE="+fixtureRemote, "RELEASE_ALLOWED_SIGNERS="+signers)
				if err == nil {
					t.Fatalf("%s SUCCEEDED (case %s):\n%s", target.name, tc.name, out)
				}
				if !strings.Contains(out, tc.want) {
					t.Errorf("%s was not refused with %q:\n%s", target.name, tc.want, out)
				}
				if _, err := os.Stat(record); !os.IsNotExist(err) {
					t.Errorf("the record of an earlier run outlived a refused %s (stat: %v):\n%s", target.name, err, out)
				}
				if got := f.version(); got != before {
					t.Errorf("VERSION = %q after a refused release, want %q", got, before)
				}
				f.requireNothingPublished()
			})
		}
	}
}

// makeEnv runs make in the fixture with extra added to its environment.
func (f *releaseFixture) makeEnv(extra []string, target string, vars ...string) (string, error) {
	f.t.Helper()
	defer holdCommandSlot()()
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "make", append([]string{"-C", f.dir, target}, vars...)...)
	cmd.Env = append(isolatedEnv(), extra...)
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		f.t.Fatalf("make timed out: %v\n%s", ctx.Err(), out)
	}
	return string(out), err
}

// makeWithPath runs make in the fixture with dir first on PATH.
func (f *releaseFixture) makeWithPath(dir, target string, vars ...string) (string, error) {
	f.t.Helper()
	defer holdCommandSlot()()
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "make", append([]string{"-C", f.dir, target}, vars...)...)
	env := isolatedEnv()
	for i, kv := range env {
		if strings.HasPrefix(kv, "PATH=") {
			env[i] = "PATH=" + dir + string(os.PathListSeparator) + strings.TrimPrefix(kv, "PATH=")
		}
	}
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		f.t.Fatalf("make timed out: %v\n%s", ctx.Err(), out)
	}
	return string(out), err
}

// TestReleaseRefusesAnUnreadableTreeState pins that a git status that fails
// with no output is not a clean tree (#1465): release-preflight (release and
// release-candidate) and release-body refuse, saying the state could not be
// read, before anything is written.
func TestReleaseRefusesAnUnreadableTreeState(t *testing.T) {
	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Skipf("git not available: %v", err)
	}
	wrap := t.TempDir()
	writeFile(t, filepath.Join(wrap, "git"),
		"#!/bin/sh\n# git status fails with no output; every other command is git's own.\n"+
			"if [ \"$1\" = status ]; then exit 128; fi\nexec "+strconv.Quote(realGit)+" \"$@\"\n", 0o755)

	for _, tc := range []struct{ target, version, heading string }{
		{"release", "v0.9.5", "\n## [0.9.5] - 2026-01-02\n\n- fixture stable\n"},
		{"release-candidate", "v0.9.5-rc.2", "\n## [0.9.5-rc.2] - 2026-01-02\n\n- fixture rc\n"},
	} {
		t.Run(tc.target, func(t *testing.T) {
			f := newReleaseFixture(t, true)
			version := tc.version
			if version == "" {
				version = f.release
			} else {
				appendFile(t, filepath.Join(f.dir, "CHANGELOG.md"), tc.heading)
				f.git("add", ".")
				f.git("-c", "commit.gpgsign=false", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "changelog")
			}
			f.pushMain()
			before := f.version()
			main := f.git("rev-parse", "refs/heads/main")

			out, err := f.makeWithPath(wrap, tc.target, "VERSION="+version, "RELEASE_REMOTE="+fixtureRemote, "RELEASE_ALLOWED_SIGNERS="+writeSigners(t))
			if err == nil {
				t.Fatalf("%s SUCCEEDED with a git status that fails:\n%s", tc.target, out)
			}
			if !strings.Contains(out, "could not read the working tree state") || !strings.Contains(out, "Nothing has been written") {
				t.Errorf("%s did not refuse for the unreadable tree state:\n%s", tc.target, out)
			}
			if got := f.version(); got != before {
				t.Errorf("VERSION = %q after a refused release, want %q", got, before)
			}
			if got := f.git("rev-parse", "refs/heads/main"); got != main {
				t.Errorf("a refused release moved main from %s to %s", main, got)
			}
			f.requireNothingPublished()
		})
	}
}

// TestReleaseVersionIsOneWholeLine pins that release and release-candidate judge the
// whole VERSION value (#1465): a value with a line break, or with text around
// a valid version, is refused, even when one of its lines is of the target's
// form.
func TestReleaseVersionIsOneWholeLine(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ target, version string }{
		{"release", "v0.9.5"},
		{"release-candidate", "v0.9.5-rc.2"},
	} {
		for _, bad := range []string{
			"junk\n" + tc.version,
			tc.version + "\njunk",
			tc.version + "\n",
			tc.version + " junk",
		} {
			t.Run(tc.target+"/"+strconv.Quote(bad), func(t *testing.T) {
				t.Parallel()
				f := newReleaseFixture(t, true)
				f.pushMain()
				before := f.version()
				out, err := f.make(tc.target, "VERSION="+bad, "RELEASE_REMOTE="+fixtureRemote, "RELEASE_ALLOWED_SIGNERS="+writeSigners(t))
				if err == nil {
					t.Fatalf("%s SUCCEEDED with VERSION=%q:\n%s", tc.target, bad, out)
				}
				if !strings.Contains(out, "VERSION is not of the form") {
					t.Errorf("%s did not refuse VERSION=%q by its form:\n%s", tc.target, bad, out)
				}
				if got := f.version(); got != before {
					t.Errorf("VERSION = %q after a refused release, want %q", got, before)
				}
				f.requireNothingPublished()
			})
		}
	}
}

// releaseLock is the directory in the git directory that lets one release
// run at a time in a clone (#1720).
const releaseLock = "quicraft-release.lock"

// releaseRecordState is the content, inode and modification time of the
// record release-preflight writes, as a shell line prints it to $1.
const releaseRecordState = `{ stat -c '%i %y' "$checkout/.git/quicraft-release-validated" && cat "$checkout/.git/quicraft-release-validated"; } > "$1" 2>&1`

// TestReleaseRefusesASecondInvocation pins that one release runs at a time in
// a clone (#1720). While release-candidate runs its upgrade gate, the
// fixture's selector starts a second release-candidate in the same checkout.
// The second must stop at the release lock, naming it, and leave the record of
// the checked commit as the first wrote it; the first must then publish and
// remove its lock.
func TestReleaseRefusesASecondInvocation(t *testing.T) {
	t.Parallel()
	const maintainer = "release@example.invalid"
	const version = "v0.9.5-rc.2"
	key, pub := newSigningKey(t)
	f := newReleaseFixture(t, true)
	f.signWith(maintainer, key, true, true)
	signers := writeSigners(t, maintainer+" "+pub)
	probe := t.TempDir()
	selector := "#!/usr/bin/env bash\ncheckout=" + strconv.Quote(f.dir) + "\nprobe=" + strconv.Quote(probe) + "\n" +
		"record() " + releaseRecordState + "\n" +
		"if [ -z \"${NESTED_RELEASE:-}\" ]; then\n" +
		"  record \"$probe/before\"\n" +
		"  rc=0; NESTED_RELEASE=1 make -C \"$checkout\" release-candidate VERSION=" + version +
		" RELEASE_REMOTE=" + fixtureRemote + " RELEASE_ALLOWED_SIGNERS=" + strconv.Quote(signers) +
		" > \"$probe/second\" 2>&1 || rc=$?\n" +
		"  echo \"$rc\" > \"$probe/second.rc\"\n" +
		"  record \"$probe/after\"\n" +
		"fi\nexit 0\n"
	writeFile(t, filepath.Join(f.dir, "scripts/check-wire-version.sh"), "#!/usr/bin/env bash\nexit 0\n", 0o755)
	writeFile(t, filepath.Join(f.dir, "scripts/check-disk-format.sh"), "#!/usr/bin/env bash\nexit 0\n", 0o755)
	writeFile(t, filepath.Join(f.dir, "test/upgrade/previous-candidate.sh"), selector, 0o755)
	appendFile(t, filepath.Join(f.dir, "CHANGELOG.md"), "\n## [0.9.5-rc.2] - 2026-01-02\n\n- fixture rc\n")
	f.git("add", ".")
	f.git("commit", "-qm", "a selector that starts a second release")
	f.pushWireBaseline("v0.9.4")
	f.pushMain()

	out, err := f.make("release-candidate", "VERSION="+version, "RELEASE_REMOTE="+fixtureRemote, "RELEASE_ALLOWED_SIGNERS="+signers)
	if err != nil {
		t.Fatalf("the first release failed:\n%s", out)
	}
	second := readFile(t, filepath.Join(probe, "second"))
	if rc := strings.TrimSpace(readFile(t, filepath.Join(probe, "second.rc"))); rc == "0" {
		t.Fatalf("a second release ran while the first held the release lock:\n%s", second)
	}
	if !strings.Contains(second, releaseLock) || !strings.Contains(second, "another release is running") || !strings.Contains(second, "rm -rf") {
		t.Errorf("the second release was not refused at the release lock, naming it and how to remove a stale one:\n%s", second)
	}
	before, after := readFile(t, filepath.Join(probe, "before")), readFile(t, filepath.Join(probe, "after"))
	if before != after || !strings.Contains(before, strings.TrimSpace(f.git("rev-parse", "HEAD^"))) {
		t.Errorf("the second release changed the first one's record of the checked commit:\nbefore: %s\nafter:  %s", before, after)
	}
	if !strings.Contains(f.remoteRefs(), "refs/tags/"+version) {
		t.Errorf("the first release did not publish %s:\n%s", version, out)
	}
	if _, serr := os.Stat(filepath.Join(f.dir, ".git", releaseLock)); !os.IsNotExist(serr) {
		t.Errorf("the release left its lock behind: %v", serr)
	}
}

// TestReleaseReportsAStaleLock pins that a lock left by a make that is no
// longer running stops the release with an error that says it is stale and
// how to remove it, and that the release does not remove it itself.
func TestReleaseReportsAStaleLock(t *testing.T) {
	const maintainer = "release@example.invalid"
	key, pub := newSigningKey(t)
	f := newReleaseFixture(t, true)
	f.signWith(maintainer, key, true, true)
	signers := writeSigners(t, maintainer+" "+pub)

	// The process ID of a process that has ended.
	done := exec.CommandContext(t.Context(), "true")
	if err := done.Run(); err != nil {
		t.Fatalf("run true: %v", err)
	}
	lock := filepath.Join(f.dir, ".git", releaseLock)
	if err := os.Mkdir(lock, 0o755); err != nil {
		t.Fatal(err)
	}
	owner := strings.Repeat("ab", 16) + " " + strconv.Itoa(done.Process.Pid) + "\n"
	writeFile(t, filepath.Join(lock, "owner"), owner, 0o644)
	before := f.version()

	out, err := f.cutRelease("RELEASE_ALLOWED_SIGNERS=" + signers)
	if err == nil {
		t.Fatalf("release ran while a stale release lock was in place:\n%s", out)
	}
	if !strings.Contains(out, lock) || !strings.Contains(out, "stale") || !strings.Contains(out, "rm -rf '"+lock+"'") {
		t.Errorf("the refusal does not name the stale lock and how to remove it:\n%s", out)
	}
	if got := readFile(t, filepath.Join(lock, "owner")); got != owner {
		t.Errorf("the release changed or removed the stale lock: owner %q, want %q", got, owner)
	}
	if got := f.version(); got != before {
		t.Errorf("VERSION = %q after a refused release, want %q", got, before)
	}
	if refs := f.remoteRefs(); strings.Contains(refs, "refs/tags/"+f.release) {
		t.Errorf("a refused release published %s:\n%s", f.release, refs)
	}
}

// TestReleaseReportsALockItCannotCreate pins that a release that cannot make
// its lock directory says so with the cause, and does not call it a stale lock.
func TestReleaseReportsALockItCannotCreate(t *testing.T) {
	const maintainer = "release@example.invalid"
	key, pub := newSigningKey(t)
	f := newReleaseFixture(t, true)
	f.signWith(maintainer, key, true, true)
	signers := writeSigners(t, maintainer+" "+pub)

	// A regular file at the lock's path makes mkdir fail without a lock.
	lock := filepath.Join(f.dir, ".git", releaseLock)
	writeFile(t, lock, "not a directory\n", 0o644)
	before := f.version()

	out, err := f.cutRelease("RELEASE_ALLOWED_SIGNERS=" + signers)
	if err == nil {
		t.Fatalf("release ran without its release lock:\n%s", out)
	}
	if !strings.Contains(out, "could not create the release lock "+lock) || strings.Contains(out, "stale") {
		t.Errorf("the refusal does not say that the lock could not be created:\n%s", out)
	}
	if got := f.version(); got != before {
		t.Errorf("VERSION = %q after a refused release, want %q", got, before)
	}
}

// TestReleaseUpgradeGateRunsTheCommittedSelector pins that the upgrade gate
// runs test/upgrade/previous-candidate.sh as the checked main commit holds it,
// not as the checkout holds it (#1720). After release-preflight records the
// commit, the disk format gate replaces the selector in the checkout and hides
// the change from git status; the committed selector must be the one that
// runs.
func TestReleaseUpgradeGateRunsTheCommittedSelector(t *testing.T) {
	t.Parallel()
	const maintainer = "release@example.invalid"
	const version = "v0.9.5-rc.2"
	key, pub := newSigningKey(t)
	f := newReleaseFixture(t, true)
	f.signWith(maintainer, key, true, true)
	signers := writeSigners(t, maintainer+" "+pub)
	probe := t.TempDir()
	marker := func(name string) string {
		return "#!/usr/bin/env bash\necho ran > " + strconv.Quote(filepath.Join(probe, name)) + "\nexit 0\n"
	}
	swap := "#!/usr/bin/env bash\n" +
		"checkout=" + strconv.Quote(f.dir) + "\n" +
		"git -C \"$checkout\" update-index --skip-worktree test/upgrade/previous-candidate.sh || exit 1\n" +
		"printf '%s' " + shellQuote(marker("checkout")) + " > \"$checkout/test/upgrade/previous-candidate.sh\" || exit 1\n" +
		"exit 0\n"
	writeFile(t, filepath.Join(f.dir, "scripts/check-wire-version.sh"), "#!/usr/bin/env bash\nexit 0\n", 0o755)
	writeFile(t, filepath.Join(f.dir, "scripts/check-disk-format.sh"), swap, 0o755)
	writeFile(t, filepath.Join(f.dir, "test/upgrade/previous-candidate.sh"), marker("committed"), 0o755)
	appendFile(t, filepath.Join(f.dir, "CHANGELOG.md"), "\n## [0.9.5-rc.2] - 2026-01-02\n\n- fixture rc\n")
	f.git("add", ".")
	f.git("commit", "-qm", "a disk gate that swaps the selector in the checkout")
	f.pushWireBaseline("v0.9.4")
	f.pushMain()

	out, err := f.make("release-candidate", "VERSION="+version, "RELEASE_REMOTE="+fixtureRemote, "RELEASE_ALLOWED_SIGNERS="+signers)
	if err != nil {
		t.Fatalf("release-candidate failed:\n%s", out)
	}
	if _, serr := os.Stat(filepath.Join(probe, "checkout")); serr == nil {
		t.Errorf("the upgrade gate ran the selector of the checkout, changed after the commit was recorded:\n%s", out)
	}
	if _, serr := os.Stat(filepath.Join(probe, "committed")); serr != nil {
		t.Errorf("the upgrade gate did not run the selector of the checked commit (%v):\n%s", serr, out)
	}
}

// shellQuote quotes s as one single-quoted shell word.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}
