// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package buildgates

import (
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
)

// maxCommands bounds the commands of the release fixtures and the template
// test scripts that run at once, whatever number of CPUs the runner reports:
// a job can be told of far more CPUs than it gets, and go test runs one
// parallel test for each (#2375).
const maxCommands = 8

var commandSlots = make(chan struct{}, min(maxCommands, runtime.GOMAXPROCS(0)))

// holdCommandSlot waits for a slot and returns the function that gives it
// back. Hold it for one command only, and take it before the command's time
// limit starts, so that waiting does not count against the limit.
func holdCommandSlot() (release func()) {
	commandSlots <- struct{}{}
	return func() { <-commandSlots }
}

// A release fixture is a directory with these entries. Only .git/config of the
// checkout names a path in it, so a copy is the same files with that path
// replaced.
const (
	fixtureCheckout = "checkout"
	fixtureBare     = "remote.git"
	fixtureKey      = "key"
)

// fixtureKind is one way a release fixture starts: with a registered bare
// remote or without one, and with the plain checkout or the one
// newEvidenceFixture returns.
type fixtureKind struct{ remote, evidence bool }

// fixtureFile is one file or directory of a prepared fixture.
type fixtureFile struct {
	path string // relative to the fixture's directory
	mode fs.FileMode
	data string
}

// preparedFixture is a release fixture held in memory. A copy shares no file
// with another copy: not the object store, the refs, the configuration or the
// remote.
type preparedFixture struct {
	root    string // the directory it was built in, which .git/config names
	release string
	files   []fixtureFile // a directory comes before what it holds
}

// preparedFixtures holds each kind once it is built. Building one starts about
// ten git processes, and the package has about a hundred fixtures; when each
// was built by its own test, the git commands of a busy runner reached the
// limit of gitIn (#2375).
var preparedFixtures struct {
	sync.Mutex
	kinds map[fixtureKind]*preparedFixture
}

// copyFixture writes a copy of the prepared fixture of kind into a fresh
// directory. The first call for a kind builds it; a build that fails fails
// that test only, and the next call builds again.
func copyFixture(t *testing.T, kind fixtureKind) *releaseFixture {
	t.Helper()
	p := prepareFixture(t, kind)
	root := t.TempDir()
	config := filepath.Join(fixtureCheckout, ".git", "config")
	for _, file := range p.files {
		path := filepath.Join(root, file.path)
		if file.mode.IsDir() {
			if err := os.Mkdir(path, 0o755); err != nil {
				t.Fatalf("copy the prepared fixture: %v", err)
			}
			continue
		}
		data := file.data
		if file.path == config {
			data = strings.ReplaceAll(data, p.root, root)
		}
		writeFile(t, path, data, file.mode.Perm())
	}
	return fixtureAt(t, root, p.release, kind.remote)
}

// fixtureAt is the release fixture in root.
func fixtureAt(t *testing.T, root, release string, withRemote bool) *releaseFixture {
	f := &releaseFixture{t: t, dir: filepath.Join(root, fixtureCheckout), release: release}
	if withRemote {
		f.remote = filepath.Join(root, fixtureBare)
	}
	return f
}

// prepareFixture returns the prepared fixture of kind, building it on the
// first call.
func prepareFixture(t *testing.T, kind fixtureKind) *preparedFixture {
	t.Helper()
	preparedFixtures.Lock()
	defer preparedFixtures.Unlock()
	if p := preparedFixtures.kinds[kind]; p != nil {
		return p
	}
	root := t.TempDir()
	f := buildReleaseFixture(t, root, kind.remote)
	if kind.evidence {
		addEvidenceGate(t, f, root)
	}
	p := &preparedFixture{root: root, release: f.release}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || path == root {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		file := fixtureFile{path: rel, mode: info.Mode()}
		if !d.IsDir() {
			file.data = readFile(t, path)
		}
		p.files = append(p.files, file)
		return nil
	})
	if err != nil {
		t.Fatalf("read the prepared fixture: %v", err)
	}
	if preparedFixtures.kinds == nil {
		preparedFixtures.kinds = map[fixtureKind]*preparedFixture{}
	}
	preparedFixtures.kinds[kind] = p
	return p
}

// TestFixtureCopiesAreIndependent pins that a copied release fixture is a
// repository of its own: a commit, a tag, a setting and a push in one copy
// are not seen by another copy or its remote, and each copy pushes to its own
// remote.
func TestFixtureCopiesAreIndependent(t *testing.T) {
	t.Parallel()
	requireTools(t, "git", "ssh-keygen")
	for _, tc := range []struct {
		name string
		make func(t *testing.T) *releaseFixture
	}{
		{"release", func(t *testing.T) *releaseFixture { return newReleaseFixture(t, true) }},
		{"evidence", func(t *testing.T) *releaseFixture { f, _ := newEvidenceFixture(t, true); return f }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			a, b := tc.make(t), tc.make(t)
			if a.dir == b.dir || a.remote == b.remote {
				t.Fatalf("two fixtures share a directory: %s and %s, %s and %s", a.dir, b.dir, a.remote, b.remote)
			}
			for _, f := range []*releaseFixture{a, b} {
				if got := strings.TrimSpace(f.git("remote", "get-url", fixtureRemote)); got != f.remote {
					t.Errorf("%s names the remote %s, want its own %s", f.dir, got, f.remote)
				}
				if got := f.git("status", "--porcelain"); got != "" {
					t.Errorf("a new fixture is not clean:\n%s", got)
				}
				f.git("fsck", "--strict", "--no-dangling")
				for _, dir := range []string{filepath.Join(f.dir, ".git"), f.remote} {
					if _, err := os.Stat(filepath.Join(dir, "objects/info/alternates")); !os.IsNotExist(err) {
						t.Errorf("%s borrows objects from another repository (stat: %v)", dir, err)
					}
				}
			}
			head, config := b.git("rev-parse", "HEAD"), b.git("config", "--local", "--list")

			a.git("config", "user.name", "changed")
			a.git("-c", "commit.gpgsign=false", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "only in a")
			made := strings.TrimSpace(a.git("rev-parse", "HEAD"))
			a.git("-c", "tag.gpgsign=false", "tag", "v9.9.9")
			a.git("push", "-q", fixtureRemote, "main", "v9.9.9")

			if refs := a.remoteRefs(); !strings.Contains(refs, made) {
				t.Errorf("the push did not reach the fixture's own remote:\n%s", refs)
			}
			if refs := b.remoteRefs(); refs != "" {
				t.Errorf("a push in one fixture reached the remote of another:\n%s", refs)
			}
			if got := b.git("rev-parse", "HEAD"); got != head {
				t.Errorf("a commit in one fixture moved HEAD of another from %s to %s", head, got)
			}
			if got := b.git("tag", "--list"); got != "" {
				t.Errorf("a tag of one fixture is in another:\n%s", got)
			}
			if got := b.git("config", "--local", "--list"); got != config {
				t.Errorf("a setting of one fixture changed another:\n%s\nwant:\n%s", got, config)
			}
			for _, dir := range []string{b.dir, b.remote} {
				cmd := exec.CommandContext(t.Context(), "git", "cat-file", "-e", made)
				cmd.Dir, cmd.Env = dir, isolatedEnv()
				if err := cmd.Run(); err == nil {
					t.Errorf("%s holds the commit %s made in another fixture", dir, made)
				}
			}
		})
	}
}
