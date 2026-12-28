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

package quicraft

import (
	"bytes"
	"context"
	"encoding/binary"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// openWatch records, through inotify, every open and read of a file or
// directory in a tree. Events of one inotify instance arrive in the order they
// happened, so an open of the marker file, which lies outside the tree, ends
// the span that opened reports on.
type openWatch struct {
	events *os.File
	dirs   map[int32]string // watched directory by watch descriptor
	marker string
}

// watchOpens starts a watch on every directory under root.
func watchOpens(t *testing.T, root string) *openWatch {
	t.Helper()
	// The tree is listed before the first watch: the listing opens it.
	var tree []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err == nil && d.IsDir() {
			tree = append(tree, path)
		}
		return err
	})
	if err != nil {
		t.Fatalf("list the directories under %s: %v", root, err)
	}
	w := &openWatch{dirs: make(map[int32]string), marker: filepath.Join(t.TempDir(), "marker")}
	if err := os.WriteFile(w.marker, nil, 0o600); err != nil {
		t.Fatalf("create the marker: %v", err)
	}
	fd, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	if err != nil {
		t.Fatalf("inotify_init1: %v", err)
	}
	// A non-blocking descriptor gets read deadlines from os.File.
	w.events = os.NewFile(uintptr(fd), "inotify")
	t.Cleanup(func() {
		if err := w.events.Close(); err != nil {
			t.Errorf("close the inotify descriptor: %v", err)
		}
	})
	for _, dir := range append(tree, filepath.Dir(w.marker)) {
		wd, err := unix.InotifyAddWatch(fd, dir, unix.IN_OPEN|unix.IN_ACCESS)
		if err != nil {
			t.Fatalf("watch %s: %v", dir, err)
		}
		w.dirs[int32(wd)] = dir
	}
	return w
}

// opened returns the paths in the tree that were opened or read since the
// watch began or opened last returned, each once.
func (w *openWatch) opened(t *testing.T) []string {
	t.Helper()
	m, err := os.Open(w.marker)
	if err != nil {
		t.Fatalf("open the marker: %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("close the marker: %v", err)
	}
	if err := w.events.SetReadDeadline(time.Now().Add(30 * time.Second)); err != nil {
		t.Fatalf("set the inotify read deadline: %v", err)
	}
	var paths []string
	buf := make([]byte, 64<<10)
	for ended := false; !ended; {
		n, err := w.events.Read(buf)
		if err != nil {
			t.Fatalf("read inotify events before the marker's: %v", err)
		}
		// struct inotify_event: wd, mask, cookie, len, name[len].
		for ev := buf[:n]; len(ev) > 0; {
			wd := int32(binary.NativeEndian.Uint32(ev[0:4]))
			mask := binary.NativeEndian.Uint32(ev[4:8])
			end := unix.SizeofInotifyEvent + int(binary.NativeEndian.Uint32(ev[12:16]))
			name := string(bytes.TrimRight(ev[unix.SizeofInotifyEvent:end], "\x00"))
			ev = ev[end:]
			if mask&unix.IN_Q_OVERFLOW != 0 {
				t.Fatal("the inotify queue overflowed: opens were lost")
			}
			dir, ok := w.dirs[wd]
			if !ok {
				t.Fatalf("inotify event %#x for the unknown watch %d", mask, wd)
			}
			switch path := filepath.Join(dir, name); {
			case path == w.marker:
				ended = true
			case dir != filepath.Dir(w.marker) && !slices.Contains(paths, path):
				paths = append(paths, path)
			}
		}
	}
	return paths
}

// TestRelocateRestart_OldDirectoryNotOpened proves that the first start of a
// relocated replica on its new directory, in a later open of the host than the
// relocation, opens nothing under the old directory, from the open of the host
// until the replica has served every value. The old directory is intact, so a
// start that opens a file there and discards what it read fails too.
func TestRelocateRestart_OldDirectoryNotOpened(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		name := "plaintext"
		if encrypted {
			name = "encrypted"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			r := newRelocateRestartReplica(ctx, t, encrypted)
			w := watchOpens(t, r.dirA)

			// The watch must see a read of the old snapshot, or an empty
			// result below proves nothing.
			data := filepath.Join(r.before.Filepath, "snapshot.dat")
			if _, err := os.ReadFile(data); err != nil {
				t.Fatalf("read the old snapshot: %v", err)
			}
			if got := w.opened(t); !slices.Equal(got, []string{data}) {
				t.Fatalf("the watch saw %v opened, want %s", got, data)
			}

			h := newRelocateHost(t, r.dirs)
			defer mustCloseHost(t, h)
			relocateRestartStart(t, h, r.dirB, r.want)
			if got := w.opened(t); len(got) != 0 {
				t.Fatalf("the first start on B opened paths under the old directory %s: %v", r.dirA, got)
			}
		})
	}
}
