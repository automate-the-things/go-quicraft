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
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// cancelAfterFirstWrite is a writer that cancels a context once its first
// write is done.
type cancelAfterFirstWrite struct {
	cancel context.CancelFunc
	n      int64
}

func (w *cancelAfterFirstWrite) Write(p []byte) (int, error) {
	w.n += int64(len(p))
	w.cancel()
	return len(p), nil
}

// TestCopyWithContext_CancelBetweenChunks: a context that ends during a copy
// stops it before the next chunk, and the count is what was written until then.
func TestCopyWithContext_CancelBetweenChunks(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dst := &cancelAfterFirstWrite{cancel: cancel}
	src := bytes.NewReader(make([]byte, 3<<20))

	n, err := copyWithContextN(ctx, dst, src)
	if !errors.Is(err, ErrCanceled) {
		t.Errorf("error = %v, want ErrCanceled", err)
	}
	if n != 1<<20 || dst.n != n {
		t.Errorf("count = %d with %d bytes written, want one chunk of %d", n, dst.n, 1<<20)
	}
}

// copyShortWriter takes limit bytes of a write and then fails.
type copyShortWriter struct {
	limit int
	err   error
}

func (w copyShortWriter) Write([]byte) (int, error) { return w.limit, w.err }

// TestCopyWithContextN_CountsWritten: the count is the bytes that reached the
// destination, also when the copy ends in an error.
func TestCopyWithContextN_CountsWritten(t *testing.T) {
	errWrite := errors.New("test: write failed")
	errRead := errors.New("test: read failed")
	const text = "hello world"
	const limit = int64(len(text))

	for _, tc := range []struct {
		name string
		dst  io.Writer
		src  io.Reader
		want int64
		err  error
	}{
		{"source ends at the limit", io.Discard, io.LimitReader(strings.NewReader(text), limit), limit, nil},
		{"writer takes a part and fails", copyShortWriter{5, errWrite}, strings.NewReader(text), 5, errWrite},
		{"reader fails after some bytes", io.Discard,
			io.MultiReader(strings.NewReader(text[:7]), iotest.ErrReader(errRead)), 7, errRead},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, err := copyWithContextN(context.Background(), tc.dst, tc.src)
			if !errors.Is(err, tc.err) {
				t.Errorf("error = %v, want %v", err, tc.err)
			}
			if n != tc.want {
				t.Errorf("count = %d, want %d", n, tc.want)
			}
		})
	}
}

// TestPauseTransferTarget: leadership goes to the active voter that is the
// furthest along, never to this replica or to one that cannot lead.
func TestPauseTransferTarget(t *testing.T) {
	const self = uint64(1)
	ineligible := []raft.RemoteProgress{
		{ReplicaID: self, Role: raft.RoleVoter, Active: true, Match: 100},
		{ReplicaID: 2, Role: raft.RoleObserver, Active: true, Match: 100},
		{ReplicaID: 3, Role: raft.RoleWitness, Active: true, Match: 100},
		{ReplicaID: 4, Role: raft.RoleVoter, Active: false, Match: 100},
	}
	at5 := raft.RemoteProgress{ReplicaID: 5, Role: raft.RoleVoter, Active: true, Match: 5}
	at9 := raft.RemoteProgress{ReplicaID: 6, Role: raft.RoleVoter, Active: true, Match: 9}
	with := func(more ...raft.RemoteProgress) []raft.RemoteProgress {
		return append(append([]raft.RemoteProgress(nil), ineligible...), more...)
	}

	for _, tc := range []struct {
		name     string
		progress []raft.RemoteProgress
		want     uint64
	}{
		{"highest match last", with(at5, at9), at9.ReplicaID},
		{"highest match first", with(at9, at5), at9.ReplicaID},
		{"no active voter", with(), 0},
		{"empty", nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := pauseTransferTarget(tc.progress, self); got != tc.want {
				t.Errorf("pauseTransferTarget = %d, want %d", got, tc.want)
			}
		})
	}
}

// TestPendingDeadlineWithin: the caller's own deadline is used as it is, and
// the backstop only where there is none.
func TestPendingDeadlineWithin(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	own, _ := ctx.Deadline()
	if got := pendingDeadlineWithin(ctx, time.Hour); !got.Equal(own) {
		t.Errorf("deadline = %v, want the context's own %v", got, own)
	}

	const backstop = 5 * time.Second
	before := time.Now()
	got := pendingDeadlineWithin(context.Background(), backstop)
	after := time.Now()
	if got.Before(before.Add(backstop)) || got.After(after.Add(backstop)) {
		t.Errorf("deadline = %v, want %v after a time in [%v, %v]", got, backstop, before, after)
	}
}

// TestCheckHostIdentity_UnreadableFileRefused: an identity that exists and
// cannot be read is refused with the read error, and is not replaced by a new
// one. The identity path is a symlink to itself: every user, root included,
// fails to read it, while a rename over it would succeed, so a wrong overwrite
// is not hidden behind an error of its own.
func TestCheckHostIdentity_UnreadableFileRefused(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, hostIdentityFileName)
	if err := os.Symlink(hostIdentityFileName, path); err != nil {
		t.Fatalf("make the identity path a symlink to itself: %v", err)
	}

	err := checkHostIdentity(slog.New(slog.DiscardHandler), dir,
		hostIdentity{deploymentID: 1, raftAddress: "127.0.0.1:5000"})
	var initErr *HostInitError
	if !errors.As(err, &initErr) {
		t.Fatalf("error = %T (%v), want *HostInitError", err, err)
	}
	if initErr.Field != "host_identity" {
		t.Errorf("Field = %q, want %q", initErr.Field, "host_identity")
	}
	if !errors.Is(err, syscall.ELOOP) {
		t.Errorf("error = %v, want the read error %v", err, syscall.ELOOP)
	}
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("identity path after the refusal: %v", err)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		t.Errorf("identity path has mode %v after the refusal, want the symlink that was there", info.Mode())
	}
}

// TestLogReaderAdapter_NodeStateTakesTheLargestTerm: the term of the last
// entry is reported when both the recorded and the live term are behind it.
func TestLogReaderAdapter_NodeStateTakesTheLargestTerm(t *testing.T) {
	lr := logdb.NewLogReader(1, 1, nil)
	if err := lr.Append([]proto.Entry{{Index: 1, Term: 4}, {Index: 2, Term: 4}}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	lr.SetState(proto.State{Term: 2})

	for _, tc := range []struct {
		name string
		live func() uint64
	}{
		{"live term behind the log", func() uint64 { return 3 }},
		{"no live term", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := &logReaderAdapter{reader: lr, currentTerm: tc.live}
			if index, term := a.NodeState(); index != 2 || term != 4 {
				t.Errorf("NodeState = (%d, %d), want (2, 4)", index, term)
			}
		})
	}
}
