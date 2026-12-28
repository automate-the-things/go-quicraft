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

package engine

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
)

// paddingBarrier stands in for a delegated encryptor whose sealed frame is
// exactly overhead bytes longer than its plaintext.
type paddingBarrier struct {
	*testBarrier
	overhead int
}

// paddingBarrierInnerOverhead is what the embedded test barrier itself adds:
// the epoch prefix and the context tag.
const paddingBarrierInnerOverhead = 8 + testAADTagLen

func (b *paddingBarrier) IsHardwareMode() bool { return true }

func (b *paddingBarrier) EncryptWithEpochPinnedContext(dst, plaintext, contextAAD []byte) ([]byte, uint64, error) {
	ct, epoch, err := b.testBarrier.EncryptWithEpochPinnedContext(dst, plaintext, contextAAD)
	if err != nil {
		return nil, 0, err
	}
	return append(ct, make([]byte, b.overhead-paddingBarrierInnerOverhead)...), epoch, nil
}

func (b *paddingBarrier) DecryptWithContext(dst, ciphertext, contextAAD []byte) ([]byte, error) {
	pad := b.overhead - paddingBarrierInnerOverhead
	if len(ciphertext) < pad {
		return nil, errors.New("ciphertext shorter than its padding")
	}
	return b.testBarrier.DecryptWithContext(dst, ciphertext[:len(ciphertext)-pad], contextAAD)
}

// chunkSpanningSnapshotter saves its index followed by enough bytes to fill
// more than one full encrypt chunk, and recovers by checking every byte.
type chunkSpanningSnapshotter struct {
	snapshotTestSnapshotter
}

const chunkSpanningPayload = 2*snapshotEncryptChunkSize + 100

func chunkSpanningBytes(index uint64) []byte {
	out := make([]byte, 8+chunkSpanningPayload)
	binary.LittleEndian.PutUint64(out, index)
	for i := 8; i < len(out); i++ {
		out[i] = byte(i * 7)
	}
	return out
}

func (s *chunkSpanningSnapshotter) SaveSnapshot(_ context.Context, w io.Writer, _ <-chan struct{}) error {
	_, err := w.Write(chunkSpanningBytes(s.lastApplied.Load()))
	return err
}

func (s *chunkSpanningSnapshotter) SaveSnapshotGated(ctx context.Context, w io.Writer, stopper <-chan struct{}, afterCapture func()) error {
	if err := s.SaveSnapshot(ctx, w, stopper); err != nil {
		return err
	}
	if afterCapture != nil {
		afterCapture()
	}
	return nil
}

func (s *chunkSpanningSnapshotter) RecoverFromSnapshot(_ context.Context, r io.Reader, _ <-chan struct{}) error {
	got, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if len(got) < 8 {
		return fmt.Errorf("recovered %d bytes, want %d", len(got), 8+chunkSpanningPayload)
	}
	index := binary.LittleEndian.Uint64(got)
	if !bytes.Equal(got, chunkSpanningBytes(index)) {
		return fmt.Errorf("recovered %d bytes that differ from the saved ones", len(got))
	}
	s.state.Store(index)
	s.lastApplied.Store(index)
	return nil
}

func newFrameLimitPool(t *testing.T, overhead int) (*snapshotPool, *snapshotTestLogDB) {
	t.Helper()
	stopC := make(chan struct{})
	ldb := newSnapshotTestLogDB()
	barrier := &paddingBarrier{testBarrier: newTestBarrier(3), overhead: overhead}
	p := newSnapshotPool(1, ldb, barrier, nil, nil, stopC, nil)
	var wg sync.WaitGroup
	p.start(&wg)
	t.Cleanup(func() {
		close(stopC)
		wg.Wait()
	})
	return p, ldb
}

// TestSnapshotFrameLimit_OverheadAboveLimitFailsTheSave pins that a barrier
// whose sealed frame is longer than the frame reader accepts fails the save,
// with nothing published or recorded, instead of producing an artifact no
// recovery can read.
func TestSnapshotFrameLimit_OverheadAboveLimitFailsTheSave(t *testing.T) {
	tmpDir := t.TempDir()
	p, ldb := newFrameLimitPool(t, maxSnapshotFrameOverhead+44)

	cfg := config.Config{ShardID: 21, ReplicaID: 1, CompactionOverhead: 50}
	ss := &chunkSpanningSnapshotter{}
	ss.lastApplied.Store(100)
	node := NewNode(nil, nil, nil, cfg, ss, tmpDir, nil)
	if err := p.requestSnapshot(snapshotRequest{shardID: 21, replicaID: 1, node: node, save: true}); err != nil {
		t.Fatalf("save request: %v", err)
	}
	result := awaitSnapshotResult(t, p, "save")
	if result.err == nil {
		t.Fatal("save with a 300-byte frame overhead succeeded; its artifact could never be read")
	}
	if !errors.Is(result.err, ErrSnapshotFrameTooLong) {
		t.Fatalf("save error = %v, want ErrSnapshotFrameTooLong", result.err)
	}
	var encErr *SnapshotEncryptError
	if !errors.As(result.err, &encErr) || encErr.Op != "encrypt" {
		t.Fatalf("save error = %v, want *SnapshotEncryptError with Op encrypt", result.err)
	}
	if snap, err := ldb.GetSnapshot(21, 1); err == nil && snap.Index != 0 {
		t.Fatalf("a failed save recorded snapshot index %d", snap.Index)
	}
	if _, err := os.Stat(snapshotSaveDir(tmpDir, 21, 1, 100)); !os.IsNotExist(err) {
		t.Fatalf("a failed save published its directory (stat err %v)", err)
	}
}

// TestSnapshotFrameLimit_OverheadAtLimitSavesAndRecovers pins the other side
// of the limit: a barrier adding exactly maxSnapshotFrameOverhead bytes saves
// an artifact that recovers byte for byte.
func TestSnapshotFrameLimit_OverheadAtLimitSavesAndRecovers(t *testing.T) {
	tmpDir := t.TempDir()
	p, ldb := newFrameLimitPool(t, maxSnapshotFrameOverhead)

	cfg := config.Config{ShardID: 22, ReplicaID: 1, CompactionOverhead: 50}
	ss := &chunkSpanningSnapshotter{}
	ss.lastApplied.Store(100)
	saveNode := NewNode(nil, nil, nil, cfg, ss, tmpDir, nil)
	if err := p.requestSnapshot(snapshotRequest{shardID: 22, replicaID: 1, node: saveNode, save: true}); err != nil {
		t.Fatalf("save request: %v", err)
	}
	if result := awaitSnapshotResult(t, p, "save"); result.err != nil {
		t.Fatalf("save with a frame overhead at the limit failed: %v", result.err)
	}
	snap, err := ldb.GetSnapshot(22, 1)
	if err != nil || snap.Index != 100 {
		t.Fatalf("recorded snapshot = (%d, %v), want index 100", snap.Index, err)
	}

	recoverSS := &chunkSpanningSnapshotter{}
	recoverNode := NewNode(nil, nil, nil, cfg, recoverSS, tmpDir, nil)
	if err := p.requestSnapshot(snapshotRequest{shardID: 22, replicaID: 1, node: recoverNode}); err != nil {
		t.Fatalf("recover request: %v", err)
	}
	if result := awaitSnapshotResult(t, p, "recover"); result.err != nil {
		t.Fatalf("recover failed: %v", result.err)
	}
	if got := recoverNode.LastApplied(); got != 100 {
		t.Fatalf("recovered LastApplied = %d, want 100", got)
	}
}

// shortSnapshotter saves its index followed by padding, shortSnapshotSize
// bytes in all, and recovers by checking every byte.
type shortSnapshotter struct {
	snapshotTestSnapshotter
}

const shortSnapshotSize = 100

func shortSnapshotBytes(index uint64) []byte {
	out := make([]byte, shortSnapshotSize)
	binary.LittleEndian.PutUint64(out, index)
	for i := 8; i < len(out); i++ {
		out[i] = byte(i * 3)
	}
	return out
}

func (s *shortSnapshotter) SaveSnapshot(_ context.Context, w io.Writer, _ <-chan struct{}) error {
	_, err := w.Write(shortSnapshotBytes(s.lastApplied.Load()))
	return err
}

func (s *shortSnapshotter) SaveSnapshotGated(ctx context.Context, w io.Writer, stopper <-chan struct{}, afterCapture func()) error {
	if err := s.SaveSnapshot(ctx, w, stopper); err != nil {
		return err
	}
	if afterCapture != nil {
		afterCapture()
	}
	return nil
}

func (s *shortSnapshotter) RecoverFromSnapshot(_ context.Context, r io.Reader, _ <-chan struct{}) error {
	got, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if len(got) != shortSnapshotSize {
		return fmt.Errorf("recovered %d bytes, want %d", len(got), shortSnapshotSize)
	}
	index := binary.LittleEndian.Uint64(got)
	if !bytes.Equal(got, shortSnapshotBytes(index)) {
		return errors.New("recovered bytes differ from the saved ones")
	}
	s.state.Store(index)
	s.lastApplied.Store(index)
	return nil
}

// TestSnapshotFrameLimit_ShortSnapshotUnderLimitSavesAndRecovers pins that
// the limit is a fixed frame size, not a surplus per chunk: a snapshot smaller
// than one chunk, sealed by a barrier adding more than maxSnapshotFrameOverhead
// bytes, stays under the limit and saves and recovers byte for byte.
func TestSnapshotFrameLimit_ShortSnapshotUnderLimitSavesAndRecovers(t *testing.T) {
	tmpDir := t.TempDir()
	p, ldb := newFrameLimitPool(t, maxSnapshotFrameOverhead+44)

	cfg := config.Config{ShardID: 23, ReplicaID: 1, CompactionOverhead: 50}
	ss := &shortSnapshotter{}
	ss.lastApplied.Store(100)
	saveNode := NewNode(nil, nil, nil, cfg, ss, tmpDir, nil)
	if err := p.requestSnapshot(snapshotRequest{shardID: 23, replicaID: 1, node: saveNode, save: true}); err != nil {
		t.Fatalf("save request: %v", err)
	}
	if result := awaitSnapshotResult(t, p, "save"); result.err != nil {
		t.Fatalf("save of a %d-byte snapshot with a 300-byte frame overhead failed: %v",
			shortSnapshotSize, result.err)
	}
	snap, err := ldb.GetSnapshot(23, 1)
	if err != nil || snap.Index != 100 {
		t.Fatalf("recorded snapshot = (%d, %v), want index 100", snap.Index, err)
	}

	recoverSS := &shortSnapshotter{}
	recoverNode := NewNode(nil, nil, nil, cfg, recoverSS, tmpDir, nil)
	if err := p.requestSnapshot(snapshotRequest{shardID: 23, replicaID: 1, node: recoverNode}); err != nil {
		t.Fatalf("recover request: %v", err)
	}
	if result := awaitSnapshotResult(t, p, "recover"); result.err != nil {
		t.Fatalf("recover failed: %v", result.err)
	}
	if got := recoverNode.LastApplied(); got != 100 {
		t.Fatalf("recovered LastApplied = %d, want 100", got)
	}
}
