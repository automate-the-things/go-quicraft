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

package transport

import (
	"context"
	"errors"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// sendWriteWatchersEnd waits up to bound until no goroutine runs the write
// watcher of a snapshot send, and reports whether that came. Once stopC is
// closed a watcher that is still armed resets its stream before it ends, so
// what it does to the stream is done when this returns true.
func sendWriteWatchersEnd(bound time.Duration) bool {
	arm := runtime.FuncForPC(reflect.ValueOf((*QUICTransport).cancelSnapshotWriteOnStop).Pointer()).Name()
	deadline := time.NewTimer(bound)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		for n == len(buf) {
			buf = make([]byte, 2*len(buf))
			n = runtime.Stack(buf, true)
		}
		// A watcher's stack names the function that armed it.
		if !strings.Contains(string(buf[:n]), arm) {
			return true
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			return false
		}
	}
}

// TestSendSnapshot_StopInsideOnSnapshotSent checks that a Stop that begins
// while OnSnapshotSent runs neither fails the send nor resets its stream: every
// chunk is written by then, and the receiver gets the whole snapshot. The
// callback returns only once no write watcher is left that could still reset
// the stream.
func TestSendSnapshot_StopInsideOnSnapshotSent(t *testing.T) {
	const (
		chunkCount = 8
		bound      = 20 * time.Second
	)
	chunks := make([]proto.SnapshotChunk, chunkCount)
	for i := range chunks {
		chunks[i] = proto.SnapshotChunk{
			BinVer: proto.WireVersion, ShardID: 1, ReplicaID: 2, Index: 200, Term: 10,
			ChunkID: uint64(i), ChunkCount: chunkCount, Data: make([]byte, 4096),
		}
	}
	tests := []struct {
		name string
		send func(*QUICTransport) error
	}{
		{"SendSnapshot", func(tr *QUICTransport) error { return tr.SendSnapshot(chunks) }},
		{"SendSnapshotStreaming", func(tr *QUICTransport) error {
			meta := SnapshotHeader{ShardID: 1, ReplicaID: 2, Index: 200, Term: 10, ChunkCount: chunkCount}
			return tr.SendSnapshotStreaming(meta, func(emit func(proto.SnapshotChunk) error) error {
				for _, c := range chunks {
					if err := emit(c); err != nil {
						return err
					}
				}
				return nil
			})
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var sender *QUICTransport
			receiver := newTestHandler()
			stopped := make(chan error, 1)
			listener := &config.EventListener{OnSnapshotSent: func(config.SnapshotInfo) {
				go func() { stopped <- sender.Stop() }()
				select {
				case <-sender.stopC:
				case <-time.After(bound):
					t.Error("Stop did not close stopC while OnSnapshotSent ran")
					return
				}
				// Stop closes the connections once the send has returned, which
				// may lose bytes still under way: the receiver comes first.
				select {
				case <-receiver.snapshotNotify:
				case <-time.After(bound):
					t.Error("the receiver did not get the snapshot while the sender was stopping")
				}
				if !sendWriteWatchersEnd(bound) {
					t.Error("the write watcher of the send outlived the stop")
				}
			}}
			t1, t2, _ := transportPairWith(t, 42, newTestHandler(), receiver, func(c *Config) { c.EventListener = listener })
			defer func() {
				stopWithin(t.Context(), t, t1, "sender")
				stopWithin(t.Context(), t, t2, "receiver")
			}()
			sender = t1
			var ended error
			closed := false
			t1.snapshotStreamClosedHook = func(s *quic.Stream) {
				closed = true
				ended = context.Cause(s.Context())
			}

			if err := tc.send(t1); err != nil {
				t.Errorf("%s = %v, want nil", tc.name, err)
			}
			if !closed || ended == nil {
				t.Fatalf("stream closed = %v with cause %v, want a stream that has ended", closed, ended)
			}
			var se *quic.StreamError
			if errors.As(ended, &se) && se.ErrorCode == QUICStreamErrShutdown {
				t.Errorf("the stream of a complete snapshot was reset: %v", ended)
			}
			if snaps := receiver.getSnapshots(); len(snaps) != 1 || len(snaps[0]) != chunkCount {
				t.Errorf("receiver has %d snapshots, want one of %d chunks", len(snaps), chunkCount)
			}
			select {
			case err := <-stopped:
				if err != nil {
					t.Errorf("Stop = %v, want nil", err)
				}
			case <-time.After(bound):
				t.Fatal("Stop did not return, or OnSnapshotSent never ran")
			}
		})
	}
}
