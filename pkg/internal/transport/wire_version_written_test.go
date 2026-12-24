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
	"bytes"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// wireWrittenDeadline bounds each wait for a delivery.
const wireWrittenDeadline = 30 * time.Second

// wireWrittenPair is a sender of the next build connected to a receiver, for
// shards 1 and 2, whose replica 2 is the receiver.
type wireWrittenPair struct {
	sender  *QUICTransport
	target  string
	h       *testHandler
	refused chan error // frames and batches the receiver refused for their version
}

// newWireWrittenPair starts the pair. The receiver reads receiverWire (the
// zero value is this build's default window), and lookup is the sender's
// source of committed versions from before its first send.
func newWireWrittenPair(t *testing.T, receiverWire WireWindow, lookup WireVersionLookup, senderOpts ...func(*Config)) *wireWrittenPair {
	t.Helper()
	p := &wireWrittenPair{h: newTestHandler(), refused: make(chan error, 16)}
	mtls := testMTLSConfig(t)
	receiver := newStartedTransport(t, mtls, registry.NewRegistry(), p.h, func(c *Config) {
		c.Wire = receiverWire
		c.OnWireVersionRefused = func(_ string, err error) {
			select {
			case p.refused <- err:
			default:
			}
		}
	})
	p.target = receiver.Addr().String()
	reg := registry.NewRegistry()
	reg.Register(1, 2, p.target)
	reg.Register(2, 2, p.target)
	opts := append([]func(*Config){func(c *Config) { c.Wire = nextBuildWindow() }}, senderOpts...)
	p.sender = newStartedTransport(t, mtls, reg, newTestHandler(), opts...)
	p.sender.SetWireVersionLookup(lookup)
	return p
}

// awaitMessages returns the received batches once they hold n messages.
func (p *wireWrittenPair) awaitMessages(t *testing.T, n int) []proto.MessageBatch {
	t.Helper()
	timer := time.NewTimer(wireWrittenDeadline)
	defer timer.Stop()
	for {
		batches := p.h.getBatches()
		got := 0
		for i := range batches {
			got += len(batches[i].Requests)
		}
		if got >= n {
			return batches
		}
		select {
		case <-p.h.batchNotify:
		case err := <-p.refused:
			t.Fatalf("the receiver refused a version after %d of %d messages: %v", got, n, err)
		case <-timer.C:
			t.Fatalf("%d of %d messages arrived within %v", got, n, wireWrittenDeadline)
		}
	}
}

// awaitSnapshot checks that exactly the chunks' data arrives as one snapshot.
func (p *wireWrittenPair) awaitSnapshot(t *testing.T, want []proto.SnapshotChunk) {
	t.Helper()
	timer := time.NewTimer(wireWrittenDeadline)
	defer timer.Stop()
	select {
	case <-p.h.snapshotNotify:
	case err := <-p.refused:
		t.Fatalf("the receiver refused the snapshot's version: %v", err)
	case <-timer.C:
		t.Fatalf("the snapshot did not arrive within %v", wireWrittenDeadline)
	}
	snaps := p.h.getSnapshots()
	if len(snaps) != 1 || len(snaps[0]) != len(want) {
		t.Fatalf("received %d snapshots, the first of %d chunks; want 1 of %d", len(snaps), len(snaps[0]), len(want))
	}
	for i := range want {
		if !bytes.Equal(snaps[0][i].Data, want[i].Data) {
			t.Fatalf("chunk %d arrived as %q, want %q", i, snaps[0][i].Data, want[i].Data)
		}
	}
}

// wireWrittenMsg is a message of the given type to replica 2 of shardID.
func wireWrittenMsg(msgType, shardID uint64) proto.Message {
	m := proto.Message{Type: msgType, ShardID: shardID, From: 1, To: 2, Term: 1}
	if msgType == proto.Replicate {
		m.Entries = []proto.Entry{{Term: 1, Index: 1, Cmd: []byte("entry")}}
	}
	return m
}

// wireWrittenChunks is a snapshot of shard 1 for replica 2 in n chunks.
func wireWrittenChunks(n int) []proto.SnapshotChunk {
	chunks := make([]proto.SnapshotChunk, n)
	for i := range chunks {
		chunks[i] = proto.SnapshotChunk{
			ShardID:    1,
			ReplicaID:  2,
			From:       1,
			Index:      100,
			Term:       1,
			ChunkID:    uint64(i),
			ChunkCount: uint64(n),
			Data:       fmt.Appendf(nil, "snapshot data %d", i),
		}
	}
	return chunks
}

// wantReplicateAndHeartbeat sends one message of each kind and checks that
// both arrive in batches of version want.
func (p *wireWrittenPair) wantReplicateAndHeartbeat(t *testing.T, want uint64) {
	t.Helper()
	p.sender.Send([]proto.Message{wireWrittenMsg(proto.Replicate, 1), wireWrittenMsg(proto.Heartbeat, 1)})
	arrived := map[uint64]int{}
	for _, b := range p.awaitMessages(t, 2) {
		for i := range b.Requests {
			arrived[b.Requests[i].Type]++
			if b.BinVer != want {
				t.Errorf("%s arrived with BinVer %d, want %d", proto.MessageTypeName(b.Requests[i].Type), b.BinVer, want)
			}
		}
	}
	if arrived[proto.Replicate] != 1 || arrived[proto.Heartbeat] != 1 {
		t.Fatalf("arrived by type: %v, want one Replicate and one Heartbeat", arrived)
	}
}

// TestWireVersionWritten_FollowsTheCommittedVersion checks what a node of the
// next build writes on a connection during a rolling upgrade: the previous
// version until a shard has switched, the previous version for a batch that
// mixes switched and other shards, and the current version after the switch.
func TestWireVersionWritten_FollowsTheCommittedVersion(t *testing.T) {
	previous, current := nextBuildWindow().Proto.Previous, nextBuildWindow().Proto.Current

	t.Run("not_switched", func(t *testing.T) {
		p := newWireWrittenPair(t, WireWindow{}, func(uint64) uint64 { return previous })
		p.wantReplicateAndHeartbeat(t, previous)
		chunks := wireWrittenChunks(1)
		if err := p.sender.SendSnapshot(chunks); err != nil {
			t.Fatalf("SendSnapshot: %v", err)
		}
		p.awaitSnapshot(t, chunks)
	})

	t.Run("mixed_batch", func(t *testing.T) {
		for _, msgType := range []uint64{proto.Heartbeat, proto.Replicate} {
			t.Run(proto.MessageTypeName(msgType), func(t *testing.T) {
				p := newWireWrittenPair(t, WireWindow{}, func(shardID uint64) uint64 {
					if shardID == 1 {
						return current
					}
					return previous
				})
				// Both messages wait before the worker starts, so it takes
				// them as one batch.
				sq := installIdleQueue(t, p.sender, p.target)
				for shardID := uint64(1); shardID <= 2; shardID++ {
					if _, queued := p.sender.enqueue(p.target, wireWrittenMsg(msgType, shardID), false); !queued {
						t.Fatalf("the message of shard %d was not queued", shardID)
					}
				}
				go p.sender.drainSendQueue(p.target, sq)

				batches := p.awaitMessages(t, 2)
				if len(batches) != 1 || len(batches[0].Requests) != 2 ||
					batches[0].Requests[0].ShardID != 1 || batches[0].Requests[1].ShardID != 2 {
					t.Fatalf("arrived as %+v, want one batch with shard 1 and then shard 2", batches)
				}
				if got := batches[0].BinVer; got != previous {
					t.Fatalf("the mixed batch arrived with BinVer %d, want %d", got, previous)
				}
			})
		}
	})

	t.Run("switched", func(t *testing.T) {
		p := newWireWrittenPair(t, nextBuildWindow(), func(uint64) uint64 { return current })
		p.wantReplicateAndHeartbeat(t, current)
	})
}

// TestWireVersionWritten_SnapshotKeepsOneVersion checks that a switch
// committed while a snapshot is being sent does not change the version inside
// the stream: a receiver that reads only the previous version gets all of it.
func TestWireVersionWritten_SnapshotKeepsOneVersion(t *testing.T) {
	previous, current := nextBuildWindow().Proto.Previous, nextBuildWindow().Proto.Current

	t.Run("streaming", func(t *testing.T) {
		var committed atomic.Uint64
		committed.Store(previous)
		p := newWireWrittenPair(t, WireWindow{}, func(uint64) uint64 { return committed.Load() })
		chunks := wireWrittenChunks(3)
		meta := SnapshotHeader{ShardID: 1, ReplicaID: 2, From: 1, Index: 100, Term: 1, ChunkCount: 3}
		err := p.sender.SendSnapshotStreaming(meta, func(emit func(proto.SnapshotChunk) error) error {
			for i := range chunks {
				if err := emit(chunks[i]); err != nil {
					return err
				}
				if i == 0 {
					committed.Store(current)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("SendSnapshotStreaming: %v", err)
		}
		p.awaitSnapshot(t, chunks)
		if got := committed.Load(); got != current {
			t.Fatalf("the committed version is %d after the send, want %d: no switch happened in the stream", got, current)
		}
	})

	t.Run("chunks", func(t *testing.T) {
		var committed atomic.Uint64
		committed.Store(previous)
		p := newWireWrittenPair(t, WireWindow{}, func(uint64) uint64 { return committed.Load() }, func(c *Config) {
			// Runs after the header is written and before the first chunk.
			c.EventListener = &config.EventListener{
				OnSnapshotSendStarted: func(config.SnapshotInfo) { committed.Store(current) },
			}
		})
		chunks := wireWrittenChunks(3)
		if err := p.sender.SendSnapshot(chunks); err != nil {
			t.Fatalf("SendSnapshot: %v", err)
		}
		p.awaitSnapshot(t, chunks)
		if got := committed.Load(); got != current {
			t.Fatalf("the committed version is %d after the send, want %d: no switch happened in the stream", got, current)
		}
	})
}
