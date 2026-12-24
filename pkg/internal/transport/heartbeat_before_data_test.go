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
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// heartbeatFirstWrite is what still waited in the queue when the worker wrote
// one frame.
type heartbeatFirstWrite struct{ data, heartbeats int }

// awaitHeartbeatFirstArrivals waits until h has received at least the given
// numbers of data messages and heartbeats.
func awaitHeartbeatFirstArrivals(t *testing.T, h *testHandler, wantData, wantHeartbeats int) {
	t.Helper()
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()
	for {
		data, heartbeats := 0, 0
		for _, b := range h.getBatches() {
			for i := range b.Requests {
				if isHeartbeatMessage(b.Requests[i].Type) {
					heartbeats++
				} else {
					data++
				}
			}
		}
		if data >= wantData && heartbeats >= wantHeartbeats {
			return
		}
		select {
		case <-h.batchNotify:
		case <-deadline.C:
			t.Fatalf("%d of %d data messages and %d of %d heartbeats arrived before the deadline",
				data, wantData, heartbeats, wantHeartbeats)
		}
	}
}

// TestSendWorker_SendsHeartbeatsBeforeQueuedData checks that a backlog of data
// does not delay heartbeats: the worker writes every waiting heartbeat before
// it takes data, and one queued while a data frame is written goes out before
// any more data is taken. The order is observed at the sender, because
// heartbeats and data travel on different streams.
func TestSendWorker_SendsHeartbeatsBeforeQueuedData(t *testing.T) {
	const dataMsgs, heartbeats = 300, 64
	mtls := testMTLSConfig(t)
	h := newTestHandler()
	receiver := newStartedTransport(t, mtls, registry.NewRegistry(), h)
	sender := newStartedTransport(t, mtls, registry.NewRegistry(), newTestHandler())
	target := receiver.Addr().String()
	if _, err := sender.getConnection(target, ""); err != nil {
		t.Fatalf("connect: %v", err)
	}

	sq := installIdleQueue(t, sender, target)
	heartbeat := proto.Message{Type: proto.Heartbeat, ShardID: 7, From: 1, To: 2, Term: 1}
	for i := uint64(1); i <= dataMsgs; i++ {
		if _, queued := sender.enqueue(target, bytesMsg(i, 16), false); !queued {
			t.Fatalf("data message %d was not queued", i)
		}
	}
	for i := range heartbeats {
		if _, queued := sender.enqueue(target, heartbeat, false); !queued {
			t.Fatalf("heartbeat %d was not queued", i)
		}
	}

	var (
		mu          sync.Mutex
		writes      []heartbeatFirstWrite
		firstData   = -1 // index in writes of the first data frame
		extraQueued bool
	)
	sender.frameWriteHook = func() {
		mu.Lock()
		defer mu.Unlock()
		w := heartbeatFirstWrite{data: len(sq.ch), heartbeats: len(sq.hbCh)}
		writes = append(writes, w)
		// Fewer data messages wait than were queued: this frame carries data.
		if firstData < 0 && w.data < dataMsgs {
			firstData = len(writes) - 1
			_, extraQueued = sender.enqueue(target, heartbeat, false)
		}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		sender.drainSendQueue(target, sq)
	}()

	awaitHeartbeatFirstArrivals(t, h, dataMsgs, heartbeats)
	mu.Lock()
	got, first, queued := append([]heartbeatFirstWrite(nil), writes...), firstData, extraQueued
	mu.Unlock()

	// All data arrived, so there was a data frame. No write up to the one
	// that emptied the heartbeat channel may have taken data.
	if first < 0 {
		t.Fatalf("no data frame among the writes %v", got)
	}
	for i, w := range got {
		if w.data != dataMsgs {
			t.Fatalf("write %d took data while heartbeats waited: %d data messages and %d heartbeats left; writes %v",
				i, w.data, w.heartbeats, got)
		}
		if w.heartbeats == 0 {
			break
		}
	}
	if got[first].data == 0 {
		t.Fatalf("the first data batch took the whole backlog, so nothing is shown about the next heartbeat; writes %v", got)
	}
	if !queued {
		t.Fatalf("the heartbeat offered at the first data frame was not queued; writes %v", got)
	}
	// The batch already taken may fill further frames while the heartbeat
	// waits; the write that takes the heartbeat must come before more data.
	next := first + 1
	for next < len(got) && got[next].heartbeats != 0 && got[next].data == got[first].data {
		next++
	}
	if next == len(got) {
		t.Fatalf("no write took the heartbeat queued at the first data frame; writes %v", got)
	}
	if got[next].heartbeats != 0 || got[next].data != got[first].data {
		t.Fatalf("write %d took more data before the waiting heartbeat; writes %v", next, got)
	}
	awaitHeartbeatFirstArrivals(t, h, dataMsgs, heartbeats+1)

	if err := sender.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	waitForChan(t, done, 30*time.Second, "the send worker did not return after Stop")
}
