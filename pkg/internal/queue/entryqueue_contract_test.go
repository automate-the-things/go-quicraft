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

package queue

import (
	"runtime"
	"sync"
	"testing"
	"time"
)

// trackedItem is a queue item that carries the slot AddTracked records its
// batch in, so the consumer can ask Taken about each item it receives.
type trackedItem struct {
	at uint64
}

// TestEntryQueueBatch_TakenExactUnderConcurrentAddTracked: with producers
// adding while the consumer swaps, an item is reported taken exactly once its
// batch is handed off: not while the batch is only swapped out, and always
// afterwards. The queue is small, so adds are also refused and retried. The
// race detector checks that the slot is written under the queue's lock.
func TestEntryQueueBatch_TakenExactUnderConcurrentAddTracked(t *testing.T) {
	const (
		producers   = 4
		perProducer = 5000
		total       = producers * perProducer
	)
	q := NewEntryQueue[*trackedItem](16, 512)
	expired := make(chan struct{})
	timer := time.AfterFunc(60*time.Second, func() { close(expired) })
	defer timer.Stop()

	var wg sync.WaitGroup
	defer wg.Wait()
	// Closed before the wait above, so a failed consumer ends the producers.
	defer q.Close()
	for range producers {
		wg.Go(func() {
			for range perProducer {
				item := &trackedItem{}
				for !q.AddTracked([]*trackedItem{item}, &item.at) {
					if _, closed := q.Taken(&item.at); closed {
						return
					}
					runtime.Gosched()
				}
			}
		})
	}

	seen := make(map[*trackedItem]struct{}, total)
	var buf []*trackedItem
	for len(seen) < total {
		select {
		case <-expired:
			t.Fatalf("the consumer received %d of %d accepted items before the deadline", len(seen), total)
		default:
		}
		items, id := q.SwapBatch(buf)
		buf = items
		if len(items) == 0 {
			runtime.Gosched()
			continue
		}
		for _, item := range items {
			if taken, _ := q.Taken(&item.at); taken {
				t.Fatalf("an item of batch %d was reported taken before its hand-off", id)
			}
		}
		if !q.HandOff(id) {
			t.Fatalf("HandOff(%d) = false on an open queue", id)
		}
		for _, item := range items {
			if taken, _ := q.Taken(&item.at); !taken {
				t.Fatalf("an item of batch %d was not reported taken after its hand-off", id)
			}
			if _, dup := seen[item]; dup {
				t.Fatalf("batch %d delivered an item a second time", id)
			}
			seen[item] = struct{}{}
		}
	}
}
