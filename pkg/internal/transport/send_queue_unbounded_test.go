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
	"math"
	"testing"
)

// TestSendQueue_MaxUint64IsNoLimit checks that a byte limit of math.MaxUint64
// is no limit: large messages are queued, none is dropped and no byte is
// counted.
func TestSendQueue_MaxUint64IsNoLimit(t *testing.T) {
	tr, rec := newDropTransport(t, withSendQueueBytes(math.MaxUint64))
	sq := installIdleQueue(t, tr, sendQueueBytesTarget)

	const messages = 3
	for i := uint64(1); i <= messages; i++ {
		if _, queued := tr.enqueue(sendQueueBytesTarget, bytesMsg(i, 1<<20), false); !queued {
			t.Fatalf("message %d refused without a limit", i)
		}
	}
	if len(sq.ch) != messages {
		t.Errorf("queue holds %d messages, want %d", len(sq.ch), messages)
	}
	if got := sq.bytes.Load(); got != 0 {
		t.Errorf("queued bytes = %d, want 0", got)
	}
	if got, ok := rec.firstDropWithReason(dropReasonQueueFull); ok {
		t.Errorf("recorded drop %+v, want none", got)
	}
}
