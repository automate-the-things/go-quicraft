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

package proto

import (
	"errors"
	"testing"
)

// TestFrameDecodeChargeEdges: a negative wire length adds nothing to the
// charge, a decoded length below the wire length takes nothing from it, and an
// empty frame is free.
func TestFrameDecodeChargeEdges(t *testing.T) {
	for _, tc := range []struct{ wire, decoded, want int64 }{
		{-5, 100, DecodeCharge(100)},
		{100, 10, DecodeCharge(100)},
		{0, 100, DecodeCharge(100)},
		{0, 0, 0},
	} {
		if got := FrameDecodeCharge(tc.wire, tc.decoded); got != tc.want {
			t.Errorf("FrameDecodeCharge(%d, %d) = %d, want %d", tc.wire, tc.decoded, got, tc.want)
		}
	}
}

// TestMessageBatchCountBoundary: a batch of exactly MaxMessagesPerBatch of the
// smallest messages decodes, the same bytes less one are too short, and a count
// one above the limit is refused for the count itself.
func TestMessageBatchCountBoundary(t *testing.T) {
	full := MessageBatch{BinVer: WireVersion, Requests: make([]Message, MaxMessagesPerBatch)}
	buf := make([]byte, full.Size())
	n, err := full.MarshalTo(buf)
	if err != nil {
		t.Fatalf("MarshalTo: %v", err)
	}
	if want := len(craftedBatchHeader(0)) + MaxMessagesPerBatch*minMessageWireSize; n != want {
		t.Fatalf("encoded batch = %d bytes, want %d: the messages are not the smallest ones", n, want)
	}

	var got MessageBatch
	read, err := got.UnmarshalFrom(buf)
	if err != nil {
		t.Fatalf("UnmarshalFrom of MaxMessagesPerBatch messages: %v", err)
	}
	if read != n || len(got.Requests) != MaxMessagesPerBatch {
		t.Fatalf("UnmarshalFrom read %d bytes and %d messages, want %d and %d", read, len(got.Requests), n, MaxMessagesPerBatch)
	}

	// The count check refuses the short buffer before any message is decoded.
	var short MessageBatch
	if _, err := short.UnmarshalFrom(buf[:n-1]); !errors.Is(err, ErrBufferTooSmall) {
		t.Fatalf("UnmarshalFrom of one byte less = %v, want ErrBufferTooSmall", err)
	}
	if short.Requests != nil {
		t.Errorf("UnmarshalFrom of one byte less allocated %d messages, want none", len(short.Requests))
	}

	var over MessageBatch
	if _, err := over.UnmarshalFrom(craftedBatchHeader(MaxMessagesPerBatch + 1)); !errors.Is(err, ErrTooManyMessages) {
		t.Fatalf("UnmarshalFrom of a count of MaxMessagesPerBatch+1 = %v, want ErrTooManyMessages", err)
	}
}
