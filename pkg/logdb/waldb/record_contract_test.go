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

package waldb

import (
	"bytes"
	"errors"
	"testing"
)

// TestEncodeRecordMaxPayload pins the largest payload of one record: the
// length field has two bytes, so 65535 bytes round-trip and one more is
// refused instead of being written with a length that wrapped to 0.
func TestEncodeRecordMaxPayload(t *testing.T) {
	const largest = 65535
	payload := bytes.Repeat([]byte{0xa5}, largest+1)
	// The buffer has room for both, so only the payload bound can refuse.
	buf := make([]byte, recordHeaderSize+len(payload))

	n, err := encodeRecord(buf, RecordFull, 7, 3, payload[:largest])
	if err != nil {
		t.Fatalf("encodeRecord of %d bytes: %v", largest, err)
	}
	if n != recordHeaderSize+largest {
		t.Fatalf("encodeRecord wrote %d bytes, want %d", n, recordHeaderSize+largest)
	}
	data, recType, durSeq, genStart, consumed, err := decodeRecord(buf[:n])
	if err != nil {
		t.Fatalf("decodeRecord: %v", err)
	}
	if recType != RecordFull || durSeq != 7 || genStart != 3 || consumed != n {
		t.Fatalf("decodeRecord = type %d, sequence %d, generation start %d, %d bytes; want %d, 7, 3, %d",
			recType, durSeq, genStart, consumed, RecordFull, n)
	}
	if !bytes.Equal(data, payload[:largest]) {
		t.Fatalf("the decoded payload (%d bytes) differs from the encoded one (%d bytes)", len(data), largest)
	}

	if n, err := encodeRecord(buf, RecordFull, 7, 3, payload); !errors.Is(err, ErrBufferTooSmall) || n != 0 {
		t.Fatalf("encodeRecord of %d bytes = %d, %v; want 0, ErrBufferTooSmall", len(payload), n, err)
	}
}
