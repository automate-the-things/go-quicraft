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

package session

import (
	"bytes"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// contractManager returns a manager that caps each owner at one session, with
// one session holding one response for each client ID. The owner of a client is
// its ID plus 100.
func contractManager(t *testing.T, clientIDs ...uint64) *Manager {
	t.Helper()
	m := NewManager(10, 10, 1)
	for _, id := range clientIDs {
		if err := m.Register(id, id+100, 1); err != nil {
			t.Fatalf("Register(%d): %v", id, err)
		}
		if err := m.RecordResult(id, 1, 0, 2, sm.Result{Value: id, Data: []byte("payload")}); err != nil {
			t.Fatalf("RecordResult(%d): %v", id, err)
		}
	}
	return m
}

// contractEncoding returns the MarshalTo output of m.
func contractEncoding(t *testing.T, m *Manager) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := m.MarshalTo(&buf); err != nil {
		t.Fatalf("MarshalTo: %v", err)
	}
	return buf.Bytes()
}

// TestUnmarshalFrom_FailureLeavesStateIntact: a stream cut at any byte fails
// and leaves the sessions, and the count each owner is capped on, as they were.
func TestUnmarshalFrom_FailureLeavesStateIntact(t *testing.T) {
	m := contractManager(t, 1, 2)
	before := contractEncoding(t, m)
	stream := contractEncoding(t, contractManager(t, 3, 4, 5))

	for n := range len(stream) {
		if err := m.UnmarshalFrom(bytes.NewReader(stream[:n])); err == nil {
			t.Fatalf("UnmarshalFrom of %d of %d bytes succeeded, want an error", n, len(stream))
		}
		if after := contractEncoding(t, m); !bytes.Equal(before, after) {
			t.Fatalf("stream cut at %d of %d bytes: the failed UnmarshalFrom changed the encoded state at byte %d",
				n, len(stream), firstDifference(before, after))
		}
	}

	if err := m.Register(6, 101, 3); err == nil {
		t.Error("owner 101 registered a second session: the failed UnmarshalFrom lost its count")
	}
	if err := m.Register(7, 103, 3); err != nil {
		t.Errorf("owner 103, seen only in the failed streams, cannot register: %v", err)
	}
}
