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

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

func putEntry(index uint64, key, value string) sm.Entry {
	return sm.Entry{Index: index, Cmd: encodePut(key, value)}
}

func update(t *testing.T, s sm.StateMachine, entries ...sm.Entry) error {
	t.Helper()
	return s.(*kv).Update(context.Background(), entries, make([]sm.Result, len(entries)))
}

// TestUpdate_SameIndexTwiceFails: an entry whose index does not rise above
// the last applied one is refused, and the state is left as it was.
func TestUpdate_SameIndexTwiceFails(t *testing.T) {
	s := newKV(shardID, 1)
	if err := update(t, s, putEntry(5, "a", "1")); err != nil {
		t.Fatalf("first apply at index 5: %v", err)
	}
	if err := update(t, s, putEntry(5, "a", "2")); err == nil {
		t.Fatal("a second apply at index 5 must fail")
	}
	if err := update(t, s, putEntry(4, "a", "3")); err == nil {
		t.Fatal("an apply at index 4 after index 5 must fail")
	}
	if got := s.(*kv).data["a"]; got != "1" {
		t.Errorf("a refused entry changed the state: a=%q, want %q", got, "1")
	}
	if err := update(t, s, putEntry(6, "a", "4")); err != nil {
		t.Errorf("the next index must apply: %v", err)
	}
}

// TestUpdate_IndexMustRiseWithinABatch: a batch whose indices repeat is
// refused at the repeated entry.
func TestUpdate_IndexMustRiseWithinABatch(t *testing.T) {
	s := newKV(shardID, 1)
	if err := update(t, s, putEntry(1, "a", "1"), putEntry(1, "b", "2")); err == nil {
		t.Fatal("a batch with index 1 twice must fail")
	}
}

// TestRecoverFromSnapshot_SetsTheLastIndex: after a snapshot recovery the
// next entry must rise above the snapshot's index.
func TestRecoverFromSnapshot_SetsTheLastIndex(t *testing.T) {
	b, err := json.Marshal(kvSnapshot{Applied: 10, Data: map[string]string{"a": "1"}})
	if err != nil {
		t.Fatal(err)
	}
	s := newKV(shardID, 1)
	if err := s.(*kv).RecoverFromSnapshot(context.Background(), bytes.NewReader(b), nil); err != nil {
		t.Fatalf("recover: %v", err)
	}
	if err := update(t, s, putEntry(10, "a", "2")); err == nil {
		t.Fatal("an entry at the snapshot's index must fail after the recovery")
	}
	if err := update(t, s, putEntry(11, "a", "3")); err != nil {
		t.Fatalf("the entry after the snapshot's index must apply: %v", err)
	}
}
