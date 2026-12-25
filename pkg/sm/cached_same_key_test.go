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

package sm

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"testing"
)

// Values with a meaning of their own to sameKeySM. Every other value is
// stored as it is.
const (
	sameKeyDelete  = "<delete>"  // removes the key
	sameKeyDecline = "<decline>" // leaves the store unchanged, condDeclined
	sameKeyInvalid = "<invalid>" // leaves the store unchanged, ResultInvalidCommand
)

// sameKeyExtract is kvExtract with a nil value for a delete.
func sameKeyExtract(cmd []byte) (string, []byte) {
	key, value := kvExtract(cmd)
	if string(value) == sameKeyDelete {
		return key, nil
	}
	return key, value
}

// sameKeySM is a kvDiskSM whose commands can also delete a key or be refused.
type sameKeySM struct {
	*kvDiskSM
}

func (s *sameKeySM) Update(_ context.Context, entries []Entry, results []Result) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, e := range entries {
		key, value := kvExtract(e.Cmd)
		results[i] = Result{Value: condStored}
		switch string(value) {
		case sameKeyDecline:
			results[i].Value = condDeclined
		case sameKeyInvalid:
			results[i].Value = ResultInvalidCommand
		case sameKeyDelete:
			delete(s.state, key)
		default:
			s.state[key] = bytes.Clone(value)
		}
	}
	return nil
}

func (s *sameKeySM) BytesLookup(key []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Clone(s.state[string(key)]), nil
}

// TestCachedSameKeyTwiceInOneBatch asserts that only the last applied entry of
// a key reaches the cache. EntryApplied runs after the inner update and before
// the cache is filled again, so a read from inside it must return what the
// inner state machine holds, never an earlier value of the batch.
func TestCachedSameKeyTwiceInOneBatch(t *testing.T) {
	tests := []struct {
		name       string
		maxEntries int
		cmds       []string
		asked      []string          // commands EntryApplied is asked about, in order
		want       map[string]string // the whole cache after the batch
	}{
		{
			name:  "two values",
			cmds:  []string{"k=v1", "k=v2"},
			asked: []string{"k=v1", "k=v2"},
			want:  map[string]string{"k": "v2"},
		},
		{
			name:  "value then declined write",
			cmds:  []string{"k=v1", "k=" + sameKeyDecline},
			asked: []string{"k=v1", "k=" + sameKeyDecline},
			want:  map[string]string{"k": "v1"},
		},
		{
			name:  "value then invalid command",
			cmds:  []string{"k=v1", "k=" + sameKeyInvalid},
			asked: []string{"k=v1"},
			want:  map[string]string{"k": "v1"},
		},
		{
			name:  "value then delete",
			cmds:  []string{"k=v1", "k=" + sameKeyDelete},
			asked: []string{"k=v1", "k=" + sameKeyDelete},
			want:  map[string]string{},
		},
		{
			name:  "delete then value",
			cmds:  []string{"k=" + sameKeyDelete, "k=v2"},
			asked: []string{"k=" + sameKeyDelete, "k=v2"},
			want:  map[string]string{"k": "v2"},
		},
		{
			name:  "declined write then value",
			cmds:  []string{"k=" + sameKeyDecline, "k=v2"},
			asked: []string{"k=" + sameKeyDecline, "k=v2"},
			want:  map[string]string{"k": "v2"},
		},
		{
			name:  "three entries around another key",
			cmds:  []string{"k=v1", "other=o1", "k=v2", "k=v3"},
			asked: []string{"k=v1", "other=o1", "k=v2", "k=v3"},
			want:  map[string]string{"k": "v3", "other": "o1"},
		},
		{
			// The keys enter the cache in log order, so the most recently
			// written ones survive when the batch exceeds the capacity.
			name:       "more keys than the cache holds",
			maxEntries: 2,
			cmds:       []string{"c=1", "b=2", "a=3", "c=4"},
			asked:      []string{"c=1", "b=2", "a=3", "c=4"},
			want:       map[string]string{"a": "3", "c": "4"},
		},
		{
			// The replaced value of k must not enter the cache even for a
			// moment: in a cache of one entry it would push z out.
			name:       "replaced value evicts no other key",
			maxEntries: 1,
			cmds:       []string{"z=1", "k=v1", "k=" + sameKeyDelete},
			asked:      []string{"z=1", "k=v1", "k=" + sameKeyDelete},
			want:       map[string]string{"z": "1"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inner := &sameKeySM{kvDiskSM: newKVDiskSM()}
			var cached *CachedDiskStateMachine
			var asked []string
			maxEntries := tt.maxEntries
			if maxEntries == 0 {
				maxEntries = 16
			}
			cached, err := NewCachedDiskStateMachine(inner, CacheConfig{
				MaxEntries: maxEntries,
				ExtractKV:  sameKeyExtract,
				EntryApplied: func(cmd []byte, result Result) bool {
					asked = append(asked, string(cmd))
					key, _ := kvExtract(cmd)
					got, err := cached.BytesLookup([]byte(key))
					if err != nil {
						t.Errorf("BytesLookup(%q) while asked about %q: %v", key, cmd, err)
					}
					held, err := inner.BytesLookup([]byte(key))
					if err != nil {
						t.Errorf("inner BytesLookup(%q): %v", key, err)
					}
					if !bytes.Equal(got, held) {
						t.Errorf("BytesLookup(%q) while asked about %q = %q, but the store holds %q", key, cmd, got, held)
					}
					return result.Value == condStored
				},
			})
			if err != nil {
				t.Fatalf("NewCachedDiskStateMachine: %v", err)
			}

			entries := make([]Entry, len(tt.cmds))
			for i, cmd := range tt.cmds {
				entries[i] = Entry{Index: uint64(i + 1), Cmd: []byte(cmd)}
			}
			if err := cached.Update(context.Background(), entries, make([]Result, len(entries))); err != nil {
				t.Fatalf("Update: %v", err)
			}

			if !slices.Equal(asked, tt.asked) {
				t.Errorf("EntryApplied asked about %q, want %q", asked, tt.asked)
			}
			if n := cached.cache.Len(); n != len(tt.want) {
				t.Errorf("cache holds %d keys, want %d", n, len(tt.want))
			}
			for key, want := range tt.want {
				if got, hit := cached.cache.Get(key); !hit || string(got) != want {
					t.Errorf("cache.Get(%q) = %q, %t, want %q", key, got, hit, want)
				}
			}
		})
	}
}

// discardSM is an inner state machine whose Update does nothing, so that a
// benchmark measures the cache layer alone.
type discardSM struct {
	*kvDiskSM
}

func (discardSM) Update(context.Context, []Entry, []Result) error { return nil }

// BenchmarkCachedUpdateDistinctKeys measures Update for batches without a
// repeated key.
func BenchmarkCachedUpdateDistinctKeys(b *testing.B) {
	for _, n := range []int{1, 16, 256, 4096} {
		b.Run(fmt.Sprintf("entries=%d", n), func(b *testing.B) {
			cached, err := NewCachedDiskStateMachine(discardSM{newKVDiskSM()}, CacheConfig{
				MaxEntries: n,
				ExtractKV:  kvExtract,
			})
			if err != nil {
				b.Fatalf("NewCachedDiskStateMachine: %v", err)
			}
			entries := make([]Entry, n)
			for i := range entries {
				// Multiplying by an odd constant scatters the keys, so the
				// batch is not already in key order.
				key := uint32(i) * 2654435761
				entries[i] = Entry{Index: uint64(i + 1), Cmd: fmt.Appendf(nil, "key-%08x=value", key)}
			}
			results := make([]Result, n)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := cached.Update(context.Background(), entries, results); err != nil {
					b.Fatalf("Update: %v", err)
				}
			}
		})
	}
}
