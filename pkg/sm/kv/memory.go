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

package kv

import (
	"context"
	"encoding/binary"
	"io"
	"sort"
	"sync"

	"github.com/cespare/xxhash/v2"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// MemoryStore is a simple in-memory KV state machine. A RWMutex protects the
// data map and the cmds scratch slice.
//
// Inside a shard the mutex is not what separates reads from applies: QuicRaft
// serializes Update against Lookup on this tier, and the RSM adapter enforces
// that by holding its readGuard for writing across Apply and for reading across
// Lookup/NALookup/NALookupBuf/GetHash. SaveSnapshot on this tier likewise runs
// with applies drained under the engine's saving gate. The mutex is kept
// because MemoryStore is an exported type usable outside a shard, because it
// lets SaveSnapshot deep-copy under a read lock rather than serializing to the
// writer under one, and as defence in depth if the adapter's guard changes.
type MemoryStore struct {
	mu   sync.RWMutex
	data map[string][]byte

	// cmds is a scratch slice reused across Update calls for the decode
	// pass, avoiding a per-batch allocation. Guarded by mu; entries alias
	// Entry.Cmd only for the duration of a single Update call.
	cmds []Command
}

// NewMemoryStore creates a new MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{data: make(map[string][]byte)}
}

// Update applies committed entries to the in-memory store.
//
// The entries are committed Raft log entries: they MUST be applied
// deterministically on every replica, so a payload that fails to decode
// produces the reserved sm.ResultInvalidCommand result for that entry
// rather than an Update error (the engine treats an Update error as
// terminal for the shard). All entries are decoded before any mutation,
// so no error return can occur after the first write and the
// all-or-nothing contract of sm.StateMachine.Update holds.
func (m *MemoryStore) Update(_ context.Context, entries []sm.Entry, results []sm.Result) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Pass 1: decode every command before mutating anything. An
	// undecodable payload is marked with the zero Command (Op 0 is not a
	// valid opcode) and its reserved per-entry result is written now.
	if cap(m.cmds) < len(entries) {
		m.cmds = make([]Command, len(entries))
	}
	cmds := m.cmds[:len(entries)]
	for i, e := range entries {
		cmd, ok := decodeEntry(e.Cmd)
		if !ok {
			results[i] = sm.Result{Value: sm.ResultInvalidCommand}
		}
		cmds[i] = cmd
	}

	// Pass 2: apply. applyCommand cannot fail, so the batch applies fully.
	for i := range cmds {
		if cmds[i].Op == 0 {
			continue
		}
		results[i] = applyCommand(m.data, &cmds[i])
	}
	// Drop aliases into Entry.Cmd buffers, which the engine may recycle
	// after Update returns (Config.ZeroCopyEntryCmd).
	clear(cmds)
	return nil
}

// Lookup reads a value by key. Accepts []byte, string, or ListQuery query types.
func (m *MemoryStore) Lookup(_ context.Context, query interface{}) (interface{}, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if lq, ok := query.(ListQuery); ok {
		return listResult(appendKeysWithPrefix(nil, m.data, lq.Prefix)), nil
	}
	key, err := queryKey(query)
	if err != nil {
		return nil, err
	}
	val, exists := m.data[string(key)]
	if !exists {
		return nil, &KeyNotFoundError{Key: string(key)}
	}
	return cloneValue(val), nil
}

// BytesLookup performs a byte-slice lookup, returning an owned copy.
func (m *MemoryStore) BytesLookup(key []byte) ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	val, exists := m.data[string(key)]
	if !exists {
		return nil, &KeyNotFoundError{Key: string(key)}
	}
	return cloneValue(val), nil
}

// BytesLookupInto implements sm.NALookupInto. It copies the value for key
// into dst, growing it via append if necessary, and returns the populated
// sub-slice. The caller owns the returned slice and MUST NOT retain dst
// across a subsequent call that may use the same backing array.
func (m *MemoryStore) BytesLookupInto(key, dst []byte) ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	val, exists := m.data[string(key)]
	if !exists {
		return nil, &KeyNotFoundError{Key: string(key)}
	}
	dst = dst[:0]
	dst = append(dst, val...)
	return dst, nil
}

// GetHash computes a deterministic xxhash64 hash of all key-value pairs.
// Each key and value is hashed via hashLenPrefixed so pair boundaries are
// unambiguous.
func (m *MemoryStore) GetHash() (uint64, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	h := xxhash.New()
	keys := make([]string, 0, len(m.data))
	for k := range m.data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if err := hashLenPrefixed(h, k, m.data[k]); err != nil {
			return 0, err
		}
	}
	return h.Sum64(), nil
}

// hashLenPrefixed writes one key-value pair into h with a fixed-width
// uint64 little-endian length prefix before the key and before the value.
// Without the prefixes the concatenated stream is ambiguous —
// {"user":"1"} and {"use":"r1"} would hash identically, so genuine
// divergence could go undetected by the very API that exists to detect it.
// Shared by MemoryStore.GetHash and ConcurrentStore.GetHash so both stores
// produce the same hash for the same logical contents.
func hashLenPrefixed(h *xxhash.Digest, key string, val []byte) error {
	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(key)))
	if _, err := h.Write(lenBuf[:]); err != nil {
		return &HashWriteError{Err: err}
	}
	if _, err := h.WriteString(key); err != nil {
		return &HashWriteError{Err: err}
	}
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(val)))
	if _, err := h.Write(lenBuf[:]); err != nil {
		return &HashWriteError{Err: err}
	}
	if _, err := h.Write(val); err != nil {
		return &HashWriteError{Err: err}
	}
	return nil
}

// SaveSnapshot serializes all key-value pairs to the writer.
// Format: [count:4 LE] then for each pair: [keyLen:4 LE][key][valLen:4 LE][val].
//
// A deep copy of the data map is taken under a read lock so that
// serialization proceeds without blocking concurrent Update calls.
func (m *MemoryStore) SaveSnapshot(_ context.Context, w io.Writer, stopper <-chan struct{}) error {
	// Deep-copy under read lock.
	m.mu.RLock()
	clone := make(map[string][]byte, len(m.data))
	for k, v := range m.data {
		clone[k] = cloneValue(v)
	}
	m.mu.RUnlock()

	return writeSnapshot(w, clone, stopper)
}

// RecoverFromSnapshot restores state from the reader, replacing all
// existing data once the whole stream has parsed.
func (m *MemoryStore) RecoverFromSnapshot(_ context.Context, r io.Reader, stopper <-chan struct{}) error {
	var newData map[string][]byte
	err := readSnapshot(r, stopper,
		func(hint int) { newData = make(map[string][]byte, hint) },
		func(key, val []byte) { newData[string(key)] = val },
	)
	if err != nil {
		return err
	}

	m.mu.Lock()
	m.data = newData
	m.mu.Unlock()
	return nil
}

// Close releases all resources held by the store.
func (m *MemoryStore) Close(_ context.Context) error {
	m.mu.Lock()
	m.data = nil
	m.mu.Unlock()
	return nil
}

// Compile-time assertions.
var (
	_ sm.StateMachine = (*MemoryStore)(nil)
	_ sm.Hasher       = (*MemoryStore)(nil)
	_ sm.NALookup     = (*MemoryStore)(nil)
	_ sm.NALookupInto = (*MemoryStore)(nil)
)
