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
	"strings"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// This file holds what MemoryStore and ConcurrentStore do alike. The
// functions take no lock: each store calls them under its own.

// decodeEntry decodes a committed entry's payload. It reports false for a
// payload applyCommand cannot apply, which the store answers with
// sm.ResultInvalidCommand.
func decodeEntry(payload []byte) (Command, bool) {
	cmd, err := DecodeCommand(payload)
	if err != nil {
		return Command{}, false
	}
	switch cmd.Op {
	case OpPut, OpGet, OpDelete, OpPutIfAbsent:
		return cmd, true
	default:
		// Unreachable while DecodeCommand validates the opcode range; kept
		// so a future opcode gap stays deterministic.
		return Command{}, false
	}
}

// applyCommand applies one command that decodeEntry accepted to data and
// returns its result. It cannot fail, so a decoded batch applies fully. The
// stored value is a copy, because cmd may alias Entry.Cmd.
func applyCommand(data map[string][]byte, cmd *Command) sm.Result {
	switch cmd.Op {
	case OpPut:
		data[string(cmd.Key)] = cloneValue(cmd.Value)
		return sm.Result{Value: uint64(len(cmd.Value))}
	case OpPutIfAbsent:
		// The existence check runs here, inside Update, so it is evaluated
		// against the replicated state at this log position on every replica:
		// the same input producing the same decision everywhere, which is
		// what keeps the replicas identical. Declining is a normal outcome
		// reported through Result.Value, not an error: a caller losing the
		// race has received a correct answer.
		if _, exists := data[string(cmd.Key)]; exists {
			return sm.Result{Value: ResultNotStored}
		}
		data[string(cmd.Key)] = cloneValue(cmd.Value)
		return sm.Result{Value: ResultStored}
	case OpDelete:
		delete(data, string(cmd.Key))
		return sm.Result{Value: 1}
	default:
		// Get in Update is a no-op (reads go through Lookup).
		return sm.Result{Value: 0}
	}
}

// cloneValue returns an owned copy of val. The copy is never nil.
func cloneValue(val []byte) []byte {
	cp := make([]byte, len(val))
	copy(cp, val)
	return cp
}

// queryKey returns the key a Lookup query other than ListQuery names.
func queryKey(query interface{}) ([]byte, error) {
	switch q := query.(type) {
	case []byte:
		return q, nil
	case string:
		return []byte(q), nil
	default:
		return nil, &InvalidCommandError{Reason: "query must be []byte or string"}
	}
}

// appendKeysWithPrefix appends to keys every key of data that starts with
// prefix, in no particular order.
func appendKeysWithPrefix(keys []string, data map[string][]byte, prefix string) []string {
	for k := range data {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	return keys
}

// listResult sorts keys and returns them as the answer to a ListQuery, which
// is an empty slice and not nil when no key matched.
func listResult(keys []string) []string {
	if keys == nil {
		return []string{}
	}
	sort.Strings(keys)
	return keys
}

// writeSnapshot writes every pair of data to w.
// Format: [count:4 LE] then for each pair: [keyLen:4 LE][key][valLen:4 LE][val].
//
// The pairs are written in key order. Ranging the map directly would emit them
// in Go's randomised iteration order, so two replicas holding identical state,
// or one replica snapshotting the same state twice, would produce different
// bytes. That defeats every byte-level comparison of a snapshot: divergence
// detection, deduplication, and any digest an operator compares across
// replicas. readSnapshot accepts the pairs in any order.
func writeSnapshot(w io.Writer, data map[string][]byte, stopper <-chan struct{}) error {
	if err := binary.Write(w, binary.LittleEndian, uint32(len(data))); err != nil {
		return err
	}
	keys := make([]string, 0, len(data))
	for k := range data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		select {
		case <-stopper:
			return context.Canceled
		default:
		}
		if err := writeSnapshotField(w, []byte(k)); err != nil {
			return err
		}
		if err := writeSnapshotField(w, data[k]); err != nil {
			return err
		}
	}
	return nil
}

// writeSnapshotField writes a key or a value after its four-byte length.
func writeSnapshotField(w io.Writer, field []byte) error {
	if err := binary.Write(w, binary.LittleEndian, uint32(len(field))); err != nil {
		return err
	}
	_, err := w.Write(field)
	return err
}

// readSnapshot parses a stream writeSnapshot wrote. It calls start once, with
// a capacity hint for the pairs that follow, and then put for each pair; put
// owns the slices it is given.
//
// The stream comes from a peer and is untrusted. An error can follow any
// number of put calls, so the caller collects the pairs aside and installs
// them only when readSnapshot returns nil.
func readSnapshot(r io.Reader, stopper <-chan struct{}, start func(hint int), put func(key, val []byte)) error {
	var count uint32
	if err := binary.Read(r, binary.LittleEndian, &count); err != nil {
		return err
	}
	// Do not hand out the declared count: a hostile or corrupt one (up to ~4
	// billion) would trigger a multi-GB map preallocation before a single
	// record is read. If the snapshot really has more entries than the cap the
	// maps grow, and a count larger than the actual stream ends the loop early
	// when a read hits EOF.
	start(int(min(count, maxSnapshotMapHint)))
	for i := uint32(0); i < count; i++ {
		select {
		case <-stopper:
			return context.Canceled
		default:
		}
		key, err := readSnapshotField(r, MaxKeyLength)
		if err != nil {
			return err
		}
		val, err := readSnapshotField(r, MaxValueLength)
		if err != nil {
			return err
		}
		put(key, val)
	}
	return nil
}

// readSnapshotField reads a four-byte length and that many bytes. It refuses a
// length over maxLen before it allocates.
func readSnapshotField(r io.Reader, maxLen uint32) ([]byte, error) {
	var n uint32
	if err := binary.Read(r, binary.LittleEndian, &n); err != nil {
		return nil, err
	}
	if n > maxLen {
		return nil, errCorruptSnapshotLength
	}
	field := make([]byte, n)
	if _, err := io.ReadFull(r, field); err != nil {
		return nil, err
	}
	return field, nil
}
