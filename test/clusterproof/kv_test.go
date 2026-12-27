//go:build integration

package clusterproof

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"maps"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// kvSep separates a put's key from its value in a proposal. Keys and values
// the harness writes never contain it.
const kvSep = 0

// encodePut is the proposal for put(key, value).
func encodePut(key, value string) []byte {
	b := make([]byte, 0, len(key)+1+len(value))
	b = append(b, key...)
	b = append(b, kvSep)
	return append(b, value...)
}

// decodePut splits a proposal built by encodePut.
func decodePut(cmd []byte) (string, string, error) {
	i := bytes.IndexByte(cmd, kvSep)
	if i < 0 {
		return "", "", fmt.Errorf("clusterproof: put without a separator: %q", cmd)
	}
	return string(cmd[:i]), string(cmd[i+1:]), nil
}

// allKeys is the Lookup query that returns a copy of the whole state; any
// other string query returns that one key's value.
type allKeys struct{}

// kv is the replicas' state machine: a last-write-wins string map, with a
// JSON snapshot so a restarted replica can recover from a snapshot as well
// as from the log.
type kv struct {
	mu   sync.RWMutex
	data map[string]string
	// applied is the log index of the last put applied; a snapshot carries
	// it so a recovery can report which snapshot it restored.
	applied uint64
}

// kvSnapshot is the snapshot payload.
type kvSnapshot struct {
	Applied uint64
	Data    map[string]string
}

var _ sm.StateMachine = (*kv)(nil)

func newKV(uint64, uint64) sm.StateMachine { return &kv{data: map[string]string{}} }

// nodeKV is the kv a replica process runs. An Update fault (an entry index
// that does not rise, an undecodable put) ends the process, so the harness
// sees an exit it did not cause and fails the run naming the replica,
// instead of a shard that only stops serving.
type nodeKV struct{ *kv }

var _ sm.StateMachine = nodeKV{}

func (s nodeKV) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	if err := s.kv.Update(ctx, entries, results); err != nil {
		nodeDie("state machine: %v", err)
	}
	return nil
}

// newKVCreate is the CreateFunc every replica starts its shard with.
func newKVCreate() sm.CreateFunc {
	return sm.NewCreateFunc(func(uint64, uint64) sm.StateMachine { return nodeKV{&kv{data: map[string]string{}}} })
}

// putHash is the result Update answers put(key, value) with: an FNV-1a hash
// of the proposal. The node checks it against its own command, so a result
// delivered to another proposal does not pass for its acknowledgement.
func putHash(key, value string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write(encodePut(key, value))
	return h.Sum64()
}

// checkPutResult fails a put whose result is not the hash of its own key and
// value: the result of another entry.
func checkPutResult(key, value string, got uint64) error {
	if want := putHash(key, value); got != want {
		return fmt.Errorf("put(%s) acknowledged with Value=%#x, want %#x, the hash of its own key and value", key, got, want)
	}
	return nil
}

// Update applies each put and answers it with putHash of its key and value.
// Every entry's index must be above the last one applied (or restored from
// a snapshot): one that is not is an entry applied twice or out of order,
// and fails the batch.
func (s *kv) Update(_ context.Context, entries []sm.Entry, results []sm.Result) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, e := range entries {
		if e.Index <= s.applied {
			return fmt.Errorf("clusterproof: entry %d applied after entry %d: an index that does not rise is an entry applied twice or out of order", e.Index, s.applied)
		}
		k, v, err := decodePut(e.Cmd)
		if err != nil {
			return err
		}
		s.data[k] = v
		s.applied = e.Index
		results[i] = sm.Result{Value: putHash(k, v)}
	}
	return nil
}

// Lookup answers allKeys with a copy of the map and a string key with its
// value and whether it is present.
func (s *kv) Lookup(_ context.Context, query interface{}) (interface{}, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	switch q := query.(type) {
	case allKeys:
		return maps.Clone(s.data), nil
	case string:
		v, ok := s.data[q]
		return lookupResult{Value: v, Found: ok}, nil
	default:
		return nil, fmt.Errorf("clusterproof: unknown query %T", query)
	}
}

// lookupResult is a single-key read's answer.
type lookupResult struct {
	Value string
	Found bool
}

func (s *kv) SaveSnapshot(_ context.Context, w io.Writer, _ <-chan struct{}) error {
	s.mu.RLock()
	b, err := json.Marshal(kvSnapshot{Applied: s.applied, Data: s.data})
	s.mu.RUnlock()
	if err != nil {
		return err
	}
	_, err = w.Write(b)
	return err
}

func (s *kv) RecoverFromSnapshot(_ context.Context, r io.Reader, _ <-chan struct{}) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	var snap kvSnapshot
	if err := json.Unmarshal(b, &snap); err != nil {
		return err
	}
	if snap.Data == nil {
		snap.Data = map[string]string{}
	}
	s.mu.Lock()
	s.data, s.applied = snap.Data, snap.Applied
	s.mu.Unlock()
	nodeSnap.recovered.Store(snap.Applied)
	nodeSnap.smRecoveries.Add(1)
	return nil
}

func (s *kv) Close(context.Context) error { return nil }

// TestClusterproof_CheckerApplyOrder: an entry applied a second time, in a
// later batch or in the same one, and an entry below the last applied index
// fail Update.
func TestClusterproof_CheckerApplyOrder(t *testing.T) {
	put := func(i uint64, k string) sm.Entry { return sm.Entry{Index: i, Cmd: encodePut(k, "v")} }
	s := newKV(0, 0)
	if err := s.Update(t.Context(), []sm.Entry{put(5, "a")}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("first apply of entry 5: %v", err)
	}
	for _, batch := range [][]sm.Entry{
		{put(5, "a")},
		{put(4, "b")},
		{put(6, "c"), put(6, "c")},
	} {
		if err := s.Update(t.Context(), batch, make([]sm.Result, len(batch))); err == nil || !strings.Contains(err.Error(), "does not rise") {
			t.Fatalf("Update of entries %v after entry 5 = %v, want an index that does not rise", batch, err)
		}
	}
}

// TestClusterproof_CheckerSwappedResults: each put's result is checked
// against its own key and value, so two results swapped between proposals,
// even of values of the same length, fail.
func TestClusterproof_CheckerSwappedResults(t *testing.T) {
	entries := []sm.Entry{{Index: 1, Cmd: encodePut("a", "1")}, {Index: 2, Cmd: encodePut("b", "2")}}
	results := make([]sm.Result, 2)
	if err := newKV(0, 0).Update(t.Context(), entries, results); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if err := checkPutResult("a", "1", results[0].Value); err != nil {
		t.Fatalf("a's own result: %v", err)
	}
	if err := checkPutResult("b", "2", results[1].Value); err != nil {
		t.Fatalf("b's own result: %v", err)
	}
	if err := checkPutResult("a", "1", results[1].Value); err == nil {
		t.Fatal("a accepted b's result")
	}
	if err := checkPutResult("b", "2", results[0].Value); err == nil {
		t.Fatal("b accepted a's result")
	}
}
