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
	"bytes"
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// stopAfterReader closes stop when the first limit bytes have been read.
type stopAfterReader struct {
	src   *bytes.Reader
	limit int
	read  int
	stop  chan struct{}
}

func (r *stopAfterReader) Read(p []byte) (int, error) {
	n, err := r.src.Read(p)
	before := r.read
	r.read += n
	if before < r.limit && r.read >= r.limit {
		close(r.stop)
	}
	return n, err
}

// TestRecoverCancelMidStreamKeepsOldState stops a recovery after the first of
// three records: it must end with context.Canceled and keep the old data.
func TestRecoverCancelMidStreamKeepsOldState(t *testing.T) {
	for _, newBackend := range []func() backend{newMemoryBackend, newConcurrentBackend} {
		b := newBackend()
		t.Run(b.name, func(t *testing.T) {
			ctx := context.Background()
			source := newBackend()
			putAll(t, source, "new-a", "1", "new-b", "2", "new-c", "3")
			var snap bytes.Buffer
			if err := source.save(ctx, &snap, make(chan struct{})); err != nil {
				t.Fatalf("SaveSnapshot = %v", err)
			}
			// A four-byte count, then three records of equal length.
			const countSize = 4
			firstRecordEnd := countSize + (snap.Len()-countSize)/3

			putAll(t, b, "old-a", "8", "old-b", "9")
			before, err := b.hash()
			if err != nil {
				t.Fatalf("GetHash = %v", err)
			}

			stop := make(chan struct{})
			r := &stopAfterReader{src: bytes.NewReader(snap.Bytes()), limit: firstRecordEnd, stop: stop}
			if err := b.recov(ctx, r, stop); !errors.Is(err, context.Canceled) {
				t.Fatalf("RecoverFromSnapshot = %v, want context.Canceled", err)
			}
			if r.read != firstRecordEnd {
				t.Fatalf("recovery read %d bytes, want %d: it did not stop after the first record", r.read, firstRecordEnd)
			}

			keys, err := b.lookup(ctx, ListQuery{})
			if err != nil {
				t.Fatalf("Lookup(ListQuery) = %v", err)
			}
			if want := []string{"old-a", "old-b"}; !slices.Equal(keys.([]string), want) {
				t.Fatalf("keys = %v after a stopped recovery, want %v", keys, want)
			}
			after, err := b.hash()
			if err != nil {
				t.Fatalf("GetHash = %v", err)
			}
			if after != before {
				t.Fatalf("GetHash = %x after a stopped recovery, want %x", after, before)
			}
		})
	}
}

// listAtomicityKeys returns one key in the first, the middle and the last
// bucket, so that a list query visits them far apart.
func listAtomicityKeys(t *testing.T) [][]byte {
	t.Helper()
	var keys [][]byte
	for _, bucket := range []int{0, numBuckets / 2, numBuckets - 1} {
		found := false
		for i := 0; i < 1<<16 && !found; i++ {
			key := []byte("list-key-" + strconv.Itoa(i))
			if int(bucketIndex(key)) == bucket {
				keys = append(keys, key)
				found = true
			}
		}
		if !found {
			t.Fatalf("no key found for bucket %d", bucket)
		}
	}
	return keys
}

// TestConcurrentStoreListQueryAtomicUnderBatch runs list queries while
// batches put and delete three keys in different buckets. A query must see all
// three keys or none.
func TestConcurrentStoreListQueryAtomicUnderBatch(t *testing.T) {
	ctx := context.Background()
	cs := NewConcurrentStore()
	keys := listAtomicityKeys(t)
	puts := make([]sm.Entry, len(keys))
	deletes := make([]sm.Entry, len(keys))
	for i, key := range keys {
		puts[i] = sm.Entry{Cmd: mustEncodePut(key, []byte("v"))}
		deletes[i] = sm.Entry{Cmd: mustEncodeDelete(key)}
	}

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		results := make([]sm.Result, len(keys))
		for {
			for _, batch := range [][]sm.Entry{puts, deletes} {
				if err := cs.Update(ctx, batch, results); err != nil {
					t.Errorf("Update = %v", err)
					return
				}
			}
			select {
			case <-done:
				return
			default:
			}
		}
	}()
	defer wg.Wait()
	defer close(done)

	// The queries go on until they saw the keys both present and absent;
	// otherwise the run would prove nothing about the batches. The deadline
	// ends the queries early on a slow machine; that is a failure only when
	// one of the two states was never seen.
	const minQueries = 40000
	deadline := time.Now().Add(30 * time.Second)
	sawNone, sawAll := false, false
	for n := 0; n < minQueries || !sawNone || !sawAll; n++ {
		if time.Now().After(deadline) {
			if !sawNone || !sawAll {
				t.Fatalf("after 30s and %d queries: keys seen absent = %t, seen present = %t; want both",
					n, sawNone, sawAll)
			}
			break
		}
		got, err := cs.Lookup(ctx, ListQuery{Prefix: "list-key-"})
		if err != nil {
			t.Fatalf("Lookup(ListQuery) = %v", err)
		}
		switch list := got.([]string); len(list) {
		case 0:
			sawNone = true
		case len(keys):
			sawAll = true
		default:
			t.Fatalf("list query saw part of a batch: %v", list)
		}
	}
}
