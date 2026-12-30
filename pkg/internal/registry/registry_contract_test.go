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

package registry

import (
	"sync"
	"testing"
)

// TestCountMatchesResolveAfterConcurrentChurn: goroutines register and remove
// the same few keys at the same time. Once they are done, Count is the number
// of keys Resolve finds.
func TestCountMatchesResolveAfterConcurrentChurn(t *testing.T) {
	const goroutines, iterations = 16, 2000
	const shards, replicas = 2, 5
	r := NewRegistry()

	var wg sync.WaitGroup
	startC := make(chan struct{})
	for g := range goroutines {
		wg.Go(func() {
			<-startC
			for i := range iterations {
				shardID, replicaID := uint64(i%shards), uint64(i%replicas)
				if g%2 == 0 {
					r.Register(shardID, replicaID, "10.0.0.1:5000")
				} else {
					r.Remove(shardID, replicaID)
				}
			}
		})
	}
	close(startC)
	wg.Wait()

	found := 0
	for shardID := range uint64(shards) {
		for replicaID := range uint64(replicas) {
			if _, err := r.Resolve(shardID, replicaID); err == nil {
				found++
			}
		}
	}
	if got := r.Count(); got != found {
		t.Fatalf("Count() = %d after concurrent Register and Remove, but Resolve finds %d keys", got, found)
	}
}
