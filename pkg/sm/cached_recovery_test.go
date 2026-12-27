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
	"context"
	"io"
	"sync/atomic"
	"testing"
)

// recoveringDiskSM holds one value. Its RecoverFromSnapshot installs a new
// value, reports that on installed and then blocks until release is closed.
type recoveringDiskSM struct {
	*trackingDiskStateMachine
	value     atomic.Pointer[string]
	recovered string
	installed chan struct{}
	release   chan struct{}
}

func (m *recoveringDiskSM) Update(_ context.Context, entries []Entry, _ []Result) error {
	for i := range entries {
		v := string(entries[i].Cmd)
		m.value.Store(&v)
	}
	return nil
}

func (m *recoveringDiskSM) Lookup(context.Context, interface{}) (interface{}, error) {
	return []byte(*m.value.Load()), nil
}

func (m *recoveringDiskSM) RecoverFromSnapshot(context.Context, io.Reader, <-chan struct{}) error {
	m.value.Store(&m.recovered)
	close(m.installed)
	<-m.release
	return nil
}

// TestCachedDiskStateMachine_RecoveryHidesReplacedValue reads a cached key
// while the inner machine has installed the snapshot's value but has not
// returned from the recovery yet.
func TestCachedDiskStateMachine_RecoveryHidesReplacedValue(t *testing.T) {
	const key, before, after = "k", "before", "after"
	inner := &recoveringDiskSM{
		trackingDiskStateMachine: newTrackingDiskStateMachine(),
		recovered:                after,
		installed:                make(chan struct{}),
		release:                  make(chan struct{}),
	}
	cached, err := NewCachedDiskStateMachine(inner, CacheConfig{
		MaxEntries: 8,
		ExtractKV:  func(cmd []byte) (string, []byte) { return key, cmd },
	})
	if err != nil {
		t.Fatalf("NewCachedDiskStateMachine failed: %v", err)
	}
	ctx := context.Background()
	if err := cached.Update(ctx, []Entry{{Index: 1, Cmd: []byte(before)}}, make([]Result, 1)); err != nil {
		t.Fatalf("Update failed: %v", err)
	}
	if _, hit := cached.cache.Get(key); !hit {
		t.Fatal("the key must be cached before the recovery")
	}

	done := make(chan error, 1)
	go func() { done <- cached.RecoverFromSnapshot(ctx, nil, nil) }()
	<-inner.installed

	got, lookupErr := cached.Lookup(ctx, key)
	gotBytes, bytesErr := cached.BytesLookup([]byte(key))
	close(inner.release)
	if err := <-done; err != nil {
		t.Fatalf("RecoverFromSnapshot failed: %v", err)
	}

	if lookupErr != nil {
		t.Fatalf("Lookup failed: %v", lookupErr)
	}
	if b, ok := got.([]byte); !ok || string(b) != after {
		t.Errorf("Lookup during the recovery = %q, want %q", got, after)
	}
	if bytesErr != nil {
		t.Fatalf("BytesLookup failed: %v", bytesErr)
	}
	if string(gotBytes) != after {
		t.Errorf("BytesLookup during the recovery = %q, want %q", gotBytes, after)
	}
}
