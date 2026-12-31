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

package statemachine

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"testing"

	qcSM "github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// contractCalls records what an adapter passed to its inner state machine.
type contractCalls struct {
	indexes        []uint64
	saveStopper    <-chan struct{}
	recoverStopper <-chan struct{}
}

// contractRegularSM records its calls and fails the Update of failIndex.
type contractRegularSM struct {
	counterSM
	contractCalls
	failIndex uint64
}

func (s *contractRegularSM) Update(e Entry) (Result, error) {
	s.indexes = append(s.indexes, e.Index)
	if s.failIndex != 0 && e.Index == s.failIndex {
		return Result{}, &testUpdateError{msg: "forced update error"}
	}
	return Result{Value: e.Index, Data: e.Cmd}, nil
}

func (s *contractRegularSM) SaveSnapshot(_ io.Writer, _ ISnapshotFileCollection, stopper <-chan struct{}) error {
	s.saveStopper = stopper
	return nil
}

func (s *contractRegularSM) RecoverFromSnapshot(_ io.Reader, _ []SnapshotFile, stopper <-chan struct{}) error {
	s.recoverStopper = stopper
	return nil
}

// batchUpdate records the entries and answers in a slice of its own, leaving
// the results of the slice it was given zero.
func (c *contractCalls) batchUpdate(entries []Entry) ([]Entry, error) {
	fresh := make([]Entry, len(entries))
	for i, e := range entries {
		c.indexes = append(c.indexes, e.Index)
		fresh[i].Result = Result{Value: e.Index * 10, Data: append([]byte("fresh-"), e.Cmd...)}
	}
	return fresh, nil
}

// contractConcurrentSM is the IConcurrentStateMachine recorder.
type contractConcurrentSM struct {
	concurrentCounterSM
	contractCalls
}

func (s *contractConcurrentSM) Update(entries []Entry) ([]Entry, error) {
	return s.batchUpdate(entries)
}

func (s *contractConcurrentSM) SaveSnapshot(_ interface{}, _ io.Writer, _ ISnapshotFileCollection, stopper <-chan struct{}) error {
	s.saveStopper = stopper
	return nil
}

func (s *contractConcurrentSM) RecoverFromSnapshot(_ io.Reader, _ []SnapshotFile, stopper <-chan struct{}) error {
	s.recoverStopper = stopper
	return nil
}

// contractDiskSM is the IOnDiskStateMachine recorder.
type contractDiskSM struct {
	diskCounterSM
	contractCalls
}

func (s *contractDiskSM) Update(entries []Entry) ([]Entry, error) {
	return s.batchUpdate(entries)
}

func (s *contractDiskSM) SaveSnapshot(_ interface{}, _ io.Writer, stopper <-chan struct{}) error {
	s.saveStopper = stopper
	return nil
}

func (s *contractDiskSM) RecoverFromSnapshot(_ io.Reader, stopper <-chan struct{}) error {
	s.recoverStopper = stopper
	return nil
}

// contractUpdater is the Update method the three adapters share.
type contractUpdater interface {
	Update(ctx context.Context, entries []qcSM.Entry, results []qcSM.Result) error
}

// TestAdapters_ForwardEntryIndex pins that the inner state machine sees the
// Raft index of every entry.
func TestAdapters_ForwardEntryIndex(t *testing.T) {
	regular, concurrent, disk := &contractRegularSM{}, &contractConcurrentSM{}, &contractDiskSM{}
	tests := []struct {
		name    string
		adapter contractUpdater
		calls   *contractCalls
	}{
		{"regular", &regularAdapter{inner: regular}, &regular.contractCalls},
		{"concurrent", &concurrentAdapter{inner: concurrent}, &concurrent.contractCalls},
		{"disk", &diskAdapter{inner: disk}, &disk.contractCalls},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			entries := []qcSM.Entry{{Index: 5}, {Index: 6}, {Index: 7}}
			if err := tt.adapter.Update(context.Background(), entries, make([]qcSM.Result, len(entries))); err != nil {
				t.Fatalf("Update: %v", err)
			}
			if want := []uint64{5, 6, 7}; !slices.Equal(tt.calls.indexes, want) {
				t.Fatalf("inner saw indexes %v, want %v", tt.calls.indexes, want)
			}
		})
	}
}

// TestRegularAdapter_UpdateStopsAtFirstError pins that the entry after a
// failed one is not applied and that the error names the failed entry.
func TestRegularAdapter_UpdateStopsAtFirstError(t *testing.T) {
	inner := &contractRegularSM{failIndex: 2}
	entries := []qcSM.Entry{
		{Index: 1, Cmd: []byte("a")},
		{Index: 2, Cmd: []byte("b")},
		{Index: 3, Cmd: []byte("c")},
	}
	results := make([]qcSM.Result, len(entries))

	err := (&regularAdapter{inner: inner}).Update(context.Background(), entries, results)
	var updateErr *AdapterUpdateError
	if !errors.As(err, &updateErr) {
		t.Fatalf("Update = %T %v, want *AdapterUpdateError", err, err)
	}
	if updateErr.Index != 2 {
		t.Errorf("AdapterUpdateError.Index = %d, want 2", updateErr.Index)
	}
	if want := []uint64{1, 2}; !slices.Equal(inner.indexes, want) {
		t.Errorf("inner applied indexes %v, want %v", inner.indexes, want)
	}
	if results[0].Value != 1 || string(results[0].Data) != "a" {
		t.Errorf("results[0] = %+v, want the first entry's result", results[0])
	}
	if results[2].Value != 0 || results[2].Data != nil {
		t.Errorf("results[2] = %+v, want zero", results[2])
	}
}

// TestAdapters_ForwardStopper pins that the inner state machine gets the
// caller's stop channel, without which it cannot see a stop during a long
// save or recovery.
func TestAdapters_ForwardStopper(t *testing.T) {
	ctx := context.Background()
	regular, concurrent, disk := &contractRegularSM{}, &contractConcurrentSM{}, &contractDiskSM{}
	ra, ca, da := &regularAdapter{inner: regular}, &concurrentAdapter{inner: concurrent}, &diskAdapter{inner: disk}
	tests := []struct {
		name string
		save func(stopper <-chan struct{}) error
		rec  func(stopper <-chan struct{}) error
		got  *contractCalls
	}{
		{
			"regular",
			func(s <-chan struct{}) error { return ra.SaveSnapshot(ctx, io.Discard, s) },
			func(s <-chan struct{}) error { return ra.RecoverFromSnapshot(ctx, &bytes.Buffer{}, s) },
			&regular.contractCalls,
		},
		{
			"concurrent",
			func(s <-chan struct{}) error { return ca.SaveSnapshot(ctx, nil, io.Discard, s) },
			func(s <-chan struct{}) error { return ca.RecoverFromSnapshot(ctx, &bytes.Buffer{}, s) },
			&concurrent.contractCalls,
		},
		{
			"disk",
			func(s <-chan struct{}) error { return da.SaveSnapshot(ctx, nil, io.Discard, s) },
			func(s <-chan struct{}) error { return da.RecoverFromSnapshot(ctx, &bytes.Buffer{}, s) },
			&disk.contractCalls,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var saveC, recoverC <-chan struct{} = make(chan struct{}), make(chan struct{})
			if err := tt.save(saveC); err != nil {
				t.Fatalf("SaveSnapshot: %v", err)
			}
			if err := tt.rec(recoverC); err != nil {
				t.Fatalf("RecoverFromSnapshot: %v", err)
			}
			if tt.got.saveStopper != saveC {
				t.Error("SaveSnapshot did not forward the caller's stop channel")
			}
			if tt.got.recoverStopper != recoverC {
				t.Error("RecoverFromSnapshot did not forward the caller's stop channel")
			}
		})
	}
}

// TestAdapters_InnerReturnsNewSlice pins that the results come from the slice
// the inner Update returns, not from the slice it was given.
func TestAdapters_InnerReturnsNewSlice(t *testing.T) {
	for name, adapter := range map[string]contractUpdater{
		"concurrent": &concurrentAdapter{inner: &contractConcurrentSM{}},
		"disk":       &diskAdapter{inner: &contractDiskSM{}},
	} {
		t.Run(name, func(t *testing.T) {
			entries := []qcSM.Entry{{Index: 1, Cmd: []byte("a")}, {Index: 2, Cmd: []byte("b")}}
			results := make([]qcSM.Result, len(entries))
			if err := adapter.Update(context.Background(), entries, results); err != nil {
				t.Fatalf("Update: %v", err)
			}
			for i, want := range []qcSM.Result{
				{Value: 10, Data: []byte("fresh-a")},
				{Value: 20, Data: []byte("fresh-b")},
			} {
				if results[i].Value != want.Value || !bytes.Equal(results[i].Data, want.Data) {
					t.Errorf("results[%d] = %d %q, want %d %q", i, results[i].Value, results[i].Data, want.Value, want.Data)
				}
			}
		})
	}
}

// TestDiskAdapter_Update_BatchResultData pins that each entry gets its own
// result data; TestDiskAdapter_Update_BatchResults checks the values.
func TestDiskAdapter_Update_BatchResultData(t *testing.T) {
	entries := []qcSM.Entry{
		{Index: 1, Cmd: []byte("d1")},
		{Index: 2, Cmd: []byte("d2")},
		{Index: 3, Cmd: []byte("d3")},
	}
	results := make([]qcSM.Result, len(entries))
	if err := (&diskAdapter{inner: &diskCounterSM{}}).Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Update: %v", err)
	}
	for i, want := range []string{"d1", "d2", "d3"} {
		if got := string(results[i].Data); got != want {
			t.Errorf("results[%d].Data = %q, want %q", i, got, want)
		}
	}
}

// TestBatchAdapters_UpdateErrorIndexIsZero pins that a failed batch names no
// entry: the inner Update does not say which one failed, so any log index
// would be a guess.
func TestBatchAdapters_UpdateErrorIndexIsZero(t *testing.T) {
	for name, adapter := range map[string]contractUpdater{
		"concurrent": &concurrentAdapter{inner: &concurrentCounterSM{failUpdate: true}},
		"disk":       &diskAdapter{inner: &diskCounterSM{failUpdate: true}},
	} {
		t.Run(name, func(t *testing.T) {
			entries := []qcSM.Entry{{Index: 9}, {Index: 10}}
			err := adapter.Update(context.Background(), entries, make([]qcSM.Result, len(entries)))
			var updateErr *AdapterUpdateError
			if !errors.As(err, &updateErr) {
				t.Fatalf("Update = %T %v, want *AdapterUpdateError", err, err)
			}
			if updateErr.Index != 0 {
				t.Errorf("AdapterUpdateError.Index = %d, want 0", updateErr.Index)
			}
			var inner *testUpdateError
			if !errors.As(err, &inner) {
				t.Errorf("Update = %v, want the inner error reachable", err)
			}
		})
	}
}
