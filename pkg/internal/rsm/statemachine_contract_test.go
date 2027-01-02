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

package rsm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// contractWait bounds every wait in this file.
const contractWait = 10 * time.Second

// blockingDiskSM is blockingConcurrentSM on the on-disk tier: its snapshot
// stream blocks until the test releases it.
type blockingDiskSM struct {
	*blockingConcurrentSM
}

func (blockingDiskSM) Open(context.Context, string, <-chan struct{}) (uint64, error) { return 0, nil }

func (blockingDiskSM) Sync() error { return nil }

// TestAppliesResumeWhileOnDiskSnapshotStreams: an on-disk snapshot holds the
// applies back only while it captures its point in time. An Update issued
// while the snapshot is still streaming returns before the stream ends.
func TestAppliesResumeWhileOnDiskSnapshotStreams(t *testing.T) {
	blocking := newBlockingConcurrentSM()
	machine := newAfterCaptureSM(t.Context(), t, blockingDiskSM{blocking})
	defer machine.Close()
	if machine.smType != SMTypeOnDisk {
		t.Fatalf("smType = %v, want %v", machine.smType, SMTypeOnDisk)
	}

	captured := make(chan struct{})
	saveDone := make(chan error, 1)
	go func() {
		saveDone <- machine.SaveSnapshotGated(context.Background(), io.Discard, nil, func() { close(captured) })
	}()
	applyDone := make(chan error, 1)
	go func() {
		// The engine holds its applies until the capture is reported.
		<-captured
		<-blocking.streaming
		applyDone <- machine.Apply([]proto.Entry{{
			Index: 1, Term: 1, Type: proto.EntryNormal, Cmd: []byte("during-stream"),
		}}, make([]sm.Result, 1))
	}()

	var applyErr error
	applied := false
	select {
	case applyErr = <-applyDone:
		applied = true
	case <-time.After(contractWait):
	}
	// Released before any failure is reported, so Close is not left waiting.
	close(blocking.release)
	if !applied {
		t.Fatal("the Update did not return while the on-disk snapshot was streaming")
	}
	if applyErr != nil {
		t.Fatalf("Apply during the stream = %v", applyErr)
	}
	select {
	case err := <-saveDone:
		if err != nil {
			t.Fatalf("SaveSnapshotGated = %v", err)
		}
	case <-time.After(contractWait):
		t.Fatal("the snapshot did not finish after its stream was released")
	}
}

// TestRLockContext_PollWakesReaderAfterNonSignallingWriter: a queued read gets
// the guard also when the writer that held it releases it without signaling
// the readers. Only the poll can wake the reader then. Several rounds make
// it likely that the reader is parked in at least one of them when the guard is
// freed.
func TestRLockContext_PollWakesReaderAfterNonSignallingWriter(t *testing.T) {
	s := &StateMachine{}
	for round := range 20 {
		ctx, cancel := context.WithTimeout(t.Context(), contractWait)
		s.readGuard.Lock()
		got := make(chan error, 1)
		go func() { got <- s.rlockContext(ctx) }()
		waitFor(t, contractWait, "the reader to queue behind the writer", func() bool {
			s.readWait.mu.Lock()
			defer s.readWait.mu.Unlock()
			return s.readWait.wake != nil && s.readWait.waiters.Load() == 1
		})
		s.readGuard.Unlock()

		// Buffered, and bounded by ctx: the reader always answers.
		err := <-got
		cancel()
		if err != nil {
			t.Fatalf("round %d: the queued reader did not get the free guard: %v", round, err)
		}
		s.readGuard.RUnlock()
		// No signal ran, so the wake channel is still there; the next round
		// must see its own reader's.
		s.readWait.mu.Lock()
		s.readWait.wake = nil
		s.readWait.mu.Unlock()
	}
}

// contractSessionBytes returns the serialized session table.
func contractSessionBytes(t *testing.T, s *StateMachine) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := s.Sessions().MarshalTo(&buf); err != nil {
		t.Fatalf("MarshalTo = %v", err)
	}
	return buf.Bytes()
}

// TestApply_DuplicateResultIsOwnedCopy: the Data returned for a duplicate
// proposal belongs to the caller. Overwriting it changes neither the session
// table a snapshot stores nor the answer to a later duplicate.
func TestApply_DuplicateResultIsOwnedCopy(t *testing.T) {
	createFn := func(uint64, uint64) interface{} { return newCountingSM() }
	s, err := NewStateMachine(1, 1, createFn, t.TempDir(), testPolicy(100, 100, 0), nil, true)
	if err != nil {
		t.Fatalf("NewStateMachine = %v", err)
	}
	defer s.Close()
	const clientID = 10
	if err := s.Sessions().Register(clientID, 0, 0); err != nil {
		t.Fatalf("Register = %v", err)
	}
	apply := func(index uint64) sm.Result {
		t.Helper()
		results := make([]sm.Result, 1)
		if err := s.Apply([]proto.Entry{{
			Index: index, Term: 1, Type: proto.EntryNormal,
			ClientID: clientID, SeriesID: 1, Cmd: []byte("abc"),
		}}, results); err != nil {
			t.Fatalf("Apply(%d) = %v", index, err)
		}
		if got := string(results[0].Data); got != "abc" {
			t.Fatalf("Apply(%d) returned Data %q, want %q", index, got, "abc")
		}
		return results[0]
	}

	apply(1)
	dup := apply(2)
	before := contractSessionBytes(t, s)
	for i := range dup.Data {
		dup.Data[i] = 'X'
	}
	if after := contractSessionBytes(t, s); !bytes.Equal(before, after) {
		t.Error("overwriting a returned duplicate result changed the serialized session table")
	}
	apply(3)
}

// TestStateMachineLookup_FastPathPropagatesError: an error of the state
// machine's []byte lookup reaches the caller as it is, with a nil result.
func TestStateMachineLookup_FastPathPropagatesError(t *testing.T) {
	createFn := func(uint64, uint64) interface{} { return &testHasherSMError{testKV: *newTestKV()} }
	s, err := NewStateMachine(1, 1, createFn, t.TempDir(), testPolicy(100, 100, 0), nil, true)
	if err != nil {
		t.Fatalf("NewStateMachine = %v", err)
	}
	defer s.Close()
	got, err := s.Lookup(t.Context(), []byte("k"))
	if got != nil {
		t.Errorf("Lookup result = %v, want nil", got)
	}
	var want *testError
	if !errors.As(err, &want) {
		t.Errorf("Lookup error = %v, want the state machine's *testError", err)
	}
}

// TestMaxExpirePerCheckpoint_ExactValues: the expiry cap is an eighth of the
// session capacity, never below the default and never above MaxInt32. Every
// replica must derive the same value, so the values are exact.
func TestMaxExpirePerCheckpoint_ExactValues(t *testing.T) {
	for _, tc := range []struct {
		maxTotal uint64
		want     int
	}{
		{16384, 2048},
		{128, 64},
		{1 << 20, 1 << 17},
		{1 << 40, math.MaxInt32},
	} {
		s := &StateMachine{sessionPolicy: proto.SessionPolicy{MaxTotalSessions: tc.maxTotal}}
		if got := s.maxExpirePerCheckpoint(); got != tc.want {
			t.Errorf("MaxTotalSessions %d: maxExpirePerCheckpoint = %d, want %d", tc.maxTotal, got, tc.want)
		}
	}
}
