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

package raft

import (
	"bytes"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// logContractIndexes returns the indexes of entries, in order.
func logContractIndexes(entries []proto.Entry) []uint64 {
	out := make([]uint64, 0, len(entries))
	for i := range entries {
		out = append(out, entries[i].Index)
	}
	return out
}

// logContractCheckIndexes fails the test unless entries hold exactly the
// indexes of want, in order.
func logContractCheckIndexes(t *testing.T, what string, entries []proto.Entry, want ...uint64) {
	t.Helper()
	if got := logContractIndexes(entries); !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: indexes = %v, want %v", what, got, want)
	}
}

// TestDecompressEntry_AtExactLimitAccepted asserts that the decompression
// limit is inclusive: a payload of exactly the limit is restored, one byte
// more is refused.
func TestDecompressEntry_AtExactLimitAccepted(t *testing.T) {
	original := bytes.Repeat([]byte("X"), 10000)
	compressed := func() proto.Entry {
		e := proto.Entry{Index: 1, Term: 1, Type: proto.EntryNormal, Cmd: bytes.Clone(original)}
		CompressEntry(&e)
		if e.Type&proto.EntryCompressFlag == 0 {
			t.Fatal("CompressEntry left a compressible payload uncompressed")
		}
		return e
	}

	e := compressed()
	if err := DecompressEntry(&e, len(original)); err != nil {
		t.Fatalf("DecompressEntry at the exact limit = %v, want nil", err)
	}
	if !bytes.Equal(e.Cmd, original) {
		t.Fatalf("payload of %d bytes after decompression is not the original of %d bytes", len(e.Cmd), len(original))
	}
	if e.Type&proto.EntryCompressFlag != 0 {
		t.Fatal("compress flag still set after decompression")
	}

	e = compressed()
	if err := DecompressEntry(&e, len(original)-1); !errors.Is(err, ErrDecompressionBomb) {
		t.Fatalf("DecompressEntry one byte over the limit = %v, want %v", err, ErrDecompressionBomb)
	}
}

// TestRaftLog_EntriesToApplyUpTo_StopsAtCeiling asserts that committed entries
// above the ceiling are not offered for apply.
func TestRaftLog_EntriesToApplyUpTo_StopsAtCeiling(t *testing.T) {
	l := newTestRaftLog(makeEntries(1, 6, 1))
	l.committed = 5

	got, pooled, err := l.entriesToApplyUpTo(3)
	if err != nil {
		t.Fatalf("entriesToApplyUpTo(3): %v", err)
	}
	logContractCheckIndexes(t, "ceiling 3, nothing processed", got, 1, 2, 3)
	if pooled == nil {
		t.Fatal("entriesToApplyUpTo returned entries without their pooled slice")
	}

	l.processed = 3
	got, pooled, err = l.entriesToApplyUpTo(3)
	if err != nil || got != nil || pooled != nil {
		t.Fatalf("ceiling 3, processed 3: entries %v, pooled %v, error %v, want nil, nil, nil",
			logContractIndexes(got), pooled, err)
	}
}

// TestRaftLog_Entries_ShortLogDBReadDoesNotSkip asserts that a short read from
// the LogReader ends the result there: the in-memory entries after the missing
// ones are not joined on, which would leave a hole.
func TestRaftLog_Entries_ShortLogDBReadDoesNotSkip(t *testing.T) {
	db := &testLogDB{
		getRangeFn: func(low, high, _ uint64) ([]proto.Entry, error) {
			if low != 1 || high != 4 {
				t.Errorf("GetRange(%d, %d), want GetRange(1, 4)", low, high)
			}
			return makeEntries(1, 3, 1), nil
		},
		indexRangeFn: func() (uint64, uint64) { return 1, 3 },
	}
	l := &raftLog{logdb: db, inmem: newInMemory(3)}
	l.inmem.merge(makeEntries(4, 6, 1))

	got, err := l.entries(1, 6, 0)
	if err != nil {
		t.Fatalf("entries(1, 6): %v", err)
	}
	logContractCheckIndexes(t, "short LogReader read", got, 1, 2)
}

// TestRaftLog_Entries_DoesNotAliasReaderBuffer asserts that entries returns
// memory of its own: the LogReader reuses its buffer on the next read.
func TestRaftLog_Entries_DoesNotAliasReaderBuffer(t *testing.T) {
	buf := makeEntries(1, 4, 1)
	db := &testLogDB{
		getRangeFn:   func(_, _, _ uint64) ([]proto.Entry, error) { return buf, nil },
		indexRangeFn: func() (uint64, uint64) { return 1, 3 },
	}
	l := &raftLog{logdb: db, inmem: newInMemory(3)}

	got, err := l.entries(1, 4, 0)
	if err != nil {
		t.Fatalf("entries(1, 4): %v", err)
	}
	for i := range buf {
		buf[i] = proto.Entry{Index: 100 + uint64(i), Term: 9}
	}
	logContractCheckIndexes(t, "after the reader reused its buffer", got, 1, 2, 3)
}

// TestRaftLog_IndexOfTerm_UnreadableMiddleTerm asserts that an index whose
// term cannot be read neither stalls the term searches nor makes them name an
// index of another term.
func TestRaftLog_IndexOfTerm_UnreadableMiddleTerm(t *testing.T) {
	const unreadable = 5
	terms := []uint64{1, 1, 2, 2, 2, 3, 3, 3, 4, 4}
	hits := 0
	db := &testLogDB{
		termFn: func(index uint64) (uint64, error) {
			if index == unreadable {
				hits++
				return 0, errTestTermRead
			}
			return terms[index-1], nil
		},
		indexRangeFn: func() (uint64, uint64) { return 1, uint64(len(terms)) },
	}
	l := &raftLog{logdb: db, inmem: newInMemory(uint64(len(terms)))}

	for _, fn := range []struct {
		name string
		find func(uint64) uint64
	}{
		{"firstIndexOfTerm", l.firstIndexOfTerm},
		{"lastIndexOfTerm", l.lastIndexOfTerm},
	} {
		type result struct {
			got  [6]uint64
			hits int
		}
		done := make(chan result, 1)
		go func() {
			var r result
			hits = 0
			for target := range r.got {
				r.got[target] = fn.find(uint64(target))
			}
			r.hits = hits
			done <- r
		}()
		select {
		case r := <-done:
			if r.hits == 0 {
				t.Fatalf("%s never read the unreadable index %d, so the test proves nothing", fn.name, unreadable)
			}
			for target, got := range r.got {
				if got == 0 {
					continue
				}
				if got == unreadable || got > uint64(len(terms)) || terms[got-1] != uint64(target) {
					t.Errorf("%s(%d) = %d, want 0 or a readable index of that term", fn.name, target, got)
				}
			}
		case <-time.After(30 * time.Second):
			t.Fatalf("%s did not return within 30s over a log with an unreadable term", fn.name)
		}
	}
}

// logContractFailOnceReader is a testLogReader whose next Append or
// ApplySnapshot fails once.
type logContractFailOnceReader struct {
	*testLogReader
	failAppend   error
	failSnapshot error
}

func (lr *logContractFailOnceReader) Append(entries []proto.Entry) error {
	if err := lr.failAppend; err != nil {
		lr.failAppend = nil
		return err
	}
	return lr.testLogReader.Append(entries)
}

func (lr *logContractFailOnceReader) ApplySnapshot(ss proto.Snapshot) error {
	if err := lr.failSnapshot; err != nil {
		lr.failSnapshot = nil
		return err
	}
	return lr.testLogReader.ApplySnapshot(ss)
}

// TestPeer_Commit_AppendError_BatchRedeliverable asserts that a Commit that
// fails to register the update with the LogReader leaves the processed marker
// where it was, so the next update offers the same committed entries again.
func TestPeer_Commit_AppendError_BatchRedeliverable(t *testing.T) {
	errRegister := errors.New("test: LogReader refused the update")
	for _, tc := range []struct {
		name     string
		snapshot uint64 // index of a snapshot installed before the entries
		arm      func(*logContractFailOnceReader)
	}{
		{"Append", 0, func(lr *logContractFailOnceReader) { lr.failAppend = errRegister }},
		{"ApplySnapshot", 10, func(lr *logContractFailOnceReader) { lr.failSnapshot = errRegister }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lr := &logContractFailOnceReader{testLogReader: newTestLogReader(nil, proto.State{})}
			lr.membership = threeNodeMembership()
			p, err := NewPeer(testConfig(), lr, nil)
			if err != nil {
				t.Fatalf("NewPeer: %v", err)
			}
			setTestLeaseClock(p.r)

			prevTerm := uint64(0)
			if tc.snapshot > 0 {
				prevTerm = 1
				if err := p.Handle(proto.Message{
					Type: proto.InstallSnapshot, Origin: proto.OriginLocal, From: 2, To: 1, Term: 1,
					Snapshot: proto.Snapshot{
						ShardID: p.shardID, ReplicaID: 2,
						Index: tc.snapshot, Term: 1, Membership: threeNodeMembership(),
					},
				}); err != nil {
					t.Fatalf("Handle(InstallSnapshot): %v", err)
				}
			}
			first := tc.snapshot + 1
			if err := p.Handle(proto.Message{
				Type: proto.Replicate, From: 2, To: 1, Term: 1,
				LogIndex: tc.snapshot, LogTerm: prevTerm,
				Commit: first + 1, Entries: makeEntries(first, first+3, 1),
			}); err != nil {
				t.Fatalf("Handle(Replicate): %v", err)
			}

			u, err := p.GetUpdate(true, tc.snapshot)
			if err != nil {
				t.Fatalf("GetUpdate: %v", err)
			}
			logContractCheckIndexes(t, "first update, committed", u.CommittedEntries, first, first+1)
			logContractCheckIndexes(t, "first update, to save", u.EntriesToSave, first, first+1, first+2)
			if u.Snapshot.Index != tc.snapshot {
				t.Fatalf("first update carries snapshot %d, want %d", u.Snapshot.Index, tc.snapshot)
			}

			_, before := p.LogMarkers()
			tc.arm(lr)
			if err := p.Commit(u); !errors.Is(err, errRegister) {
				t.Fatalf("Commit = %v, want the LogReader's error", err)
			}
			if _, after := p.LogMarkers(); after != before {
				t.Fatalf("processed moved from %d to %d in a Commit that failed", before, after)
			}

			u, err = p.GetUpdate(true, tc.snapshot)
			if err != nil {
				t.Fatalf("GetUpdate after the failed Commit: %v", err)
			}
			logContractCheckIndexes(t, "second update, committed", u.CommittedEntries, first, first+1)
			logContractCheckIndexes(t, "second update, to save", u.EntriesToSave, first, first+1, first+2)
			if u.Snapshot.Index != tc.snapshot {
				t.Fatalf("second update carries snapshot %d, want %d", u.Snapshot.Index, tc.snapshot)
			}
			if err := p.Commit(u); err != nil {
				t.Fatalf("Commit of the redelivered update: %v", err)
			}
			if _, after := p.LogMarkers(); after != first+1 {
				t.Fatalf("processed = %d after the redelivered update, want %d", after, first+1)
			}
		})
	}
}
