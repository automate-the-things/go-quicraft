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
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// shapeOutcome is everything a replica's apply of a log produces that must
// not depend on how the log was cut into Apply calls.
type shapeOutcome struct {
	results []sm.Result
	applies map[string]int
	total   int
	session []byte
}

// applyInShape applies log to a fresh state machine, cutting it into Apply
// calls of the given sizes (the last call takes whatever is left), and
// returns the outcome. A nil cuts slice applies one entry per call.
func applyInShape(t testing.TB, policy proto.SessionPolicy, log []proto.Entry, cuts []int) shapeOutcome {
	t.Helper()
	cs := newCountingSM()
	rsm, err := NewStateMachine(1, 1, func(_, _ uint64) interface{} {
		return cs
	}, t.TempDir(), policy, nil, false)
	if err != nil {
		t.Fatalf("NewStateMachine = %v", err)
	}
	defer rsm.Close()

	entries := make([]proto.Entry, len(log))
	copy(entries, log)
	results := make([]sm.Result, len(entries))
	start := 0
	for c := 0; start < len(entries); c++ {
		n := 1
		if cuts != nil {
			if c < len(cuts) {
				n = cuts[c]
			} else {
				n = len(entries) - start
			}
		}
		if n < 1 {
			n = 1
		}
		end := start + n
		if end > len(entries) {
			end = len(entries)
		}
		if err := rsm.Apply(entries[start:end], results[start:end]); err != nil {
			t.Fatalf("Apply(%d..%d) = %v", start, end, err)
		}
		start = end
	}

	var buf bytes.Buffer
	if err := rsm.Sessions().MarshalTo(&buf); err != nil {
		t.Fatalf("MarshalTo = %v", err)
	}
	applies := make(map[string]int, len(cs.applies))
	for k, v := range cs.applies {
		applies[k] = v
	}
	return shapeOutcome{results: results, applies: applies, total: cs.total, session: buf.Bytes()}
}

// requireSameOutcome fails the test when two outcomes of the same log differ.
func requireSameOutcome(t testing.TB, log []proto.Entry, want, got shapeOutcome, label string) {
	t.Helper()
	for i := range want.results {
		w, g := want.results[i], got.results[i]
		if w.Value != g.Value || !bytes.Equal(w.Data, g.Data) {
			e := log[i]
			t.Fatalf("%s: entry %d (index %d client %d series %d) result = %+v, one-at-a-time = %+v",
				label, i, e.Index, e.ClientID, e.SeriesID, g, w)
		}
	}
	if want.total != got.total {
		t.Fatalf("%s: user SM applied %d entries, one-at-a-time applied %d", label, got.total, want.total)
	}
	if len(want.applies) != len(got.applies) {
		t.Fatalf("%s: %d distinct commands applied, one-at-a-time %d", label, len(got.applies), len(want.applies))
	}
	for k, v := range want.applies {
		if got.applies[k] != v {
			t.Fatalf("%s: command %q applied %d times, one-at-a-time %d", label, k, got.applies[k], v)
		}
	}
	if !bytes.Equal(want.session, got.session) {
		t.Fatalf("%s: session snapshot bytes differ from one-at-a-time order", label)
	}
}

func registerEntry(index, clientID uint64) proto.Entry {
	return proto.Entry{Index: index, ClientID: clientID, SeriesID: proto.SessionSeriesIDForRegister, Type: proto.EntryNormal}
}

func unregisterEntry(index, clientID uint64) proto.Entry {
	return proto.Entry{Index: index, ClientID: clientID, SeriesID: proto.SessionSeriesIDForUnregister, Type: proto.EntryNormal}
}

func sessionEntry(index, clientID, seriesID, respondedTo uint64) proto.Entry {
	return proto.Entry{
		Index:       index,
		ClientID:    clientID,
		SeriesID:    seriesID,
		RespondedTo: respondedTo,
		Type:        proto.EntryNormal,
		Cmd:         makeCmd(fmt.Sprintf("c%d", clientID), fmt.Sprintf("s%d", seriesID)),
	}
}

// TestSessionBatchShape_OneClientManySeries applies 200 entries of one
// client, each acknowledging the previous series, one per call and in one
// call: every entry is applied in both shapes with equal results.
func TestSessionBatchShape_OneClientManySeries(t *testing.T) {
	log := []proto.Entry{registerEntry(1, 10)}
	for s := uint64(1); s <= 200; s++ {
		log = append(log, sessionEntry(s+1, 10, s, s-1))
	}
	policy := testPolicy(0, 0, 0)
	want := applyInShape(t, policy, log, nil)
	if want.total != 200 {
		t.Fatalf("one-at-a-time applied %d entries, want 200", want.total)
	}
	got := applyInShape(t, policy, log, []int{len(log)})
	if got.total != 200 {
		t.Errorf("one call applied %d entries, want 200", got.total)
	}
	requireSameOutcome(t, log, want, got, "one call")
}

// TestSessionBatchShape_RetryTouchesSession checks that a retry in the same
// call as its original leaves the session exactly as it is left when the
// two are applied in separate calls.
func TestSessionBatchShape_RetryTouchesSession(t *testing.T) {
	log := []proto.Entry{
		registerEntry(1, 10),
		sessionEntry(2, 10, 1, 0),
		sessionEntry(3, 10, 1, 0),
	}
	policy := testPolicy(0, 0, 0)
	want := applyInShape(t, policy, log, nil)
	got := applyInShape(t, policy, log, []int{1, 2})
	requireSameOutcome(t, log, want, got, "retry in one call")
}

// TestSessionBatchShape_AcknowledgedRetry checks that a retry of a series the
// client has since acknowledged gets the same answer whether or not the
// acknowledging entry is in the same call.
func TestSessionBatchShape_AcknowledgedRetry(t *testing.T) {
	log := []proto.Entry{
		registerEntry(1, 10),
		sessionEntry(2, 10, 1, 0),
		sessionEntry(3, 10, 2, 0),
		sessionEntry(4, 10, 3, 0), // no room in the cache
		sessionEntry(5, 10, 4, 3), // acknowledges 1..3
		sessionEntry(6, 10, 3, 2), // later retry of 3
	}
	policy := testPolicy(0, 2, 0)
	want := applyInShape(t, policy, log, nil)
	got := applyInShape(t, policy, log, []int{4, 2})
	requireSameOutcome(t, log, want, got, "acknowledging entry in the same call")
}

// randomSessionLog builds a log of n entries over a few clients: session
// registration and unregistration, new series with random acknowledgements,
// retries of earlier series, and entries without a session.
func randomSessionLog(r *rand.Rand, n int) []proto.Entry {
	const clients = 3
	next := [clients + 1]uint64{}
	acked := [clients + 1]uint64{}
	log := make([]proto.Entry, 0, n)
	for i := 0; i < n; i++ {
		index := uint64(i + 1)
		c := uint64(1 + r.Intn(clients))
		switch k := r.Intn(100); {
		case k < 6:
			log = append(log, registerEntry(index, c))
			next[c], acked[c] = 0, 0
		case k < 9:
			log = append(log, unregisterEntry(index, c))
		case k < 15:
			log = append(log, proto.Entry{Index: index, Type: proto.EntryNormal, Cmd: makeCmd("plain", fmt.Sprint(index))})
		case k < 35 && next[c] > 0:
			s := 1 + uint64(r.Int63n(int64(next[c])))
			log = append(log, sessionEntry(index, c, s, acked[c]))
		default:
			next[c]++
			if next[c] > 1 && r.Intn(3) > 0 {
				acked[c] += uint64(r.Int63n(int64(next[c] - acked[c])))
			}
			log = append(log, sessionEntry(index, c, next[c], acked[c]))
		}
	}
	return log
}

// randomCuts returns call sizes covering n entries.
func randomCuts(r *rand.Rand, n int) []int {
	var cuts []int
	for left := n; left > 0; {
		c := 1 + r.Intn(24)
		if c > left {
			c = left
		}
		cuts = append(cuts, c)
		left -= c
	}
	return cuts
}

// checkRandomSessionLog compares one-at-a-time apply with several random
// call shapes for the log built from seed.
func checkRandomSessionLog(t testing.TB, seed int64) {
	t.Helper()
	r := rand.New(rand.NewSource(seed))
	log := randomSessionLog(r, 300)
	policies := []proto.SessionPolicy{
		testPolicy(0, 4, 0),
		testPolicy(0, 4, 17),
		testPolicy(0, 128, 9),
	}
	for pi, policy := range policies {
		want := applyInShape(t, policy, log, nil)
		for shape := 0; shape < 4; shape++ {
			cuts := randomCuts(r, len(log))
			got := applyInShape(t, policy, log, cuts)
			requireSameOutcome(t, log, want, got, fmt.Sprintf("seed %d policy %d shape %d", seed, pi, shape))
		}
		got := applyInShape(t, policy, log, []int{len(log)})
		requireSameOutcome(t, log, want, got, fmt.Sprintf("seed %d policy %d one call", seed, pi))

		failAt := uint64(2 + r.Intn(len(log)-1))
		for shape := 0; shape < 3; shape++ {
			cuts := randomCuts(r, len(log))
			if shape == 0 {
				cuts = []int{len(log)}
			}
			checkUpdateErrorPrefix(t, policy, log, cuts, failAt,
				fmt.Sprintf("seed %d policy %d update error at %d shape %d", seed, pi, failAt, shape))
		}
	}
}

// checkUpdateErrorPrefix applies log in the given shape with an Update error
// at failAt and checks that the replica holds exactly what applying its
// recorded prefix one entry at a time holds: nothing past LastApplied has
// touched the user state machine or the session table, and every entry up to
// it has its one-at-a-time result.
func checkUpdateErrorPrefix(t testing.TB, policy proto.SessionPolicy, log []proto.Entry, cuts []int, failAt uint64, label string) {
	t.Helper()
	got := applyUntilError(t, policy, log, cuts, failAt)
	got.rsm.Close()
	if got.failedCall == 0 {
		// The entry at failAt never reached Update: it was a session entry
		// answered without the user state machine.
		if want := log[len(log)-1].Index; got.lastApplied != want {
			t.Fatalf("%s: no Apply call failed, LastApplied = %d, want %d", label, got.lastApplied, want)
		}
	} else if got.lastApplied >= failAt || got.lastApplied+1 < got.failedCall {
		t.Fatalf("%s: LastApplied = %d, failing call starts at %d", label, got.lastApplied, got.failedCall)
	}
	prefix := log[:got.lastApplied]
	want := applyUntilError(t, policy, prefix, nil, 0)
	want.rsm.Close()
	got.results = got.results[:len(prefix)]
	requireSameOutcome(t, prefix, want.shapeOutcome, got.shapeOutcome, label)
}

var errInjectedUpdate = errors.New("injected update error")

// faultSM counts applied commands like countingSM and can save and restore
// that count. An Update call that holds the entry at failAt returns an error
// and changes nothing.
type faultSM struct {
	failAt  uint64
	Applies map[string]int
	Total   int
}

func newFaultSM(failAt uint64) *faultSM {
	return &faultSM{failAt: failAt, Applies: make(map[string]int)}
}

func (f *faultSM) Update(_ context.Context, entries []sm.Entry, results []sm.Result) error {
	for _, e := range entries {
		if f.failAt != 0 && e.Index == f.failAt {
			return errInjectedUpdate
		}
	}
	for i, e := range entries {
		f.Applies[string(e.Cmd)]++
		f.Total++
		results[i] = sm.Result{Value: uint64(len(e.Cmd)), Data: append([]byte(nil), e.Cmd...)}
	}
	return nil
}

func (f *faultSM) Lookup(_ context.Context, _ interface{}) (interface{}, error) { return nil, nil }

func (f *faultSM) SaveSnapshot(_ context.Context, w io.Writer, _ <-chan struct{}) error {
	return gob.NewEncoder(w).Encode(struct {
		Applies map[string]int
		Total   int
	}{f.Applies, f.Total})
}

func (f *faultSM) RecoverFromSnapshot(_ context.Context, r io.Reader, _ <-chan struct{}) error {
	var st struct {
		Applies map[string]int
		Total   int
	}
	if err := gob.NewDecoder(r).Decode(&st); err != nil {
		return err
	}
	f.Applies, f.Total = st.Applies, st.Total
	if f.Applies == nil {
		f.Applies = make(map[string]int)
	}
	return nil
}

func (f *faultSM) Close(_ context.Context) error { return nil }

// failedApply is what a replica holds after applying a log in some shape and
// stopping at the first Apply error. Results of entries above lastApplied
// are left zero: their proposals are answered as failed.
type failedApply struct {
	shapeOutcome
	lastApplied uint64
	failedCall  uint64 // first index of the call that failed, 0 if none did
	rsm         *StateMachine
	sm          *faultSM
}

// applyUntilError applies log to a fresh state machine over a faultSM, cut
// as in applyInShape, and stops at the first Apply error. The caller closes
// the returned state machine.
func applyUntilError(t testing.TB, policy proto.SessionPolicy, log []proto.Entry, cuts []int, failAt uint64) failedApply {
	t.Helper()
	fs := newFaultSM(failAt)
	rsm, err := NewStateMachine(1, 1, func(_, _ uint64) interface{} {
		return fs
	}, t.TempDir(), policy, nil, false)
	if err != nil {
		t.Fatalf("NewStateMachine = %v", err)
	}
	entries := make([]proto.Entry, len(log))
	copy(entries, log)
	results := make([]sm.Result, len(entries))
	var failedCall uint64
	start := 0
	for c := 0; start < len(entries); c++ {
		n := 1
		if cuts != nil {
			if c < len(cuts) {
				n = cuts[c]
			} else {
				n = len(entries) - start
			}
		}
		end := min(start+max(n, 1), len(entries))
		if err := rsm.Apply(entries[start:end], results[start:end]); err != nil {
			if !errors.Is(err, errInjectedUpdate) {
				t.Fatalf("Apply(%d..%d) = %v", start, end, err)
			}
			failedCall = entries[start].Index
			break
		}
		start = end
	}
	last := rsm.LastApplied()
	for i := range results {
		if entries[i].Index > last {
			results[i] = sm.Result{}
		}
	}
	var buf bytes.Buffer
	if err := rsm.Sessions().MarshalTo(&buf); err != nil {
		t.Fatalf("MarshalTo = %v", err)
	}
	applies := make(map[string]int, len(fs.Applies))
	for k, v := range fs.Applies {
		applies[k] = v
	}
	return failedApply{
		shapeOutcome: shapeOutcome{results: results, applies: applies, total: fs.Total, session: buf.Bytes()},
		lastApplied:  last,
		failedCall:   failedCall,
		rsm:          rsm,
		sm:           fs,
	}
}

// TestSessionBatchShape_UpdateErrorKeepsAppliedIndex: entries applied before
// a later Update error in the same call are recorded as applied, with their
// results, exactly as when each entry is its own call; a snapshot taken after
// the error and replayed from its index applies every command once.
func TestSessionBatchShape_UpdateErrorKeepsAppliedIndex(t *testing.T) {
	plain := makeCmd("plain", "2")
	log := []proto.Entry{
		registerEntry(1, 10),
		{Index: 2, Type: proto.EntryNormal, Cmd: plain},
		sessionEntry(3, 10, 1, 0),
		sessionEntry(4, 10, 2, 1),
	}
	policy := testPolicy(0, 0, 0)
	want := applyUntilError(t, policy, log, nil, 4)
	defer want.rsm.Close()
	got := applyUntilError(t, policy, log, []int{1, 3}, 4)
	defer got.rsm.Close()
	if want.lastApplied != 3 {
		t.Fatalf("one-at-a-time LastApplied = %d, want 3", want.lastApplied)
	}
	if got.lastApplied != want.lastApplied {
		t.Errorf("one call LastApplied = %d, one-at-a-time %d", got.lastApplied, want.lastApplied)
	} else {
		requireSameOutcome(t, log, want.shapeOutcome, got.shapeOutcome, "update error in one call")
	}

	// Save the failed replica, restore it on a fresh one and replay the rest
	// of the log with the fault cleared.
	ctx := context.Background()
	var snap bytes.Buffer
	if err := got.rsm.SaveSnapshot(ctx, &snap, nil); err != nil {
		t.Fatalf("SaveSnapshot = %v", err)
	}
	idx := got.rsm.LastApplied()
	fresh := newFaultSM(0)
	replica, err := NewStateMachine(1, 1, func(_, _ uint64) interface{} {
		return fresh
	}, t.TempDir(), policy, nil, false)
	if err != nil {
		t.Fatalf("NewStateMachine = %v", err)
	}
	defer replica.Close()
	if err := replica.RecoverFromSnapshot(ctx, &snap, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot = %v", err)
	}
	replica.SetLastApplied(idx)
	rest := make([]proto.Entry, len(log)-int(idx))
	copy(rest, log[idx:])
	if err := replica.Apply(rest, make([]sm.Result, len(rest))); err != nil {
		t.Fatalf("replay Apply = %v", err)
	}
	for _, e := range log[1:] {
		if n := fresh.Applies[string(e.Cmd)]; n != 1 {
			t.Errorf("snapshot at index %d then replay: entry %d applied %d times, want 1", idx, e.Index, n)
		}
	}
}

// TestSessionBatchShape_UpdateErrorStopsSessionChanges: entries after an
// entry whose Update fails leave the session table as it is when every entry
// is its own call.
func TestSessionBatchShape_UpdateErrorStopsSessionChanges(t *testing.T) {
	const a, b, c, owner = 10, 20, 30, 7
	withOwner := func(e proto.Entry) proto.Entry { e.OwnerID = owner; return e }
	ownerPolicy := testPolicy(0, 0, 0)
	ownerPolicy.MaxSessionsPerOwner = 1
	cases := []struct {
		name   string
		policy proto.SessionPolicy
		failAt uint64
		cuts   []int
		log    []proto.Entry
	}{
		{"owner slot", ownerPolicy, 3, []int{2, 3}, []proto.Entry{
			registerEntry(1, a),
			withOwner(registerEntry(2, b)),
			sessionEntry(3, a, 1, 0),
			unregisterEntry(4, b),
			withOwner(registerEntry(5, c)),
		}},
		{"table full", testPolicy(2, 0, 0), 3, []int{2, 3}, []proto.Entry{
			registerEntry(1, a),
			registerEntry(2, b),
			sessionEntry(3, a, 1, 0),
			unregisterEntry(4, b),
			registerEntry(5, c),
		}},
		{"cached retry", testPolicy(0, 0, 0), 4, []int{3, 2}, []proto.Entry{
			registerEntry(1, a),
			registerEntry(2, b),
			sessionEntry(3, b, 1, 0),
			sessionEntry(4, a, 1, 0),
			sessionEntry(5, b, 1, 0),
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := applyUntilError(t, tc.policy, tc.log, nil, tc.failAt)
			defer want.rsm.Close()
			got := applyUntilError(t, tc.policy, tc.log, tc.cuts, tc.failAt)
			defer got.rsm.Close()
			if got.lastApplied != want.lastApplied {
				t.Errorf("one call LastApplied = %d, one-at-a-time %d", got.lastApplied, want.lastApplied)
			}
			for _, id := range []uint64{b, c} {
				if w, g := want.rsm.Sessions().IsRegistered(id), got.rsm.Sessions().IsRegistered(id); w != g {
					t.Errorf("client %d registered = %v, one-at-a-time %v", id, g, w)
				}
			}
			requireSameOutcome(t, tc.log, want.shapeOutcome, got.shapeOutcome, tc.name)
		})
	}
}

// TestSessionBatchShape_RandomLogs compares random logs applied one entry
// per call and in random call shapes.
func TestSessionBatchShape_RandomLogs(t *testing.T) {
	base := rand.Int63()
	t.Logf("seed base %d", base)
	for i := int64(0); i < 20; i++ {
		checkRandomSessionLog(t, base+i)
	}
}

// benchmarkSessionBatch applies batches of 64 client-session entries spread
// over the given number of clients, each entry acknowledging its client's
// previous series.
func benchmarkSessionBatch(b *testing.B, clients uint64) {
	const batch = 64
	cs := newCountingSM()
	rsm, err := NewStateMachine(1, 1, func(_, _ uint64) interface{} {
		return cs
	}, b.TempDir(), testPolicy(0, 0, 0), nil, false)
	if err != nil {
		b.Fatalf("NewStateMachine = %v", err)
	}
	defer rsm.Close()
	index := uint64(0)
	for c := uint64(1); c <= clients; c++ {
		index++
		if err := rsm.Apply([]proto.Entry{registerEntry(index, c)}, make([]sm.Result, 1)); err != nil {
			b.Fatalf("register = %v", err)
		}
	}
	cmd := makeCmd("k", "v")
	series := make([]uint64, clients+1)
	entries := make([]proto.Entry, batch)
	results := make([]sm.Result, batch)
	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		for i := range entries {
			c := 1 + uint64(i)%clients
			series[c]++
			index++
			entries[i] = proto.Entry{Index: index, ClientID: c, SeriesID: series[c],
				RespondedTo: series[c] - 1, Type: proto.EntryNormal, Cmd: cmd}
		}
		if err := rsm.Apply(entries, results); err != nil {
			b.Fatalf("Apply = %v", err)
		}
	}
	b.StopTimer()
	if want := b.N * batch; cs.total != want {
		b.Fatalf("user SM applied %d entries, want %d", cs.total, want)
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*batch), "ns/entry")
}

// BenchmarkSessionBatch_OneBusyClient: every entry of the batch is from one client.
func BenchmarkSessionBatch_OneBusyClient(b *testing.B) { benchmarkSessionBatch(b, 1) }

// BenchmarkSessionBatch_ManyClients: the batch spreads over 64 clients.
func BenchmarkSessionBatch_ManyClients(b *testing.B) { benchmarkSessionBatch(b, 64) }
