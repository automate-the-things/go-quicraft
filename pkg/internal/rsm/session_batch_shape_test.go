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
	"fmt"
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
