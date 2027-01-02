// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"bytes"
	"crypto/x509"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// memberCheckWait bounds each wait for something that must happen.
const memberCheckWait = 30 * time.Second

// admissionRecorder is a MemberAdmission check that keeps what it was asked.
type admissionRecorder struct {
	// decide answers the check; nil admits every entry.
	decide func(ForwardedEntry) error

	mu    sync.Mutex
	asked []ForwardedEntry
}

func (r *admissionRecorder) check(e ForwardedEntry) error {
	e.Command = bytes.Clone(e.Command)
	r.mu.Lock()
	r.asked = append(r.asked, e)
	r.mu.Unlock()
	if r.decide == nil {
		return nil
	}
	return r.decide(e)
}

// matching returns the entries asked about that match reports true for.
func (r *admissionRecorder) matching(match func(ForwardedEntry) bool) []ForwardedEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []ForwardedEntry
	for _, e := range r.asked {
		if match(e) {
			out = append(out, e)
		}
	}
	return out
}

// about returns the entries asked about that carry cmd.
func (r *admissionRecorder) about(cmd []byte) []ForwardedEntry {
	return r.matching(func(e ForwardedEntry) bool { return bytes.Equal(e.Command, cmd) })
}

// commandEntries is one EntryNormal for each command.
func commandEntries(cmds ...[]byte) []proto.Entry {
	entries := make([]proto.Entry, 0, len(cmds))
	for _, cmd := range cmds {
		entries = append(entries, proto.Entry{Type: proto.EntryNormal, Key: nextRequestKey(), Cmd: cmd})
	}
	return entries
}

// admissionRig is identityRig with replica 1 a voter, replica 4 an observer,
// and check set on the handler. The returned function hands the handler one
// Propose message of replica 4 and returns what reached the engine.
func admissionRig(t *testing.T, check func(ForwardedEntry) error) (func(entries []proto.Entry) []proto.Message, *dropReasonMetrics) {
	t.Helper()
	const addr = "10.0.0.4:5000"
	eng, h, metrics := identityRig(t, proto.Membership{
		Addresses:  map[uint64]string{1: "10.0.0.1:5000"},
		Observers:  map[uint64]string{observerID: addr},
		Identities: map[uint64]string{1: "spki:one", observerID: "spki:four"},
	})
	h.admitEntry = check
	return func(entries []proto.Entry) []proto.Message {
		t.Helper()
		if err := h.HandleMessage(proto.MessageBatch{Requests: []proto.Message{{
			Type: proto.Propose, ShardID: 1, From: observerID, To: 1, Entries: entries,
		}}}, certCoveringAs("spki:four", addr)); err != nil {
			t.Fatalf("HandleMessage: %v", err)
		}
		return eng.delivered
	}, metrics
}

// A check that panics refuses the entry it was asked about and no other. A
// message with no entry left still reaches the leader, which it wakes.
func TestMemberAdmission_PanicRefuses(t *testing.T) {
	check := func(e ForwardedEntry) error {
		if string(e.Command) == "panic" {
			panic("a check with a defect")
		}
		return nil
	}

	t.Run("one entry of three", func(t *testing.T) {
		deliver, metrics := admissionRig(t, check)
		sent := commandEntries([]byte("first"), []byte("panic"), []byte("last"))
		got := deliver(sent)
		if len(got) != 1 || len(got[0].Entries) != 2 ||
			string(got[0].Entries[0].Cmd) != "first" || string(got[0].Entries[1].Cmd) != "last" {
			t.Fatalf("delivered %+v, want one message with the first and the last entry", got)
		}
		if string(sent[1].Cmd) != "panic" {
			t.Error("the entries of the received message were changed in place")
		}
		if reason := metrics.lastReason(); reason != "refused_entry" {
			t.Errorf("drop reason %q, want refused_entry", reason)
		}
	})

	t.Run("the only entry", func(t *testing.T) {
		deliver, metrics := admissionRig(t, check)
		got := deliver(commandEntries([]byte("panic")))
		if len(got) != 1 || len(got[0].Entries) != 0 {
			t.Fatalf("delivered %+v, want one message without an entry", got)
		}
		if reason := metrics.lastReason(); reason != "refused_entry" {
			t.Errorf("drop reason %q, want refused_entry", reason)
		}
	})
}

// A check that panics with nil refuses too, in a program that runs with
// GODEBUG=panicnil=1, where recover returns nil for such a panic as it does
// when nothing panicked.
func TestMemberAdmission_NilPanicRefuses(t *testing.T) {
	t.Setenv("GODEBUG", os.Getenv("GODEBUG")+",panicnil=1")
	if r := func() (r any) {
		defer func() { r = recover() }()
		panic(nil)
	}(); r != nil {
		t.Fatalf("recover returned %v for panic(nil), want nil: the test proves nothing", r)
	}

	check := func(e ForwardedEntry) error {
		if string(e.Command) == "panic" {
			panic(nil)
		}
		return nil
	}
	deliver, metrics := admissionRig(t, check)
	sent := commandEntries([]byte("first"), []byte("panic"), []byte("last"))
	got := deliver(sent)
	if len(got) != 1 || len(got[0].Entries) != 2 ||
		string(got[0].Entries[0].Cmd) != "first" || string(got[0].Entries[1].Cmd) != "last" {
		t.Errorf("delivered %+v, want one message with the first and the last entry", got)
	}
	if reason := metrics.lastReason(); reason != "refused_entry" {
		t.Errorf("drop reason %q, want refused_entry", reason)
	}

	h := &hostMessageHandler{admitEntry: check}
	if err := h.askEntry(ForwardedEntry{}, &sent[1]); err == nil || !strings.Contains(err.Error(), "panicked with nil") {
		t.Errorf("the refusal is %v, want one that says the check panicked with nil", err)
	}
}

// refusalCounter counts the entries refused on the hosts that share it.
type refusalCounter struct {
	NoOpMetricsCollector
	refused atomic.Int64
}

func (c *refusalCounter) IncUnauthorizedMessageDropped(_, _ uint64, reason string) {
	if reason == dropRefusedEntry {
		c.refused.Add(1)
	}
}

// hostileError is an error whose text ends the goroutine that asks for it.
type hostileError struct{}

func (hostileError) Error() string {
	runtime.Goexit()
	return ""
}

// abnormalEndings are the ways a check can end without a plain answer.
var abnormalEndings = map[string]func() error{
	"goexit": func() error {
		runtime.Goexit()
		return nil
	},
	"panic":               func() error { panic("a check with a defect") },
	"goexit in the error": func() error { return hostileError{} },
}

// A check that does not end normally refuses the entry it was asked about and
// nothing else: the goroutine that receives from the peer goes on.
func TestMemberAdmission_AbnormalEndRefusesOneEntry(t *testing.T) {
	for name, end := range abnormalEndings {
		t.Run(name, func(t *testing.T) {
			eng, h, _ := identityRig(t, proto.Membership{
				Addresses:  map[uint64]string{1: "10.0.0.1:5000"},
				Observers:  map[uint64]string{observerID: "10.0.0.4:5000"},
				Identities: map[uint64]string{1: "spki:one", observerID: "spki:four"},
			})
			counter := &refusalCounter{}
			h.host.metrics = counter
			h.admitEntry = func(e ForwardedEntry) error {
				if string(e.Command) == "end" {
					return end()
				}
				return nil
			}
			message := func(cmds ...string) proto.Message {
				var entries []proto.Entry
				for _, cmd := range cmds {
					entries = append(entries, commandEntries([]byte(cmd))...)
				}
				return proto.Message{Type: proto.Propose, ShardID: 1, From: observerID, To: 1, Entries: entries}
			}

			// Its own goroutine, as the transport has one for each connection:
			// a Goexit that is not contained ends it before the last message.
			received := make(chan bool, 1)
			go func() {
				normalReturn := false
				defer func() { received <- normalReturn }()
				peer := certCoveringAs("spki:four", "10.0.0.4:5000")
				_ = h.HandleMessage(proto.MessageBatch{Requests: []proto.Message{
					message("first", "end", "end", "last"), message("same batch"),
				}}, peer)
				_ = h.HandleMessage(proto.MessageBatch{Requests: []proto.Message{message("later")}}, peer)
				normalReturn = true
			}()
			if !<-received {
				t.Error("the check ended the goroutine that receives")
			}

			var got []string
			for _, msg := range eng.delivered {
				for _, e := range msg.Entries {
					got = append(got, string(e.Cmd))
				}
			}
			if want := []string{"first", "last", "same batch", "later"}; !slices.Equal(got, want) {
				t.Errorf("delivered %q, want %q", got, want)
			}
			if n := counter.refused.Load(); n != 2 {
				t.Errorf("%d refusals counted, want 2", n)
			}
		})
	}
}

// BenchmarkAskEntries measures what a check that answers at once costs, for a
// message of one entry and one of 64, beside the same calls without the helper
// goroutine.
func BenchmarkAskEntries(b *testing.B) {
	h := &hostMessageHandler{admitEntry: func(ForwardedEntry) error { return nil }}
	for _, n := range []int{1, 64} {
		entries := commandEntries(make([][]byte, n)...)
		b.Run(fmt.Sprintf("entries=%d/contained", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				h.askEntries(ForwardedEntry{}, entries)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/entry")
		})
		b.Run(fmt.Sprintf("entries=%d/direct", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				for i := range entries {
					_ = h.askEntry(ForwardedEntry{}, &entries[i])
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/entry")
		})
	}
}

// An entry whose type no member may forward is taken out before the check, and
// is not decompressed for it.
func TestMemberAdmission_CompressedForwardedEntryRefusedUnasked(t *testing.T) {
	for name, entryType := range map[string]uint64{
		"compressed command":           proto.EntryNormal | proto.EntryCompressFlag,
		"compressed membership change": proto.EntryConfigChange | proto.EntryCompressFlag,
		"reserved bit":                 proto.EntryNormal | 1<<63,
		"initial membership":           proto.EntryInitialMembership,
		"witness metadata":             proto.EntryMetadata,
	} {
		t.Run(name, func(t *testing.T) {
			r := &admissionRecorder{}
			deliver, metrics := admissionRig(t, r.check)
			entries := commandEntries([]byte("first"), []byte("marked"), []byte("last"))
			entries[1].Type = entryType
			got := deliver(entries)
			if len(got) != 1 || len(got[0].Entries) != 2 ||
				string(got[0].Entries[0].Cmd) != "first" || string(got[0].Entries[1].Cmd) != "last" {
				t.Fatalf("delivered %+v, want one message with the first and the last entry", got)
			}
			if asked := r.matching(func(ForwardedEntry) bool { return true }); len(asked) != 2 {
				t.Errorf("the check was asked %d times, want 2", len(asked))
			}
			if n := len(r.about([]byte("marked"))); n != 0 {
				t.Errorf("the check was asked %d times about the marked entry", n)
			}
			if reason := metrics.lastReason(); reason != "refused_entry" {
				t.Errorf("drop reason %q, want refused_entry", reason)
			}
		})
	}
}

// peerRecorder is a transport handler that keeps the certificate each call
// came with.
type peerRecorder struct {
	messages, headers, snapshots chan *x509.Certificate
}

func (p *peerRecorder) HandleMessage(_ proto.MessageBatch, peer transport.PeerAuth) error {
	p.messages <- peer.Certificate
	return nil
}

func (p *peerRecorder) HandleSnapshot(_ []proto.SnapshotChunk, peer transport.PeerAuth) error {
	p.snapshots <- peer.Certificate
	return nil
}

func (p *peerRecorder) AuthorizeSnapshot(_, _, _, _ uint64, peer transport.PeerAuth) error {
	p.headers <- peer.Certificate
	return nil
}

// The certificate a check is given is the verified leaf of the connection the
// message came on; the transport gives a snapshot stream's the same way.
func TestMemberAdmission_CheckSeesTheConnectionsCertificate(t *testing.T) {
	t.Run("transport", func(t *testing.T) {
		leaves := testpki.NewCA(t).Leaves(t, 2)
		rec := &peerRecorder{
			messages:  make(chan *x509.Certificate, 16),
			headers:   make(chan *x509.Certificate, 16),
			snapshots: make(chan *x509.Certificate, 16),
		}
		var transports [2]*transport.QUICTransport
		var registries [2]*registry.Registry
		for i := range transports {
			mtls := transport.MTLSConfig(*leaves[i])
			registries[i] = registry.NewRegistry()
			tr, err := transport.NewQUICTransport(transport.Config{
				ListenAddress: "127.0.0.1:0",
				DeploymentID:  1,
				MTLSConfig:    &mtls,
				DialTimeout:   memberCheckWait,
			}, rec, registries[i])
			if err != nil {
				t.Fatalf("NewQUICTransport[%d]: %v", i, err)
			}
			t.Cleanup(func() { _ = tr.Stop() })
			if err := tr.Start(); err != nil {
				t.Fatalf("Start[%d]: %v", i, err)
			}
			transports[i] = tr
		}
		sender, receiver := transports[0], transports[1]
		registries[0].Register(1, 2, receiver.Addr().String())
		registries[1].Register(1, 1, sender.Addr().String())

		sender.Send([]proto.Message{{
			Type: proto.Propose, ShardID: 1, ReplicaID: 1, From: 1, To: 2,
			Entries: commandEntries([]byte("command")),
		}})
		if err := sender.SendSnapshotStreaming(transport.SnapshotHeader{
			ShardID: 1, ReplicaID: 2, From: 1, Index: 200, Term: 10, ChunkCount: 1,
		}, func(emit func(proto.SnapshotChunk) error) error {
			return emit(proto.SnapshotChunk{
				BinVer: proto.WireVersion, ShardID: 1, ReplicaID: 2, From: 1,
				Index: 200, Term: 10, ChunkCount: 1, Data: []byte("chunk"),
			})
		}); err != nil {
			t.Fatalf("SendSnapshotStreaming: %v", err)
		}

		want := sender.LocalNodeIdentity()
		for name, calls := range map[string]chan *x509.Certificate{
			"HandleMessage": rec.messages, "AuthorizeSnapshot": rec.headers, "HandleSnapshot": rec.snapshots,
		} {
			select {
			case peer := <-calls:
				if got := NodeIdentityFromCertificate(peer); got != want {
					t.Errorf("%s was given the certificate of %q, want the sender's %q", name, got, want)
				}
			case <-time.After(memberCheckWait):
				t.Errorf("%s was never called", name)
			}
		}
	})
}

// Without a check the gate hands a Propose message on as it came, with the
// entries Raft itself refuses, and an observer's proposal commits.
func TestMemberAdmission_NoCheckChangesNothing(t *testing.T) {
	t.Run("message", func(t *testing.T) {
		deliver, metrics := admissionRig(t, nil)
		sent := commandEntries([]byte("first"), []byte("marked"), []byte("last"))
		sent[1].Type |= proto.EntryCompressFlag
		got := deliver(sent)
		if len(got) != 1 || len(got[0].Entries) != len(sent) || &got[0].Entries[0] != &sent[0] {
			t.Fatalf("delivered %+v, want the message with the entries it came with", got)
		}
		if reason := metrics.lastReason(); reason != "" {
			t.Errorf("drop reason %q, want none", reason)
		}
	})
}

func TestForwardedEntryKind(t *testing.T) {
	const client = 7
	for _, tc := range []struct {
		name  string
		entry proto.Entry
		want  EntryKind
	}{
		{"command", proto.Entry{Type: proto.EntryNormal, Cmd: []byte("x")}, EntryKindCommand},
		{"empty command", proto.Entry{Type: proto.EntryNormal}, EntryKindCommand},
		{"encoded command", proto.Entry{Type: proto.EntryEncodedEntry, Cmd: []byte("x")}, EntryKindCommand},
		{"command of a session", proto.Entry{
			Type: proto.EntryNormal, ClientID: client, SeriesID: 1, Cmd: []byte("x"),
		}, EntryKindCommand},
		{"session registered", proto.Entry{
			Type: proto.EntryNormal, ClientID: client, SeriesID: proto.SessionSeriesIDForRegister,
		}, EntryKindSession},
		{"session closed", proto.Entry{
			Type: proto.EntryNormal, ClientID: client, SeriesID: proto.SessionSeriesIDForUnregister,
		}, EntryKindSession},
		{"membership change", proto.Entry{Type: proto.EntryConfigChange, Cmd: []byte("x")}, EntryKindMembershipChange},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, ok := forwardedEntryKind(&tc.entry); !ok || got != tc.want {
				t.Errorf("forwardedEntryKind = %q, %v; want %q, true", got, ok, tc.want)
			}
		})
	}
}

func TestForwarderRole(t *testing.T) {
	ms := proto.Membership{
		Addresses:  map[uint64]string{1: "a", 5: "e"},
		Observers:  map[uint64]string{2: "b", 6: "f"},
		Witnesses:  map[uint64]string{3: "c", 7: "g"},
		Identities: map[uint64]string{1: "spki:one", 2: "spki:two", 3: "spki:three"},
	}
	for _, tc := range []struct {
		name     string
		id       uint64
		identity string
		want     ReplicaRole
	}{
		{"voter", 1, "spki:one", ReplicaRoleVoter},
		{"observer", 2, "spki:two", ReplicaRoleObserver},
		{"witness", 3, "spki:three", ReplicaRoleWitness},
		{"voter with another identity", 1, "spki:old", ReplicaRoleUnknown},
		{"observer with another identity", 2, "spki:old", ReplicaRoleUnknown},
		{"witness with another identity", 3, "spki:old", ReplicaRoleUnknown},
		{"identity of another member", 2, "spki:one", ReplicaRoleUnknown},
		{"voter without a recorded identity", 5, "spki:five", ReplicaRoleUnknown},
		{"observer without a recorded identity", 6, "spki:six", ReplicaRoleUnknown},
		{"witness without a recorded identity", 7, "spki:seven", ReplicaRoleUnknown},
		{"no identity on either side", 5, "", ReplicaRoleUnknown},
		{"absent member", 4, "spki:four", ReplicaRoleUnknown},
		{"absent member without an identity", 4, "", ReplicaRoleUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := forwarderRole(ms, tc.id, tc.identity); got != tc.want {
				t.Errorf("replica %d with identity %q has role %q, want %q", tc.id, tc.identity, got, tc.want)
			}
		})
	}
}

// A sender bound as an observer is not given the role of the voter that took
// its replica ID, with another identity, before the role is looked up. The
// check still sees the certificate the sender was bound with.
func TestMemberAdmission_RoleBelongsToTheCertificate(t *testing.T) {
	const addr = "10.0.0.4:5000"
	before := proto.Membership{
		Addresses:  map[uint64]string{1: "10.0.0.1:5000"},
		Observers:  map[uint64]string{observerID: addr},
		Identities: map[uint64]string{1: "spki:one", observerID: "spki:four"},
	}
	after := proto.Membership{
		Addresses:  map[uint64]string{1: "10.0.0.1:5000", observerID: addr},
		Identities: map[uint64]string{1: "spki:one", observerID: "spki:new"},
	}
	eng, h, _ := identityRig(t, before)
	r := &admissionRecorder{}
	h.admitEntry = r.check
	peer := certCoveringAs("spki:four", addr)
	peer.Certificate = &x509.Certificate{}
	if _, reason := h.senderBinding(eng.node, 1, observerID, peer); reason != "" {
		t.Fatalf("the observer is not bound: %s", reason)
	}

	for name, tc := range map[string]struct {
		ms   proto.Membership
		want ReplicaRole
	}{
		"unchanged": {before, ReplicaRoleObserver},
		"replaced":  {after, ReplicaRoleUnknown},
	} {
		t.Run(name, func(t *testing.T) {
			msg := proto.Message{
				Type: proto.Propose, ShardID: 1, From: observerID, To: 1,
				Entries: commandEntries([]byte(name)),
			}
			h.admitForwardedEntries(newEngineNodeWithFullMembership(t, 1, 1, tc.ms), &msg, peer)
			asked := r.about([]byte(name))
			if len(asked) != 1 {
				t.Fatalf("the check was asked %d times, want once", len(asked))
			}
			if asked[0].Role != tc.want || asked[0].Peer != peer.Certificate {
				t.Errorf("asked with role %q and certificate %p, want %q and %p",
					asked[0].Role, asked[0].Peer, tc.want, peer.Certificate)
			}
		})
	}
}
