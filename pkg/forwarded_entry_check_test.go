// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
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

// panickingLogHandler is a log handler that panics on every record.
type panickingLogHandler struct{}

func (panickingLogHandler) Enabled(context.Context, slog.Level) bool  { return true }
func (panickingLogHandler) Handle(context.Context, slog.Record) error { panic("log handler defect") }
func (h panickingLogHandler) WithAttrs([]slog.Attr) slog.Handler      { return h }
func (h panickingLogHandler) WithGroup(string) slog.Handler           { return h }

// gatedText is a value whose text is not ready until gate is closed.
type gatedText struct{ gate <-chan struct{} }

func (g gatedText) String() string {
	<-g.gate
	return "gated text"
}

// refuseMarked refuses each command that starts with "refused".
func refuseMarked(e ForwardedEntry) error {
	if bytes.HasPrefix(e.Command, []byte("refused")) {
		return errors.New("refused by the test")
	}
	return nil
}

// The line about a refused entry is written by user code, the process's log
// handler, and holds text the check supplied. Neither keeps the accepted
// entries of the same message from Raft.
func TestMemberAdmission_LogLineHoldsUpNoAcceptedEntry(t *testing.T) {
	// deliverPast hands the handler a message with a refused entry between two
	// accepted ones, and fails unless the accepted ones go on at once. logs
	// becomes the log handler once the rig, which logs too, is built.
	deliverPast := func(t *testing.T, logs slog.Handler, check func(ForwardedEntry) error) {
		t.Helper()
		deliver, metrics := admissionRig(t, check)
		awaitContainedDiagnostics(t)
		installDefaultLogger(t, logs)
		type outcome struct {
			got      []proto.Message
			panicked any
		}
		done := make(chan outcome, 1)
		go func() {
			var o outcome
			defer func() {
				o.panicked = recover()
				done <- o
			}()
			o.got = deliver(commandEntries([]byte("first"), []byte("refused"), []byte("last")))
		}()
		select {
		case o := <-done:
			if o.panicked != nil {
				t.Fatalf("the receive path panicked: %v", o.panicked)
			}
			if len(o.got) != 1 || len(o.got[0].Entries) != 2 ||
				string(o.got[0].Entries[0].Cmd) != "first" || string(o.got[0].Entries[1].Cmd) != "last" {
				t.Fatalf("delivered %+v, want one message with the first and the last entry", o.got)
			}
			if reason := metrics.lastReason(); reason != "refused_entry" {
				t.Errorf("drop reason %q, want refused_entry", reason)
			}
		case <-time.After(memberCheckWait):
			t.Fatal("the accepted entries waited for the log line of the refused one")
		}
	}
	// gated returns a gate the end of the test opens, and then waits until the
	// lines held behind it are written.
	gated := func(t *testing.T) (gate <-chan struct{}, open func()) {
		t.Helper()
		ch := make(chan struct{})
		open = sync.OnceFunc(func() { close(ch) })
		t.Cleanup(func() {
			open()
			awaitContainedDiagnostics(t)
		})
		return ch, open
	}

	t.Run("log handler blocks", func(t *testing.T) {
		var logs bytes.Buffer
		gate, open := gated(t)
		deliverPast(t, &gatedHandler{gate: gate, next: slog.NewTextHandler(&logs, nil)}, refuseMarked)
		open()
		awaitContainedDiagnostics(t)
		if got := logs.String(); strings.Count(got, "rejected forwarded entry") != 1 ||
			!strings.Contains(got, "refused by the test") {
			t.Errorf("log %q, want one line with the error of the check", got)
		}
	})

	t.Run("log handler panics", func(t *testing.T) {
		deliverPast(t, panickingLogHandler{}, refuseMarked)
		awaitContainedDiagnostics(t)
	})

	t.Run("text of a panic value blocks", func(t *testing.T) {
		var logs bytes.Buffer
		gate, open := gated(t)
		deliverPast(t, slog.NewTextHandler(&logs, nil), func(e ForwardedEntry) error {
			if string(e.Command) == "refused" {
				panic(gatedText{gate: gate})
			}
			return nil
		})
		open()
		awaitContainedDiagnostics(t)
		if got := logs.String(); !strings.Contains(got, "the entry check panicked: gated text") {
			t.Errorf("log %q, want a line with the value the check panicked with", got)
		}
	})
}

// Every refused entry is counted, and each sampled line says how many drops it
// stands for.
func TestMemberAdmission_EveryRefusedEntryIsCounted(t *testing.T) {
	awaitContainedDiagnostics(t)
	var logs bytes.Buffer
	installDefaultLogger(t, slog.NewTextHandler(&logs, nil))
	eng, h, _ := identityRig(t, proto.Membership{
		Addresses:  map[uint64]string{1: "10.0.0.1:5000"},
		Observers:  map[uint64]string{observerID: "10.0.0.4:5000"},
		Identities: map[uint64]string{1: "spki:one", observerID: "spki:four"},
	})
	counted := &dropCountRecorder{}
	h.host.metrics = counted
	h.admitEntry = refuseMarked
	deliver := func(cmds ...[]byte) {
		t.Helper()
		if err := h.HandleMessage(proto.MessageBatch{Requests: []proto.Message{{
			Type: proto.Propose, ShardID: 1, From: observerID, To: 1, Entries: commandEntries(cmds...),
		}}}, certCoveringAs("spki:four", "10.0.0.4:5000")); err != nil {
			t.Fatalf("HandleMessage: %v", err)
		}
	}

	deliver([]byte("refused 1"), []byte("refused 2"), []byte("accepted"), []byte("refused 3"))
	h.dropLogStamp.Store(0) // the sampling interval is over
	deliver([]byte("refused 4"))
	awaitContainedDiagnostics(t)

	if got := counted.drops.Load(); got != 4 {
		t.Errorf("counted %d refused entries, want 4", got)
	}
	if len(eng.delivered) != 2 || len(eng.delivered[0].Entries) != 1 || len(eng.delivered[1].Entries) != 0 {
		t.Errorf("delivered %+v, want the accepted entry alone, then a message without an entry", eng.delivered)
	}
	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], "drops_since_last_log=1") ||
		!strings.Contains(lines[1], "drops_since_last_log=3") {
		t.Errorf("log lines %q, want one for the first drop and one for the three after it", lines)
	}
}

// The sender's role is read without a copy of the membership, which would cost
// the receive path one allocation for each map for each message.
func TestMemberAdmission_RoleIsReadWithoutACopy(t *testing.T) {
	_, h, _ := identityRig(t, proto.Membership{
		Addresses:  map[uint64]string{1: "10.0.0.1:5000"},
		Observers:  map[uint64]string{observerID: "10.0.0.4:5000"},
		Identities: map[uint64]string{1: "spki:one", observerID: "spki:four"},
	})
	var role ReplicaRole
	h.admitEntry = func(e ForwardedEntry) error {
		role = e.Role
		return nil
	}
	node := h.engine.GetNode(1)
	msg := proto.Message{
		Type: proto.Propose, ShardID: 1, From: observerID, To: 1, Entries: commandEntries([]byte("command")),
	}
	if n := testing.AllocsPerRun(100, func() { h.admitForwardedEntries(node, &msg, nil) }); n != 0 {
		t.Errorf("%v allocations for a message with no refused entry, want 0", n)
	}
	if role != ReplicaRoleObserver {
		t.Errorf("the check was told the role %q, want %q", role, ReplicaRoleObserver)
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

// startCheckTransports starts two transports over loopback, which know each
// other as replicas 1, the sender, and 2, the receiver, of shard 1. handler
// makes the receiver's handler from the sender's node identity.
func startCheckTransports(
	t *testing.T, leaves []*config.MTLSConfig, handler func(senderIdentity string) transport.MessageHandler,
) (sender, receiver *transport.QUICTransport) {
	t.Helper()
	start := func(leaf *config.MTLSConfig, h transport.MessageHandler) (*transport.QUICTransport, *registry.Registry) {
		t.Helper()
		mtls := transport.MTLSConfig(*leaf)
		reg := registry.NewRegistry()
		tr, err := transport.NewQUICTransport(transport.Config{
			ListenAddress: "127.0.0.1:0",
			DeploymentID:  1,
			MTLSConfig:    &mtls,
			DialTimeout:   memberCheckWait,
		}, h, reg)
		if err != nil {
			t.Fatalf("NewQUICTransport: %v", err)
		}
		t.Cleanup(func() { _ = tr.Stop() })
		if err := tr.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		return tr, reg
	}
	// Nothing is sent to the sender.
	sender, senderPeers := start(leaves[0], &peerRecorder{})
	receiver, receiverPeers := start(leaves[1], handler(sender.LocalNodeIdentity()))
	senderPeers.Register(1, 2, receiver.Addr().String())
	receiverPeers.Register(1, 1, sender.Addr().String())
	return sender, receiver
}

// The certificate a check is given is the verified leaf of the connection the
// message came on; the transport gives a snapshot stream's the same way.
func TestMemberAdmission_CheckSeesTheConnectionsCertificate(t *testing.T) {
	t.Run("transport", func(t *testing.T) {
		rec := &peerRecorder{
			messages:  make(chan *x509.Certificate, 16),
			headers:   make(chan *x509.Certificate, 16),
			snapshots: make(chan *x509.Certificate, 16),
		}
		leaves := testpki.NewCA(t).Leaves(t, 2)
		sender, _ := startCheckTransports(t, leaves, func(string) transport.MessageHandler { return rec })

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

	t.Run("check", func(t *testing.T) {
		leaves := testpki.NewCA(t).Leaves(t, 2)
		asked := make(chan ForwardedEntry, 16)
		sender, receiver := startCheckTransports(t, leaves, func(senderIdentity string) transport.MessageHandler {
			members := proto.Membership{
				Addresses:  map[uint64]string{1: "127.0.0.1:1", 2: "127.0.0.1:2"},
				Identities: map[uint64]string{1: senderIdentity, 2: "spki:two"},
			}
			eng, h, _ := identityRig(t, members)
			eng.node = newEngineNodeWithFullMembership(t, 1, 2, members)
			h.admitEntry = func(e ForwardedEntry) error {
				asked <- e
				return nil
			}
			return h
		})
		sender.Send([]proto.Message{{
			Type: proto.Propose, ShardID: 1, ReplicaID: 1, From: 1, To: 2,
			Entries: commandEntries([]byte("command")),
		}})
		select {
		case e := <-asked:
			leaf, _ := pem.Decode(leaves[0].Cert)
			if e.Peer == nil || !bytes.Equal(e.Peer.Raw, leaf.Bytes) {
				t.Errorf("the check was given the certificate of %q, want the sender's leaf, of %q",
					NodeIdentityFromCertificate(e.Peer), sender.LocalNodeIdentity())
			}
			if e.ReplicaID != 1 {
				t.Errorf("the check was asked about replica %d, want the sender, 1", e.ReplicaID)
			}
		case <-time.After(memberCheckWait):
			t.Errorf("the check was never asked about the proposal sent to %s", receiver.Addr())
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

// A check is told the raft role by the public name of the same role, the one of
// a sender this replica's membership does not mention included.
func TestForwarderRole(t *testing.T) {
	for role, want := range map[raft.Role]ReplicaRole{
		raft.RoleVoter:    ReplicaRoleVoter,
		raft.RoleObserver: ReplicaRoleObserver,
		raft.RoleWitness:  ReplicaRoleWitness,
		raft.RoleUnknown:  ReplicaRoleUnknown,
	} {
		if got := ReplicaRole(role); got != want {
			t.Errorf("raft role %q is told as %q, want %q", role, got, want)
		}
	}
}
