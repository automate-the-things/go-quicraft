// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

const (
	// memberCheckLeader is the voter that leads every shard of these tests: no
	// voter campaigns by timeout, and this one is told to.
	memberCheckLeader uint64 = 1
	// memberCheckWait bounds each wait for something that must happen.
	memberCheckWait = 30 * time.Second
)

// errAdmissionRefused is what a check of these tests refuses with.
var errAdmissionRefused = errors.New("refused by the test's check")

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

// refuseCommands refuses the entries that carry one of cmds.
func refuseCommands(cmds ...[]byte) func(ForwardedEntry) error {
	return func(e ForwardedEntry) error {
		for _, cmd := range cmds {
			if bytes.Equal(e.Command, cmd) {
				return errAdmissionRefused
			}
		}
		return nil
	}
}

// memberCheckCluster is an observerCluster whose hosts carry a check each, with
// voter memberCheckLeader leading and the observer admitted and caught up.
type memberCheckCluster struct {
	*observerCluster
	checks map[uint64]*admissionRecorder // by replica ID
}

// newCheckedCluster starts an memberCheckCluster whose checks all answer with
// decide.
func newCheckedCluster(t *testing.T, compression config.CompressionType, decide func(ForwardedEntry) error) *memberCheckCluster {
	t.Helper()
	checks := make(map[uint64]*admissionRecorder, 4)
	for id := uint64(1); id <= 4; id++ {
		checks[id] = &admissionRecorder{decide: decide}
	}
	c := newMemberCheckCluster(t, compression, func(id uint64) MemberAdmission {
		return MemberAdmission{Entry: checks[id].check}
	})
	c.checks = checks
	return c
}

func newMemberCheckCluster(t *testing.T, compression config.CompressionType, admission func(id uint64) MemberAdmission) *memberCheckCluster {
	t.Helper()
	leaves := testpki.NewCA(t).Leaves(t, 4)
	c := &memberCheckCluster{observerCluster: &observerCluster{t: t, ids: make(map[uint64]string, 4)}}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			n.host.Close()
		}
	})
	for i := range 4 {
		id := uint64(i + 1)
		n := &observerNode{walDir: t.TempDir(), nodeHostDir: t.TempDir(), addr: "127.0.0.1:0", leaf: leaves[i]}
		h, err := NewHost(observerHostConfig(n), WithoutEncryption(), WithMemberAdmission(admission(id)))
		if err != nil {
			t.Fatalf("NewHost[%d]: %v", id, err)
		}
		n.addr, n.host = h.RaftAddress(), h
		c.ids[id] = h.NodeIdentity()
		c.nodes = append(c.nodes, n)
	}

	members := make(map[uint64]string, 3)
	for id := uint64(1); id <= 3; id++ {
		members[id] = c.nodes[id-1].addr
	}
	for id := uint64(1); id <= 3; id++ {
		scfg := testSteadyShardConfig(observerShard, id)
		scfg.EntryCompressionType = compression
		scfg.MemberIdentities = c.voterIdentities()
		if err := c.host(id).StartShard(members, false, kv.NewMemoryCreateFunc(), scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", id, err)
		}
	}
	if !campaignUntilLeader(c.host(memberCheckLeader), observerShard, memberCheckWait) {
		t.Fatalf("voter %d never became the leader", memberCheckLeader)
	}
	c.admitObserver(t.Context(), t)
	c.settle("cluster-ready")
	return c
}

// settle commits a write of the leader and waits until every replica has it in
// its log, so whatever was appended before it is in every log too.
func (c *memberCheckCluster) settle(key string) {
	c.t.Helper()
	c.put(key, "settled")
	c.waitInEveryLog(admissionPut(c.t, key, "settled"))
}

// admissionPut is the command of a write of key.
func admissionPut(t *testing.T, key, value string) []byte {
	t.Helper()
	cmd, err := kv.EncodePut([]byte(key), []byte(value))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	return cmd
}

// log returns the entries replica id has stored.
func (c *memberCheckCluster) log(id uint64) []logdb.Entry {
	c.t.Helper()
	db := c.host(id).logdb
	first, n, err := db.EntryRange(observerShard, id)
	if err != nil {
		c.t.Fatalf("EntryRange[%d]: %v", id, err)
	}
	if n == 0 {
		return nil
	}
	entries, _, err := db.IterateEntries(nil, 0, observerShard, id, first, first+n, math.MaxUint64)
	if err != nil {
		c.t.Fatalf("IterateEntries[%d]: %v", id, err)
	}
	return entries
}

// commandsOf returns which of cmds are in the log of replica id, in log order.
func (c *memberCheckCluster) commandsOf(id uint64, cmds [][]byte) [][]byte {
	c.t.Helper()
	var found [][]byte
	for _, e := range c.log(id) {
		for _, cmd := range cmds {
			if bytes.Equal(e.Cmd, cmd) {
				found = append(found, cmd)
			}
		}
	}
	return found
}

func (c *memberCheckCluster) waitInEveryLog(cmd []byte) {
	c.t.Helper()
	for id := uint64(1); id <= 4; id++ {
		if !waitUntil(memberCheckWait, func() bool { return len(c.commandsOf(id, [][]byte{cmd})) > 0 }) {
			c.t.Fatalf("replica %d never stored %q", id, cmd)
		}
	}
}

// requireLogs requires the log of every replica to hold, of all, exactly want
// and in that order.
func (c *memberCheckCluster) requireLogs(all, want [][]byte) {
	c.t.Helper()
	for id := uint64(1); id <= 4; id++ {
		got := c.commandsOf(id, all)
		if fmt.Sprintf("%q", got) != fmt.Sprintf("%q", want) {
			c.t.Errorf("replica %d stored %q, want %q", id, got, want)
		}
	}
}

// fromObserver sends to replica to, over the observer's own connection, one
// Propose message for each group of entries.
func (c *memberCheckCluster) fromObserver(to uint64, groups ...[]proto.Entry) {
	c.t.Helper()
	h := c.host(observerID)
	_, term, ok, err := h.LeaderIDAndTerm(observerShard)
	if err != nil || !ok {
		c.t.Fatalf("the observer knows no leader: ok %v, err %v", ok, err)
	}
	msgs := make([]proto.Message, 0, len(groups))
	for _, entries := range groups {
		msgs = append(msgs, proto.Message{
			Type:      proto.Propose,
			ShardID:   observerShard,
			ReplicaID: observerID,
			From:      observerID,
			To:        to,
			Term:      term,
			Entries:   entries,
		})
	}
	h.transport.Send(msgs)
}

// commandEntries is one EntryNormal for each command.
func commandEntries(cmds ...[]byte) []proto.Entry {
	entries := make([]proto.Entry, 0, len(cmds))
	for _, cmd := range cmds {
		entries = append(entries, proto.Entry{Type: proto.EntryNormal, Key: nextRequestKey(), Cmd: cmd})
	}
	return entries
}

// requireAsked requires check to have been asked about cmd exactly once, for an
// entry of kind that replica from, with role, sent.
func requireAsked(t *testing.T, r *admissionRecorder, cmd []byte, from uint64, role ReplicaRole, kind EntryKind) {
	t.Helper()
	asked := r.about(cmd)
	if len(asked) != 1 {
		t.Fatalf("the check was asked %d times about %q, want once", len(asked), cmd)
	}
	got := asked[0]
	if got.ShardID != observerShard || got.ReplicaID != from || got.Role != role || got.Kind != kind {
		t.Errorf("asked about shard %d, replica %d, role %q, kind %q; want shard %d, replica %d, role %q, kind %q",
			got.ShardID, got.ReplicaID, got.Role, got.Kind, observerShard, from, role, kind)
	}
}

// A refused entry an observer proposes is appended by no replica, and its
// proposer gets no result.
func TestMemberAdmission_RefusedEntryIsInNoLog(t *testing.T) {
	refused := admissionPut(t, "refused", "1")
	c := newCheckedCluster(t, config.NoCompression, refuseCommands(refused))

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if _, err := c.host(observerID).SyncPropose(ctx, observerShard, refused); err == nil {
		t.Error("the refused proposal returned a result")
	}
	requireAsked(t, c.checks[memberCheckLeader], refused, observerID, ReplicaRoleObserver, EntryKindCommand)

	c.settle("after")
	c.requireLogs([][]byte{refused}, nil)
}

// The entries beside a refused one are appended, in the order they were sent.
func TestMemberAdmission_OtherEntriesOfTheBatchCommit(t *testing.T) {
	var all, refused, want [][]byte
	for i := range 6 {
		cmd := admissionPut(t, fmt.Sprintf("batch-%d", i), "1")
		all = append(all, cmd)
		if i%2 == 1 {
			refused = append(refused, cmd)
		} else {
			want = append(want, cmd)
		}
	}
	c := newCheckedCluster(t, config.NoCompression, refuseCommands(refused...))

	c.fromObserver(memberCheckLeader, commandEntries(all...))
	c.waitInEveryLog(want[len(want)-1])
	c.requireLogs(all, want)
	for _, cmd := range all {
		requireAsked(t, c.checks[memberCheckLeader], cmd, observerID, ReplicaRoleObserver, EntryKindCommand)
	}
}

// promoteObserver is the membership change that makes the observer a voter, as
// an entry and as the command the check is to see.
func (c *memberCheckCluster) promoteObserver() (proto.Entry, []byte) {
	c.t.Helper()
	cc := proto.ConfigChange{
		Type:         proto.AddNode,
		ReplicaID:    observerID,
		Address:      c.host(observerID).RaftAddress(),
		NodeIdentity: c.ids[observerID],
	}
	cmd := make([]byte, cc.Size())
	if _, err := cc.MarshalTo(cmd); err != nil {
		c.t.Fatalf("ConfigChange.MarshalTo: %v", err)
	}
	return proto.Entry{Type: proto.EntryConfigChange, Key: nextRequestKey(), Cmd: cmd}, cmd
}

// A membership change an observer sends reaches the check, and one it refuses
// changes no configuration.
func TestMemberAdmission_ForwardedMembershipChangeReachesTheCheck(t *testing.T) {
	c := newCheckedCluster(t, config.NoCompression, func(e ForwardedEntry) error {
		if e.Kind == EntryKindMembershipChange {
			return errAdmissionRefused
		}
		return nil
	})
	before, err := c.host(memberCheckLeader).ShardMembership(observerShard)
	if err != nil {
		t.Fatalf("ShardMembership: %v", err)
	}

	change, cmd := c.promoteObserver()
	next := admissionPut(t, "after-the-change", "1")
	// The leader takes the two messages in this order, so the change would be
	// in the log before next is.
	c.fromObserver(memberCheckLeader, []proto.Entry{change}, commandEntries(next))
	c.waitInEveryLog(next)

	requireAsked(t, c.checks[memberCheckLeader], cmd, observerID, ReplicaRoleObserver, EntryKindMembershipChange)
	c.requireLogs([][]byte{cmd}, nil)
	after, err := c.host(memberCheckLeader).ShardMembership(observerShard)
	if err != nil {
		t.Fatalf("ShardMembership: %v", err)
	}
	if fmt.Sprint(after) != fmt.Sprint(before) {
		t.Errorf("the configuration is %v after a refused change, want %v", after, before)
	}
}

// The change of TestMemberAdmission_ForwardedMembershipChangeReachesTheCheck
// commits when the check admits it, so the refusal is what kept it out.
func TestMemberAdmission_SameChangeCommitsWhenAdmitted(t *testing.T) {
	c := newCheckedCluster(t, config.NoCompression, nil)

	change, cmd := c.promoteObserver()
	c.fromObserver(memberCheckLeader, []proto.Entry{change})
	if !waitUntil(memberCheckWait, func() bool {
		m, err := c.host(memberCheckLeader).ShardMembership(observerShard)
		if err != nil {
			return false
		}
		_, voter := m.Nodes[observerID]
		return voter
	}) {
		t.Fatal("the admitted change never made the observer a voter")
	}
	requireAsked(t, c.checks[memberCheckLeader], cmd, observerID, ReplicaRoleObserver, EntryKindMembershipChange)
}

// A follower passes a proposal on under its own ID, so its host is the one
// whose check sees who sent it.
func TestMemberAdmission_ProposalPassedOnByAFollowerNamesItsSender(t *testing.T) {
	const follower uint64 = 2
	c := newCheckedCluster(t, config.NoCompression, nil)

	cmd := admissionPut(t, "passed-on", "1")
	c.fromObserver(follower, commandEntries(cmd))
	c.waitInEveryLog(cmd)

	requireAsked(t, c.checks[follower], cmd, observerID, ReplicaRoleObserver, EntryKindCommand)
	requireAsked(t, c.checks[memberCheckLeader], cmd, follower, ReplicaRoleVoter, EntryKindCommand)
}

// A host's own proposals are never asked about, on the leader or on a follower.
func TestMemberAdmission_OwnProposalIsNotAsked(t *testing.T) {
	const follower uint64 = 2
	c := newCheckedCluster(t, config.NoCompression, nil)

	leaderCmd := admissionPut(t, "own-leader", "1")
	followerCmd := admissionPut(t, "own-follower", "1")
	for id, cmd := range map[uint64][]byte{memberCheckLeader: leaderCmd, follower: followerCmd} {
		ctx, cancel := context.WithTimeout(t.Context(), memberCheckWait)
		_, err := c.host(id).SyncPropose(ctx, observerShard, cmd)
		cancel()
		if err != nil {
			t.Fatalf("SyncPropose on replica %d: %v", id, err)
		}
	}

	for id, r := range c.checks {
		if n := len(r.about(leaderCmd)); n != 0 {
			t.Errorf("replica %d's check was asked %d times about the leader's own proposal", id, n)
		}
	}
	if n := len(c.checks[follower].about(followerCmd)); n != 0 {
		t.Errorf("the follower's check was asked %d times about its own proposal", n)
	}
	// The leader's was: the entry reached it from another member.
	requireAsked(t, c.checks[memberCheckLeader], followerCmd, follower, ReplicaRoleVoter, EntryKindCommand)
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

// The check sees the command as it was proposed on a shard that compresses its
// entries, because the leader compresses one only after it accepted it.
func TestMemberAdmission_CommandIsTheOriginalWithEntryCompressionOn(t *testing.T) {
	c := newCheckedCluster(t, config.Snappy, nil)

	cmd := admissionPut(t, "compressible", string(bytes.Repeat([]byte{'z'}, 64*1024)))
	ctx, cancel := context.WithTimeout(t.Context(), memberCheckWait)
	defer cancel()
	res, err := c.host(observerID).SyncPropose(ctx, observerShard, cmd)
	if err != nil {
		t.Fatalf("SyncPropose on the observer: %v", err)
	}
	if n := len(c.checks[memberCheckLeader].about(cmd)); n == 0 {
		t.Error("the check never saw the command as it was proposed")
	}
	if other := c.checks[memberCheckLeader].matching(func(e ForwardedEntry) bool {
		return !bytes.Equal(e.Command, cmd)
	}); len(other) != 0 {
		t.Errorf("the check was asked about %d other commands", len(other))
	}

	// The log holds it compressed, so the check did not see what is stored.
	compressed := false
	for _, e := range c.log(memberCheckLeader) {
		if e.Type&proto.EntryCompressFlag != 0 && len(e.Cmd) < len(cmd) {
			compressed = true
		}
	}
	if !compressed {
		t.Errorf("the leader stored no compressed entry (result %+v): the test proves nothing", res)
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
	t.Run("message", func(t *testing.T) {
		c := newCheckedCluster(t, config.NoCompression, nil)
		cmd := admissionPut(t, "who-sent-it", "1")
		c.fromObserver(memberCheckLeader, commandEntries(cmd))
		c.waitInEveryLog(cmd)

		requireAsked(t, c.checks[memberCheckLeader], cmd, observerID, ReplicaRoleObserver, EntryKindCommand)
		peer := c.checks[memberCheckLeader].about(cmd)[0].Peer
		if got := NodeIdentityFromCertificate(peer); got != c.ids[observerID] {
			t.Errorf("the check was given the certificate of %q, want the observer's %q", got, c.ids[observerID])
		}
	})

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

	t.Run("cluster", func(t *testing.T) {
		c := newMemberCheckCluster(t, config.NoCompression, func(uint64) MemberAdmission { return MemberAdmission{} })
		cmd := admissionPut(t, "unchecked", "1")
		ctx, cancel := context.WithTimeout(t.Context(), memberCheckWait)
		defer cancel()
		if _, err := c.host(observerID).SyncPropose(ctx, observerShard, cmd); err != nil {
			t.Fatalf("SyncPropose on the observer: %v", err)
		}
		c.waitInEveryLog(cmd)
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
		Addresses: map[uint64]string{1: "a"},
		Observers: map[uint64]string{2: "b"},
		Witnesses: map[uint64]string{3: "c"},
	}
	for id, want := range map[uint64]ReplicaRole{
		1: ReplicaRoleVoter, 2: ReplicaRoleObserver, 3: ReplicaRoleWitness, 4: ReplicaRoleUnknown,
	} {
		if got := forwarderRole(ms, id); got != want {
			t.Errorf("replica %d has role %q, want %q", id, got, want)
		}
	}
}
