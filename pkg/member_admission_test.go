// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/supervise"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// memberCheckLeader is the voter that leads every shard of these tests: no voter
// campaigns by timeout, and this one is told to.
const memberCheckLeader uint64 = 1

// errAdmissionRefused is what a check of these tests refuses with.
var errAdmissionRefused = errors.New("refused by the test's check")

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
	checks  map[uint64]*admissionRecorder // by replica ID
	claims  map[uint64]*claimRecorder     // by replica ID
	refused checkRefusals                 // of all hosts
}

// checkRefusals counts what the checks refused: entries, and claims.
type checkRefusals struct {
	refusalCounter
	claims atomic.Int64
}

func (c *checkRefusals) IncUnauthorizedMessageDropped(shardID, from uint64, reason string) {
	if reason == dropRefusedLeader {
		c.claims.Add(1)
	}
	c.refusalCounter.IncUnauthorizedMessageDropped(shardID, from, reason)
}

// newCheckedCluster starts a memberCheckCluster whose checks all answer with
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
	for i := range 4 {
		id := uint64(i + 1)
		n := &observerNode{walDir: t.TempDir(), nodeHostDir: t.TempDir(), addr: "127.0.0.1:0", leaf: leaves[i]}
		cfg := observerHostConfig(n)
		// The cleanups close the leader last, when there is no voter left to
		// hand off to: without this it waits out the default of 30 s.
		cfg.ShutdownTimeout = 500 * time.Millisecond
		h, err := NewHost(cfg, WithoutEncryption(), WithMemberAdmission(admission(id)), WithMetrics(&c.refused))
		if err != nil {
			t.Fatalf("NewHost[%d]: %v", id, err)
		}
		// Registered after the TempDir calls above, so it runs before the
		// directories are removed.
		t.Cleanup(func() { h.Close() })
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

// requireApplied requires the leader's state machine to hold value under key,
// or, when applied is false, to hold nothing there.
func (c *memberCheckCluster) requireApplied(key, value string, applied bool) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(c.t.Context(), memberCheckWait)
	defer cancel()
	got, err := c.host(memberCheckLeader).StaleRead(ctx, observerShard, []byte(key))
	if !applied {
		var notFound *kv.KeyNotFoundError
		if !errors.As(err, &notFound) {
			c.t.Errorf("the leader has %q = %#v, %v; want no such key", key, got, err)
		}
		return
	}
	if b, ok := got.([]byte); err != nil || !ok || string(b) != value {
		c.t.Errorf("the leader has %q = %#v, %v; want %q", key, got, err, value)
	}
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
	// This write commits behind the batch, so the leader has committed and
	// applied the accepted entries when it returns.
	c.settle("after")
	c.requireLogs(all, want)
	for i := range all {
		c.requireApplied(fmt.Sprintf("batch-%d", i), "1", i%2 == 0)
	}
	for _, cmd := range all {
		requireAsked(t, c.checks[memberCheckLeader], cmd, observerID, ReplicaRoleObserver, EntryKindCommand)
	}
}

// On a real connection, a check that does not end normally costs the shard one
// entry: those beside it commit, and so does a later message of the sender.
func TestMemberAdmission_AbnormalEndLosesNoOtherEntry(t *testing.T) {
	for name, end := range abnormalEndings {
		t.Run(name, func(t *testing.T) {
			first := admissionPut(t, "abnormal-first", "1")
			ending := admissionPut(t, "abnormal-end", "1")
			last := admissionPut(t, "abnormal-last", "1")
			later := admissionPut(t, "abnormal-later", "1")
			c := newCheckedCluster(t, config.NoCompression, func(e ForwardedEntry) error {
				if bytes.Equal(e.Command, ending) {
					return end()
				}
				return nil
			})

			c.fromObserver(memberCheckLeader, commandEntries(first, ending, last))
			c.waitInEveryLog(last)
			c.fromObserver(memberCheckLeader, commandEntries(later))
			c.waitInEveryLog(later)
			c.settle("after")
			c.requireLogs([][]byte{first, ending, last, later}, [][]byte{first, last, later})
			requireAsked(t, c.checks[memberCheckLeader], ending, observerID, ReplicaRoleObserver, EntryKindCommand)
			if n := c.refused.refused.Load(); n != 1 {
				t.Errorf("%d refusals counted, want 1", n)
			}
		})
	}
}

// waitingError is an error whose text is not there before release closes.
type waitingError struct{ release <-chan struct{} }

func (e waitingError) Error() string {
	<-e.release
	return "the text that waited"
}

// refusalLog makes the default logger keep its records until the test ends.
func refusalLog(t *testing.T) <-chan slog.Record {
	t.Helper()
	records := make(chan slog.Record, 4*supervise.DiagnosticQueueCapacity)
	installDefaultLogger(t, recordingLogHandler{records: records})
	return records
}

// loggedError waits for the record whose message starts with prefix and returns
// the text of its error attribute.
func loggedError(t *testing.T, records <-chan slog.Record, prefix string) string {
	t.Helper()
	deadline := time.After(memberCheckWait)
	for {
		select {
		case r := <-records:
			if !strings.HasPrefix(r.Message, prefix) {
				continue
			}
			var text string
			r.Attrs(func(a slog.Attr) bool {
				if a.Key == "error" {
					text = a.Value.String()
				}
				return true
			})
			return text
		case <-deadline:
			t.Fatalf("no record %q", prefix)
		}
	}
}

// The text of a refusal is for the log. An error that does not give it yet holds
// neither the entries beside the refused one nor the goroutine that receives,
// and the line names it once it is there.
func TestMemberAdmission_ErrorThatWaitsHoldsNoEntry(t *testing.T) {
	records := refusalLog(t)
	release := make(chan struct{})
	deliver, metrics := admissionRig(t, func(e ForwardedEntry) error {
		if string(e.Command) == "refused" {
			return waitingError{release: release}
		}
		return nil
	})

	delivered := make(chan []proto.Message, 1)
	go func() {
		delivered <- deliver(commandEntries([]byte("first"), []byte("refused"), []byte("last")))
	}()
	select {
	case got := <-delivered:
		if len(got) != 1 || len(got[0].Entries) != 2 ||
			string(got[0].Entries[0].Cmd) != "first" || string(got[0].Entries[1].Cmd) != "last" {
			t.Errorf("delivered %+v, want one message with the first and the last entry", got)
		}
		if reason := metrics.lastReason(); reason != "refused_entry" {
			t.Errorf("drop reason %q, want refused_entry", reason)
		}
		close(release)
	case <-time.After(5 * time.Second):
		t.Error("the accepted entries waited for the text of the refusal")
		close(release)
		<-delivered
	}
	if text := loggedError(t, records, "rejected forwarded entry"); text != "the text that waited" {
		t.Errorf("the line names %q, want the text of the check's error", text)
	}
}

// However many entries a check ends its goroutine for, each is counted and the
// log gets the sampled line alone: the queue the library's other diagnostics
// wait in does not fill.
func TestMemberAdmission_GoexitAddsNoDiagnostic(t *testing.T) {
	eng, h, _ := identityRig(t, proto.Membership{
		Addresses:  map[uint64]string{1: "10.0.0.1:5000"},
		Observers:  map[uint64]string{observerID: "10.0.0.4:5000"},
		Identities: map[uint64]string{1: "spki:one", observerID: "spki:four"},
	})
	counter := &refusalCounter{}
	h.host.metrics = counter
	h.admitEntry = func(e ForwardedEntry) error {
		if string(e.Command) == "end" {
			runtime.Goexit()
		}
		return nil
	}
	records := refusalLog(t)
	dropped := supervise.DiagnosticsDropped()

	const ending = 2 * supervise.DiagnosticQueueCapacity
	cmds := make([][]byte, ending, ending+1)
	for i := range cmds {
		cmds[i] = []byte("end")
	}
	if err := h.HandleMessage(proto.MessageBatch{Requests: []proto.Message{{
		Type: proto.Propose, ShardID: 1, From: observerID, To: 1,
		Entries: commandEntries(append(cmds, []byte("last"))...),
	}}}, certCoveringAs("spki:four", "10.0.0.4:5000")); err != nil {
		t.Fatalf("HandleMessage: %v", err)
	}
	if len(eng.delivered) != 1 || len(eng.delivered[0].Entries) != 1 {
		t.Errorf("delivered %+v, want one message with the last entry", eng.delivered)
	}
	if n := counter.refused.Load(); n != ending {
		t.Errorf("%d refusals counted, want %d", n, ending)
	}

	// The queue is served in order, so this runs behind what was added to it.
	flushed := make(chan struct{})
	supervise.LogContained(func() { close(flushed) })
	select {
	case <-flushed:
	case <-time.After(5 * time.Second):
		t.Error("the queue of diagnostics took no record")
	}
	if n := supervise.DiagnosticsDropped() - dropped; n != 0 {
		t.Errorf("%d diagnostics were dropped, want none", n)
	}
	lines, others := 0, 0
	for len(records) > 0 {
		switch r := <-records; {
		case strings.HasPrefix(r.Message, "rejected forwarded entry"):
			lines++
		case strings.HasPrefix(r.Message, "user code ended a resilient run"):
			others++
		}
	}
	if lines != 1 || others != 0 {
		t.Errorf("%d sampled lines and %d other diagnostics, want 1 and none", lines, others)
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

// A refused membership change between two commands of one proposal is taken out
// alone: both commands are appended in their order, and the configuration stays.
func TestMemberAdmission_RefusedChangeBesideAcceptedCommands(t *testing.T) {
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

	change, changeCmd := c.promoteObserver()
	first := admissionPut(t, "before-the-change", "1")
	last := admissionPut(t, "after-the-change", "1")
	entries := commandEntries(first, last)
	c.fromObserver(memberCheckLeader, []proto.Entry{entries[0], change, entries[1]})
	c.waitInEveryLog(last)
	// The leader has applied everything before this write when it returns.
	c.settle("applied")

	c.requireLogs([][]byte{first, changeCmd, last}, [][]byte{first, last})
	requireAsked(t, c.checks[memberCheckLeader], first, observerID, ReplicaRoleObserver, EntryKindCommand)
	requireAsked(t, c.checks[memberCheckLeader], changeCmd, observerID, ReplicaRoleObserver, EntryKindMembershipChange)
	requireAsked(t, c.checks[memberCheckLeader], last, observerID, ReplicaRoleObserver, EntryKindCommand)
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

// A follower does not pass on an entry its own check refused: the leader, whose
// check admits everything, never hears of it.
func TestMemberAdmission_RefusedByAFollowerIsNotPassedOn(t *testing.T) {
	const follower uint64 = 2
	refused := admissionPut(t, "refused-by-the-follower", "1")
	accepted := admissionPut(t, "accepted-by-the-follower", "1")

	checks := make(map[uint64]*admissionRecorder, 4)
	for id := uint64(1); id <= 4; id++ {
		checks[id] = &admissionRecorder{}
	}
	checks[follower].decide = refuseCommands(refused)
	c := newMemberCheckCluster(t, config.NoCompression, func(id uint64) MemberAdmission {
		return MemberAdmission{Entry: checks[id].check}
	})

	// The follower takes the two messages in this order, so a refused entry it
	// passed on would be in the log before the accepted one is.
	c.fromObserver(follower, commandEntries(refused), commandEntries(accepted))
	c.waitInEveryLog(accepted)

	c.requireLogs([][]byte{refused, accepted}, [][]byte{accepted})
	requireAsked(t, checks[follower], refused, observerID, ReplicaRoleObserver, EntryKindCommand)
	requireAsked(t, checks[follower], accepted, observerID, ReplicaRoleObserver, EntryKindCommand)
	requireAsked(t, checks[memberCheckLeader], accepted, follower, ReplicaRoleVoter, EntryKindCommand)
	if n := len(checks[memberCheckLeader].about(refused)); n != 0 {
		t.Errorf("the leader's check was asked %d times about the entry the follower refused", n)
	}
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

// The check of a host gets the verified certificate of the member that sent the
// entry.
func TestMemberAdmission_HostCheckSeesTheSendersCertificate(t *testing.T) {
	c := newCheckedCluster(t, config.NoCompression, nil)
	cmd := admissionPut(t, "who-sent-it", "1")
	c.fromObserver(memberCheckLeader, commandEntries(cmd))
	c.waitInEveryLog(cmd)

	requireAsked(t, c.checks[memberCheckLeader], cmd, observerID, ReplicaRoleObserver, EntryKindCommand)
	peer := c.checks[memberCheckLeader].about(cmd)[0].Peer
	if got := NodeIdentityFromCertificate(peer); got != c.ids[observerID] {
		t.Errorf("the check was given the certificate of %q, want the observer's %q", got, c.ids[observerID])
	}
}

// A MemberAdmission with no check set is the same as no option: what an observer
// proposes commits on every member.
func TestMemberAdmission_EmptyAdmissionChangesNothing(t *testing.T) {
	c := newMemberCheckCluster(t, config.NoCompression, func(uint64) MemberAdmission { return MemberAdmission{} })
	cmd := admissionPut(t, "unchecked", "1")
	ctx, cancel := context.WithTimeout(t.Context(), memberCheckWait)
	defer cancel()
	if _, err := c.host(observerID).SyncPropose(ctx, observerShard, cmd); err != nil {
		t.Fatalf("SyncPropose on the observer: %v", err)
	}
	c.waitInEveryLog(cmd)
}

// claimRecorder is a Leader check that keeps what it was asked.
type claimRecorder struct {
	// decide answers the check; nil admits every claim.
	decide func(LeadershipClaim) error

	mu    sync.Mutex
	asked []LeadershipClaim
}

func (r *claimRecorder) check(c LeadershipClaim) error {
	r.mu.Lock()
	r.asked = append(r.asked, c)
	r.mu.Unlock()
	if r.decide == nil {
		return nil
	}
	return r.decide(c)
}

// of returns the claims of replica from.
func (r *claimRecorder) of(from uint64) []LeadershipClaim {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []LeadershipClaim
	for _, c := range r.asked {
		if c.ReplicaID == from {
			out = append(out, c)
		}
	}
	return out
}

// refuseObserver refuses every claim of the observer.
func refuseObserver(c LeadershipClaim) error {
	if c.ReplicaID == observerID {
		return errAdmissionRefused
	}
	return nil
}

// newClaimCheckedCluster starts a memberCheckCluster whose hosts all answer
// claims with decide.
func newClaimCheckedCluster(t *testing.T, decide func(LeadershipClaim) error) *memberCheckCluster {
	t.Helper()
	claims := make(map[uint64]*claimRecorder, 4)
	for id := uint64(1); id <= 4; id++ {
		claims[id] = &claimRecorder{decide: decide}
	}
	c := newMemberCheckCluster(t, config.NoCompression, func(id uint64) MemberAdmission {
		return MemberAdmission{Leader: claims[id].check}
	})
	c.claims = claims
	return c
}

// leadership returns the leader and the term replica id knows.
func (c *memberCheckCluster) leadership(id uint64) (leader, term uint64) {
	c.t.Helper()
	leader, term, _, err := c.host(id).LeaderIDAndTerm(observerShard)
	if err != nil {
		c.t.Fatalf("LeaderIDAndTerm[%d]: %v", id, err)
	}
	return leader, term
}

// requireRefused sends to each replica of to, over the observer's own
// connection, the messages build returns for the shard's term. It requires every
// one to be refused by the Leader check, every replica to follow the same leader
// in the same term as before, and the shard to commit.
func (c *memberCheckCluster) requireRefused(to []uint64, build func(term uint64) []proto.Message) {
	c.t.Helper()
	_, term := c.leadership(memberCheckLeader)
	var msgs []proto.Message
	for _, id := range to {
		for _, msg := range build(term) {
			msg.ShardID, msg.ReplicaID, msg.From, msg.To = observerShard, observerID, observerID, id
			msgs = append(msgs, msg)
		}
	}
	before := c.refused.claims.Load()
	c.host(observerID).transport.Send(msgs)

	moved := func() bool {
		for id := uint64(1); id <= 4; id++ {
			if leader, now := c.leadership(id); leader != memberCheckLeader || now != term {
				return true
			}
		}
		return false
	}
	refused := func() int64 { return c.refused.claims.Load() - before }
	want := int64(len(msgs))
	waitUntil(memberCheckWait, func() bool { return refused() >= want || moved() })
	if moved() {
		c.t.Fatalf("a refused member moved the shard from leader %d at term %d, with %d of %d messages refused",
			memberCheckLeader, term, refused(), want)
	}
	c.settle(fmt.Sprintf("after-claims-%d", before))
	if moved() {
		c.t.Errorf("a refused member moved the shard from leader %d at term %d", memberCheckLeader, term)
	}
	if got := refused(); got != want {
		c.t.Errorf("%d messages refused, want %d", got, want)
	}
}

// voters are the replicas that vote in a memberCheckCluster.
var voters = []uint64{1, 2, 3}

// candidateMessages are what a candidate sends for an election above term. The
// hint is that of a leadership transfer, which a replica answers although it
// hears from its leader, and the log is newer than every other one.
func candidateMessages(term uint64) []proto.Message {
	const newer = 1 << 40
	return []proto.Message{
		{Type: proto.RequestPreVote, Term: term + 1, LogIndex: newer, LogTerm: term},
		{Type: proto.RequestVote, Term: term + 1, LogIndex: newer, LogTerm: term, Hint: observerID},
	}
}

// A refused candidate gets the vote of no replica, on disk or in memory.
func TestMemberAdmission_RefusedCandidateGetsNoVote(t *testing.T) {
	c := newClaimCheckedCluster(t, refuseObserver)
	c.requireRefused(voters, candidateMessages)
	for _, id := range voters {
		state, _, err := c.host(id).logdb.ReadState(observerShard, id)
		if err != nil {
			t.Fatalf("ReadState[%d]: %v", id, err)
		}
		if state.Vote == observerID {
			t.Errorf("replica %d voted for the refused member in term %d", id, state.Term)
		}
	}
}

// A refused candidate raises no term, however far above it asks.
func TestMemberAdmission_RefusedCandidateChangesNoTerm(t *testing.T) {
	c := newClaimCheckedCluster(t, refuseObserver)
	for _, above := range []uint64{0, 1, 1000} {
		c.requireRefused(voters, func(term uint64) []proto.Message { return candidateMessages(term + above) })
	}
}

// A refused member is followed by no replica, and what it replicates is in no
// log.
func TestMemberAdmission_RefusedLeaderIsNotFollowed(t *testing.T) {
	c := newClaimCheckedCluster(t, refuseObserver)
	log := c.log(memberCheckLeader)
	last := log[len(log)-1]
	forged := admissionPut(t, "forged", "1")
	c.requireRefused(voters, func(term uint64) []proto.Message {
		var msgs []proto.Message
		for _, claimed := range []uint64{term, term + 1} {
			msgs = append(msgs,
				proto.Message{Type: proto.Heartbeat, Term: claimed},
				proto.Message{
					Type: proto.Replicate, Term: claimed, LogIndex: last.Index, LogTerm: last.Term,
					Entries: []proto.Entry{{Type: proto.EntryNormal, Term: claimed, Index: last.Index + 1, Cmd: forged}},
				},
				proto.Message{Type: proto.TimeoutNow, Term: claimed},
				proto.Message{Type: proto.InstallSnapshot, Term: claimed},
			)
		}
		return msgs
	})
	c.requireLogs([][]byte{forged}, nil)
}

// A refused member's snapshot is refused by its header and by its chunks, and
// neither the disk nor Raft has anything of it.
func TestMemberAdmission_RefusedSnapshotStoresNothing(t *testing.T) {
	eng, host, handler := newRoutingHandlerFixture(t)
	const shardID, localID, senderID, index = uint64(43), uint64(1), uint64(2), uint64(900)
	authorizeSnapshotPath(t, eng, host, shardID, localID, senderID)
	dropped := &snapshotDropRecorder{}
	host.metrics = dropped
	node := eng.GetNode(shardID)
	check := &claimRecorder{decide: func(LeadershipClaim) error { return errAdmissionRefused }}
	handler.admitLeader = check.check

	results := map[string]error{
		"header": handler.AuthorizeSnapshot(shardID, localID, senderID, index, authorizeAllSenders),
		"chunks": handler.HandleSnapshot(verdictTestChunks(shardID, localID, senderID, index), authorizeAllSenders),
	}
	for name, err := range results {
		var unauthorized *UnauthorizedMessageError
		if !errors.As(err, &unauthorized) {
			t.Errorf("%s: %v, want an UnauthorizedMessageError", name, err)
		}
	}
	asked := check.of(senderID)
	if len(asked) != 2 {
		t.Fatalf("the check was asked %d times, want once for the header and once for the chunks", len(asked))
	}
	for _, got := range asked {
		if got.ShardID != shardID || got.Role != ReplicaRoleVoter {
			t.Errorf("asked about shard %d, role %q; want shard %d, role %q", got.ShardID, got.Role, shardID, ReplicaRoleVoter)
		}
	}
	if len(dropped.shards) != 2 {
		t.Errorf("%d snapshot drops counted, want 2", len(dropped.shards))
	}
	if _, err := os.Stat(node.SnapshotSaveDir(index)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Stat of the snapshot's directory: %v, want none", err)
	}
	if _, err := host.logdb.GetSnapshot(shardID, localID); !errors.Is(err, logdb.ErrNoSnapshot) {
		t.Errorf("GetSnapshot: %v, want none", err)
	}
	if term, committed := node.Peer().Term(), node.CommittedIndex(); term != 0 || committed != 0 {
		t.Errorf("the replica is at term %d, commit index %d; want 0 and 0", term, committed)
	}
}

// A member that was promoted leads once the check admits it, and not before: a
// transfer to it while it is refused leaves the leader in place.
func TestMemberAdmission_PromotedAndAdmittedMemberLeads(t *testing.T) {
	var admitted atomic.Bool
	c := newClaimCheckedCluster(t, func(claim LeadershipClaim) error {
		if admitted.Load() {
			return nil
		}
		return refuseObserver(claim)
	})
	leader := c.host(memberCheckLeader)
	ctx, cancel := context.WithTimeout(t.Context(), memberCheckWait)
	defer cancel()
	if err := leader.SyncRequestAddNodeWithIdentity(ctx, observerShard, observerID,
		c.host(observerID).RaftAddress(), c.ids[observerID], 0); err != nil {
		t.Fatalf("promoting the observer: %v", err)
	}
	c.settle("promoted")

	_, term := c.leadership(memberCheckLeader)
	// Not by a transfer: the leader takes no write until one ends, which with the
	// election timeout of these voters is longer than the test.
	member := c.host(observerID)
	node := member.engine.GetNode(observerShard)
	requestCampaign(member, node, node.Peer().Term())
	if !waitUntil(memberCheckWait, func() bool { return c.refused.claims.Load() > 0 }) {
		t.Fatal("no claim of the promoted member was refused")
	}
	c.put("while-refused", "1")
	for _, id := range voters {
		if gotLeader, gotTerm := c.leadership(id); gotLeader != memberCheckLeader || gotTerm != term {
			t.Errorf("replica %d follows %d at term %d while the member is refused, want %d at term %d",
				id, gotLeader, gotTerm, memberCheckLeader, term)
		}
	}

	admitted.Store(true)
	// The member is at a term of its own and has not taken the write above, so no
	// voter votes for it yet. Once it is admitted its term reaches the leader,
	// which leads again above it; no replica here campaigns by timeout. Nor does
	// a voter stop following by timeout, and while it follows it drops a
	// candidate more than one term above it. So a voter below the member's term
	// campaigns too, which ends that.
	if !waitUntil(memberCheckWait, func() bool {
		for _, id := range voters {
			voter := c.host(id).engine.GetNode(observerShard)
			if at := voter.Peer().Term(); at < node.Peer().Term() {
				requestCampaign(c.host(id), voter, at)
			}
		}
		campaignUntilLeader(leader, observerShard, time.Second)
		got, _ := c.leadership(observerID)
		return got == memberCheckLeader
	}) {
		t.Fatal("the admitted member never followed the leader again")
	}
	c.settle("admitted")
	if !campaignUntilLeader(c.host(observerID), observerShard, memberCheckWait) {
		t.Fatal("the admitted member never became the leader")
	}
	for _, id := range voters {
		if !waitUntil(memberCheckWait, func() bool { got, _ := c.leadership(id); return got == observerID }) {
			t.Errorf("replica %d never followed the admitted member", id)
		}
		// A claim within memberViewMaxAge of the promotion can still name the
		// role before it; the new leader goes on sending, so a later one follows.
		waitUntil(memberCheckWait, func() bool {
			asked := c.claims[id].of(observerID)
			return len(asked) > 0 && asked[len(asked)-1].Role == ReplicaRoleVoter
		})
		asked := c.claims[id].of(observerID)
		if len(asked) == 0 {
			t.Errorf("replica %d did not ask about the promoted member", id)
			continue
		}
		got := asked[len(asked)-1]
		if got.ShardID != observerShard || got.Role != ReplicaRoleVoter || got.Peer == nil {
			t.Errorf("replica %d asked about shard %d, role %q, certificate %v; want shard %d, role %q and a certificate",
				id, got.ShardID, got.Role, got.Peer != nil, observerShard, ReplicaRoleVoter)
		}
	}
}

// A refused member's Quiesce raises no term and takes no leader away.
func TestMemberAdmission_RefusedQuiesceChangesNoTermAndNoLeader(t *testing.T) {
	c := newClaimCheckedCluster(t, refuseObserver)
	c.requireRefused(voters, func(term uint64) []proto.Message {
		return []proto.Message{{Type: proto.Quiesce, Term: term}, {Type: proto.Quiesce, Term: term + 1}}
	})
}

// A refused member's answer to a read raises no term and takes no leader away.
func TestMemberAdmission_RefusedReadIndexAnswerChangesNothing(t *testing.T) {
	c := newClaimCheckedCluster(t, refuseObserver)
	c.requireRefused(voters, func(term uint64) []proto.Message {
		return []proto.Message{
			{Type: proto.ReadIndexResp, Term: term, LogIndex: 1, Hint: 1},
			{Type: proto.ReadIndexResp, Term: term + 1, LogIndex: 1, Hint: 1},
			{Type: proto.ReadIndexResp, Term: term + 1, Hint: 1, Reject: true},
		}
	})
}

// answerTypes are what a follower sends to a leader.
var answerTypes = []uint64{
	proto.Propose, proto.ReplicateResp, proto.RequestVoteResp, proto.HeartbeatResp, proto.ReadIndex,
	proto.RequestPreVoteResp, proto.RateLimit, proto.LeaderExec,
}

// Raft takes a higher term from a message of any type. A refused member's answer
// with one leaves the leader leading, whatever the type.
func TestMemberAdmission_HigherTermInAnAnswerDoesNotDeposeTheLeader(t *testing.T) {
	c := newClaimCheckedCluster(t, refuseObserver)
	c.requireRefused([]uint64{memberCheckLeader}, func(term uint64) []proto.Message {
		msgs := make([]proto.Message, 0, len(answerTypes))
		for _, msgType := range answerTypes {
			msgs = append(msgs, proto.Message{Type: msgType, Term: term + 1, Reject: true})
		}
		return msgs
	})
}

// claimRig is a handler for replica 1 of shard 1, at claimRigTerm, whose Leader
// check is check. The returned function gives it msg as the observer sends it
// and returns how many messages the replica got.
func claimRig(t *testing.T, check func(LeadershipClaim) error) (*recordingDeliverer, *hostMessageHandler, *dropReasonMetrics, func(msg proto.Message) int) {
	t.Helper()
	const addr = "10.0.0.4:5000"
	eng, h, metrics := identityRig(t, proto.Membership{
		Addresses:  map[uint64]string{1: "10.0.0.1:5000", 2: "10.0.0.2:5000"},
		Observers:  map[uint64]string{observerID: addr},
		Identities: map[uint64]string{1: "spki:one", 2: "spki:two", observerID: "spki:four"},
	})
	if err := eng.node.Peer().Handle(proto.Message{Type: proto.Heartbeat, ShardID: 1, From: 2, To: 1, Term: claimRigTerm}); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if term := eng.node.Peer().Term(); term != claimRigTerm {
		t.Fatalf("the replica is at term %d, want %d", term, claimRigTerm)
	}
	h.admitLeader = check
	return eng, h, metrics, func(msg proto.Message) int {
		t.Helper()
		msg.ShardID, msg.From, msg.To = 1, observerID, 1
		before := len(eng.delivered)
		if err := h.HandleMessage(proto.MessageBatch{Requests: []proto.Message{msg}}, certCoveringAs("spki:four", addr)); err != nil {
			t.Fatalf("HandleMessage: %v", err)
		}
		return len(eng.delivered) - before
	}
}

const claimRigTerm uint64 = 5

// What a follower sends is asked about when its term is above the replica's and
// at no other time. What only a candidate or a leader sends is always asked
// about.
func TestMemberAdmission_AnswersAtTheCurrentTermAreNotAsked(t *testing.T) {
	check := &claimRecorder{}
	_, _, _, send := claimRig(t, check.check)
	requireAskedFor := func(msg proto.Message, want bool) {
		t.Helper()
		before := len(check.of(observerID))
		send(msg)
		if got := len(check.of(observerID)) - before; (got == 1) != want || got > 1 {
			t.Errorf("%s at term %d, hint %d: asked %d times, want asked %v",
				proto.MessageTypeName(msg.Type), msg.Term, msg.Hint, got, want)
		}
	}
	for _, msgType := range answerTypes {
		requireAskedFor(proto.Message{Type: msgType, Term: claimRigTerm - 1}, false)
		requireAskedFor(proto.Message{Type: msgType, Term: claimRigTerm}, false)
		requireAskedFor(proto.Message{Type: msgType, Term: claimRigTerm + 1}, true)
	}
	for _, msgType := range []uint64{
		proto.RequestPreVote, proto.RequestVote, proto.Replicate, proto.Heartbeat, proto.InstallSnapshot,
		proto.TimeoutNow, proto.Quiesce, proto.ReadIndexResp, proto.LeaderExecResp,
	} {
		for _, term := range []uint64{claimRigTerm - 1, claimRigTerm, claimRigTerm + 1} {
			requireAskedFor(proto.Message{Type: msgType, Term: term}, true)
		}
	}
	// The report a leader alone sends: its log memory is full.
	requireAskedFor(proto.Message{Type: proto.RateLimit, Term: claimRigTerm, Hint: math.MaxUint64}, true)
}

// Every message type is in the table of classes. A type that is not would be
// asked about at any term.
func TestMemberAdmission_EveryMessageTypeHasAClass(t *testing.T) {
	known := uint64(0)
	for msgType := uint64(0); msgType < 1024; msgType++ {
		if strings.HasPrefix(proto.MessageTypeName(msgType), "Unknown(") {
			if leadershipClassOf(msgType) != 0 {
				t.Errorf("message type %d has a class and no name", msgType)
			}
			continue
		}
		known++
		if leadershipClassOf(msgType) == 0 {
			t.Errorf("%s has no class in leadershipClasses", proto.MessageTypeName(msgType))
		}
	}
	if known < 30 {
		t.Errorf("only %d message types have a name", known)
	}
}

// A Leader check that does not end normally refuses the message and no other.
func TestMemberAdmission_AbnormalEndRefusesOneClaim(t *testing.T) {
	for name, end := range abnormalEndings {
		t.Run(name, func(t *testing.T) {
			ending := true
			_, _, metrics, send := claimRig(t, func(LeadershipClaim) error {
				if ending {
					return end()
				}
				return nil
			})
			heartbeat := proto.Message{Type: proto.Heartbeat, Term: claimRigTerm + 1}
			if got := send(heartbeat); got != 0 {
				t.Errorf("%d messages delivered, want none", got)
			}
			if reason := metrics.lastReason(); reason != "refused_leader" {
				t.Errorf("drop reason %q, want refused_leader", reason)
			}
			ending = false
			if got := send(heartbeat); got != 1 {
				t.Errorf("%d messages delivered after the check admitted one, want 1", got)
			}
		})
	}
}

// The Leader check is not asked about a sender the configuration does not bind
// to the connection, and a refused message teaches the host no address.
func TestMemberAdmission_ClaimIsAskedAfterTheSenderBinding(t *testing.T) {
	check := &claimRecorder{decide: func(LeadershipClaim) error { return errAdmissionRefused }}
	eng, h, metrics, send := claimRig(t, check.check)
	forged := proto.Message{Type: proto.RequestVote, ShardID: 1, From: 2, To: 1, Term: claimRigTerm + 1}
	if err := h.HandleMessage(proto.MessageBatch{Requests: []proto.Message{forged}},
		certCoveringAs("spki:four", "10.0.0.4:5000")); err != nil {
		t.Fatalf("HandleMessage: %v", err)
	}
	if reason := metrics.lastReason(); reason != dropIdentityMismatch {
		t.Errorf("drop reason %q, want %s", reason, dropIdentityMismatch)
	}
	if asked := check.of(2); len(asked) != 0 {
		t.Errorf("the check was asked %d times about a forged sender", len(asked))
	}
	if send(proto.Message{Type: proto.Heartbeat, Term: claimRigTerm}) != 0 || len(eng.delivered) != 0 {
		t.Errorf("delivered %+v, want nothing", eng.delivered)
	}
	if addr := h.registeredAddress(1, observerID); addr != "" {
		t.Errorf("a refused message registered the address %q", addr)
	}
}

// Heartbeats pass through the Leader check, so the sender's role is looked up
// without a copy of the membership for each message.
func TestMemberAdmission_RepeatedClaimCopiesNoMembership(t *testing.T) {
	eng, h, _, _ := claimRig(t, nil)
	var role ReplicaRole
	lookUp := func() { role = h.claimantRole(eng.node, 1, observerID, "spki:four") }
	lookUp()
	if allocs := testing.AllocsPerRun(100, lookUp); allocs != 0 {
		t.Errorf("a repeated lookup allocates %v times, want 0", allocs)
	}
	if role != ReplicaRoleObserver {
		t.Errorf("role %q, want %q", role, ReplicaRoleObserver)
	}
	if got := h.claimantRole(eng.node, 1, observerID, "spki:two"); got != ReplicaRoleUnknown {
		t.Errorf("role %q for another member's identity, want %q", got, ReplicaRoleUnknown)
	}

	// The shard started again with the member as a voter.
	eng.node = newEngineNodeWithFullMembership(t, 1, 1, proto.Membership{
		Addresses:  map[uint64]string{1: "10.0.0.1:5000", observerID: "10.0.0.4:5000"},
		Identities: map[uint64]string{1: "spki:one", observerID: "spki:four"},
	})
	if lookUp(); role != ReplicaRoleVoter {
		t.Errorf("role %q on the shard's next node, want %q", role, ReplicaRoleVoter)
	}
}

// A view of the membership is used while it is the newest, and for a bounded
// time after the replica has applied more.
func TestMemberAdmission_MemberViewAge(t *testing.T) {
	ms := proto.Membership{Addresses: map[uint64]string{1: "10.0.0.1:5000"}}
	node := newEngineNodeWithFullMembership(t, 1, 1, ms)
	other := newEngineNodeWithFullMembership(t, 1, 1, ms)
	readAt := time.Now()
	view := newMemberView(node, readAt)
	applied := node.Peer().ConfigFoldedThrough()
	for _, tc := range []struct {
		name    string
		node    *engine.Node
		applied uint64
		age     time.Duration
		want    bool
	}{
		{"nothing applied since", node, applied, time.Hour, true},
		{"more applied, young", node, applied + 1, memberViewMaxAge - 1, true},
		{"more applied, old", node, applied + 1, memberViewMaxAge, false},
		{"another node", other, applied, 0, false},
	} {
		if got := view.usable(tc.node, tc.applied, readAt.Add(tc.age)); got != tc.want {
			t.Errorf("%s: usable %v, want %v", tc.name, got, tc.want)
		}
	}
	runtime.KeepAlive(node)
}
