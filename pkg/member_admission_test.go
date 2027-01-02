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
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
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
	refused refusalCounter                // of all hosts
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
