// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"time"
	"weak"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/supervise"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// MemberAdmission holds an embedder's checks of what the authenticated members
// of a shard send this host. See WithMemberAdmission. A nil check admits
// everything it would be asked about.
type MemberAdmission struct {
	// Entry is asked about each entry another member forwards to this host,
	// before any replica of this host takes it. A non-nil error, a panic or a
	// runtime.Goexit refuses that entry alone: it is taken out of its message
	// and the others go on in their order. The member that proposed a refused entry is not
	// told; its proposal ends at its own deadline.
	//
	// It is asked on every replica, not only on the leader, because a follower
	// passes a proposal on under its own replica ID: only the first host that
	// receives an entry knows which member proposed it. It is never asked
	// about this host's own proposals.
	//
	// The receive path waits for it: the entries of a message are asked about
	// one after the other, those of different connections at the same time. It
	// must answer from memory, must not wait, and must not call this Host.
	//
	// The Error method of the error it returns is called for the log, later and
	// on another goroutine, so the error must not refer to the Command it was
	// asked about.
	Entry func(ForwardedEntry) error

	// Leader is asked about each message of another member that only a candidate
	// or a leader sends, and about any message whose term is above the one this
	// replica is in. A non-nil error, a panic or a runtime.Goexit drops that
	// message: it raises no term, gets no vote, and the member is not followed.
	// A snapshot is refused before anything of it is stored. The member is not
	// told.
	//
	// It is never asked about this host's own messages, nor about a follower's
	// answer at or below this replica's term. It can be asked more than once
	// about one snapshot.
	//
	// It must admit every member that is a voter or is about to be one. A shard
	// whose only electable member is refused has no leader until the answer
	// changes. The messages it guards are also the only ones that can tell a
	// replica that lags who the sender is, so it answers from the certificate or
	// from fixed configuration, and not from Role alone or from other state the
	// shard replicates.
	//
	// Heartbeats pass through it, and the receive path waits for it: it must
	// answer from memory, must not wait, and must not call this Host. The Error
	// method of the error it returns is called for the log, later and on another
	// goroutine.
	Leader func(LeadershipClaim) error
}

// ForwardedEntry is an entry another member sent this host to have it appended
// to a shard's log.
type ForwardedEntry struct {
	// ShardID is the shard the entry is for.
	ShardID uint64

	// ReplicaID is the member that sent the entry. The host has checked it
	// against the node identity of the connection.
	ReplicaID uint64

	// Role is the sender's role in the configuration this replica has applied,
	// when that configuration names the sender with the node identity of Peer.
	// It is ReplicaRoleUnknown otherwise: for a member this replica does not
	// know yet, and for one that was removed, or whose replica ID went to
	// another identity, while the message was taken in. A replica that lags
	// can have an older role than the leader has.
	Role ReplicaRole

	// Peer is the leaf certificate the transport verified on the connection
	// the entry came on. It is shared with the transport: read it only.
	Peer *x509.Certificate

	// Kind says what the entry does.
	Kind EntryKind

	// Command is the entry's command as it was proposed, never compressed. For
	// EntryKindMembershipChange it is an encoded proto.ConfigChange; for
	// EntryKindSession it is empty. It is valid during the call only and must
	// not be changed.
	Command []byte
}

// LeadershipClaim is a message or a snapshot by which another member acts as a
// candidate or as the leader of a shard, or could raise the shard's term here.
type LeadershipClaim struct {
	// ShardID is the shard the message is for.
	ShardID uint64

	// ReplicaID is the member that sent the message. The host has checked it
	// against the node identity of the connection.
	ReplicaID uint64

	// Role is the sender's role in a configuration this replica has applied, or
	// ReplicaRoleUnknown, as for ForwardedEntry.Role. It is information only and
	// can lag: this replica may not have the change that promoted the sender,
	// and a change it has just applied shows after a tenth of a second at most.
	Role ReplicaRole

	// Peer is the leaf certificate the transport verified on the connection the
	// message came on. It is shared with the transport: read it only.
	Peer *x509.Certificate
}

// EntryKind says what a forwarded entry does. A later release may add a kind,
// so a check refuses one it does not know.
type EntryKind string

const (
	// EntryKindCommand is a command for the state machine, proposed with or
	// without a client session.
	EntryKindCommand EntryKind = "command"
	// EntryKindSession registers or closes a client session.
	EntryKindSession EntryKind = "session"
	// EntryKindMembershipChange changes the shard's configuration.
	EntryKindMembershipChange EntryKind = "membership_change"
)

// errForwardedEntryType refuses a forwarded entry of a type no member may
// forward, which Raft refuses too.
var errForwardedEntryType = errors.New("the entry's type is not one a member may forward")

// errCheckNoReturn refuses what a check was asked about when the check neither
// returned nor panicked with a value.
var errCheckNoReturn = errors.New("the check panicked with nil or called runtime.Goexit")

// checkPanicError refuses what a check was asked about when the check panicked.
// The value's String or Error method is the embedder's code, so the text is made
// when it is asked for and not on the goroutine that receives.
type checkPanicError struct{ value any }

func (e checkPanicError) Error() string {
	return fmt.Sprintf("the check panicked: %v", e.value)
}

// leadershipClass says which messages of a type the Leader check is asked about.
// The zero value is no class: such a message is asked about, and
// TestMemberAdmission_EveryMessageTypeHasAClass fails.
type leadershipClass uint8

const (
	// claimByTerm is for what a follower sends, and for what only this host
	// itself may send: asked about when its term is above this replica's.
	claimByTerm leadershipClass = iota + 1
	// claimAlways is for what only a candidate or a leader sends.
	claimAlways
	// claimWhenMemoryFull is for RateLimit, which is a leader's message in one
	// form and a follower's in the other.
	claimWhenMemoryFull
)

// leadershipClasses holds the class of each message type.
var leadershipClasses = [...]leadershipClass{
	proto.LocalTick:          claimByTerm,
	proto.Election:           claimByTerm,
	proto.LeaderHeartbeat:    claimByTerm,
	proto.ConfigChangeEvent:  claimByTerm,
	proto.NoOP:               claimByTerm,
	proto.Ping:               claimByTerm,
	proto.Pong:               claimByTerm,
	proto.Propose:            claimByTerm,
	proto.SnapshotStatus:     claimByTerm,
	proto.Unreachable:        claimByTerm,
	proto.CheckQuorum:        claimByTerm,
	proto.BatchedReadIndex:   claimByTerm,
	proto.Replicate:          claimAlways,
	proto.ReplicateResp:      claimByTerm,
	proto.RequestVote:        claimAlways,
	proto.RequestVoteResp:    claimByTerm,
	proto.InstallSnapshot:    claimAlways,
	proto.Heartbeat:          claimAlways,
	proto.HeartbeatResp:      claimByTerm,
	proto.ReadIndex:          claimByTerm,
	proto.ReadIndexResp:      claimAlways,
	proto.Quiesce:            claimAlways,
	proto.SnapshotReceived:   claimByTerm,
	proto.LeaderTransfer:     claimByTerm,
	proto.TimeoutNow:         claimAlways,
	proto.RequestPreVote:     claimAlways,
	proto.RequestPreVoteResp: claimByTerm,
	proto.RateLimit:          claimWhenMemoryFull,
	proto.LeaderExec:         claimByTerm,
	proto.LeaderExecResp:     claimAlways,
}

// leadershipClassOf returns the class of a message type, and 0 for none.
func leadershipClassOf(msgType uint64) leadershipClass {
	if msgType >= uint64(len(leadershipClasses)) {
		return 0
	}
	return leadershipClasses[msgType]
}

// forwardedEntryKind returns the kind of a forwarded entry, and false for an
// entry of a type Raft does not take from a proposer: one that carries the
// compression flag or another reserved bit, or a type only a replica writes.
// The session requests are told apart as the apply path does it.
func forwardedEntryKind(e *proto.Entry) (EntryKind, bool) {
	switch e.Type {
	case proto.EntryConfigChange:
		return EntryKindMembershipChange, true
	case proto.EntryNormal, proto.EntryEncodedEntry:
		if e.IsNewSessionRequest() || e.IsEndOfSessionRequest() {
			return EntryKindSession, true
		}
		return EntryKindCommand, true
	default:
		return "", false
	}
}

// forwarderRole returns the role ms gives replicaID when ms records identity,
// the authenticated one of the sender's connection, for it. In every other case
// it is ReplicaRoleUnknown: the sender was bound a moment before ms was read,
// and a change committed in between can have given the replica ID to a member
// with another identity. By what bound the sender (senderBinding):
//
//   - The committed configuration: the role there, unless the member was
//     removed or replaced since.
//   - A pending change, or the operator anchor: the committed configuration did
//     not name the replica ID, so unknown, unless it names it with this same
//     identity by now.
func forwarderRole(ms proto.Membership, replicaID uint64, identity string) ReplicaRole {
	if identity == "" || ms.Identities[replicaID] != identity {
		return ReplicaRoleUnknown
	}
	if _, ok := ms.Addresses[replicaID]; ok {
		return ReplicaRoleVoter
	}
	if _, ok := ms.Observers[replicaID]; ok {
		return ReplicaRoleObserver
	}
	if _, ok := ms.Witnesses[replicaID]; ok {
		return ReplicaRoleWitness
	}
	return ReplicaRoleUnknown
}

// memberViewMaxAge is how long a view of a shard's membership is used after the
// replica has applied more than the view shows.
const memberViewMaxAge = 100 * time.Millisecond

// memberView is a shard's membership as the Leader check last read it. It names
// its node weakly: a stopped node is not kept for it.
type memberView struct {
	node    weak.Pointer[engine.Node]
	applied uint64 // the configuration is at least as new as this index
	readAt  time.Time
	members proto.Membership
}

// newMemberView reads the membership node has applied. The index is read first:
// see raft.Peer.ConfigFoldedThrough.
func newMemberView(node *engine.Node, now time.Time) *memberView {
	applied := node.Peer().ConfigFoldedThrough()
	return &memberView{
		node:    weak.Make(node),
		applied: applied,
		readAt:  now,
		members: node.Peer().GetMembership(),
	}
}

// usable reports whether v can answer for node, which has applied the
// configuration through index applied, at now. The index moves with every entry
// a shard applies, so a view it has passed is used for memberViewMaxAge more.
func (v *memberView) usable(node *engine.Node, applied uint64, now time.Time) bool {
	return v.node.Value() == node && (v.applied == applied || now.Sub(v.readAt) < memberViewMaxAge)
}

// claimantRole returns the role of a member the Leader check is asked about, as
// forwarderRole does, from the shard's memberView: heartbeats come here, and
// GetMembership copies every map.
func (h *hostMessageHandler) claimantRole(node *engine.Node, shardID, from uint64, identity string) ReplicaRole {
	now := time.Now()
	var last *memberView
	if v, ok := h.memberViews.Load(shardID); ok {
		last = v.(*memberView)
		if last.usable(node, node.Peer().ConfigFoldedThrough(), now) {
			return forwarderRole(last.members, from, identity)
		}
	}
	view := newMemberView(node, now)
	h.memberViews.Store(shardID, view)
	if last == nil || last.node != view.node {
		h.forgetMemberViewWith(node, shardID)
	}
	return forwarderRole(view.members, from, identity)
}

// forgetMemberViewWith takes the shard's view out once node is gone, unless a
// later node of the shard has one by then. The handler leads to its nodes, so
// the cleanup must not hold it.
func (h *hostMessageHandler) forgetMemberViewWith(node *engine.Node, shardID uint64) {
	handler := weak.Make(h)
	runtime.AddCleanup(node, func(shardID uint64) {
		h := handler.Value()
		if h == nil {
			return
		}
		if v, ok := h.memberViews.Load(shardID); ok && v.(*memberView).node.Value() == nil {
			h.memberViews.CompareAndDelete(shardID, v)
		}
	}, shardID)
}

// raisesOrLeads reports whether the Leader check is asked about msg: whether
// only a candidate or a leader sends it, or its term is above the one node is
// in. Raft takes a higher term from a message of any type. The term read here
// can be behind Raft's and only grows, so a message at or below it raises none.
func raisesOrLeads(node *engine.Node, msg *proto.Message) bool {
	switch leadershipClassOf(msg.Type) {
	case claimByTerm:
	case claimWhenMemoryFull:
		if raft.IsFreeOrder(msg) {
			return true
		}
	default:
		return true
	}
	return msg.Term > node.Peer().Term()
}

// admitLeadership asks the host's Leader check about msg, whose sender the
// caller has bound to peer, when it is one to ask about. It reports whether msg
// may go on; a refusal is counted and logged here.
//
// The check runs on a helper goroutine for the reason askEntries gives.
func (h *hostMessageHandler) admitLeadership(node *engine.Node, msg *proto.Message, peer transport.PeerAuth) bool {
	if !raisesOrLeads(node, msg) {
		return true
	}
	claim := LeadershipClaim{
		ShardID:   msg.ShardID,
		ReplicaID: msg.From,
		Role:      h.claimantRole(node, msg.ShardID, msg.From, peer.Identity),
		Peer:      peer.Certificate,
	}
	err := errCheckNoReturn // stands when the check does not return
	supervise.RunEachQuiet(1, func(int) { err = askCheck(h.admitLeader, claim) })
	if err == nil {
		return true
	}
	h.refuseByCheck("rejected message: ", dropRefusedLeader, msg, claim.Role, err)
	return false
}

// admitForwardedEntries asks the host's Entry check about each entry of msg, a
// Propose message whose sender authorizeInbound has bound, and takes the
// refused ones out. The received entries are not changed in place: the batch
// they came in still owns them.
//
// A message left without an entry goes on: a leader that a proposal does not
// wake from quiesce would leave the member that forwarded it to campaign.
func (h *hostMessageHandler) admitForwardedEntries(node *engine.Node, msg *proto.Message, peer transport.PeerAuth) {
	if len(msg.Entries) == 0 {
		return
	}
	asked := ForwardedEntry{
		ShardID:   msg.ShardID,
		ReplicaID: msg.From,
		Role:      forwarderRole(node.Peer().GetMembership(), msg.From, peer.Identity),
		Peer:      peer.Certificate,
	}
	refusals := h.askEntries(asked, msg.Entries)
	if len(refusals) == 0 {
		return
	}
	kept := make([]proto.Entry, 0, len(msg.Entries)-len(refusals))
	next := 0 // the first entry not yet kept or refused
	for _, r := range refusals {
		kept = append(kept, msg.Entries[next:r.index]...)
		next = r.index + 1
		h.refuseByCheck("rejected forwarded entry: ", dropRefusedEntry, msg, asked.Role, r.err)
	}
	msg.Entries = append(kept, msg.Entries[next:]...)
}

// refuseByCheck counts a drop a check decided and logs it at the rate of the
// other drops. The line is a contained diagnostic: its error is the embedder's,
// and an Error method that waits, panics or ends its goroutine must not hold
// what was accepted beside the refusal, or the goroutine that receives.
func (h *hostMessageHandler) refuseByCheck(what, reason string, msg *proto.Message, role ReplicaRole, err error) {
	h.countUnauthorizedDrop(msg.ShardID, msg.From, reason)
	n, sampled := h.sampleDrop()
	if !sampled {
		return
	}
	shardID, from, msgType := msg.ShardID, msg.From, msg.Type // msg is the receive path's again
	supervise.LogContained(func() {
		slog.Warn(what+unauthorizedDropDescriptions[reason],
			"shard", shardID,
			"from", from,
			"type", proto.MessageTypeName(msgType),
			"role", role,
			"reason", reason,
			"error", refusalText(err),
			"drops_since_last_log", n,
		)
	})
}

// refusalText returns the text of a check's error, or a text that says there is
// none when its Error method does not return. Without that the line, and the
// number of drops it stands for, would be lost.
func refusalText(err error) string {
	text := "the text of the check's error is not available: its Error method did not return"
	supervise.RunEachQuiet(1, func(int) { text = err.Error() })
	return text
}

// entryRefusal is a refused entry of a message, by its index there.
type entryRefusal struct {
	index int
	err   error
}

// askEntries asks the Entry check about each of entries, one after the other,
// for the sender asked names, and returns the refusals in the entries' order.
//
// The check runs on a helper goroutine while this one waits: a check that calls
// runtime.Goexit ends the goroutine it runs on, and the caller's is the one that
// receives from the peer. One helper serves all entries, and only such a check
// makes RunEachQuiet start another.
func (h *hostMessageHandler) askEntries(asked ForwardedEntry, entries []proto.Entry) []entryRefusal {
	var refusals []entryRefusal
	supervise.RunEachQuiet(len(entries), func(i int) {
		err := errCheckNoReturn // stands when askEntry does not return
		defer func() {
			if err != nil {
				refusals = append(refusals, entryRefusal{index: i, err: err})
			}
		}()
		err = h.askEntry(asked, &entries[i])
	})
	return refusals
}

// askEntry asks the Entry check about e, for the sender asked names. After a
// runtime.Goexit in the check, askEntry does not return.
func (h *hostMessageHandler) askEntry(asked ForwardedEntry, e *proto.Entry) error {
	kind, ok := forwardedEntryKind(e)
	if !ok {
		return errForwardedEntryType
	}
	asked.Kind, asked.Command = kind, e.Cmd
	return askCheck(h.admitEntry, asked)
}

// askCheck returns the answer of check about asked. A check that panics refuses,
// whatever it panicked with: recover returns nil for panic(nil) in a program
// that runs with GODEBUG=panicnil=1. After a runtime.Goexit in the check,
// askCheck does not return.
func askCheck[T any](check func(T) error, asked T) (err error) {
	normalReturn := false
	defer func() {
		r, abnormal := supervise.ClassifyExit(recover(), normalReturn)
		switch {
		case !abnormal:
		case r == any(supervise.ErrGoexit):
			// recover returned nil, which does not tell the two apart.
			err = errCheckNoReturn
		default:
			err = checkPanicError{value: r}
		}
	}()
	err = check(asked)
	normalReturn = true
	return err
}
