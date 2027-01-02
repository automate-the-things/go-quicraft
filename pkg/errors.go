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

// Package quicraft provides a multi-group Raft consensus library with QUIC transport.
package quicraft

import (
	"errors"
	"fmt"

	"github.com/jeremyhahn/go-quicraft/pkg/fsutil"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/rsm"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/seal"
)

// Data-directory ownership errors, returned by NewHost before it touches the
// log or the transport.
var (
	// ErrDirLocked is returned, wrapped with the lock file's path, when
	// NodeHostDir or WALDir is already held by another opener: another
	// process, or another Host or waldb.Open in this one. It is the same
	// value as fsutil.ErrDirLocked, which waldb.Open returns, so errors.Is
	// matches whichever directory was refused.
	ErrDirLocked = fsutil.ErrDirLocked

	// ErrHostIdentityMismatch is returned when NodeHostDir records a
	// different DeploymentID from the one configured: the directory belongs
	// to another deployment, and a host that joined it would carry that
	// deployment's Raft state into this one. The wrapped message names both
	// values. The remedy is the configured DeploymentID, or a fresh
	// NodeHostDir and WALDir re-synced from peers.
	ErrHostIdentityMismatch = errors.New("quicraft: NodeHostDir belongs to a different deployment")
)

// Sentinel errors are pre-allocated for zero-alloc hot path returns and
// use with errors.Is(). Each error uses the "quicraft:" prefix for clear
// provenance in error chains.
var (
	// ErrBusy is returned when the per-shard in-memory log exceeds
	// MaxInMemLogSize and new proposals are rate-limited.
	ErrBusy = errors.New("quicraft: system busy")

	// ErrClosed is returned when an operation is attempted on a closed host.
	ErrClosed = errors.New("quicraft: host closed")

	// ErrCanceled is returned when a request is canceled by the caller
	// via context cancellation. The returned error wraps the context
	// error as well, so errors.Is(err, context.Canceled) also holds.
	ErrCanceled = errors.New("quicraft: request canceled")

	// ErrTimeout is returned when a request exceeds its deadline. The
	// synchronous calls that wait on the caller's context (SyncPropose,
	// SyncRead and the other Sync* methods, and the session and membership
	// calls that block until applied) wrap the context error as well when
	// that context's deadline has passed, so errors.Is(err,
	// context.DeadlineExceeded) also holds. An asynchronous RequestState's
	// Result (for example after ReadIndex(ctx)) has no caller context and
	// returns ErrTimeout without the context cause.
	ErrTimeout = errors.New("quicraft: timeout")

	// ErrRejected is returned when a proposal is rejected, for example
	// when a config change is already in progress.
	ErrRejected = errors.New("quicraft: request rejected")

	// ErrAborted is returned when an operation is aborted due to
	// an internal state transition such as leadership change.
	ErrAborted = errors.New("quicraft: operation aborted")

	// ErrAtRestEncryptionUnspecified is returned by NewHost when the host
	// neither configures at-rest encryption (WithBarrier or
	// WithShardBarriers) nor declares WithoutEncryption. Without it, the
	// omission of an option would store every command and snapshot as
	// plaintext with nothing to say so.
	ErrAtRestEncryptionUnspecified = errors.New(
		"quicraft: at-rest encryption is unspecified: configure WithBarrier " +
			"or WithShardBarriers, or declare WithoutEncryption")

	// ErrAtRestEncryptionConflict is returned by NewHost when
	// WithoutEncryption is combined with WithBarrier: the two declare opposite
	// host-wide routes. WithShardBarriers is a separate, per-shard axis and
	// combines with either.
	ErrAtRestEncryptionConflict = errors.New(
		"quicraft: WithoutEncryption cannot be combined with WithBarrier")

	// ErrNilPeerVerifier is returned by NewHost when WithPeerVerifier is
	// given a nil hook, which would run no peer-verification exchange.
	ErrNilPeerVerifier = errors.New(
		"quicraft: WithPeerVerifier was given a nil PeerVerifier")

	// ErrPeerVerifierWithoutTransport is returned by NewHost when
	// WithPeerVerifier is combined with WithoutTransport (or
	// TransportConfig.TransportDisabled): a host without a transport has no
	// peer connection for the hook to check.
	ErrPeerVerifierWithoutTransport = errors.New(
		"quicraft: WithPeerVerifier cannot be combined with a disabled transport")

	// ErrNilPeerAuthenticator is returned by NewHost when
	// WithPeerAuthenticator is given a nil hook, which would run no
	// peer-verification exchange.
	ErrNilPeerAuthenticator = errors.New(
		"quicraft: WithPeerAuthenticator was given a nil PeerAuthenticator")

	// ErrPeerAuthenticatorWithoutTransport is returned by NewHost when
	// WithPeerAuthenticator is combined with WithoutTransport (or
	// TransportConfig.TransportDisabled): a host without a transport has no
	// peer connection for the hook to check.
	ErrPeerAuthenticatorWithoutTransport = errors.New(
		"quicraft: WithPeerAuthenticator cannot be combined with a disabled transport")

	// ErrBarrierPlaintextLogDB is returned by NewHost when WithBarrier is
	// configured together with a caller-supplied LogDB that does not encrypt
	// at rest. The host-wide barrier is wired only into the DEFAULT WAL, so a
	// supplied waldb.Open(dir) would store every proposed command in plaintext
	// while snapshots were encrypted — the state a stated encryption choice
	// must never reach. The LogDB must report logdb.AtRestBarrierEncrypted or
	// logdb.AtRestNonDurable, or logdb.AtRestHostRouted with its host-wide route
	// written through the WithBarrier barrier itself (by identity), which is
	// how the default WAL is judged, plaintext mode included. One that declares
	// nothing is treated as unprotected.
	ErrBarrierPlaintextLogDB = errors.New(
		"quicraft: WithBarrier with a supplied LogDB requires that LogDB to be " +
			"encrypted at rest (logdb.AtRestProtectedLogDB reporting barrier_encrypted " +
			"or non_durable) or host_routed through the WithBarrier barrier itself; " +
			"this LogDB would store plaintext")

	// ErrShardBarriersPlaintextWAL is returned by NewHost when
	// WithShardBarriers is configured but the resulting WAL would hold
	// plaintext: the default WAL takes a single host-wide barrier, so
	// per-shard barriers alone leave every Raft log entry -- and therefore
	// every user command -- unencrypted on disk while snapshots ARE
	// encrypted. Silently accepting that hands an operator who configured
	// encryption a cleartext command log whose spot-check looks correct.
	// Supply WithLogDB with a multiplexing LogDB for genuine per-shard WAL
	// keys, or WithBarrier to at least encrypt the WAL host-wide.
	//
	// The refusal is decided by what the LogDB IS, never by whether one was
	// supplied. WithLogDB is not itself a mitigation: an unencrypted
	// waldb.Open(dir) handed to WithLogDB produces byte-for-byte the state
	// this sentinel exists to prevent. The LogDB must report
	// logdb.AtRestBarrierEncrypted or logdb.AtRestNonDurable, and a LogDB that
	// does not implement logdb.AtRestProtectedLogDB at all declares nothing and
	// is therefore treated as unprotected.
	//
	// Under WithoutEncryption a LogDB reporting logdb.AtRestHostRouted is also
	// accepted: its only plaintext route is the host-wide one that
	// WithoutEncryption declared, and each barriered shard's dedicated route is
	// held to its barrier at StartShard (ErrShardBarrierLogDBMismatch).
	// WithoutEncryption does not accept the default WAL or a plain waldb, which
	// would hold the barriered shards' logs in plaintext too.
	ErrShardBarriersPlaintextWAL = errors.New(
		"quicraft: WithShardBarriers requires a LogDB that is encrypted at rest " +
			"(logdb.AtRestProtectedLogDB reporting barrier_encrypted or non_durable, " +
			"or host_routed under WithoutEncryption) or WithBarrier (host-wide WAL " +
			"key); this LogDB would store plaintext")

	// ErrShardBarrierUnresolved is returned when WithShardBarriers is
	// configured, the resolver returns nil for a shard, and there is no
	// declared host-wide route to fall back to: neither WithBarrier nor
	// WithoutEncryption.
	//
	// A resolver typed func(shardID uint64) Barrier cannot distinguish "this
	// shard is deliberately plaintext" from "I do not know this shard yet",
	// which is the normal outcome of a map lookup for an async-provisioned
	// tenant or a remapped shard ID. Reading that nil as "plaintext is fine"
	// downgrades exactly one tenant while every other tenant's spot-check still
	// shows encryption working, so the miss fails CLOSED instead.
	//
	// It is NOT returned when WithBarrier supplied a host-wide barrier: a nil
	// resolver result then means the documented fallback to that barrier. Nor
	// is it returned under WithoutEncryption, where the nil means the plaintext
	// host-wide route the host declared; the declaration is what makes the nil
	// a decision rather than a miss.
	//
	// Re-exported from the engine so the host paths (receive, import, export,
	// StartShard) and the engine paths (snapshot save, recover, DEK purge) fail
	// with ONE error identity for one condition.
	ErrShardBarrierUnresolved = engine.ErrShardBarrierUnresolved

	// ErrShardBarrierLogDBMismatch is returned when a shard's resolved
	// per-shard barrier is NOT the barrier the supplied LogDB stores that
	// shard's records under.
	//
	// It closes the second half of the per-shard axis: a LogDB can be encrypted
	// at rest (satisfying ErrShardBarriersPlaintextWAL) and still hold this
	// shard's log under a DIFFERENT tenant's key, which is precisely the key
	// isolation WithShardBarriers exists to provide. The LogDB answers by
	// barrier identity through logdb.PerBarrierEpochAwareLogDB; a LogDB that
	// cannot answer cannot prove isolation and is refused.
	ErrShardBarrierLogDBMismatch = errors.New(
		"quicraft: the supplied LogDB does not store this shard's records under " +
			"the barrier WithShardBarriers resolved for it")

	// ErrDropped is returned when a request is dropped by the engine before
	// it reached Raft: a proposal queue overflow or shutdown in progress, or
	// a proposal, ReadIndex or read result an engine worker took out of a
	// shard and could not hand on because user code it ran (a metrics
	// collector, a callback, a logger) panicked or called runtime.Goexit. It
	// is Temporary, and never MaybeApplied: nothing reached the log.
	ErrDropped = engine.ErrDropped

	// ErrShardNotFound is returned when the requested shard does not
	// exist on this host.
	ErrShardNotFound = errors.New("quicraft: shard not found")

	// ErrShardNotStarted is returned when a shard has been registered
	// but has not yet completed initialization.
	ErrShardNotStarted = errors.New("quicraft: shard not started")

	// ErrShardNotReady is returned when the shard is still initializing
	// and cannot serve requests yet.
	ErrShardNotReady = errors.New("quicraft: shard not ready")

	// ErrShardAlreadyExists is returned when StartShard is called for
	// a shard that is already running on this host.
	ErrShardAlreadyExists = errors.New("quicraft: shard already exists")

	// ErrShardFailed is returned when the shard's failure latch has tripped
	// and the shard is offline until it is reloaded or recovered from a
	// snapshot. Apply is fail-fast: the FIRST failure latches, and there is
	// no retry count to configure. An SM.Update that returns an error instead
	// reaches the caller as a *ApplyError wrapping the state machine's own
	// error, which is the more specific answer.
	//
	// It is the engine's own sentinel, so the *SMPanicError a panicking state
	// machine produces in config.ShardFailedInfo.Err matches it.
	ErrShardFailed = engine.ErrShardFailed

	// ErrInvalidConfig is returned when a configuration value fails
	// validation during StartShard or NewHost.
	ErrInvalidConfig = errors.New("quicraft: invalid configuration")

	// ErrInvalidOperation is returned when an operation is not valid
	// for the current state, such as proposing to a witness replica.
	ErrInvalidOperation = errors.New("quicraft: invalid operation")

	// ErrNotLeader is returned when a proposal or read-index request
	// targets a node that is not the current leader.
	ErrNotLeader = errors.New("quicraft: not leader")

	// ErrReleased is returned when Result() or ResultC() is called on
	// a RequestState that has already been released back to the pool.
	ErrReleased = errors.New("quicraft: request state released")

	// ErrLogDBWrite is returned when a write to the log database fails.
	ErrLogDBWrite = errors.New("quicraft: logdb write failed")

	// ErrRecoveredTermUnknown is returned when StartShard cannot resolve the
	// Raft term of the index an on-disk state machine recovered to. Seeding
	// term 0 would stamp it on the next snapshot record, and a follower that
	// installs that snapshot reports lastTerm() == 0 — which makes isUpToDate
	// grant a vote to EVERY candidate, including one missing entries this
	// replica holds committed. That is a Leader Completeness violation, so an
	// unresolvable term must fail the shard start rather than seed a sentinel.
	ErrRecoveredTermUnknown = errors.New("quicraft: recovered applied index has no resolvable raft term")

	// ErrShutdownTimeout is returned when Host.Close() exceeds the
	// configured ShutdownTimeout waiting for graceful shutdown.
	ErrShutdownTimeout = errors.New("quicraft: shutdown timeout exceeded")

	// ErrSystemBusy is returned when the global in-memory log size
	// across all shards exceeds MaxTotalInMemLogSize. It is a *BusyError
	// so that errors.Is(err, ErrBusy) returns true for both per-shard
	// and global busy conditions.
	ErrSystemBusy error = &BusyError{message: "quicraft: system busy, global rate limit exceeded"}

	// ErrDecompressionBomb is returned when a decompressed payload
	// exceeds proto.MaxEntrySize, preventing zip-bomb attacks. A
	// committed entry that declares such an expansion fails its batch: the
	// batch's proposals receive this sentinel and config.ShardFailedInfo.Err is
	// a *ApplyError wrapping it. It is the raft package's own sentinel, so
	// both match.
	ErrDecompressionBomb = raft.ErrDecompressionBomb

	// ErrSessionLimitExceeded is returned when the per-client or total
	// session limit for a shard has been reached.
	ErrSessionLimitExceeded = errors.New("quicraft: session limit exceeded")

	// ErrTooManySessions is the legacy alias for ErrSessionLimitExceeded,
	// kept for backward compatibility. It is the same pointer value so
	// that errors.Is(ErrTooManySessions, ErrSessionLimitExceeded) is true.
	ErrTooManySessions = ErrSessionLimitExceeded

	// ErrBarrierSealed is returned when an encrypt/decrypt operation is
	// attempted while the barrier is sealed. Re-exported from seal package.
	ErrBarrierSealed = seal.ErrBarrierSealed

	// ErrShardPaused is returned by every proposal, read, session,
	// membership, snapshot and leader-transfer entry point of a shard that
	// Host.PauseShard paused, until Host.ResumeShard. It is Temporary.
	ErrShardPaused = engine.ErrShardPaused

	// ErrBarrierNotInit is returned when the barrier has not been
	// initialized with a sealing strategy. Re-exported from seal package.
	ErrBarrierNotInit = seal.ErrBarrierNotInit

	// ErrDiskFull is returned when the WAL directory has reached its
	// configured maximum size.
	ErrDiskFull = errors.New("quicraft: WAL disk full")

	// ErrDecryptionFailed is returned when a decryption operation fails,
	// typically due to a corrupted ciphertext or incorrect key. Re-exported from seal package.
	ErrDecryptionFailed = seal.ErrDecryptionFailed

	// ErrSnapshotRecoveryFailed is returned when recovering from a
	// snapshot fails due to corruption or incompatibility. It is produced as
	// *SnapshotFailedError with Recovery set, so the underlying engine cause
	// stays reachable through Unwrap.
	ErrSnapshotRecoveryFailed = errors.New("quicraft: snapshot recovery failed")

	// ErrEntryTooLarge is the sentinel form of EntryTooLargeError, used
	// for errors.Is() checks without needing the structured fields.
	ErrEntryTooLarge = errors.New("quicraft: entry too large")

	// ErrSessionNotFound is returned when an operation references a
	// client session that does not exist.
	ErrSessionNotFound = errors.New("quicraft: session not found")

	// ErrSessionExpired is returned when a session-managed proposal
	// references a clientID whose session is no longer registered.
	// This occurs after session expiry or snapshot restore that did
	// not include the session (Raft PhD Figure 6.1, step 3:
	// "Reply SESSION_EXPIRED if no record of clientId or if response
	// for client's sequenceNum already discarded").
	ErrSessionExpired = errors.New("quicraft: session expired")

	// ErrSessionAlreadyExists is returned when registering a client
	// session that is already registered.
	ErrSessionAlreadyExists = errors.New("quicraft: session already exists")

	// ErrResponseLimitExceeded is returned when a session's cached
	// response count exceeds the configured maximum per session.
	ErrResponseLimitExceeded = errors.New("quicraft: response limit exceeded")

	// ErrInvalidSMType is returned when a CreateFunc returns an object
	// that does not implement any known state machine interface.
	ErrInvalidSMType = errors.New("quicraft: invalid state machine type")

	// ErrSnapshotNotFound is returned when a requested snapshot does
	// not exist on disk.
	ErrSnapshotNotFound = errors.New("quicraft: snapshot not found")

	// ErrSnapshotInProgress is returned when a snapshot is already
	// in progress for the shard.
	ErrSnapshotInProgress = errors.New("quicraft: snapshot already in progress")

	// ErrImportInProgress is returned by StartShard, RemoveData and
	// RelocateReplica when an ImportSnapshot, RemoveData or RelocateReplica of
	// the same shard is in progress. An import records a snapshot and compacts
	// the log beneath it, so a node started over the shard's durable state
	// mid-import would run on a log removed underneath it; a node started
	// mid-removal would run on data that is being deleted. The refused call
	// changed nothing and is retried once the running one returns. After an
	// import the identical StartShard succeeds; after a RemoveData that retired
	// the replica, StartShard of that replica ID returns ErrReplicaRetired;
	// after a relocation, StartShard must name the new DataDir.
	ErrImportInProgress = errors.New("quicraft: snapshot import in progress for shard")

	// ErrRelocateStale is returned by Host.RelocateReplica when the new
	// directory does not hold the replica's recorded snapshot. The log is
	// compacted up to that snapshot, so a copy without it misses state that
	// exists nowhere else on this host. Copy the current directory again and
	// repeat the call.
	ErrRelocateStale = errors.New("quicraft: relocation target does not hold the recorded snapshot")

	// ErrStopped is returned when an operation is interrupted because the
	// shard or the engine stopped underneath it — a snapshot save or recovery
	// abandoned because the node's stop channel closed. It is distinct from
	// ErrClosed, which means the request never started.
	ErrStopped = errors.New("quicraft: operation stopped")

	// ErrReadIndexNotReady is returned when a ReadIndex request cannot
	// be served because the leader has not yet committed an entry in
	// its current term (PhD thesis 6.4).
	ErrReadIndexNotReady = errors.New("quicraft: read index not ready")

	// ErrNoLeader is the cause a LeaderUnavailableError carries when
	// ExecuteOnLeader's context ended while the shard had no known leader.
	ErrNoLeader = errors.New("quicraft: shard has no leader")

	// ErrLeadershipChanged is the cause a LeaderUnavailableError carries when
	// ExecuteOnLeader's context ended while a leadership change was in
	// flight: the leader it addressed refused the request or lost its term
	// before answering, and no leader of a later term answered in time.
	ErrLeadershipChanged = errors.New("quicraft: leadership changed during a leader-executed request")

	// ErrLeaderHandlerNotRegistered is returned by ExecuteOnLeader when the
	// shard's leader has no LeaderHandler registered for the shard (see
	// Host.RegisterLeaderHandler). This leader did not execute the request;
	// an attempt under an earlier term may have.
	ErrLeaderHandlerNotRegistered = errors.New("quicraft: no leader handler registered for shard")

	// ErrDraining is returned when a new proposal or read-index request
	// is submitted to a host that has entered drain mode. In-flight
	// operations are allowed to complete, but no new work is accepted.
	ErrDraining = errors.New("quicraft: host is draining")

	// ErrInvalidSession is returned when a session is not valid for the
	// requested operation, e.g. wrong shard ID, or a no-op session passed
	// to ProposeWithSession or to a session register/unregister operation.
	ErrInvalidSession = errors.New("quicraft: invalid session")

	// ErrSessionBusy is returned by ProposeWithSession and
	// SyncProposeWithSession when the session already has a proposal in
	// flight. A session carries ONE series number at a time, and the state
	// machine treats every entry stamped with the same (ClientID, SeriesID)
	// as a retransmission of one command: it applies the first and answers
	// the rest with its result. Two concurrent proposals on one session
	// would therefore both report success while only one of them ran, so
	// the second is refused; it may be resubmitted once the first has
	// completed (ProposalCompleted, an error result, or Release).
	ErrSessionBusy = errors.New("quicraft: session has a proposal in flight")

	// ErrSnapshotSizeMismatch is returned when the snapshot file size
	// on disk does not match the expected FileSize from the message, or the
	// FileSize the snapshot's LogDB record claims. The second is the cause
	// inside a *HostInitError with Field "snapshot_integrity" from StartShard;
	// a runtime recovery that meets it is rejected rather than failing the shard
	// (see SnapshotError). ExportSnapshot refuses such a file too, before it
	// writes anything. It is the engine's own sentinel, so both match.
	ErrSnapshotSizeMismatch = engine.ErrSnapshotSizeMismatch

	// ErrSnapshotCorrupt is returned when an encrypted snapshot frame has a
	// corrupt/oversized length prefix during decryption (send/export path),
	// or when a snapshot's data does not match the length and hash recorded
	// in its snapshot.meta as the send or export path reads it. The same
	// checks on recovery make it the cause inside a *HostInitError with Field
	// "snapshot_integrity" or "snapshot_decrypt" from StartShard; a runtime
	// recovery that meets it is rejected rather than failing the shard (see
	// SnapshotError). It is the engine's own sentinel, so every one of those
	// matches it.
	ErrSnapshotCorrupt = engine.ErrSnapshotCorrupt

	// ErrSnapshotDestinationRecorded is returned when a received snapshot's
	// canonical directory is the directory LogDB currently records as this
	// replica's live snapshot.
	//
	// A receive publishes by renaming its staging directory onto the canonical
	// name, which means clearing whatever is already there. Doing that to the
	// LIVE artifact leaves the LogDB record pointing at nothing: the shard
	// cannot start, and every leader re-send is answered by the dedup branch
	// from the record that now describes a deleted directory — a permanent
	// wedge with no self-heal. The transfer is refused instead, and the leader
	// re-sends after its ack timeout.
	//
	// It is unreachable through the normal path (the dedup branch answers every
	// re-send at or below the recorded index) and exists for the paths that
	// reach the publish without a usable LogDB answer.
	ErrSnapshotDestinationRecorded = errors.New(
		"quicraft: received snapshot's destination is the snapshot LogDB currently records")

	// ErrShardNotStopped is returned when RemoveData is called for a
	// shard that is still loaded on this host.
	ErrShardNotStopped = errors.New("quicraft: shard not stopped")

	// ErrReplicaRetired is returned when StartShard targets a replica whose
	// data RemoveData removed on this host. See ReplicaRetiredError.
	ErrReplicaRetired = errors.New("quicraft: replica ID retired")

	// ErrStaleConfigChange is returned when a config change request
	// carries a ConfigChangeID that does not match the shard's current
	// configuration version. Callers should re-read the membership via
	// SyncGetShardMembership and retry with the fresh ConfigChangeID.
	ErrStaleConfigChange = errors.New("quicraft: stale config change")

	// ErrReplicaNotFound is returned when an operation references a
	// replica ID that does not match the replica running on this host.
	ErrReplicaNotFound = errors.New("quicraft: replica not found")

	// ErrInvalidRange is returned when a log query specifies an invalid
	// index range, such as firstIndex >= lastIndex.
	ErrInvalidRange = errors.New("quicraft: invalid range")

	// ErrInvalidMember is the sentinel form of InvalidMemberError, returned
	// when a member in the initial members map has a zero replica ID or an
	// empty address.
	ErrInvalidMember = errors.New("quicraft: invalid member")

	// ErrInvalidNodeIdentity is returned by Host.CloseMemberConnections when
	// the identity is not "spki:" followed by 64 hex digits, the form
	// Host.NodeIdentity and NodeIdentityFromCertificate return.
	ErrInvalidNodeIdentity = errors.New("quicraft: invalid node identity")

	// ErrSnapshotTooLarge is the sentinel form of SnapshotTooLargeError,
	// returned when an imported snapshot artifact exceeds the configured
	// MaxSnapshotSize.
	ErrSnapshotTooLarge = errors.New("quicraft: snapshot too large")
)

// Membership validation sentinels surfaced by the membership-change API
// (RequestAddNode, RequestAddObserver, RequestAddWitness, RequestRemoveNode,
// RequestDeleteNode, their *WithIdentity forms and their Sync variants). These
// alias the internal raft sentinels so external callers can match the
// rejections with errors.Is instead of string comparison.
//
// The alias is the SAME error value the raft package returns, not a copy with
// the same text, so errors.Is matches through the wrapping the config-change
// funnel applies. That identity is the whole point: pkg/internal/raft is
// unimportable from outside this module, so before these aliases existed a
// downstream consumer could only string-match a rejection it is expected to
// handle programmatically.
var (
	// ErrTooManyWitnesses is returned when a witness add would exceed the
	// shard's WitnessConfig.MaxWitnesses cap.
	ErrTooManyWitnesses = raft.ErrTooManyWitnesses

	// ErrBreaksFullReplicaMajority is returned when a config change —
	// adding a witness or removing a full replica — would leave the full
	// replicas unable to form a quorum, violating the
	// WitnessConfig.RequireFullReplicaMajority policy.
	ErrBreaksFullReplicaMajority = raft.ErrBreaksFullReplicaMajority

	// ErrRemoveLastFullReplica is returned when a config change would
	// remove the shard's only full replica; witnesses cannot become
	// leader, so the shard would be permanently headless.
	ErrRemoveLastFullReplica = raft.ErrRemoveLastFullReplica

	// ErrNodeNotFound is returned when a removal targets a replica that is
	// not in the shard's current membership. The removal is refused rather
	// than committed as a no-op, so the caller learns its view is stale.
	ErrNodeNotFound = raft.ErrNodeNotFound

	// ErrNodeAlreadyExists is returned when an add targets a replica that is
	// already a member of the shard in the role being requested.
	ErrNodeAlreadyExists = raft.ErrNodeAlreadyExists

	// ErrNodeRemoved is returned when an add targets a replica ID that this
	// shard previously removed. Replica IDs are never recycled: re-adding one
	// would let a node that still holds the old identity's log rejoin.
	ErrNodeRemoved = raft.ErrNodeRemoved

	// ErrRemoveLastVoter is returned when a config change would remove the
	// shard's last voting member, leaving it unable to elect a leader.
	ErrRemoveLastVoter = raft.ErrRemoveLastVoter

	// ErrTooManyVotingMembers is returned when an add would take the shard
	// past 64 voting members. ReadIndex quorum tracking is a uint64 bitfield,
	// so a 65th voter would alias another voter's bit and break the quorum
	// count.
	ErrTooManyVotingMembers = raft.ErrTooManyVotingMembers

	// ErrZeroReplicaID is returned when a config change names replica ID 0,
	// which is the reserved "no replica" value and can never be a member.
	ErrZeroReplicaID = raft.ErrZeroReplicaID

	// ErrEmptyAddress is returned when an add carries an empty address. A
	// member with no address is unreachable and cannot be replicated to.
	ErrEmptyAddress = raft.ErrEmptyAddress

	// ErrRemovedMemberIdentity is returned when a membership add would bind a
	// node identity this shard has already committed a removal for, under any
	// replica ID. The removal tombstone is on the IDENTITY, not on the replica
	// ID it was bound to, and is never evicted (Membership.RemovedIdentities),
	// so a keypair whose replica was removed is banned from the shard
	// permanently: every replica refuses its traffic whatever ID it presents.
	// The add is refused at propose time rather than committed as a member no
	// replica will ever hear from. The remedy is a NEW keypair; recycling the
	// removed machine's address under a new replica ID remains legal.
	ErrRemovedMemberIdentity = raft.ErrRemovedMemberIdentity

	// ErrSessionPolicyMismatch is returned when this node's Config session
	// settings — SessionExpiryEntries, MaxTotalSessions, MaxResponsesPerSession
	// and MaxSessionsPerOwner — disagree with the session policy the shard
	// committed at bootstrap. The error wraps it with the first disagreeing
	// setting's name and both values. A restarting replica, which knows the
	// committed policy at start, gets it from StartShard; a joining replica,
	// which learns the policy from the log or an installed snapshot, fails the
	// shard with it (config.ShardFailedInfo.Err, through
	// EventListener.OnShardFailed). The remedy is to start the replica with
	// the shard's values. A shard bootstrapped before the policy was recorded
	// has none to compare against, and each replica applies its own Config.
	ErrSessionPolicyMismatch = rsm.ErrSessionPolicyMismatch

	// ErrDuplicateMemberAddress is returned when an add (RequestAddNode,
	// RequestAddObserver, RequestAddWitness, their *WithIdentity forms and
	// their Sync variants) names a new replica at an address another ACTIVE
	// member of the shard already holds. Routing is per address: this host
	// dials a member at its committed address and learns, replaces and evicts
	// routes by address, so two replica IDs at one address would share one
	// route and the transport's address-scoped checks could not tell them
	// apart. Promoting an observer at its
	// own address is not a duplicate. Remove the current holder first, or use
	// a different address.
	ErrDuplicateMemberAddress = raft.ErrDuplicateMemberAddress

	// ErrDuplicateMemberIdentity is returned when an add (the same methods as
	// ErrDuplicateMemberAddress) would bind a node identity another ACTIVE
	// member of the shard already holds. One identity is one keypair, and the
	// keypair is what every replica authenticates a sender by, so binding it to
	// a second replica ID would give its holder two votes. Unlike addresses
	// there is no co-location exception: two replicas on one machine still need
	// distinct keypairs.
	ErrDuplicateMemberIdentity = raft.ErrDuplicateMemberIdentity

	// ErrMemberIdentityRequired is returned by RequestAddNode,
	// RequestAddObserver and RequestAddWitness — the identity-less forms — on
	// a host with a transport, and by their WithIdentity forms given an empty
	// identity. A member is authorized by its committed node identity and by
	// nothing else, so admitting one without would seat a voter that can never
	// be heard from. See config.Config.RequireMemberIdentities.
	ErrMemberIdentityRequired = raft.ErrMemberIdentityRequired

	// ErrTransferInProgress is returned when a proposal, config change or
	// linearizable read arrives while a leadership transfer is in flight on
	// this shard. The replica IS the leader; it is deliberately not accepting
	// work it may be about to hand off.
	//
	// It is re-exported for the reason ErrPendingConfigChange was mapped: an
	// internal sentinel lives in an internal package, so no caller can match it
	// with errors.Is and every consumer falls through to its own catch-all,
	// reporting a retryable rejection as a fatal error, or matches it with
	// `strings.Contains(err.Error(), "transfer in progress")` — string
	// matching on error text, the shape to avoid.
	//
	// It is Temporary: the transfer completes or times out on its own, and the
	// IDENTICAL request then succeeds. It is NOT MaybeApplied — raft returns it
	// from handleLeaderPropose and handleReadIndex BEFORE the entry enters the
	// log, so nothing was submitted and nothing can commit later.
	ErrTransferInProgress = raft.ErrTransferInProgress
)

// ErrSharedPeerCertificate is returned by StartShard when this host's own TLS
// leaf certificate also covers the host of another member in the initial
// members map, and by the membership-add API (RequestAddNode,
// RequestAddObserver, RequestAddWitness, their *WithIdentity forms and their
// Sync variants) when it covers the host of the replica being added. The
// concrete error is a *SharedPeerCertificateError naming the covered hosts.
//
// The transport authorizes a sender by checking that the address it claims is
// named in its verified certificate, which only means something while every
// node's certificate names that node alone. A wildcard SAN, or one certificate
// carrying every node's SAN, lets any single replica speak for every peer, so
// the shard refuses to start (or the add is refused) until certificates are
// re-issued per node. Replicas on the same machine are exempt: a certificate
// is matched on host alone and cannot tell them apart.
//
// It is the same value the internal transport package returns, so errors.Is
// matches through any wrapping.
var ErrSharedPeerCertificate = transport.ErrSharedPeerCertificate

// SharedPeerCertificateError is the error behind ErrSharedPeerCertificate.
// SelfAddress is this host's advertised Raft address and CoveredPeers the
// other members' hosts its certificate also covers, sorted. It is an alias of
// the transport type, so errors.As into it matches the error StartShard and
// the membership-add API return.
type SharedPeerCertificateError = transport.SharedPeerCertificateError

// ErrMTLSReload is returned by Host.ReloadMTLS when the new certificate
// material was refused and the previous material stays in force. The
// concrete error is a *MTLSReloadError wrapping the check that failed.
var ErrMTLSReload = transport.ErrMTLSReload

// MTLSReloadError is the error behind ErrMTLSReload. Its Err is the failed
// check: ErrIncompleteMTLSConfig, ErrInvalidCertKeyPair, ErrInvalidCACert,
// a *CACertificateParseError, a *NodeIdentityChangedError, a
// *SharedPeerCertificateError, or ErrNoLocalCertificate on a host without a
// transport.
type MTLSReloadError = transport.MTLSReloadError

// ErrNodeIdentityChanged is the cause inside a *MTLSReloadError when the
// reloaded leaf carries a different public key, which would change this
// host's NodeIdentity. The concrete error is a *NodeIdentityChangedError.
var ErrNodeIdentityChanged = transport.ErrNodeIdentityChanged

// NodeIdentityChangedError is the error behind ErrNodeIdentityChanged,
// naming the identity in force and the refused one.
type NodeIdentityChangedError = transport.NodeIdentityChangedError

// ErrNoRevAvailContradiction is the sentinel for a peer certificate refused
// because other parts of it contradict its noRevAvail extension. The concrete
// error is a *NoRevAvailContradictionError.
var ErrNoRevAvailContradiction = transport.ErrNoRevAvailContradiction

// NoRevAvailContradictionError reports a peer certificate that RFC 9608 Section
// 3 makes invalid: it has the noRevAvail extension and also the CA flag, a CRL
// location or an OCSP location. Serial names the certificate and Conflict the
// contradiction. The error of a dial that refused such a peer wraps it, so
// errors.As matches it in the ConnectionInfo.Err of OnConnectionFailed, and
// errors.Is matches ErrNoRevAvailContradiction there.
type NoRevAvailContradictionError = transport.NoRevAvailContradictionError

// PeerVerifier is the host's peer-verification hook, set with
// WithPeerVerifier. Prove returns the proof this node sends on one connection,
// made over binding, the 32-byte TLS exporter value of its direction; the
// proof is at most MaxPeerProofSize bytes and never empty. Verify checks the
// proof the peer sent on the same connection: chain is the peer's verified
// certificate chain, leaf first, and binding the exporter value the peer
// proved over. A nil error accepts the peer. Both calls are bounded by the
// exchange's context (the transport's 5-second dial timeout) and may run concurrently
// for different connections. It is an alias of the transport interface.
type PeerVerifier = transport.PeerVerifier

// MaxPeerProofSize is the largest proof a PeerVerifier may return or a peer
// may send, in bytes.
const MaxPeerProofSize = transport.MaxPeerProofSize

// PeerAuthenticator is the host's hook for the second version of the
// peer-verification exchange, set with WithPeerAuthenticator. Begin is called
// once per connection, on the accepting end when the dialer's request has
// arrived, and returns the calls of that connection. It may run concurrently
// for different connections. The hook must bind every authenticator to its
// connection, through PeerConnection.TLS: the transport cannot check that. It
// is an alias of the transport interface.
type PeerAuthenticator = transport.PeerAuthenticator

// PeerAuthentication is one connection's part of a PeerAuthenticator. Request
// returns the request this end sends, Authenticate the authenticator that
// answers the peer's request, and Verify checks the authenticator the peer
// made for this end's request; a nil error accepts the peer. The calls of one
// connection never overlap, and the exchange's context (the transport's
// 5-second dial timeout) bounds all of them together. It is an alias of the
// transport interface.
type PeerAuthentication = transport.PeerAuthentication

// PeerConnection is what PeerAuthenticator.Begin learns of a connection:
// whether this end dialed it, and its TLS state, with this end's certificate,
// the peer's verified chain and the exporter.
type PeerConnection = transport.PeerConnection

// The largest messages of the second version of the exchange, in bytes. A hook
// that returns a longer one, and a peer that sends one, is refused.
const (
	// MaxPeerRequestSize bounds what PeerAuthentication.Request may return.
	MaxPeerRequestSize = transport.MaxPeerRequestSize
	// MaxPeerAuthenticatorSize bounds what PeerAuthentication.Authenticate
	// may return.
	MaxPeerAuthenticatorSize = transport.MaxPeerAuthenticatorSize
)

// ErrPeerHookConflict is returned by NewHost when WithPeerVerifier and
// WithPeerAuthenticator are both given: a host runs one version of the
// peer-verification exchange. It is the value the internal transport package
// returns for the same conflict.
var ErrPeerHookConflict = transport.ErrPeerHookConflict

// ErrPeerVerification is matched by every *PeerVerificationError: a peer the
// peer-verification exchange refused on one connection. It is the value the
// internal transport package returns, so errors.Is matches through any
// wrapping.
var ErrPeerVerification = transport.ErrPeerVerification

// PeerVerificationError is the error behind ErrPeerVerification: the remote
// address, the direction, the step that refused the peer (Reason) and the
// cause, the hook's own error included. EventListener.OnPeerVerificationFailed
// carries it in ConnectionInfo.Err, and a dial it refused returns it wrapped.
type PeerVerificationError = transport.PeerVerificationError

// PeerVerificationReason names the step of the peer-verification exchange
// that refused a peer.
type PeerVerificationReason = transport.PeerVerificationReason

// The reasons a *PeerVerificationError can carry.
const (
	// PeerVerificationNoProof: the peer sent no proof frame, another frame
	// first, an empty proof or a malformed frame. With a PeerAuthenticator a
	// request or an authenticator is meant, here and below.
	PeerVerificationNoProof = transport.PeerVerificationNoProof
	// PeerVerificationHookRefused: this node's PeerVerifier.Verify or
	// PeerAuthentication.Verify refused the peer's proof.
	PeerVerificationHookRefused = transport.PeerVerificationHookRefused
	// PeerVerificationProveFailed: this node's PeerVerifier.Prove returned an
	// error, an empty proof or one longer than MaxPeerProofSize; or Begin,
	// Request or Authenticate of its PeerAuthenticator returned an error, an
	// empty message or one over its limit.
	PeerVerificationProveFailed = transport.PeerVerificationProveFailed
	// PeerVerificationProofTooLarge: the peer's proof frame declares a proof
	// longer than MaxPeerProofSize, or a request or an authenticator longer
	// than MaxPeerRequestSize or MaxPeerAuthenticatorSize.
	PeerVerificationProofTooLarge = transport.PeerVerificationProofTooLarge
	// PeerVerificationUnknownVersion: the peer's proof carries another version
	// than the one of this node's hook: one end has a PeerVerifier and the
	// other a PeerAuthenticator, or this build does not know the version.
	PeerVerificationUnknownVersion = transport.PeerVerificationUnknownVersion
	// PeerVerificationTimedOut: the exchange did not finish within its bound.
	PeerVerificationTimedOut = transport.PeerVerificationTimedOut
	// PeerVerificationRefusedByPeer: the peer closed the connection because
	// it refused this node's proof.
	PeerVerificationRefusedByPeer = transport.PeerVerificationRefusedByPeer
	// PeerVerificationNoBinding: the connection's TLS state gave no exporter
	// value or no verified peer chain or, with a PeerAuthenticator, named no
	// local certificate.
	PeerVerificationNoBinding = transport.PeerVerificationNoBinding
)

// The remaining causes a *MTLSReloadError can carry, for errors.Is matching.
var (
	// ErrIncompleteMTLSConfig: the material is missing CACert, or both the
	// pre-built Certificate and the Cert/Key pair.
	ErrIncompleteMTLSConfig = transport.ErrIncompleteMTLSConfig

	// ErrInvalidCACert: the CA bundle yields no certificate for the pool.
	ErrInvalidCACert = transport.ErrInvalidCACert

	// ErrNoLocalCertificate: the host has no transport, so it holds no
	// certificate to replace.
	ErrNoLocalCertificate = transport.ErrNoLocalCertificate
)

// Errors built inside the engine, raft and transport packages that reach a
// caller through one of three channels: the result of a proposal whose batch
// failed to apply or persist, config.ShardFailedInfo.Err, and the cause inside
// a *HostInitError from NewHost or StartShard. Each is an alias of the SAME
// value or type the internal package builds, never a copy with the same text,
// so errors.Is and errors.As match through every layer of wrapping without any
// translation. Errors of those packages that cannot reach a caller stay
// internal.
//
// The sentinels ErrShardFailed, ErrSnapshotCorrupt, ErrSnapshotSizeMismatch
// and ErrDecompressionBomb, declared with the others above, are aliases of the
// same kind: the internal error and the public sentinel are one value.
var (
	// ErrApplyGap is the cause inside a *ApplyError when a committed batch
	// does not start at the entry after the last one applied. The missing
	// range can never be re-offered, so the shard is failed rather than left
	// with a hole in its state machine. It reaches the batch's proposals and
	// config.ShardFailedInfo.Err.
	ErrApplyGap = engine.ErrApplyGap

	// ErrSnapshotMetaCorrupt is matched, together with ErrSnapshotCorrupt, by
	// a *SnapshotMetaInvalidError: a recorded snapshot whose snapshot.meta is
	// missing, unreadable, foreign or lacks its integrity fields. It is the
	// cause inside a *HostInitError with Field "snapshot_integrity" from
	// StartShard; a runtime recovery that meets it is rejected rather than failing the shard
	// (see SnapshotError).
	ErrSnapshotMetaCorrupt = engine.ErrSnapshotMetaCorrupt

	// ErrScratchNotUnlinked is the sentinel form of *ScratchUnlinkError: the
	// scratch file an encrypted snapshot is decrypted into could not be
	// unlinked the moment it was created, so no plaintext was written to it.
	// It is the cause inside a *HostInitError with Field "snapshot_decrypt"
	// from StartShard; a runtime recovery that meets it is rejected rather than failing the shard
	// (see SnapshotError).
	ErrScratchNotUnlinked = engine.ErrScratchNotUnlinked

	// ErrUnsupportedSnapshotCompression is returned when a snapshot record
	// names a compression algorithm this binary cannot decompress. It is the
	// cause inside a *HostInitError with Field "snapshot_compression" from
	// StartShard; a runtime recovery that meets it is rejected rather than failing the shard
	// (see SnapshotError).
	ErrUnsupportedSnapshotCompression = engine.ErrUnsupportedSnapshotCompression

	// ErrCorruptConfigEntry is returned when a COMMITTED config change or
	// bootstrap membership entry does not decode. Every peer can read those
	// bytes and this replica cannot, so there is no local repair. It is the
	// cause inside a *HostInitError with Field "config_replay" or
	// "membership_reconstruct" from StartShard, and inside the *CommitError in
	// config.ShardFailedInfo.Err when the commit pipeline meets the entry.
	ErrCorruptConfigEntry = raft.ErrCorruptConfigEntry

	// ErrEntropyUnavailable is the cause inside a *HostInitError with Field
	// "peer" from StartShard when crypto/rand could not seed the Raft peer's
	// election-timeout randomization.
	ErrEntropyUnavailable = raft.ErrEntropyUnavailable

	// ErrCACertificateParse is the sentinel form of *CACertificateParseError,
	// the cause inside a *HostInitError with Field "transport" from NewHost.
	ErrCACertificateParse = transport.ErrCACertificateParse

	// ErrInvalidCertKeyPair is the cause inside a *HostInitError with Field
	// "transport" from NewHost when the node's TLS leaf cannot be parsed: a
	// pre-built TransportConfig.MTLSConfig.Certificate whose first DER block
	// is not an X.509 certificate.
	ErrInvalidCertKeyPair = transport.ErrInvalidCertKeyPair
)

// ApplyError reports a committed batch the state machine could not apply:
// SM.Update returned an error, an entry failed to decompress, or the batch did
// not continue from the last applied entry (ErrApplyGap). Err is the cause —
// the state machine's own error, a *DecompressError, ErrDecompressionBomb or
// ErrApplyGap. The shard is failed: every proposal in the batch receives the
// *ApplyError, and it is config.ShardFailedInfo.Err. It does not match
// ErrShardFailed; Err is the more specific answer.
type ApplyError = engine.ApplyError

// SMPanicError reports a state machine that panicked while applying a batch
// or during snapshot recovery. Value is the recovered panic value and Stack
// the goroutine stack. The shard is failed: it is config.ShardFailedInfo.Err
// and matches ErrShardFailed. The proposals of a batch whose apply panicked
// receive it wrapped in *MaybeAppliedError, not ErrShardFailed itself.
type SMPanicError = engine.SMPanicError

// SnapshotSavePanicError reports a state machine whose SaveSnapshot panicked.
// Value is the recovered panic value and Stack the goroutine stack. The shard
// is NOT failed — a save only reads the state machine — so it does not match
// ErrShardFailed. RequestSnapshot's caller receives it as the Err of a
// *SnapshotFailedError, like any other failed save.
type SnapshotSavePanicError = engine.SnapshotSavePanicError

// SaveStateError reports a batch whose Raft state and entries could not be
// persisted to the LogDB after every retry. Err is the LogDB error. The shard
// is failed: every proposal in the batch receives the *SaveStateError, and it
// is config.ShardFailedInfo.Err.
type SaveStateError = engine.SaveStateError

// CommitError reports a batch the Raft peer could not commit after it was
// persisted: the log reader refused the entries or snapshot, or a committed
// config entry did not decode (ErrCorruptConfigEntry). Err is the cause. The
// shard is failed: every proposal in the batch receives the *CommitError, and
// it is config.ShardFailedInfo.Err.
type CommitError = engine.CommitError

// WorkerPanicError reports a step worker that panicked while a snapshot
// install it had in hand was in progress, leaving raft's state unknown. The
// shard owning that install is failed with it as config.ShardFailedInfo.Err.
type WorkerPanicError = engine.WorkerPanicError

// SnapshotError reports a snapshot save (Save true) or recovery (Save false)
// that failed inside the engine's snapshot pool. Err is the cause, which may
// be any of the snapshot sentinels and types in this file. It is
// config.ShardFailedInfo.Err for a recovery that failed once the state
// machine's RecoverFromSnapshot was invoked, which fails the shard. A recovery
// that fails before that (reading the snapshot record, verifying, decrypting or
// decompressing the artifact, resolving the barrier) has not touched the state
// machine: it is rejected, logged at ERROR and reported through
// OnSnapshotRejected with its cause as config.SnapshotInfo.Err, the shard keeps
// running, and the engine re-drives the recovery; the last rejected attempt
// fails the shard with a *SnapshotRecoveryExhaustedError. A failed save does not fail
// the shard and fires no OnShardFailed: it is logged, and a SyncRequestSnapshot
// caller receives it as a *SnapshotFailedError.
type SnapshotError = engine.SnapshotError

// SnapshotRecoveryBehindError reports a snapshot recovery abandoned because
// the Raft log never reached the snapshot's index within the wait budget. The
// state machine was not touched, so the recovery is rejected rather than
// failing the shard (see SnapshotError).
type SnapshotRecoveryBehindError = engine.SnapshotRecoveryBehindError

// SnapshotRecoveryPanicError reports a snapshot recovery that panicked before
// the state machine's RecoverFromSnapshot was invoked. Value is the recovered
// panic value and Stack the goroutine stack. The state machine was not
// touched, so it does not match ErrShardFailed: the recovery is rejected and
// re-driven. It is config.SnapshotInfo.Err of that OnSnapshotRejected, and the
// cause inside a *SnapshotRecoveryExhaustedError when it was the last attempt.
type SnapshotRecoveryPanicError = engine.SnapshotRecoveryPanicError

// SnapshotRecoveryExhaustedError reports a shard failed because every attempt
// to recover a snapshot its Raft log adopted was rejected before the state
// machine restore began: the engine re-drives a rejected recovery with backoff
// and fails the shard after the last attempt of one continuous episode of
// holding entries, whatever snapshot each attempt was made against. Attempts is
// how many were made, SnapshotIndex the snapshot the last one was made
// against, and Err its cause, reachable with errors.Is and errors.As. It is
// config.ShardFailedInfo.Err.
type SnapshotRecoveryExhaustedError = engine.SnapshotRecoveryExhaustedError

// SnapshotEncryptError reports a snapshot frame that could not be encrypted
// or decrypted; Op names the step and Err the cause (ErrSnapshotCorrupt for a
// damaged artifact). It is the cause inside a *HostInitError with Field
// "snapshot_decrypt" from StartShard and inside the *SnapshotFailedError a
// failed save returns to its requester; a runtime recovery that meets it is
// rejected rather than failing the shard (see SnapshotError).
type SnapshotEncryptError = engine.SnapshotEncryptError

// SnapshotMetaInvalidError reports a recorded snapshot whose snapshot.meta
// cannot vouch for the data file beside it. Dir is the snapshot directory and
// Err the underlying cause, if any. It matches ErrSnapshotCorrupt and
// ErrSnapshotMetaCorrupt; see ErrSnapshotMetaCorrupt for where it is returned.
type SnapshotMetaInvalidError = engine.SnapshotMetaInvalidError

// ScratchUnlinkError is the error behind ErrScratchNotUnlinked. Path is the
// scratch file and Err the refused unlink.
type ScratchUnlinkError = engine.ScratchUnlinkError

// DecompressError is the cause inside a *ApplyError when a committed entry's
// snappy payload does not decode. Err is the decoder's error.
type DecompressError = raft.DecompressError

// CACertificateParseError is the error behind ErrCACertificateParse, returned
// by NewHost (inside a *HostInitError with Field "transport") when
// TransportConfig.RevocationConfig is set and the CA bundle has a block that
// does not parse, no CERTIFICATE block, or no certificate able to act as an
// issuer. Reason names the failure and Err the parse error, if any.
type CACertificateParseError = transport.CACertificateParseError

// NotLeaderError is returned when a proposal targets a non-leader node.
// It carries the current leader's identity so clients can redirect
// immediately without a separate ShardInfo() call.
type NotLeaderError struct {
	ShardID       uint64
	LeaderID      uint64 // 0 if no known leader
	LeaderAddress string // empty if no known leader
}

// Error returns a human-readable description of the not-leader condition.
func (e *NotLeaderError) Error() string {
	if e.LeaderID == 0 {
		return fmt.Sprintf("quicraft: not leader for shard %d, leader unknown", e.ShardID)
	}
	return fmt.Sprintf(
		"quicraft: not leader for shard %d, leader is replica %d at %s",
		e.ShardID, e.LeaderID, e.LeaderAddress,
	)
}

// Is reports whether target matches the sentinel ErrNotLeader error.
// This enables errors.Is(notLeaderErr, ErrNotLeader) to return true.
func (e *NotLeaderError) Is(target error) bool {
	return target == ErrNotLeader
}

// LeaderUnavailableError is returned by ExecuteOnLeader when its context ended
// before a leader answered while the shard had no leader (Cause ErrNoLeader)
// or a leadership change was in flight (Cause ErrLeadershipChanged). Err is
// ErrTimeout or ErrCanceled, from the context. errors.Is matches both.
type LeaderUnavailableError struct {
	ShardID uint64
	Cause   error
	Err     error
}

// Error returns a human-readable description naming the cause and how the
// request's context ended.
func (e *LeaderUnavailableError) Error() string {
	return fmt.Sprintf("quicraft: shard %d: %v: %v", e.ShardID, e.Cause, e.Err)
}

// Unwrap returns the cause and the context error, so errors.Is matches
// ErrNoLeader or ErrLeadershipChanged, and ErrTimeout or ErrCanceled.
func (e *LeaderUnavailableError) Unwrap() []error {
	return []error{e.Cause, e.Err}
}

// LeaderHandlerError is returned by ExecuteOnLeader when the leader's
// LeaderHandler ran and returned an error, or panicked, or returned a reply
// larger than the shard's payload limit. The request WAS executed, by
// replica LeaderID under Term. Message is the error's text: an error crosses
// the transport as text, so a caller on the leader and a caller on a follower
// receive the same value.
type LeaderHandlerError struct {
	ShardID  uint64
	LeaderID uint64
	Term     uint64
	Message  string
}

// Error returns the handler's error text with the shard, leader and term it
// was executed under.
func (e *LeaderHandlerError) Error() string {
	return fmt.Sprintf("quicraft: leader handler for shard %d failed on replica %d in term %d: %s",
		e.ShardID, e.LeaderID, e.Term, e.Message)
}

// EntryTooLargeError is returned when a proposal exceeds the configured
// MaxEntrySize. It includes the actual size and the limit for diagnostics.
type EntryTooLargeError struct {
	Size    uint64
	MaxSize uint64
}

// Error returns a human-readable description including size details.
func (e *EntryTooLargeError) Error() string {
	return fmt.Sprintf(
		"quicraft: entry too large (%d bytes, max %d bytes)",
		e.Size, e.MaxSize,
	)
}

// Is reports whether target matches the sentinel ErrEntryTooLarge error.
func (e *EntryTooLargeError) Is(target error) bool {
	return target == ErrEntryTooLarge
}

// SnapshotTooLargeError is returned when an imported snapshot artifact
// exceeds the configured MaxSnapshotSize. MaxSize is the configured limit;
// the artifact is rejected as soon as the limit is exceeded, so its full
// size is not known and is not reported.
type SnapshotTooLargeError struct {
	ShardID uint64
	MaxSize uint64
}

// Error returns a human-readable description including the limit.
func (e *SnapshotTooLargeError) Error() string {
	return fmt.Sprintf(
		"quicraft: snapshot for shard %d exceeds the maximum snapshot size of %d bytes",
		e.ShardID, e.MaxSize,
	)
}

// Is reports whether target matches the sentinel ErrSnapshotTooLarge error.
func (e *SnapshotTooLargeError) Is(target error) bool {
	return target == ErrSnapshotTooLarge
}

// BusyError is returned when the in-memory log exceeds MaxInMemLogSize
// for a specific shard, or when the global rate limiter triggers. It
// carries diagnostic information about the current and maximum sizes.
// The optional message field allows global-level busy errors (e.g.,
// ErrSystemBusy) to carry a distinct message while still satisfying
// errors.Is(err, ErrBusy).
type BusyError struct {
	ShardID     uint64
	CurrentSize uint64
	MaxSize     uint64
	message     string // override message; if empty, default format is used
}

// Error returns a human-readable description including shard and size details.
// If a custom message was set (e.g., for the global rate limiter sentinel),
// it is returned verbatim.
func (e *BusyError) Error() string {
	if e.message != "" {
		return e.message
	}
	return fmt.Sprintf(
		"quicraft: system busy for shard %d (current %d bytes, max %d bytes)",
		e.ShardID, e.CurrentSize, e.MaxSize,
	)
}

// Is reports whether target matches the sentinel ErrBusy error.
func (e *BusyError) Is(target error) bool {
	return target == ErrBusy
}

// SnapshotSendError is returned when a snapshot send operation fails.
// It carries the shard ID, target replica, and the failing operation.
type SnapshotSendError struct {
	ShardID   uint64
	ReplicaID uint64
	Op        string
	Err       error
}

// Error returns a human-readable description of the snapshot send failure.
func (e *SnapshotSendError) Error() string {
	return fmt.Sprintf(
		"quicraft: snapshot send %s failed for shard %d replica %d: %v",
		e.Op, e.ShardID, e.ReplicaID, e.Err,
	)
}

// Unwrap returns the underlying error.
func (e *SnapshotSendError) Unwrap() error {
	return e.Err
}

// SnapshotReceiveError is returned when a snapshot receive operation fails.
// It carries the shard ID, replica ID, and the failing operation.
type SnapshotReceiveError struct {
	ShardID   uint64
	ReplicaID uint64
	Op        string
	Err       error
}

// Error returns a human-readable description of the snapshot receive failure.
func (e *SnapshotReceiveError) Error() string {
	return fmt.Sprintf(
		"quicraft: snapshot receive %s failed for shard %d replica %d: %v",
		e.Op, e.ShardID, e.ReplicaID, e.Err,
	)
}

// Unwrap returns the underlying error.
func (e *SnapshotReceiveError) Unwrap() error {
	return e.Err
}

// SnapshotChunkError is the cause inside a SnapshotReceiveError with Op
// "validate" when the chunk set a sender delivered is not one snapshot:
// a chunk whose identity fields disagree with chunk 0, a ChunkCount that
// disagrees with what arrived, an ID out of range or repeated, or an ID
// missing from the set. ChunkID is the offending chunk (or the missing one)
// and ChunkCount the number received; Reason says which rule failed.
type SnapshotChunkError struct {
	ChunkID    uint64
	ChunkCount uint64
	Reason     string
}

// Error returns a human-readable description of the chunk-set defect.
func (e *SnapshotChunkError) Error() string {
	return fmt.Sprintf("quicraft: snapshot chunk %d of %d: %s", e.ChunkID, e.ChunkCount, e.Reason)
}

// SnapshotSizeMismatchError is the cause inside a SnapshotReceiveError with
// Op "validate" when the bytes reassembled from a snapshot's chunks do not
// add up to the FileSize the first chunk declared: a chunk was truncated in
// transit, or the declared size was forged. Either way the artifact is not
// used.
type SnapshotSizeMismatchError struct {
	Declared uint64
	Actual   uint64
}

// Error returns a human-readable description of the size mismatch.
func (e *SnapshotSizeMismatchError) Error() string {
	return fmt.Sprintf("quicraft: snapshot reassembled size %d does not match declared FileSize %d", e.Actual, e.Declared)
}

// Is reports whether target is ErrSnapshotSizeMismatch, so a caller matching
// the sentinel finds a size mismatch however it was detected.
func (e *SnapshotSizeMismatchError) Is(target error) bool {
	return target == ErrSnapshotSizeMismatch
}

// SnapshotFailedError reports a snapshot operation the engine's snapshot pool
// could not complete. It is the public face of the engine-internal snapshot
// error: RequestSnapshot's RequestState carries it rather than the internal
// error verbatim, so a caller of SyncRequestSnapshot has an errors.Is or
// errors.As it can write against the failure instead of string matching.
//
// Only the RECOVERY direction claims a sentinel. Installing an artifact into
// the state machine is what ErrSnapshotRecoveryFailed describes, so a recovery
// failure matches it; a SAVE failure has no sentinel and deliberately claims
// none, because inventing one would say more about the failure than the host
// knows. Both directions keep the underlying cause reachable through Unwrap,
// which is what preserves the barrier sentinels (ErrShardBarrierUnresolved,
// ErrSnapshotBarrierSealed) that the engine already fails with by public
// identity.
type SnapshotFailedError struct {
	ShardID   uint64
	ReplicaID uint64
	// Recovery is true when the failed operation was installing an artifact
	// into the state machine, false when it was writing one out.
	Recovery bool
	// Err is the underlying engine failure.
	Err error
}

// Error returns a human-readable description of the snapshot failure.
func (e *SnapshotFailedError) Error() string {
	op := "save"
	if e.Recovery {
		op = "recovery"
	}
	return fmt.Sprintf(
		"quicraft: snapshot %s failed for shard %d replica %d: %v",
		op, e.ShardID, e.ReplicaID, e.Err,
	)
}

// Unwrap returns the underlying engine failure.
func (e *SnapshotFailedError) Unwrap() error { return e.Err }

// Is reports whether target matches ErrSnapshotRecoveryFailed. Only a recovery
// failure matches; a save failure has no sentinel of its own.
func (e *SnapshotFailedError) Is(target error) bool {
	return e.Recovery && target == ErrSnapshotRecoveryFailed
}

// CorruptConfigEntryError reports a COMMITTED config-carrying entry whose
// payload this binary cannot decode, detected by the Host's routing mirror of
// the membership fold. It is terminal: the shard's failure latch is tripped
// and the error is delivered through EventListener.OnShardFailed.
//
// The bytes are replicated state every peer can read and this replica cannot,
// so there is no local repair. It is the host-side counterpart of
// raft.ErrCorruptConfigEntry, and recovery has always treated the same input the
// same way (ReconstructMembership returns it and StartShard aborts).
type CorruptConfigEntryError struct {
	// ShardID is the shard whose committed entry failed to decode.
	ShardID uint64
	// Index is the log index of that entry.
	Index uint64
	// Kind names which payload it was — "config change" or "bootstrap
	// membership" — because the two have different remedies.
	Kind string
	// Err is the decode failure from pkg/proto.
	Err error
}

// Error returns a human-readable description of the corrupt committed entry.
func (e *CorruptConfigEntryError) Error() string {
	return fmt.Sprintf(
		"quicraft: committed %s entry at index %d of shard %d does not decode: %v",
		e.Kind, e.Index, e.ShardID, e.Err,
	)
}

// Unwrap returns the underlying decode error.
func (e *CorruptConfigEntryError) Unwrap() error {
	return e.Err
}

// UnauthorizedMessageError is returned when a message is received from
// a replica that is not a member of the target shard. This prevents
// compromised nodes from injecting messages into shards they do not
// belong to, enforcing per-shard message authorization at the transport
// boundary.
type UnauthorizedMessageError struct {
	ShardID uint64
	From    uint64
	MsgType uint64
}

// Error returns a human-readable description of the unauthorized message.
func (e *UnauthorizedMessageError) Error() string {
	return fmt.Sprintf(
		"quicraft: unauthorized message from replica %d to shard %d (type=%d)",
		e.From, e.ShardID, e.MsgType,
	)
}

// SessionError is returned when a session operation fails. It carries
// the client ID and operation name for diagnostics.
type SessionError struct {
	ClientID uint64
	Op       string
	Err      error
}

// Error returns a human-readable description of the session error.
func (e *SessionError) Error() string {
	return fmt.Sprintf(
		"quicraft: session %s failed for client %d: %v",
		e.Op, e.ClientID, e.Err,
	)
}

// Unwrap returns the underlying error.
func (e *SessionError) Unwrap() error {
	return e.Err
}

// SessionExpiredError is returned when a session-managed proposal references
// a clientID whose session is no longer registered. It carries the ClientID
// and ShardID for diagnostics and client-side retry logic.
type SessionExpiredError struct {
	ShardID  uint64
	ClientID uint64
}

// Error returns a human-readable description of the expired session.
func (e *SessionExpiredError) Error() string {
	return fmt.Sprintf(
		"quicraft: session expired for client %d on shard %d",
		e.ClientID, e.ShardID,
	)
}

// Is reports whether target matches the sentinel ErrSessionExpired error.
// This enables errors.Is(sessionExpiredErr, ErrSessionExpired) to return true.
func (e *SessionExpiredError) Is(target error) bool {
	return target == ErrSessionExpired
}

// ShardNotStoppedError is returned when RemoveData is called for a shard/replica
// pair that is still loaded on this host. The shard must be stopped first.
type ShardNotStoppedError struct {
	ShardID   uint64
	ReplicaID uint64
}

// Error returns a human-readable description.
func (e *ShardNotStoppedError) Error() string {
	return fmt.Sprintf(
		"quicraft: shard %d replica %d is still running, stop it first",
		e.ShardID, e.ReplicaID,
	)
}

// Is reports whether target matches the sentinel ErrShardNotStopped error.
func (e *ShardNotStoppedError) Is(target error) bool {
	return target == ErrShardNotStopped
}

// ReplicaRetiredError is returned when StartShard targets a replica whose
// data Host.RemoveData removed on this host (ImportSnapshot, which imports into
// a replica that has data on this host, finds none and returns
// ErrShardNotFound, or this error should a record for it remain). RemoveData retires
// the replica ID: Raft never lets a removed replica return under the same ID,
// because its term and vote are gone with its data and it could vote twice in
// one term — and a vote it had promised a leader's read lease is gone with
// them. Rejoin the shard under a new replica ID.
type ReplicaRetiredError struct {
	ShardID   uint64
	ReplicaID uint64
}

// Error returns a human-readable description.
func (e *ReplicaRetiredError) Error() string {
	return fmt.Sprintf(
		"quicraft: shard %d replica %d was retired by RemoveData; rejoin under a new replica ID",
		e.ShardID, e.ReplicaID,
	)
}

// Is reports whether target matches the sentinel ErrReplicaRetired error.
func (e *ReplicaRetiredError) Is(target error) bool {
	return target == ErrReplicaRetired
}

// ReplicaNotFoundError is returned when an operation targets a replica ID
// that does not match the replica running on this host for the given shard.
type ReplicaNotFoundError struct {
	ShardID   uint64
	ReplicaID uint64
}

// Error returns a human-readable description.
func (e *ReplicaNotFoundError) Error() string {
	return fmt.Sprintf(
		"quicraft: replica %d not found on shard %d on this host",
		e.ReplicaID, e.ShardID,
	)
}

// Is reports whether target matches the sentinel ErrReplicaNotFound error.
func (e *ReplicaNotFoundError) Is(target error) bool {
	return target == ErrReplicaNotFound
}

// StaleConfigChangeError is returned when a config change request carries
// a ConfigChangeID that does not match the shard's current configuration
// version. This prevents stale config changes from being proposed when
// two clients race to modify the membership.
type StaleConfigChangeError struct {
	ShardID  uint64
	Expected uint64
	Got      uint64
}

// Error returns a human-readable description.
func (e *StaleConfigChangeError) Error() string {
	return fmt.Sprintf(
		"quicraft: stale config change on shard %d: expected ConfigChangeID %d, got %d",
		e.ShardID, e.Expected, e.Got,
	)
}

// Is reports whether target matches the sentinel ErrStaleConfigChange error.
func (e *StaleConfigChangeError) Is(target error) bool {
	return target == ErrStaleConfigChange
}

// LoopPanicError is returned when a background loop (key rotation,
// pending sweep) recovers from a panic. It captures the loop name,
// the recovered value, and the stack trace for diagnostics.
type LoopPanicError struct {
	LoopName string
	Value    any
	Stack    []byte
}

// Error returns a human-readable description of the loop panic.
func (e *LoopPanicError) Error() string {
	return fmt.Sprintf(
		"quicraft: %s loop panicked: %v",
		e.LoopName, e.Value,
	)
}

// EmptyMembersError is returned when StartShard is called with join=false
// and an empty members map. A non-joining shard requires at least one
// initial member to form a quorum.
type EmptyMembersError struct {
	ShardID uint64
}

// Error returns a human-readable description.
func (e *EmptyMembersError) Error() string {
	return fmt.Sprintf(
		"quicraft: shard %d cannot start with empty members (join=false)",
		e.ShardID,
	)
}

// SelfNotInMembersError is returned when StartShard is called with
// join=false and the configured ReplicaID is not present in the
// initial members map. The local replica must be a member of the
// initial cluster configuration.
type SelfNotInMembersError struct {
	ShardID   uint64
	ReplicaID uint64
}

// Error returns a human-readable description.
func (e *SelfNotInMembersError) Error() string {
	return fmt.Sprintf(
		"quicraft: replica %d not found in initial members for shard %d",
		e.ReplicaID, e.ShardID,
	)
}

// InvalidMemberError is returned when a member in the initial members
// map has an invalid replicaID (zero) or an empty address.
type InvalidMemberError struct {
	ShardID   uint64
	ReplicaID uint64
	Address   string
	Reason    string
}

// Error returns a human-readable description.
func (e *InvalidMemberError) Error() string {
	return fmt.Sprintf(
		"quicraft: invalid member in shard %d: replica %d address %q: %s",
		e.ShardID, e.ReplicaID, e.Address, e.Reason,
	)
}

// Is reports whether target matches the sentinel ErrInvalidMember error.
func (e *InvalidMemberError) Is(target error) bool {
	return target == ErrInvalidMember
}

// ErrNonVotingRoleInMembers is the sentinel for *NonVotingRoleInMembersError.
var ErrNonVotingRoleInMembers = errors.New(
	"quicraft: a witness or observer cannot be bootstrapped through the initial members map")

// WireVersionMismatchError is the Raft layer's refusal of a peer whose
// advertised wire versions cannot interoperate with this host's window
// (Host.WireWindow): the batch's BinVer is not a member of the window, or the
// peer's MaxBinVer is below the window's Previous, so the peer could not read
// what this host sends. Every message of such a batch is dropped before the
// shard inbox, raft step, elections and the leader-exec router. The refusal
// lasts only while the peer's values stay outside the window: a peer that
// comes back inside it is accepted again with no restart.
//
// errors.Is(err, proto.ErrUnsupportedVersion) is true.
type WireVersionMismatchError struct {
	// ShardID is the shard the refused messages were addressed to.
	ShardID uint64
	// From is the replica ID of the sender whose messages were refused.
	From uint64
	// PeerBinVer is the wire version the peer stamped on the batch.
	PeerBinVer uint64
	// PeerMaxBinVer is the newest wire version the peer advertises it reads.
	PeerMaxBinVer uint64
	// HasPeerMaxBinVer is true when PeerMaxBinVer was read from the peer's
	// batch header; a payload too short to carry it leaves it false, and
	// Error then names no maximum.
	HasPeerMaxBinVer bool
	// Local is this host's wire window.
	Local proto.WireWindow

	// Source is the remote address of the connection the refused traffic
	// arrived on, set when the transport refused it before the batch was
	// parsed; ShardID and From are then zero.
	Source string
	// Frame is true when the refusal was of the frame header's version, not
	// the batch's; the three fields below are then set.
	Frame bool
	// PeerFrameVersion is the frame version the peer sent.
	PeerFrameVersion uint8
	// LocalFrameCurrent is the current version of this host's frame window.
	LocalFrameCurrent uint8
	// LocalFramePrevious is the previous version of this host's frame window.
	LocalFramePrevious uint8
}

// Error names both sides' versions.
func (e *WireVersionMismatchError) Error() string {
	if e.Frame {
		return fmt.Sprintf("quicraft: peer %s speaks frame version %d, "+
			"outside this host's frame window {current %d, previous %d}",
			e.Source, e.PeerFrameVersion, e.LocalFrameCurrent, e.LocalFramePrevious)
	}
	speaks := fmt.Sprintf("speaks wire version %d", e.PeerBinVer)
	if e.HasPeerMaxBinVer {
		speaks += fmt.Sprintf(" (reads up to %d)", e.PeerMaxBinVer)
	}
	if e.Source != "" && e.ShardID == 0 && e.From == 0 {
		return fmt.Sprintf("quicraft: peer %s %s, outside this host's wire window {current %d, previous %d}",
			e.Source, speaks, e.Local.Current, e.Local.Previous)
	}
	return fmt.Sprintf("quicraft: shard %d replica %d %s, outside this host's wire window {current %d, previous %d}",
		e.ShardID, e.From, speaks, e.Local.Current, e.Local.Previous)
}

// Is reports whether target is proto.ErrUnsupportedVersion.
func (e *WireVersionMismatchError) Is(target error) bool {
	return target == proto.ErrUnsupportedVersion
}

// ErrNextWireWindowOutsideTest is the sentinel for
// NextWireWindowOutsideTestError. Use errors.Is to match.
var ErrNextWireWindowOutsideTest = &NextWireWindowOutsideTestError{}

// NextWireWindowOutsideTestError is returned by NewHost when
// WithNextWireWindow is given in a binary that is not a test binary. The
// option emulates the next build's wire window, which a release binary
// never runs, so it is allowed only under `go test`.
type NextWireWindowOutsideTestError struct{}

// Error returns a human-readable description naming the option.
func (e *NextWireWindowOutsideTestError) Error() string {
	return "quicraft: WithNextWireWindow is allowed only in test binaries; it emulates the next build's wire window"
}

// Is reports whether target matches this error type.
func (e *NextWireWindowOutsideTestError) Is(target error) bool {
	_, ok := target.(*NextWireWindowOutsideTestError)
	return ok
}

// NonVotingRoleInMembersError is returned by Host.StartShard when the local
// replica is configured as a witness (Config.IsWitness) or an observer
// (Config.IsObserver) and also appears in the initial members map.
//
// The members map seeds proto.Membership.Addresses — the FULL VOTER set — and
// membership is REPLICATED state: every peer seeds the same replica into its
// own Addresses from its own copy of that map, so one replica cannot
// unilaterally hold a different role for itself than its peers hold for it.
// A witness bootstrapped this way is therefore a full voter everywhere:
//
//   - the leader replicates FULL entry payloads to it (sendAppend), never the
//     metadata-only entries sendWitnessAppend produces for
//     Membership.Witnesses, so it consumes the disk of a full replica;
//   - it counts as a full replica for the replicated
//     RequireFullReplicaMajority policy, inflating the shard's apparent
//     durability;
//   - the only behaviour that still looks like a witness is this host's local
//     propose/read gate, which refuses exactly the reads the operator expects
//     the replica to serve;
//   - and the raft layer permanently latches the disagreement (roleMismatch),
//     after which the replica can neither campaign nor serve reads.
//
// An observer bootstrapped this way is likewise a full VOTER, on this replica
// as much as on every other: Config.IsObserver is only an initial hint and
// yields to a membership that names the replica, so it votes, campaigns and is
// counted in every quorum. The operator asks for a non-voting learner and
// silently gets a voter — the voting set is larger than the operator believes,
// so the shard tolerates fewer failures than intended.
//
// The supported flow is the two-step one etcd and dragonboat use for learners:
// bootstrap the full voters, then start the witness/observer with join=true and
// add it with Host.RequestAddWitness / Host.RequestAddObserver, which writes it
// into Membership.Witnesses / Membership.Observers through a committed config
// change every replica applies identically.
type NonVotingRoleInMembersError struct {
	ShardID   uint64
	ReplicaID uint64
	// Role is the non-voting role the local Config declared: "witness" or
	// "observer". Config.Validate already rejects both at once.
	Role string
}

// Error returns a human-readable description.
func (e *NonVotingRoleInMembersError) Error() string {
	return fmt.Sprintf(
		"quicraft: shard %d replica %d is configured as a %s but is listed in the initial "+
			"members map, which seeds the full voting membership; bootstrap the voters "+
			"first, then start this replica with join=true and add it through a config change",
		e.ShardID, e.ReplicaID, e.Role,
	)
}

// Is reports whether target matches the sentinel ErrNonVotingRoleInMembers.
func (e *NonVotingRoleInMembersError) Is(target error) bool {
	return target == ErrNonVotingRoleInMembers
}

// TypeAssertionError is returned when a type assertion fails on data
// retrieved from sync.Map or other interface{} sources. This indicates
// an internal programming error where the stored type does not match
// the expected type.
type TypeAssertionError struct {
	Context      string // description of where the assertion occurred
	ExpectedType string // the type that was expected
	ActualValue  any    // the actual value retrieved (may be nil)
}

// Error returns a human-readable description of the type assertion failure.
func (e *TypeAssertionError) Error() string {
	return fmt.Sprintf(
		"quicraft: type assertion failed in %s: expected %s, got %T",
		e.Context, e.ExpectedType, e.ActualValue,
	)
}

// ErrImportLayoutUnknown is the sentinel for
// *ImportLayoutUnknownError.
var ErrImportLayoutUnknown = errors.New("quicraft: snapshot import cannot determine the shard's on-disk layout")

// ImportLayoutUnknownError is returned by Host.ImportSnapshot when the
// shard's snapshot-tree root can be neither discovered nor asserted.
//
// StartShard records Config.DataDir in the shard's LogDB bootstrap record, so
// the layout is normally discovered. A replica that joined before StartShard
// recorded joins has no bootstrap record; in that case the import must be told explicitly with WithImportDataDir
// (pass "" to assert the shard has no DataDir).
//
// It fails closed rather than assuming NodeHostDir because a wrong assumption
// is silent and destructive: the artifact lands outside the tree that snapshot
// garbage collection and the DEK purge-floor scan enumerate, so the next
// PurgeEpochsBefore destroys the key it needs and the restore is unrecoverable.
type ImportLayoutUnknownError struct {
	ShardID   uint64
	ReplicaID uint64
}

// Error returns a human-readable description of the unknown layout.
func (e *ImportLayoutUnknownError) Error() string {
	return fmt.Sprintf(
		"quicraft: shard %d replica %d has no recorded DataDir; pass WithImportDataDir "+
			"to state the shard's Config.DataDir (or WithImportDataDir(\"\") if it has none)",
		e.ShardID, e.ReplicaID,
	)
}

// Is reports whether target matches the sentinel ErrImportLayoutUnknown.
func (e *ImportLayoutUnknownError) Is(target error) bool {
	return target == ErrImportLayoutUnknown
}

// ErrImportMembershipInvalid is the sentinel for *ImportMembershipInvalidError.
var ErrImportMembershipInvalid = errors.New("quicraft: snapshot import membership override is not usable")

// ImportMembershipInvalidError is returned by Host.ImportSnapshot when the
// membership passed to WithImportMembership cannot be used.
//
// The override is the one import input that can silently destroy committed
// data — it rewrites the shard's configuration, discarding whatever the
// excluded replicas held. Every plausible operator mistake (an address left
// off, the local replica omitted, a map copied stale from a runbook) therefore
// gets refused by name instead of resolved, because a configuration accepted by
// accident is not detectable afterwards: the shard simply comes up missing
// writes it once acknowledged.
type ImportMembershipInvalidError struct {
	ShardID   uint64
	ReplicaID uint64
	// Reason states which rule the supplied membership broke.
	Reason string
}

// Error returns a human-readable description of the unusable membership.
func (e *ImportMembershipInvalidError) Error() string {
	return fmt.Sprintf(
		"quicraft: shard %d replica %d: WithImportMembership rejected: %s",
		e.ShardID, e.ReplicaID, e.Reason,
	)
}

// Is reports whether target matches the sentinel ErrImportMembershipInvalid.
func (e *ImportMembershipInvalidError) Is(target error) bool {
	return target == ErrImportMembershipInvalid
}

// ErrImportMembershipUnsafe is the sentinel for *ImportMembershipUnsafeError.
var ErrImportMembershipUnsafe = errors.New("quicraft: snapshot import with a new member list is unsafe on this replica")

// ImportMembershipUnsafeError is returned by Host.ImportSnapshot when
// WithImportMembership is asked for a member list that cannot be restarted
// safely: one naming more replicas than the importing one, or an importing
// replica whose log goes past the snapshot.
//
// A rewritten member list is safe only when exactly one replica starts from
// it, and that replica holds nothing the snapshot does not. Several replicas
// restarted from one list can each elect under it while holding different
// logs, and a replica whose log runs past the snapshot keeps entries, and the
// votes it cast for them, that the new configuration never agreed on. The
// import is refused before anything is written.
//
// The remedy is the same for both: import under a new replica ID as the only
// member, on a host holding no data for the shard, then add the other replicas
// back, with new IDs, one at a time. Keep every surviving replica's data until
// the restored data has been checked: its log may hold the last copy of a
// committed write.
type ImportMembershipUnsafeError struct {
	// ShardID is the shard the import was for.
	ShardID uint64
	// ReplicaID is the importing replica.
	ReplicaID uint64
	// Reason states which of the two rules the import broke.
	Reason string
}

// Error returns a description of the refusal and its remedy.
func (e *ImportMembershipUnsafeError) Error() string {
	return fmt.Sprintf(
		"quicraft: shard %d replica %d: WithImportMembership refused: %s; import under a "+
			"new replica ID as the only member on a host holding no data for the shard, then "+
			"add the other replicas back with new IDs one at a time; keep every surviving "+
			"replica's data until the restored data has been checked",
		e.ShardID, e.ReplicaID, e.Reason,
	)
}

// Is reports whether target matches the sentinel ErrImportMembershipUnsafe.
func (e *ImportMembershipUnsafeError) Is(target error) bool {
	return target == ErrImportMembershipUnsafe
}

// LostExportRefusal is the reason ExportLostReplica refuses a replica.
type LostExportRefusal uint8

// The refusals of ExportLostReplica.
const (
	// LostExportDirInUse: a host has the store open. Err matches ErrDirLocked.
	LostExportDirInUse LostExportRefusal = iota + 1
	// LostExportNoLoss: the store shows no loss. Start the replica, or export
	// it with Host.ExportSnapshot.
	LostExportNoLoss
	// LostExportNothingStored: the store has neither a snapshot nor an entry
	// of the replica.
	LostExportNothingStored
	// LostExportGap: entries are missing between the snapshot and the log, or
	// at the start of a log without a snapshot.
	LostExportGap
	// LostExportSnapshotDamaged: the replica's snapshot is missing or does not
	// have its recorded size or hash.
	LostExportSnapshotDamaged
	// LostExportBarrier: the store or the snapshot is encrypted and the
	// barrier is missing, sealed or has another key.
	LostExportBarrier
	// LostExportWitness: the replica is a witness and holds no commands.
	LostExportWitness
	// LostExportRetired: RemoveData has removed the replica for good.
	LostExportRetired
	// LostExportNotAdmitted: LostExportConfig.AdmittedBy or Reason is empty.
	LostExportNotAdmitted
)

// String describes the refusal.
func (r LostExportRefusal) String() string {
	switch r {
	case LostExportDirInUse:
		return "a host has the store open"
	case LostExportNoLoss:
		return "the store shows no loss; start the replica instead"
	case LostExportNothingStored:
		return "the store has neither a snapshot nor an entry of the replica"
	case LostExportGap:
		return "entries are missing between the snapshot and the log"
	case LostExportSnapshotDamaged:
		return "the snapshot is missing or does not match its record"
	case LostExportBarrier:
		return "the data is encrypted and the barrier is missing, sealed or has another key"
	case LostExportWitness:
		return "the replica is a witness and holds no commands"
	case LostExportRetired:
		return "the replica was removed for good"
	case LostExportNotAdmitted:
		return "the export needs the name of the person who admits the loss and a reason"
	default:
		return fmt.Sprintf("unknown refusal %d", uint8(r))
	}
}

// LostExportError is returned by ExportLostReplica for a replica it does not
// export. No artifact was written.
type LostExportError struct {
	// ShardID is the shard of the refused replica.
	ShardID uint64
	// ReplicaID is the refused replica.
	ReplicaID uint64
	// Refusal is the reason.
	Refusal LostExportRefusal
	// Err is the underlying error, nil when there is none.
	Err error
}

// Error names the replica and the reason.
func (e *LostExportError) Error() string {
	msg := fmt.Sprintf("quicraft: shard %d replica %d: lost replica export refused: %s",
		e.ShardID, e.ReplicaID, e.Refusal)
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the underlying error, if any.
func (e *LostExportError) Unwrap() error { return e.Err }

// ImportWireVersionError is returned by Host.ImportSnapshot when the
// artifact's membership commits the shard to a wire version outside the
// importing host's wire window (Host.WireWindow). The import is refused
// before anything is staged: accepted, it would replace the shard's snapshot
// and advance its log floor, and the next StartShard would then fail because
// this build cannot rejoin a shard switched past its window.
//
// errors.Is(err, proto.ErrUnsupportedVersion) is true.
type ImportWireVersionError struct {
	// ShardID is the shard the refused import targets.
	ShardID uint64
	// ReplicaID is the replica the refused import targets.
	ReplicaID uint64
	// WireVersion is the version the artifact's membership commits.
	WireVersion uint64
	// Local is the importing host's wire window.
	Local proto.WireWindow
}

// Error names the artifact's version and the host's window.
func (e *ImportWireVersionError) Error() string {
	return fmt.Sprintf("quicraft: shard %d replica %d: snapshot import refused: the artifact "+
		"commits wire version %d, outside this host's wire window {current %d, previous %d}",
		e.ShardID, e.ReplicaID, e.WireVersion, e.Local.Current, e.Local.Previous)
}

// Is reports whether target is proto.ErrUnsupportedVersion.
func (e *ImportWireVersionError) Is(target error) bool {
	return target == proto.ErrUnsupportedVersion
}

// ErrImportDataDirMismatch is the sentinel for *ImportDataDirMismatchError.
var ErrImportDataDirMismatch = errors.New("quicraft: snapshot import DataDir disagrees with the shard's recorded DataDir")

// ImportDataDirMismatchError is returned by Host.ImportSnapshot when the
// caller's WithImportDataDir contradicts the DataDir StartShard recorded for
// the shard.
//
// One of the two is wrong and the import cannot tell which, so it refuses
// instead of choosing. Choosing wrongly writes the artifact into a tree the
// shard will not scan, which leaks it and lets the next PurgeEpochsBefore
// destroy its DEK.
type ImportDataDirMismatchError struct {
	ShardID   uint64
	ReplicaID uint64
	Declared  string
	Recorded  string
}

// Error returns a human-readable description of the disagreement.
func (e *ImportDataDirMismatchError) Error() string {
	return fmt.Sprintf(
		"quicraft: shard %d replica %d was started with DataDir %q but the import declares %q",
		e.ShardID, e.ReplicaID, e.Recorded, e.Declared,
	)
}

// Is reports whether target matches the sentinel ErrImportDataDirMismatch.
func (e *ImportDataDirMismatchError) Is(target error) bool {
	return target == ErrImportDataDirMismatch
}

// errRemoveDataLayoutConflict is the sentinel for
// *removeDataLayoutConflictError. It is unexported: callers match the
// refusal with errors.Is(err, ErrInvalidOperation).
var errRemoveDataLayoutConflict = errors.New("quicraft: RemoveData refused: the replica's snapshot record and bootstrap record name different snapshot trees")

// removeDataLayoutConflictError is returned by Host.RemoveData when the
// replica's bootstrap record states a DataDir whose snapshot directory is not
// the one its LogDB snapshot record points into. Releases before v1.0.0 let a
// replica that had snapshotted under one DataDir restart under another: the
// restart recovered the snapshot from the old tree but recorded the new
// DataDir. Removing only the bootstrap record's directory would retire the
// replica and report success while its snapshot survives in the other tree,
// so RemoveData refuses before anything is retired, deleted or recorded.
//
// StartShard refuses such a replica, so it cannot be repaired by starting it.
// To repair, copy the replica's directory from the tree that holds
// SnapshotDir to the same place under the DataDir the bootstrap record
// states, keeping the original, and call Host.RelocateReplica with that
// DataDir: it checks the copy against the recorded snapshot and moves the
// snapshot record into the bootstrap record's tree. Then retry RemoveData,
// and finally delete the original tree, which no record references any more. It matches ErrInvalidOperation under errors.Is.
type removeDataLayoutConflictError struct {
	// ShardID is the shard whose data removal was refused.
	ShardID uint64
	// ReplicaID is the replica whose data removal was refused.
	ReplicaID uint64
	// BootstrapDir is the replica snapshot directory the bootstrap
	// record's DataDir selects.
	BootstrapDir string
	// SnapshotDir is the replica snapshot directory the snapshot record's
	// Filepath lies in.
	SnapshotDir string
}

// Error returns a human-readable description of the conflict.
func (e *removeDataLayoutConflictError) Error() string {
	return fmt.Sprintf(
		"quicraft: RemoveData of shard %d replica %d: bootstrap record selects snapshot directory %q but the snapshot record lies in %q",
		e.ShardID, e.ReplicaID, e.BootstrapDir, e.SnapshotDir,
	)
}

// Is reports whether target is errRemoveDataLayoutConflict or
// ErrInvalidOperation.
func (e *removeDataLayoutConflictError) Is(target error) bool {
	return target == errRemoveDataLayoutConflict || target == ErrInvalidOperation
}

// ImportSnapshotOutOfDateError is returned by Host.ImportSnapshot when the
// artifact's snapshot index is not NEWER than the snapshot the shard already
// has recorded in LogDB.
//
// The check runs BEFORE the import touches the shard's snapshot tree. Every
// production LogDB (memdb, waldb) refuses such a save with
// logdb.ErrSnapshotOutOfDate, so leaving the check to the final SaveSnapshot
// would mean the artifact had already been written — over the LIVE snapshot
// directory, whose name is the same index — by the time the refusal arrived.
// The operator would see an error and believe nothing had happened while the
// LogDB record described a file it no longer matched: a wrong FileSize ships a short
// snapshot that erases the receiving follower's state, and a wrong Epoch makes
// StartShard fail closed on an undecryptable snapshot.
//
// It matches logdb.ErrSnapshotOutOfDate under errors.Is so a caller sees one
// error identity whichever layer refused.
type ImportSnapshotOutOfDateError struct {
	ShardID   uint64
	ReplicaID uint64
	// Index is the artifact's snapshot index.
	Index uint64
	// Recorded is the index of the snapshot already recorded in LogDB.
	Recorded uint64
}

// Error returns a human-readable description of the stale import.
func (e *ImportSnapshotOutOfDateError) Error() string {
	return fmt.Sprintf(
		"quicraft: shard %d replica %d already has snapshot index %d recorded; "+
			"importing index %d would not advance it",
		e.ShardID, e.ReplicaID, e.Recorded, e.Index,
	)
}

// Is reports whether target matches logdb.ErrSnapshotOutOfDate, the sentinel
// every LogDB backend returns for the same condition.
func (e *ImportSnapshotOutOfDateError) Is(target error) bool {
	return target == logdb.ErrSnapshotOutOfDate
}

// ErrImportSnapshotDirExists is the sentinel for *ImportSnapshotDirExistsError.
var ErrImportSnapshotDirExists = errors.New("quicraft: snapshot import destination directory already exists")

// ImportSnapshotDirExistsError is returned by Host.ImportSnapshot when the
// canonical directory for the artifact's index is already present on disk.
//
// Snapshot directories are named by the snapshot's own index so the tree ORDERS
// correctly, which means an import can collide with a directory it did not
// create — an operator retry of the same artifact, a disaster-recovery artifact
// exported from a peer at an index this replica also reached, or the remains of
// an import that died before it finished. The import refuses instead of
// reusing or removing it: the directory may be the shard's live snapshot, and
// both writing into it and deleting it destroy data the LogDB still references.
//
// Clearing it is an operator decision. An import NEVER deletes a directory it
// did not create.
type ImportSnapshotDirExistsError struct {
	ShardID   uint64
	ReplicaID uint64
	Index     uint64
	Dir       string
}

// Error returns a human-readable description of the collision.
func (e *ImportSnapshotDirExistsError) Error() string {
	return fmt.Sprintf(
		"quicraft: shard %d replica %d snapshot directory %q for index %d already exists; "+
			"the import will not overwrite a directory it did not create",
		e.ShardID, e.ReplicaID, e.Dir, e.Index,
	)
}

// Is reports whether target matches the sentinel ErrImportSnapshotDirExists.
func (e *ImportSnapshotDirExistsError) Is(target error) bool {
	return target == ErrImportSnapshotDirExists
}

// ErrInvalidShardHealth is the sentinel for *InvalidShardHealthError.
var ErrInvalidShardHealth = errors.New("quicraft: unrecognized shard health value")

// InvalidShardHealthError is returned by ShardHealth.UnmarshalJSON when the
// JSON string names no ShardHealth value.
//
// It fails rather than defaulting because ShardHealthy is the zero value and
// therefore the reassuring one: decoding an unrecognized string to it turns a
// typo, a truncated field, or a payload written by a newer binary that knows a
// health state this one does not into a report of a perfectly healthy shard.
// A health signal must never degrade towards "fine" — the failure mode is a
// monitor that stays green through the incident it exists to catch.
type InvalidShardHealthError struct {
	// Value is the string that was decoded.
	Value string
}

// Error returns a human-readable description of the unrecognized value.
func (e *InvalidShardHealthError) Error() string {
	return fmt.Sprintf("quicraft: unrecognized shard health value %q", e.Value)
}

// Is reports whether target matches the sentinel ErrInvalidShardHealth.
func (e *InvalidShardHealthError) Is(target error) bool {
	return target == ErrInvalidShardHealth
}

// temporaryErrors is the complete set of sentinels Temporary reports true for.
//
// Membership is decided per sentinel, never by pattern: an error belongs here
// only when re-submitting the IDENTICAL request, unchanged, can succeed once a
// transient condition clears without any operator or caller intervention.
// Every other sentinel in this package is permanent by construction — see
// Temporary's doc comment for why the default falls that way.
//
// Sentinels deliberately excluded, with the reason, because each one looks
// retryable at a glance:
//
//   - ErrCanceled: the caller cancelled. Nothing on this host will change; a
//     retry is the caller's own decision, not a property of the error. A
//     deadline that elapses server-side surfaces as ErrTimeout, which IS
//     temporary.
//   - ErrDraining: drain is a one-way transition into shutdown. Retrying this
//     host never succeeds; the request must go to a different host.
//   - ErrStaleConfigChange: the request carries a ConfigChangeID that is now
//     stale, so the identical request fails forever. The caller must re-read
//     membership via SyncGetShardMembership and build a NEW request.
//   - ErrSessionLimitExceeded: the shard is at its session cap. Whether that
//     ever clears depends on Config.SessionExpiryEntries and on clients
//     closing sessions; a retry loop against a client that leaks sessions
//     spins forever.
//   - ErrBarrierSealed: clearing it requires an operator unseal ceremony.
//   - ErrShardBarrierUnresolved: a resolver miss can mean "tenant not
//     provisioned yet" (clears) or "shard is misconfigured" (never clears),
//     and the error cannot tell the two apart, so it fails fast.
//   - ErrDiskFull, ErrLogDBWrite: storage faults that need operator action.
//     Retrying writes into a full or failing volume makes the incident worse.
//   - ErrShardFailed: the state-machine failure latch tripped on the first
//     apply failure and does not reset on its own.
var temporaryErrors = [...]error{
	// Rate limiting and backpressure. ErrSystemBusy is a *BusyError that
	// matches ErrBusy, so the global limiter is covered by the same entry.
	ErrBusy,
	// Deadline elapsed; the shard may simply have been slow.
	ErrTimeout,
	// Interrupted by an internal state transition such as a leadership
	// change. The next attempt runs against the new state.
	ErrAborted,
	// Queue overflow. If the drop was caused by shutdown instead, the retry
	// gets the permanent ErrClosed and the caller stops.
	ErrDropped,
	// Shard is loaded but still initializing; it becomes ready on its own.
	ErrShardNotStarted,
	ErrShardNotReady,
	// Wrong replica. NotLeader reports where to go instead.
	ErrNotLeader,
	// The leader has not yet committed an entry in its current term
	// (Raft PhD 6.4). It will, within one heartbeat interval.
	ErrReadIndexNotReady,
	// A leader-executed request found no leader, or leadership moving; an
	// election settles both without any caller action.
	ErrNoLeader,
	ErrLeadershipChanged,
	// Another snapshot holds the shard's single-flight slot, or every
	// snapshot worker in the pool is occupied.
	ErrSnapshotInProgress,
	// An ImportSnapshot for the shard is in progress; StartShard succeeds once
	// it returns.
	ErrImportInProgress,
	// A leadership transfer is in flight. It completes or times out without
	// any caller or operator action, and the identical request then succeeds.
	ErrTransferInProgress,
	// The session's in-flight proposal completes, fails or is released on
	// its own, and the identical proposal then reserves the series.
	ErrSessionBusy,
	// The shard is paused for a runtime seal (Host.PauseShard). A pause is
	// an operator window that ResumeShard ends after the unseal, never a
	// terminal state, so the identical request succeeds after it.
	ErrShardPaused,
}

// Temporary reports whether err represents a transient condition that may
// succeed on retry. A nil error is not temporary.
//
// Temporary is true only for the conditions that clear on their own: rate
// limiting (ErrBusy, ErrSystemBusy), an elapsed deadline (ErrTimeout), an
// interrupted operation (ErrAborted, ErrDropped), a shard that is still
// coming up (ErrShardNotStarted, ErrShardNotReady), a request that reached
// the wrong replica (ErrNotLeader), a leader that has not yet committed in
// its term (ErrReadIndexNotReady), a leader-executed request that found no
// leader or leadership moving (ErrNoLeader, ErrLeadershipChanged), a
// single-flight slot that is already taken (ErrSnapshotInProgress), an
// operation that has to wait for one already in flight to finish
// (ErrImportInProgress, ErrTransferInProgress, ErrSessionBusy), and a shard
// paused for a runtime seal that ResumeShard ends (ErrShardPaused).
//
// EVERY other error is reported as permanent, including errors this package
// did not produce. That default is deliberate: retrying a permanent failure
// forever is worse than failing fast, because it converts one bad request
// into sustained load and hides the real fault. A caller that needs a
// different answer for its own error type should test that type first and
// fall back to Temporary.
//
// Wrapped errors classify correctly: Temporary uses errors.Is, so an error
// wrapped with %w, or a typed error whose Is method matches a sentinel
// (*BusyError, *NotLeaderError), is recognised.
func Temporary(err error) bool {
	if err == nil {
		return false
	}
	for _, t := range temporaryErrors {
		if errors.Is(err, t) {
			return true
		}
	}
	return false
}

// MaybeAppliedError wraps an error whose request had ALREADY been submitted to
// Raft when it failed. The entry may still commit and apply even though this
// caller received an error.
//
// It exists because Temporary() answers "is it reasonable to retry?" and says
// nothing about "did it happen?" — and for a consensus library those are
// different questions with different consequences.
//
// Every failure delivered to a proposal, config change or session operation
// after it was handed to Raft is wrapped in it: leadership moved, the caller's
// own wait ended (its context's deadline or cancellation in a Sync* call, or
// the request's deadline in RequestState.Result), the host's deadline sweep
// expired it, the shard was stopped, closed or halted while it was pending, the
// leader could not persist it (it may already be replicated), or its committed
// entry failed to commit or apply (a reload replays it). Retrying an
// UNSESSIONED proposal after any of these can apply the command twice. A
// proposal is handed to Raft when the step worker takes it from its shard's
// proposal queue; a leadership change fails only proposals already taken. A
// failure that provably happened before the hand-off is never wrapped: an
// admission refusal, a full proposal queue, a proposal still queued when its
// shard halted or stopped, and a batch Raft refused before appending it. Reads
// append nothing and are never wrapped.
//
// Wrapping preserves every existing errors.Is / errors.As / Temporary /
// NotLeader result, so a caller that does not know about this type behaves
// exactly as before.
type MaybeAppliedError struct{ Err error }

// Error returns the wrapped error's message, marked as already submitted.
func (e *MaybeAppliedError) Error() string {
	return e.Err.Error() + " (already submitted to raft; it may still commit)"
}

// Unwrap returns the wrapped error.
func (e *MaybeAppliedError) Unwrap() error { return e.Err }

// MaybeApplied always returns true. It is a structural marker that lets
// packages which cannot import this one (pkg/batch) recognise a
// MaybeAppliedError via errors.As on an interface{ MaybeApplied() bool }.
func (e *MaybeAppliedError) MaybeApplied() bool { return true }

// MaybeApplied reports whether err's request had been delivered to Raft before
// it failed, so the entry may still commit and apply.
//
// Check this BEFORE acting on Temporary. A blind retry of an unsessioned
// proposal when this returns true can double-apply the command; use a client
// session (Host.NewSession / SyncProposeWithSession) if the operation is
// not idempotent, and the session layer will deduplicate the retry.
//
// A nil error returns false.
func MaybeApplied(err error) bool {
	if err == nil {
		return false
	}
	var m *MaybeAppliedError
	return errors.As(err, &m)
}

// contextError is returned when a Host call ends because the caller's
// context was done. Err is the quicraft sentinel the context error maps to
// (ErrTimeout for a deadline, ErrCanceled for a cancellation) and Cause is
// the context error itself, so errors.Is matches both ErrTimeout and
// context.DeadlineExceeded (or ErrCanceled and context.Canceled).
type contextError struct {
	// Err is ErrTimeout or ErrCanceled.
	Err error
	// Cause is the context's error, possibly wrapped.
	Cause error
}

// Error returns "<sentinel>: <cause>".
func (e *contextError) Error() string {
	return e.Err.Error() + ": " + e.Cause.Error()
}

// Is reports whether target is the quicraft sentinel Err.
func (e *contextError) Is(target error) bool {
	return target == e.Err
}

// Unwrap returns the context error.
func (e *contextError) Unwrap() error { return e.Cause }

// removeDataError is returned by Host.RemoveData when one of its storage
// steps (the removal intent, the snapshot directory or a directory sync)
// fails. Op names the step and Path the file or directory it acted on; Err
// is the underlying error, so errors.Is and errors.As see through it.
type removeDataError struct {
	// ShardID is the shard whose data was being removed.
	ShardID uint64
	// ReplicaID is the replica whose data was being removed.
	ReplicaID uint64
	// Op names the removal step that failed.
	Op string
	// Path is the file or directory the failed step operated on.
	Path string
	// Err is the underlying error of the failed step.
	Err error
}

// Error returns a human-readable description of the failed step.
func (e *removeDataError) Error() string {
	return fmt.Sprintf("quicraft: RemoveData shard %d replica %d: %s %s: %v",
		e.ShardID, e.ReplicaID, e.Op, e.Path, e.Err)
}

// Unwrap returns the underlying error.
func (e *removeDataError) Unwrap() error { return e.Err }

// removalPendingError is returned when an operation that would record a new
// snapshot for a replica is refused because a RemoveData of that replica is
// pending: its durable removal intent names the snapshot tree the retry
// deletes, so a snapshot recorded in another tree would be orphaned. The
// caller retries RemoveData to finish the removal. It matches
// ErrInvalidOperation.
type removalPendingError struct {
	// ShardID is the shard whose removal is pending.
	ShardID uint64
	// ReplicaID is the replica whose removal is pending.
	ReplicaID uint64
	// Dir is the snapshot directory the pending removal intent names.
	Dir string
}

// Error returns a human-readable description of the error.
func (e *removalPendingError) Error() string {
	return fmt.Sprintf("quicraft: shard %d replica %d has a pending RemoveData of %s; "+
		"retry RemoveData to finish it", e.ShardID, e.ReplicaID, e.Dir)
}

// Is reports whether target is ErrInvalidOperation.
func (e *removalPendingError) Is(target error) bool {
	return target == ErrInvalidOperation
}

// NotLeader reports whether err indicates this replica is not the leader,
// and returns the known leader's replica ID when the error carries one.
//
// ok is true for any not-leader error, whether it is the bare ErrNotLeader
// sentinel or a *NotLeaderError. replicaID is the leader this replica
// believes is current, or 0 when the leader is unknown — an election in
// progress, or a bare sentinel that carries no identity. Callers must
// therefore treat (0, true) as "retry, but discover the leader yourself"
// rather than as an address to redirect to.
//
// A nil error returns (0, false).
//
// Every not-leader error is also Temporary, so a retry loop can gate on
// Temporary and use NotLeader only to pick a target.
//
// CHECK MaybeApplied FIRST. A not-leader error is produced at two very
// different points: as a pre-flight refusal (nothing was submitted — safe to
// retry anywhere) and when leadership moves out from under a proposal that is
// ALREADY in the log. The two are structurally identical to a caller, so the
// second is wrapped in *MaybeAppliedError. Retrying that one without a client
// session can apply the command twice, because an unsessioned proposal carries
// ClientID 0 and nothing deduplicates it.
func NotLeader(err error) (replicaID uint64, ok bool) {
	if err == nil {
		return 0, false
	}
	var notLeader *NotLeaderError
	if errors.As(err, &notLeader) {
		return notLeader.LeaderID, true
	}
	if errors.Is(err, ErrNotLeader) {
		return 0, true
	}
	return 0, false
}
