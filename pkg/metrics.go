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

package quicraft

import "time"

// RaftMetrics covers proposal and consensus pipeline measurements.
type RaftMetrics interface {
	// ObserveProposalLatency records the end-to-end proposal latency
	// from Propose to Result for the given shard.
	ObserveProposalLatency(shardID uint64, d time.Duration)

	// ObserveCommitLatency records, for the given shard, the time from the
	// step worker's hand-off of an update to the end of the commit worker's
	// save of its batch to the log store, retries included. How durable that
	// save is depends on the log store. It is observed on every replica,
	// leader or follower, and excludes proposal queueing and the quorum wait.
	ObserveCommitLatency(shardID uint64, d time.Duration)

	// ObserveApplyLatency records, for the given shard, the time spent in
	// the state machine's apply calls for one batch of committed entries.
	// It excludes the wait in the apply queue.
	ObserveApplyLatency(shardID uint64, d time.Duration)

	// ObserveReadIndexLatency records the end-to-end ReadIndex latency
	// from ReadIndex submission to read confirmation for the given shard.
	// This covers the full round-trip including heartbeat quorum and any
	// wait for the state machine to catch up to the committed index.
	ObserveReadIndexLatency(shardID uint64, d time.Duration)

	// IncProposalDropped increments the dropped proposal counter for
	// the given shard.
	IncProposalDropped(shardID uint64)

	// ObserveProposalBatchSize records the number of proposals batched
	// in a single Raft append for the given shard.
	ObserveProposalBatchSize(shardID uint64, size int)

	// ObserveCommitBatchSize records the number of shard updates in one
	// commit-worker save: one per shard with work, not a number of log
	// entries.
	ObserveCommitBatchSize(size int)

	// IncElection increments the election counter for the given shard.
	IncElection(shardID uint64)

	// IncSnapshot increments the snapshot counter for the given shard.
	IncSnapshot(shardID uint64)

	// IncPiggybackCommit increments the piggyback commit counter for
	// the given shard. A piggyback commit occurs when the commit worker
	// detects newly committable entries during cycle 1 and applies them
	// in the same cycle, eliminating a second pipeline traversal.
	IncPiggybackCommit(shardID uint64)
}

// LogDBMetrics covers WAL write path measurements.
type LogDBMetrics interface {
	// ObserveWriteLatency records the latency of a WAL write operation.
	ObserveWriteLatency(d time.Duration)

	// ObserveFsyncLatency records the latency of a WAL fsync operation.
	ObserveFsyncLatency(d time.Duration)

	// ObserveCompactionLatency records the latency of a WAL compaction.
	ObserveCompactionLatency(d time.Duration)

	// IncWriteBytes increments the total bytes written to the WAL.
	IncWriteBytes(n int64)
}

// TransportMetrics covers inter-node communication measurements.
type TransportMetrics interface {
	// ObserveSendLatency records the latency of sending a message.
	ObserveSendLatency(d time.Duration)

	// IncMessagesSent increments the counter for messages sent from
	// shardID to the given target replica with the given message type.
	IncMessagesSent(shardID, to uint64, msgType uint64)

	// IncMessagesReceived increments the counter for messages received
	// by shardID from the given source replica with the given message type.
	IncMessagesReceived(shardID, from uint64, msgType uint64)

	// IncSnapshotsSent records a snapshot sent for the given shard,
	// including the byte count and duration of the transfer.
	IncSnapshotsSent(shardID uint64, bytes int64, d time.Duration)

	// IncSnapshotsReceived records a snapshot received for the given shard,
	// including the byte count and duration of the transfer.
	IncSnapshotsReceived(shardID uint64, bytes int64, d time.Duration)

	// IncSnapshotsRejected counts an inbound snapshot transfer discarded
	// before it reached the state machine: one the transport refused or that
	// ended early, and also a complete transfer whose snapshot handler
	// returned an error (counted as "io_error"): a refused chunk set, a
	// refusal (paused or stopped shard, sender not a member, identity
	// mismatch, superseded install), a failure to store the snapshot, or a
	// recovery that could not be queued after the snapshot was recorded. A duplicate or declined snapshot is
	// not counted, and a read cut short by a stop counts as "shutdown". reason comes from a closed set
	// defined by the transport: "shutdown", "concurrency_limit",
	// "memory_budget", "liveness", "malformed", "io_error",
	// "unauthorized", "not_accepting".
	// Implementations must treat it as a metric label and must not derive
	// new label values from it. shardID is 0 for a transfer rejected before
	// its sender was authorized: until then the shard the header names is
	// whatever the peer wrote, and is not used as a label.
	IncSnapshotsRejected(shardID uint64, reason string)

	// IncMessagesDropped counts a Raft message the transport discarded
	// instead of delivering. reason comes from a closed set defined by the
	// transport: "unresolved_target", "queue_full", "stream_unavailable",
	// "write_failed", "marshal_failed", "protocol_violation", "unsendable",
	// "peer_rejected", "identity_mismatch". Implementations must treat it as a metric label and
	// must not derive new label values from it. shardID and to are both 0
	// for "protocol_violation", which refuses a whole frame, or a peer that
	// fails peer verification, rather than one message.
	IncMessagesDropped(shardID, to uint64, reason string)
}

// SecurityMetrics covers security-relevant drop counters. These events
// indicate either a misconfigured cluster or an active injection attempt
// by an authenticated-but-compromised peer; they are counted (not just
// logged) so operators can alert on them.
type SecurityMetrics interface {
	// IncUnauthorizedMessageDropped counts inbound Raft messages dropped
	// because the sender failed shard-membership authorization.
	//
	// reason comes from a closed set defined by the message handler:
	// "removed_replica", "removed_identity", "misrouted", "unknown_member",
	// "identity_mismatch", "missing_identity", "refused_entry",
	// "refused_leader". The split is
	// operational, not cosmetic — one aggregate counter cannot tell a rolling
	// membership change from an attack:
	//
	//   - "unknown_member" is the benign config-change window (a voter added
	//     by a change this replica has not applied yet). It rises and falls on
	//     its own.
	//   - "identity_mismatch" is the strongest signal here. The connection's
	//     node identity is not the one that the committed membership, a
	//     pending config change or Config.MemberIdentities records for the
	//     claimed replica, or the committed membership binds it to another
	//     replica. It is a forged From, a stale identity after a key rotation,
	//     or a wrong Config.MemberIdentities entry; it is never routine.
	//   - "missing_identity" means the shard records no identity for a
	//     replica the configuration names. Admission requires one on every
	//     host with a transport, so this is a configuration written by a
	//     build that did not; the remedy is wipe and re-bootstrap.
	//   - "refused_entry" is an entry a member forwarded and the host's
	//     MemberAdmission.Entry check refused, counted once for each entry.
	//   - "refused_leader" is a message or a snapshot the host's
	//     MemberAdmission.Leader check refused. A steady count beside a shard
	//     without a leader means that the check refuses a member that must lead.
	//   - "address_mismatch" and "shared_address" are retired label values
	//     and are not reallocated.
	IncUnauthorizedMessageDropped(shardID, from uint64, reason string)

	// IncUnauthorizedSnapshotDropped counts inbound snapshots dropped
	// because the sender failed authorization or TLS identity binding.
	// shardID is 0 when the snapshot named a shard this host has not loaded:
	// that ID is unverified and is not used as a label.
	IncUnauthorizedSnapshotDropped(shardID, from uint64)
}

// MetricsCollector is the full metrics interface passed to WithMetrics.
// It composes RaftMetrics, LogDBMetrics, TransportMetrics, and
// SecurityMetrics. Internally, QuicRaft passes only the relevant
// sub-interface to each component.
//
// For best performance, implementations should pre-bind metrics per shard
// during RegisterShard and use cached metric references in the hot-path
// methods. See PrometheusMetricsCollector for a reference implementation.
type MetricsCollector interface {
	RaftMetrics
	LogDBMetrics
	TransportMetrics
	SecurityMetrics

	// RegisterShard is called when a shard is started on this host.
	// Implementations should pre-bind any per-shard metrics here to
	// avoid expensive label lookups in hot paths.
	RegisterShard(shardID uint64)

	// UnregisterShard is called when a shard is stopped on this host.
	// Implementations should clean up any pre-bound metrics for this shard.
	UnregisterShard(shardID uint64)
}

// LogMemoryMetrics is an optional interface a MetricsCollector implements to
// report the bytes of log entries the log store holds in memory. NewHost
// calls SetLogMemorySource once when the LogDB implements
// logdb.LogMemoryReporter; the collector calls total whenever it reads the
// value, so total must be cheap and safe for concurrent use. A closed or
// failed host revokes its callback, which then reads 0 and no longer
// references the host's log store. The first host that installs its source
// on a collector owns the gauge until it closes, and closing it clears the
// gauge; a later host on the same collector installs nothing and logs that
// once. Use one collector per host when the gauge matters.
type LogMemoryMetrics interface {
	// SetLogMemorySource sets the function the collector calls to read the
	// total bytes of log entries the log store holds in memory. A nil total
	// clears it: the host that owns the gauge passes nil when it closes.
	SetLogMemorySource(total func() uint64)
}

// NoOpMetricsCollector is a MetricsCollector where all methods are no-ops.
// Embed this struct and override only the methods you care about to avoid
// implementing the full interface.
type NoOpMetricsCollector struct{}

// Compile-time interface compliance check.
var _ MetricsCollector = NoOpMetricsCollector{}

// RaftMetrics no-ops.

// ObserveProposalLatency is a no-op.
func (NoOpMetricsCollector) ObserveProposalLatency(uint64, time.Duration) {}

// ObserveCommitLatency is a no-op.
func (NoOpMetricsCollector) ObserveCommitLatency(uint64, time.Duration) {}

// ObserveApplyLatency is a no-op.
func (NoOpMetricsCollector) ObserveApplyLatency(uint64, time.Duration) {}

// ObserveReadIndexLatency is a no-op.
func (NoOpMetricsCollector) ObserveReadIndexLatency(uint64, time.Duration) {}

// IncProposalDropped is a no-op.
func (NoOpMetricsCollector) IncProposalDropped(uint64) {}

// ObserveProposalBatchSize is a no-op.
func (NoOpMetricsCollector) ObserveProposalBatchSize(uint64, int) {}

// ObserveCommitBatchSize is a no-op.
func (NoOpMetricsCollector) ObserveCommitBatchSize(int) {}

// IncElection is a no-op.
func (NoOpMetricsCollector) IncElection(uint64) {}

// IncSnapshot is a no-op.
func (NoOpMetricsCollector) IncSnapshot(uint64) {}

// IncPiggybackCommit is a no-op.
func (NoOpMetricsCollector) IncPiggybackCommit(uint64) {}

// LogDBMetrics no-ops.

// ObserveWriteLatency is a no-op.
func (NoOpMetricsCollector) ObserveWriteLatency(time.Duration) {}

// ObserveFsyncLatency is a no-op.
func (NoOpMetricsCollector) ObserveFsyncLatency(time.Duration) {}

// ObserveCompactionLatency is a no-op.
func (NoOpMetricsCollector) ObserveCompactionLatency(time.Duration) {}

// IncWriteBytes is a no-op.
func (NoOpMetricsCollector) IncWriteBytes(int64) {}

// TransportMetrics no-ops.

// ObserveSendLatency is a no-op.
func (NoOpMetricsCollector) ObserveSendLatency(time.Duration) {}

// IncMessagesSent is a no-op.
func (NoOpMetricsCollector) IncMessagesSent(uint64, uint64, uint64) {}

// IncMessagesReceived is a no-op.
func (NoOpMetricsCollector) IncMessagesReceived(uint64, uint64, uint64) {}

// IncSnapshotsSent is a no-op.
func (NoOpMetricsCollector) IncSnapshotsSent(uint64, int64, time.Duration) {}

// IncSnapshotsReceived is a no-op.
func (NoOpMetricsCollector) IncSnapshotsReceived(uint64, int64, time.Duration) {}

// IncSnapshotsRejected is a no-op.
func (NoOpMetricsCollector) IncSnapshotsRejected(uint64, string) {}

// IncMessagesDropped is a no-op.
func (NoOpMetricsCollector) IncMessagesDropped(uint64, uint64, string) {}

// SecurityMetrics no-ops.

// IncUnauthorizedMessageDropped is a no-op.
func (NoOpMetricsCollector) IncUnauthorizedMessageDropped(uint64, uint64, string) {}

// IncUnauthorizedSnapshotDropped is a no-op.
func (NoOpMetricsCollector) IncUnauthorizedSnapshotDropped(uint64, uint64) {}

// RegisterShard is a no-op.
func (NoOpMetricsCollector) RegisterShard(uint64) {}

// UnregisterShard is a no-op.
func (NoOpMetricsCollector) UnregisterShard(uint64) {}
