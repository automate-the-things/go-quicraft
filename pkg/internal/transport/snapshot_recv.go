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

package transport

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/supervise"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/quic-go/quic-go"
)

const (
	// maxSnapshotFilepathLen is the maximum filepath length for snapshot
	// chunks. Corresponds to POSIX PATH_MAX.
	maxSnapshotFilepathLen = 4096

	// maxSnapshotChunkDataLen is the maximum Data payload length for a single
	// snapshot chunk. The limit lives in one place: the decoder
	// (proto.SnapshotChunk.UnmarshalFrom) already rejects a longer Data length
	// prefix with ErrChunkDataTooLong, so restating it as any other bound —
	// e.g. MaxFrameSize minus the framing overhead, which is larger — makes
	// validateChunk's check unreachable and lets the two limits drift.
	maxSnapshotChunkDataLen = int(proto.MaxSnapshotChunkDataLen)
)

var (
	// snapshotChunkStructBytes is the resident size of one retained
	// proto.SnapshotChunk header. receiveChunks accumulates every accepted
	// chunk in a slice for the whole transfer, so charging the frame length
	// alone under-counts residency — by ~2.6x for minimum-size chunks — and
	// lets concurrent transfers hold multiples of the configured budget.
	snapshotChunkStructBytes = int64(unsafe.Sizeof(proto.SnapshotChunk{}))

	// minSnapshotChunkResidentBytes is the least memory one admitted chunk can
	// occupy: the smallest frame a valid chunk can arrive in, plus its
	// retained struct header. It converts a memory budget into a chunk-count
	// ceiling at admission time. It is also the record every chunk is charged,
	// whatever else it holds (see transferMemory.reserveRecord).
	minSnapshotChunkResidentBytes = int64((&proto.SnapshotChunk{}).Size()) + snapshotChunkStructBytes

	// maxSnapshotChunkResidentBytes is the most memory one admitted chunk can
	// occupy: the smallest valid frame, plus the largest Data payload a chunk
	// may carry, plus the longest filepath it may name. It is the FLOOR on the
	// derived per-peer memory ceiling (see snapshotReceiver.maxPerPeerMemory),
	// so an operator who configures a small MaxSnapshotReceiveMemory cannot end
	// up with a per-peer ceiling too tight for a single legal chunk — which
	// would refuse every transfer rather than only unfair ones.
	maxSnapshotChunkResidentBytes = minSnapshotChunkResidentBytes +
		int64(maxSnapshotChunkDataLen) + int64(maxSnapshotFilepathLen)
)

const (
	// snapshotRecordShare is the part of the receive memory budget, and of a
	// peer's share of it, that is allowed on top for the records of the chunks.
	// Without it a host that paces its snapshots, and sends the same bytes in up
	// to 32 times the chunks, would use up a budget that admits them in large
	// ones.
	snapshotRecordShare = 64

	// snapshotSlotReserveBytes is what one transfer may hold that is charged to
	// nothing: the window its frames are read through, and what the largest
	// membership takes decoded beyond its encoded length. It is the same for
	// every transfer and no other can use it up, so all receives of a host hold
	// at most maxMemory, one part in snapshotRecordShare of it, and this for
	// each receive slot.
	snapshotSlotReserveBytes = proto.SnapshotChunkReserveBytes
)

// maxRateLimitChunkSleep caps the per-chunk rate-limit sleep. A pathologically
// small MaxSnapshotReceiveRate (combined with a large chunk) could otherwise
// compute a multi-day sleep, holding the concurrency semaphore and memory
// budget for the entire duration and stalling availability. The ceiling bounds
// any single sleep to a few seconds; the time cut off is not made up, so the
// transfer then runs faster than the configured rate. TransportConfig.Validate also enforces a sane
// minimum rate, so this ceiling is a defense-in-depth backstop.
const maxRateLimitChunkSleep = 5 * time.Second

// Whole-transfer liveness bounds for an inbound snapshot. The per-frame read
// deadline is reset on every iteration, so on its own it bounds nothing: a
// peer that emits one frame header just inside each deadline holds its
// concurrency slot indefinitely. These bound the transfer as a whole.
const (
	// maxSnapshotTransferDuration is the ceiling on the time transferBudget
	// derives from the declared work and this host's own receive rate. Only a
	// transfer of many chunks may take longer: see snapshotChunkAllowance.
	maxSnapshotTransferDuration = time.Hour

	// snapshotChunkAllowance is how long a transfer may take for each chunk it
	// declares, whatever transferBudget says: 30 seconds. A host that paces
	// what it sends (Config.MaxSnapshotSendRate) has each chunk through in at
	// most snapshotFrameSeconds, however large its frame and however many
	// transfers share the rate; this is twice that. A peer gains no more from
	// it than from declaring the work: the count is bounded by
	// maxAdmissibleChunkCount, and the throughput floor holds for as long as
	// the transfer runs.
	snapshotChunkAllowance = time.Duration(2*snapshotFrameSeconds) * time.Second

	// minSnapshotTransferDuration is the floor on the derived per-transfer
	// budget, so a small snapshot on a congested link is not failed by an
	// arithmetically tight deadline. It is also the ceiling a peer gets by
	// declaring the SMALLEST possible transfer — the cheapest way to occupy a
	// slot — which is why it is minutes rather than a flat hour applied to
	// every transfer alike.
	minSnapshotTransferDuration = 5 * time.Minute

	// snapshotTransferRateMultiple is how many times the receiver's own
	// configured rate limit (MaxSnapshotReceiveRate) a transfer is allowed to
	// take. The rate limit is the operator's statement of the throughput this
	// deployment expects to move snapshots at; the multiple absorbs the gap
	// between that and what the link actually delivers under congestion, plus
	// the sender's disk reads. An operator on a genuinely slow link lowers the
	// rate limit and the budget widens in proportion.
	snapshotTransferRateMultiple = 16

	// snapshotProgressGracePeriod is how long a transfer may run before the
	// throughput floor is enforced, absorbing a slow start (stream setup,
	// sender disk reads) without failing a legitimate transfer.
	snapshotProgressGracePeriod = 60 * time.Second

	// snapshotProgressWindow is the time the throughput floor looks back over:
	// what a transfer moved earlier does not make up for a standstill now.
	snapshotProgressWindow = 60 * time.Second

	// minSnapshotReceiveBytesPerSec is the average throughput a transfer must
	// sustain over each snapshotProgressWindow past the grace period: half of
	// what a transfer gets when it shares config.MinMaxSnapshotReceiveRate, the
	// least rate a host sends at, with seven others. It evicts a peer trickling
	// bytes to occupy a concurrency slot.
	minSnapshotReceiveBytesPerSec = 4096

	// maxConsecutiveZeroLengthFrames bounds zero-length chunk frames in a row.
	// A legitimate sender emits none — SendSnapshot and SendSnapshotStreaming
	// always write a non-empty chunk — so any run of them is a peer burning
	// the declared ChunkCount to hold its slot.
	maxConsecutiveZeroLengthFrames = 8
)

// recentBytes counts the bytes a transfer received in the last
// snapshotProgressWindow, by the whole second. The second that is running and
// the one the window begins in both count in full, so the sum is never less
// than what the window holds. The size does not depend on how many chunks come.
// Time is given as how long the transfer has run.
type recentBytes struct {
	perSecond [snapshotProgressWindow/time.Second + 1]int64
	// second is the latest second seen, sum the total of perSecond.
	second int64
	sum    int64
}

// add counts n bytes received at elapsed.
func (r *recentBytes) add(elapsed time.Duration, n int64) {
	r.total(elapsed)
	r.perSecond[r.second%int64(len(r.perSecond))] += n
	r.sum += n
}

// total returns the bytes of the window that ends at elapsed.
func (r *recentBytes) total(elapsed time.Duration) int64 {
	now := int64(elapsed / time.Second)
	// Further back than one round every second is cleared already.
	for s := max(r.second, now-int64(len(r.perSecond))) + 1; s <= now; s++ {
		slot := &r.perSecond[s%int64(len(r.perSecond))]
		r.sum -= *slot
		*slot = 0
	}
	r.second = max(r.second, now)
	return r.sum
}

// chunkReader abstracts the stream operations needed for receiving snapshot
// chunks: setting a read deadline and reading bytes. This enables testing
// with mock streams.
type chunkReader interface {
	io.Reader
	SetReadDeadline(t time.Time) error
}

// EpochTracker manages in-flight epoch reference counts to prevent
// premature purge of encryption keys while snapshot transfers are
// in progress. The concrete implementation is seal.Barrier.
type EpochTracker interface {
	// RegisterInFlightEpoch increments the in-flight reference count.
	RegisterInFlightEpoch(epoch uint64)
	// DeregisterInFlightEpoch decrements the in-flight reference count.
	DeregisterInFlightEpoch(epoch uint64)
}

// snapshotReceiver manages concurrent snapshot receive operations with
// concurrency limits, memory budgets, and rate limiting.
type snapshotReceiver struct {
	// sem is a counting semaphore limiting concurrent snapshot receives
	// host-wide, across every peer.
	sem chan struct{}

	// peerMu protects peerUse.
	peerMu sync.Mutex

	// peerUse tracks the snapshot-receive resources in use per peer IDENTITY —
	// see snapshotFairnessKey, which derives the key from the peer's
	// authenticated certificate rather than from anything the peer picks per
	// connection. Without it the host-global sem and memory budget are both
	// holdable in full by one peer, after which every legitimate snapshot to a
	// recovering follower is dropped and the shard cannot restore quorum.
	peerUse map[string]*peerSnapshotUse

	// maxPerPeer is the ceiling on concurrent receives from a single peer
	// identity: ceil(maxConcurrent/2), so with two or more slots no peer can
	// occupy the whole budget; with maxConcurrent 1 the share is the whole
	// budget.
	maxPerPeer int

	// maxPerPeerMemory is the ceiling on in-flight receive memory a single peer
	// identity may hold, derived at construction from maxMemory in the same
	// proportion maxPerPeer bears to the concurrency limit.
	//
	// The concurrency limit alone does not bound memory. A peer entitled to two
	// of four slots was still free to charge the WHOLE of maxMemory against
	// either of them — the only per-receive ceiling was maxMemory itself — so
	// one peer could drive the host-global budget to zero and every other
	// peer's chunks into the exhaustion path, which is exactly the starvation
	// the per-peer slot limit exists to prevent, one level down.
	maxPerPeerMemory int64

	// maxTransferDuration, minTransferDuration, chunkAllowance,
	// progressGracePeriod and minBytesPerSec are the whole-transfer liveness
	// bounds, seeded from the package constants. Fields rather than direct constant references so
	// tests can exercise the bounds without waiting out production-scale
	// timeouts. maxTransferDuration and minTransferDuration clamp the
	// per-transfer budget derived by transferBudget; they are not the budget.
	// chunkAllowance may pass it (see transferLimit).
	maxTransferDuration time.Duration
	minTransferDuration time.Duration
	chunkAllowance      time.Duration
	progressGracePeriod time.Duration
	minBytesPerSec      int64

	// memoryBudget tracks the remaining memory budget in bytes. Atomic
	// operations provide lock-free updates.
	memoryBudget atomic.Int64

	// recordsUsed is what the records of all chunks hold of the allowance beside
	// the budget (see transferMemory.reserveRecord).
	recordsUsed atomic.Int64

	// maxMemory is the total memory budget configured at construction.
	maxMemory int64

	// bytesPerSec is the maximum receive rate for snapshot data.
	bytesPerSec int64

	// deploymentID is the expected deployment identifier. Snapshot chunks
	// from a different deployment are rejected to prevent cross-cluster
	// data corruption.
	deploymentID uint64
	// wire is the accept set for snapshot frames and chunks.
	wire WireWindow

	// handler processes received snapshot chunks.
	handler MessageHandler

	// epochTracker manages in-flight epoch references to prevent key
	// purge during snapshot receive. Nil when encryption is disabled.
	epochTracker EpochTracker

	// epochTrackerForShard, when non-nil, resolves the in-flight epoch
	// tracker per shard, used when each Raft shard is sealed under its own
	// barrier. It takes precedence over epochTracker. Nil for the
	// single-barrier case, preserving the original behavior.
	epochTrackerForShard func(shardID uint64) EpochTracker

	// snapshotTracker tracks in-flight snapshot receives so Stop() can
	// atomically reject new operations and wait for existing ones to
	// complete before closing connections. Nil when not set.
	snapshotTracker *shutdownTracker

	// listener holds optional event callbacks. May be nil.
	listener *config.EventListener

	// dispatchListener delivers OnSnapshotRejected on the host's listener
	// dispatcher (see setListenerDispatcher). Nil only for a receiver built
	// standalone by this package's tests.
	dispatchListener func(fn func()) bool

	// metrics collects transport-level metrics. Nil when disabled.
	metrics Metrics
}

// newSnapshotReceiver creates a snapshot receiver with the specified limits.
func newSnapshotReceiver(
	maxConcurrent int,
	maxMemory int64,
	bytesPerSec int64,
	deploymentID uint64,
	handler MessageHandler,
) *snapshotReceiver {
	maxPerPeer := (maxConcurrent + 1) / 2
	if maxPerPeer < 1 {
		maxPerPeer = 1
	}
	sr := &snapshotReceiver{
		sem:                 make(chan struct{}, maxConcurrent),
		peerUse:             make(map[string]*peerSnapshotUse),
		maxPerPeer:          maxPerPeer,
		maxPerPeerMemory:    perPeerSnapshotMemory(maxMemory, maxConcurrent, maxPerPeer),
		maxTransferDuration: maxSnapshotTransferDuration,
		minTransferDuration: minSnapshotTransferDuration,
		chunkAllowance:      snapshotChunkAllowance,
		progressGracePeriod: snapshotProgressGracePeriod,
		minBytesPerSec:      minSnapshotReceiveBytesPerSec,
		maxMemory:           maxMemory,
		bytesPerSec:         bytesPerSec,
		deploymentID:        deploymentID,
		wire:                DefaultWireWindow(),
		handler:             handler,
	}
	sr.memoryBudget.Store(maxMemory)
	return sr
}

// peerSnapshotUse is one peer identity's share of the snapshot-receive
// resources: the concurrent transfers it holds and the memory those transfers
// have reserved.
//
// All of it lives in ONE entry, guarded by peerMu, because the lifetimes are the
// same: memory is only ever charged by a transfer that holds a slot, and every
// charge is refunded before the slot it was taken under is released (the
// refund runs inside receiveChunks, which returns before receiveSnapshot's
// deferred releasePeerSlot). Pruning the entry at zero slots therefore cannot
// discard a live reservation, and the map stays bounded across peer churn.
type peerSnapshotUse struct {
	slots    int
	reserved int64
	// records is held of the peer's share of the allowance for records.
	records int64
}

// idle reports whether the peer holds nothing, so that its entry can go.
func (u *peerSnapshotUse) idle() bool {
	return u.slots == 0 && u.reserved == 0 && u.records == 0
}

// perPeerSnapshotMemory derives the per-peer receive-memory ceiling from the
// host-global budget, in the same proportion the per-peer slot limit bears to
// the host-global concurrency limit: a peer entitled to half the slots gets
// half the memory.
//
// It is floored at maxSnapshotChunkResidentBytes so a single legal chunk always
// fits — a ceiling below that would refuse every transfer, not just unfair ones
// — and clamped to the global budget so the sub-limit is never the looser of
// the two.
func perPeerSnapshotMemory(maxMemory int64, maxConcurrent, maxPerPeer int) int64 {
	if maxMemory <= 0 {
		return maxMemory
	}
	limit := maxMemory
	if maxConcurrent > 0 && maxPerPeer < maxConcurrent {
		limit = maxMemory / int64(maxConcurrent) * int64(maxPerPeer)
	}
	if limit < maxSnapshotChunkResidentBytes {
		limit = maxSnapshotChunkResidentBytes
	}
	if limit > maxMemory {
		limit = maxMemory
	}
	return limit
}

// acquirePeerSlot reserves one of a peer identity's concurrent-receive slots.
// peerKey comes from snapshotFairnessKey and must be an identity the peer
// cannot vary; keying this on anything a client chooses per connection (an
// ip:port, say) makes the whole limit a formality. An empty key (unit-test
// paths with no connection) is not accounted.
func (sr *snapshotReceiver) acquirePeerSlot(peerKey string) bool {
	if peerKey == "" {
		return true
	}
	sr.peerMu.Lock()
	defer sr.peerMu.Unlock()
	use := sr.peerUse[peerKey]
	if use == nil {
		use = &peerSnapshotUse{}
		sr.peerUse[peerKey] = use
	}
	if use.slots >= sr.maxPerPeer {
		if use.idle() {
			delete(sr.peerUse, peerKey)
		}
		return false
	}
	use.slots++
	return true
}

// releasePeerSlot returns a peer identity's concurrent-receive slot, pruning
// the map entry once the peer holds neither a slot nor a reservation so it does
// not grow across peer churn.
func (sr *snapshotReceiver) releasePeerSlot(peerKey string) {
	if peerKey == "" {
		return
	}
	sr.peerMu.Lock()
	defer sr.peerMu.Unlock()
	use, ok := sr.peerUse[peerKey]
	if !ok {
		return
	}
	if use.slots > 0 {
		use.slots--
	}
	if use.idle() {
		delete(sr.peerUse, peerKey)
	}
}

// reservePeerMemory charges n bytes to a peer identity's memory sub-budget,
// reporting whether the charge fit under maxPerPeerMemory. An empty key
// (unit-test paths with no connection) is not accounted, matching
// acquirePeerSlot.
func (sr *snapshotReceiver) reservePeerMemory(peerKey string, n int64) bool {
	if peerKey == "" || sr.maxPerPeerMemory <= 0 {
		return true
	}
	sr.peerMu.Lock()
	defer sr.peerMu.Unlock()
	use := sr.peerUse[peerKey]
	if use == nil {
		use = &peerSnapshotUse{}
		sr.peerUse[peerKey] = use
	}
	if use.reserved+n > sr.maxPerPeerMemory {
		if use.idle() {
			delete(sr.peerUse, peerKey)
		}
		return false
	}
	use.reserved += n
	return true
}

// releasePeerMemory returns n charged bytes to peerKey's memory budget.
func (sr *snapshotReceiver) releasePeerMemory(peerKey string, n int64) {
	sr.releasePeer(peerKey, n, 0)
}

// releasePeer returns n bytes to peerKey's memory budget and records bytes to
// its share of the allowance.
func (sr *snapshotReceiver) releasePeer(peerKey string, n, records int64) {
	if peerKey == "" || sr.maxPerPeerMemory <= 0 {
		return
	}
	sr.peerMu.Lock()
	defer sr.peerMu.Unlock()
	use, ok := sr.peerUse[peerKey]
	if !ok {
		return
	}
	use.reserved = max(use.reserved-n, 0)
	use.records = max(use.records-records, 0)
	if use.idle() {
		delete(sr.peerUse, peerKey)
	}
}

// allowHostRecord charges one record to the host's allowance, unless that is
// full.
func (sr *snapshotReceiver) allowHostRecord() bool {
	if sr.recordsUsed.Add(minSnapshotChunkResidentBytes) > sr.maxMemory/snapshotRecordShare {
		sr.recordsUsed.Add(-minSnapshotChunkResidentBytes)
		return false
	}
	return true
}

// allowPeerRecord is allowHostRecord for the peer's share of the allowance. It
// reports false for a peer that is not accounted, whose budget is not either.
func (sr *snapshotReceiver) allowPeerRecord(peerKey string) bool {
	if peerKey == "" || sr.maxPerPeerMemory < snapshotRecordShare*minSnapshotChunkResidentBytes {
		return false
	}
	sr.peerMu.Lock()
	defer sr.peerMu.Unlock()
	use := sr.peerUse[peerKey]
	if use == nil {
		use = &peerSnapshotUse{}
		sr.peerUse[peerKey] = use
	}
	if use.records+minSnapshotChunkResidentBytes > sr.maxPerPeerMemory/snapshotRecordShare {
		return false // the peer holds records, so its entry stays
	}
	use.records += minSnapshotChunkResidentBytes
	return true
}

// chunkMemoryRejection names the ceiling that refused one chunk's reservation,
// so the caller can report which of the two budgets ran out rather than
// attributing every exhaustion to the host-global one.
type chunkMemoryRejection struct {
	detail string
	budget int64
	// peer is set when the peer's share refused.
	peer bool
}

// reserveChunkMemory charges n bytes for one inbound chunk against BOTH the
// host-global budget and the sending peer's sub-budget, returning nil when the
// charge fit under both. On refusal nothing remains charged: the global
// reservation is rolled back before the per-peer refusal is reported, so a
// rejected chunk never leaks budget.
//
// Both ceilings are needed and neither subsumes the other. The global budget
// bounds host memory; the per-peer budget bounds one peer's share of it. Paired
// with releaseChunkMemory.
func (sr *snapshotReceiver) reserveChunkMemory(peerKey string, n int64) *chunkMemoryRejection {
	return sr.reserveShares(peerKey, n, n)
}

// reserveShares is reserveChunkMemory for a charge that is not the same for the
// host and the peer, because only one of them has the rest in its allowance.
// Nothing else charges the budget.
func (sr *snapshotReceiver) reserveShares(peerKey string, host, peer int64) *chunkMemoryRejection {
	if remaining := sr.memoryBudget.Add(-host); remaining < 0 && host > 0 {
		sr.memoryBudget.Add(host)
		return &chunkMemoryRejection{
			detail: "receive memory budget exhausted: raise TransportConfig.MaxSnapshotReceiveMemory",
			budget: sr.maxMemory,
		}
	}
	if !sr.reservePeerMemory(peerKey, peer) {
		sr.memoryBudget.Add(host)
		return &chunkMemoryRejection{
			detail: "per-peer receive memory budget exhausted: one peer may use only " +
				"its share, ceil(n/2)/n of TransportConfig.MaxSnapshotReceiveMemory for " +
				"n = MaxConcurrentSnapshotReceives; raise MaxSnapshotReceiveMemory",
			budget: sr.maxPerPeerMemory,
			peer:   true,
		}
	}
	return nil
}

// releaseChunkMemory returns n previously-reserved bytes to both budgets.
func (sr *snapshotReceiver) releaseChunkMemory(peerKey string, n int64) {
	sr.memoryBudget.Add(n)
	sr.releasePeerMemory(peerKey, n)
}

// transferMemory is the memory one transfer is charged for, in the host's
// account and in the peer's. Every charge is made before the memory is
// allocated, and release returns all of them when the transfer ends, however it
// ends.
//
// The budget is charged the data of each chunk, and the encoded length of each
// path, file record and membership that is kept. The record of each chunk goes
// to the allowance, one part in snapshotRecordShare of the budget, and to the
// budget once the allowance is full. Every part of a frame is counted once at
// most, so no transfer costs the budget more than its whole frames and their
// headers would.
type transferMemory struct {
	sr         *snapshotReceiver
	peerKey    string
	host, peer heldMemory
}

// heldMemory is what a transfer holds of one budget and of its allowance.
type heldMemory struct{ budget, records int64 }

// memoryRefusedError is a charge that a budget refused.
type memoryRefusedError struct {
	detail string
	err    *SnapshotMemoryBudgetExceededError
}

func (e *memoryRefusedError) Error() string { return e.detail }
func (e *memoryRefusedError) Unwrap() error { return e.err }

// reserve charges n bytes to both budgets.
func (m *transferMemory) reserve(n int64) error { return m.charge(n, n) }

// charge charges the host's budget and the peer's.
func (m *transferMemory) charge(host, peer int64) error {
	if rejection := m.sr.reserveShares(m.peerKey, host, peer); rejection != nil {
		accumulated := m.host.budget + host
		if rejection.peer {
			accumulated = m.peer.budget + peer
		}
		return &memoryRefusedError{
			detail: rejection.detail,
			err:    &SnapshotMemoryBudgetExceededError{Accumulated: accumulated, Budget: rejection.budget},
		}
	}
	m.host.budget += host
	m.peer.budget += peer
	return nil
}

// reserveRecord charges the record of one chunk, which the transfer keeps until
// it ends. The host's allowance and the peer's fill up apart: a peer that has
// room in its own pays nothing from its budget because others filled the host's.
func (m *transferMemory) reserveRecord() error {
	host, peer := minSnapshotChunkResidentBytes, minSnapshotChunkResidentBytes
	if m.sr.allowHostRecord() {
		m.host.records += host
		host = 0
	}
	if m.sr.allowPeerRecord(m.peerKey) {
		m.peer.records += peer
		peer = 0
	}
	// On refusal the transfer ends, and release returns what was allowed.
	return m.charge(host, peer)
}

// release returns everything the transfer holds.
func (m *transferMemory) release() {
	m.sr.memoryBudget.Add(m.host.budget)
	m.sr.recordsUsed.Add(-m.host.records)
	m.sr.releasePeer(m.peerKey, m.peer.budget, m.peer.records)
	m.host, m.peer = heldMemory{}, heldMemory{}
}

// transferLimit returns how long ONE inbound transfer of the declared chunk
// count may run before it is failed regardless of progress: transferBudget, or
// chunkAllowance for each chunk when that is longer, which a sender that paces
// its chunks needs. 0 is no limit.
func (sr *snapshotReceiver) transferLimit(chunkCount uint64) time.Duration {
	budget := sr.transferBudget(chunkCount)
	if budget <= 0 {
		return 0
	}
	// Saturated for the same reason as in transferBudget.
	chunkCount = min(chunkCount, uint64(defaultMaxSnapshotChunkCount))
	return max(budget, time.Duration(chunkCount)*sr.chunkAllowance)
}

// transferBudget returns how long ONE inbound transfer of the declared chunk
// count may run by this host's own receive rate (see transferLimit).
//
// A flat ceiling is the wrong shape for this bound. Combined with the
// throughput floor it fixes the work a single held slot represents at
// ceiling * minBytesPerSec — about 14 MB for an hour-and-4 KB/s pair
// applied to every transfer alike — while saying nothing about how much work
// the sender actually claimed to be doing. Deriving the budget from
// the DECLARED work ties the two together: a peer that wants a long slot has
// to declare a large transfer, and a large declaration is already bounded at
// the header by maxAdmissibleChunkCount, which the configured memory budget
// caps.
//
// The declared work is valued at its maximum: ChunkCount chunks of the largest
// payload a chunk may carry. Undershooting here would fail honest transfers, so
// the estimate is deliberately the generous end, and it is then divided by the
// receiver's own configured rate limit and multiplied by
// snapshotTransferRateMultiple. The progress grace period is added on top so
// the two liveness bounds do not contradict each other — a transfer must not
// hit its absolute deadline before the throughput floor has even begun to be
// enforced.
//
// The result is clamped to [minTransferDuration, maxTransferDuration]. A zero
// or negative maxTransferDuration disables the bound entirely, as before, and
// takes precedence over the floor so a test can still pin a tiny ceiling.
func (sr *snapshotReceiver) transferBudget(chunkCount uint64) time.Duration {
	if sr.maxTransferDuration <= 0 {
		return 0
	}
	if sr.bytesPerSec <= 0 {
		// No configured rate to derive from; fall back to the ceiling.
		return sr.maxTransferDuration
	}

	// Saturate at the protocol ceiling. processSnapshotHeader already refuses a
	// larger declaration, but the arithmetic below must not depend on a caller
	// having done that: an unsaturated wire value overflows the product.
	if chunkCount > uint64(defaultMaxSnapshotChunkCount) {
		chunkCount = uint64(defaultMaxSnapshotChunkCount)
	}
	declaredBytes := int64(chunkCount) * int64(maxSnapshotChunkDataLen)

	// Work in SECONDS and clamp before converting to a Duration: at a low
	// configured rate the quotient is large enough that scaling it to
	// nanoseconds would overflow int64.
	seconds := declaredBytes / sr.bytesPerSec
	if seconds > int64(sr.maxTransferDuration/time.Second)/snapshotTransferRateMultiple {
		return sr.maxTransferDuration
	}
	budget := sr.progressGracePeriod +
		time.Duration(seconds*snapshotTransferRateMultiple)*time.Second

	if budget < sr.minTransferDuration {
		budget = sr.minTransferDuration
	}
	if budget > sr.maxTransferDuration {
		budget = sr.maxTransferDuration
	}
	return budget
}

// readFailureReason is the reason a failed stream read is counted under:
// shutdown when stopC is closed, because a stop of the transport cancels a
// blocked read (see cancelSnapshotReadOnStop), and io_error otherwise.
func readFailureReason(stopC <-chan struct{}) snapshotRejectReason {
	select {
	case <-stopC:
		return snapshotRejectShutdown
	default:
		return snapshotRejectIO
	}
}

// cancelSnapshotReadOnStop arms a watcher that resets the read side of an
// inbound snapshot stream when the transport begins shutting down. receiveChunks
// only observes stopC at loop boundaries and during the rate-limit sleep; while
// it is blocked in ReadFrameHeader or io.ReadFull nothing else cancels it, so
// Stop()'s ShutdownAndWait would stall behind the 30s per-frame deadline. This
// mirrors cancelSnapshotWriteOnStop on the send side. The returned release func
// must be called when the transfer ends.
func cancelSnapshotReadOnStop(stream *quic.Stream, stopC <-chan struct{}) func() {
	if stream == nil {
		return func() {}
	}
	done := make(chan struct{})
	go func() {
		select {
		case <-stopC:
			stream.CancelRead(QUICStreamErrShutdown)
		case <-done:
		}
	}()
	return func() { close(done) }
}

// receiveSnapshot processes a snapshot stream. It enforces the concurrency
// semaphore, registers the epoch for in-flight protection, and delegates
// to receiveChunks for the actual I/O. The epoch is the snapshot header's
// Epoch field, the barrier epoch of the streamed bytes, which every current
// sender sets to 0: it streams plaintext inside TLS, and the receiver encrypts
// under its own barrier and records its own epoch (see HandleSnapshot). When
// the epoch is 0 or no tracker is set, in-flight tracking is skipped.
func (sr *snapshotReceiver) receiveSnapshot(stream *quic.Stream, hdr *SnapshotHeader, peerKey string, peer PeerAuth, stopC <-chan struct{}) {
	// Atomically register this receive operation. TryAdd returns false
	// if Stop() has already initiated shutdown, preventing the race
	// between WaitGroup.Add(1) and WaitGroup.Wait().
	if sr.snapshotTracker != nil {
		if !sr.snapshotTracker.TryAdd() {
			sr.rejectSnapshotStream(snapshotRejectShutdown, "transport shutting down", hdr, nil)
			return
		}
		defer sr.snapshotTracker.Done()
	}

	select {
	case <-stopC:
		sr.rejectSnapshotStream(snapshotRejectShutdown, "transport shutting down", hdr, nil)
		return
	default:
	}

	// Authorize the sender from the header BEFORE taking a slot or any
	// memory. Authorizing only once the whole transfer had been buffered
	// would let any cluster-certificate holder — a member of no shard — hold
	// a peer's slots and half the snapshot memory budget for the length of a
	// transfer and starve every snapshot the node needed.
	if err := sr.handler.AuthorizeSnapshot(hdr.ShardID, hdr.ReplicaID, hdr.From, hdr.Index, peer); err != nil {
		if errors.Is(err, ErrSnapshotNotAccepting) {
			sr.rejectStream(snapshotRejectNotAccepting, "shard is not accepting snapshots", hdr, 0, err, slog.LevelDebug)
			return
		}
		sr.rejectSnapshotStream(snapshotRejectUnauthorized, "sender not authorized for this snapshot", hdr, err)
		return
	}

	// Per-peer fairness first: the host-global semaphore alone lets one peer
	// hold every slot, silently starving snapshot delivery to every other
	// recovering follower. peerKey is the peer's authenticated identity, not
	// its transport address — see snapshotFairnessKey.
	if !sr.acquirePeerSlot(peerKey) {
		sr.rejectAuthorizedStream(snapshotRejectConcurrency, "per-peer snapshot concurrency limit reached", hdr)
		return
	}
	defer sr.releasePeerSlot(peerKey)

	// Try to acquire the host-global concurrency semaphore.
	select {
	case sr.sem <- struct{}{}:
		defer func() { <-sr.sem }()
	default:
		// At concurrency limit, drop the snapshot.
		sr.rejectAuthorizedStream(snapshotRejectConcurrency, "global snapshot concurrency limit reached", hdr)
		return
	}

	// Reset the stream's read side on shutdown so a transfer blocked in a
	// frame read cannot hold Stop() for the full per-frame deadline.
	defer cancelSnapshotReadOnStop(stream, stopC)()

	// Register in-flight epoch protection if an epoch tracker is available
	// and the snapshot has a non-zero epoch (barrier-encrypted snapshot).
	// This prevents PurgeEpochsBefore from removing the DEK while the
	// snapshot transfer is in progress. With per-shard barriers the tracker
	// is routed by the snapshot's shardID so the epoch is pinned on the
	// correct tenant barrier; otherwise the single host-wide tracker is used.
	if tracker := sr.trackerForShard(hdr.ShardID); tracker != nil && hdr.Epoch > 0 {
		tracker.RegisterInFlightEpoch(hdr.Epoch)
		defer tracker.DeregisterInFlightEpoch(hdr.Epoch)
	}

	sr.receiveChunks(stream, hdr, peerKey, peer, stopC)
}

// rateLimitChunkSleep computes the per-chunk rate-limit sleep for a chunk of
// length bytes at the given bytesPerSec rate, capped at maxRateLimitChunkSleep.
// The cap bounds the worst case so an absurdly low rate cannot produce a
// multi-day sleep that holds the snapshot concurrency semaphore and memory
// budget. The time a capped sleep cuts off is not made up later, so below
// the rate the cap implies the stream runs faster than bytesPerSec. The
// caller must ensure bytesPerSec > 0.
func rateLimitChunkSleep(length uint32, bytesPerSec int64) time.Duration {
	d := time.Duration(length) * time.Second / time.Duration(bytesPerSec)
	if d > maxRateLimitChunkSleep {
		return maxRateLimitChunkSleep
	}
	return d
}

// receiveChunks reads snapshot chunks from the stream, enforces the memory
// budget, applies rate limiting, and dispatches chunks to the handler.
func (sr *snapshotReceiver) receiveChunks(stream chunkReader, hdr *SnapshotHeader, peerKey string, peer PeerAuth, stopC <-chan struct{}) {
	r := chunkReceive{
		sr:     sr,
		stream: stream,
		hdr:    hdr,
		stopC:  stopC,
		start:  time.Now(),
		// The absolute deadline is derived from the work the sender DECLARED,
		// so a slot's lifetime is proportional to the transfer it was taken out
		// for rather than a flat ceiling every transfer inherits alike.
		limit:  sr.transferLimit(hdr.ChunkCount),
		memory: transferMemory{sr: sr, peerKey: peerKey},
		// Cap initial allocation to prevent a malicious header from causing an
		// oversized pre-allocation. The slice grows dynamically beyond this cap.
		chunks: make([]proto.SnapshotChunk, 0, min(hdr.ChunkCount, maxInitialChunkCap)),
	}
	// memory holds every charge of the transfer. A missed release would be a
	// permanent leak that eventually rejects every inbound snapshot host-wide,
	// so this is the only one.
	defer r.memory.release()
	r.reader = proto.NewSnapshotChunkReader(stream, sr.wire.Proto, r.memory.reserve)

	// Pre-allocate a stopped timer for rate limiting to avoid per-chunk
	// allocations that create GC pressure on large snapshots.
	r.rateLimitTimer = time.NewTimer(0)
	if !r.rateLimitTimer.Stop() {
		<-r.rateLimitTimer.C
	}
	defer r.rateLimitTimer.Stop()

	end := receiveGoesOn
	for i := uint64(0); i < hdr.ChunkCount && end == receiveGoesOn; i++ {
		end = r.receiveFrame()
	}
	if end == receiveRejected {
		return
	}

	// Only commit a snapshot when the transfer is COMPLETE: every expected
	// chunk arrived. A truncated transfer (peer disconnect / early EOF /
	// shutdown) leaves fewer chunks than hdr.ChunkCount; committing it would
	// persist a partial snapshot as the latest snapshot, which recovery would
	// then load as if whole — data corruption. Treat it as a failed receive:
	// log, fire the rejection listener, and do NOT call HandleSnapshot.
	//
	// hdr.ChunkCount == 0 is named explicitly: the count comparison alone
	// (0 != 0) is false, so an empty transfer would otherwise reach the
	// handler without a chunk.
	if end == receiveTruncated || hdr.ChunkCount == 0 || uint64(len(r.chunks)) != hdr.ChunkCount {
		r.discardIncomplete()
		return
	}
	r.deliver(peer)
}

// maxInitialChunkCap is how many chunks a transfer has room for before the
// first one arrives.
const maxInitialChunkCap = 1024

// chunkReceive is the state of one transfer while receiveChunks runs it.
type chunkReceive struct {
	sr     *snapshotReceiver
	stream chunkReader
	hdr    *SnapshotHeader
	stopC  <-chan struct{}

	start          time.Time
	limit          time.Duration
	rateLimitTimer *time.Timer

	memory transferMemory
	reader *proto.SnapshotChunkReader
	chunks []proto.SnapshotChunk

	// nfStream is the stream identity an integration build's sender stamps
	// on each chunk frame (see netFaultStampChunk); 0 in a normal build.
	nfStream uint64
	// totalBytes counts WIRE bytes for the bytes-received metric, and recent
	// those of the last minute for the throughput floor.
	totalBytes int64
	recent     recentBytes
	// zeroFrames counts consecutive zero-length chunk frames, which no
	// legitimate sender produces.
	zeroFrames int
}

// receiveEnd is how a step of a transfer leaves it.
type receiveEnd int

const (
	receiveGoesOn receiveEnd = iota
	// receiveTruncated is a transfer that ended before all expected chunks
	// arrived (early EOF or stop). It must NOT be committed as a snapshot: a
	// partial snapshot persisted as the latest snapshot is usable for recovery
	// and would corrupt state.
	receiveTruncated
	// receiveRejected is a transfer that rejectSnapshot has reported already.
	receiveRejected
)

// reject reports the transfer as discarded.
func (r *chunkReceive) reject(reason snapshotRejectReason, detail string, err error) receiveEnd {
	r.sr.rejectSnapshot(r.hdr, reason, detail, r.totalBytes, err)
	return receiveRejected
}

// receiveFrame receives the next frame and the chunk in it.
func (r *chunkReceive) receiveFrame() receiveEnd {
	if end := r.checkLiveness(); end != receiveGoesOn {
		return end
	}
	length, end := r.readFrameHeader()
	if end != receiveGoesOn {
		return end
	}
	if length == 0 {
		return r.countZeroFrame()
	}
	r.zeroFrames = 0
	if end := r.readChunk(length); end != receiveGoesOn {
		return end
	}
	return r.limitRate(length)
}

// checkLiveness bounds the transfer as a whole. The per-frame deadline is reset
// for every frame, so without these a peer can trickle one frame header per
// deadline and hold its concurrency slot for years.
func (r *chunkReceive) checkLiveness() receiveEnd {
	elapsed := time.Since(r.start)
	if r.limit > 0 && elapsed > r.limit {
		return r.reject(snapshotRejectLiveness, "transfer exceeded maximum duration",
			&SnapshotTransferTimeoutError{
				Elapsed:       elapsed,
				Limit:         r.limit,
				ReceivedBytes: r.totalBytes,
			})
	}
	window, least := min(elapsed, snapshotProgressWindow), r.sr.minBytesPerSec
	if least > 0 && elapsed > r.sr.progressGracePeriod &&
		r.recent.total(elapsed) < int64(window/time.Second)*least {
		return r.reject(snapshotRejectLiveness, "transfer below minimum throughput",
			&SnapshotProgressStalledError{
				Elapsed:        window,
				ReceivedBytes:  r.recent.total(elapsed),
				MinBytesPerSec: least,
			})
	}
	return receiveGoesOn
}

// readFrameHeader reads the header of the next frame, unless the transport
// stops, and returns the length of what follows it.
func (r *chunkReceive) readFrameHeader() (uint32, receiveEnd) {
	select {
	case <-r.stopC:
		return 0, receiveTruncated
	default:
	}
	if err := r.stream.SetReadDeadline(time.Now().Add(config.SnapshotChunkReadTimeout)); err != nil {
		return 0, receiveTruncated
	}

	length, flags, err := readFrameHeaderWindow(r.stream, r.sr.wire)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return 0, receiveTruncated
		}
		// The header was read in full when its validation fails (bad
		// magic, version, flags or length): that is a malformed frame
		// from the peer, also while the transport is stopping.
		reason := readFailureReason(r.stopC)
		if isProtocolViolation(err) {
			reason = snapshotRejectMalformed
		}
		return 0, r.reject(reason, "chunk frame read failed", err)
	}
	// Chunk frames are always written with FlagNone; a compressed one
	// would be parsed as raw chunk bytes, so it is malformed.
	if flags&FlagCompressed != 0 {
		return 0, r.reject(snapshotRejectMalformed, "compressed chunk frame",
			errors.New("transport: snapshot chunk frame sets FlagCompressed"))
	}
	return length, receiveGoesOn
}

// countZeroFrame counts a frame without a chunk.
func (r *chunkReceive) countZeroFrame() receiveEnd {
	r.zeroFrames++
	if r.zeroFrames > maxConsecutiveZeroLengthFrames {
		return r.reject(snapshotRejectLiveness, "zero-length chunk frame flood",
			&SnapshotZeroLengthFrameFloodError{
				Count: r.zeroFrames,
				Max:   maxConsecutiveZeroLengthFrames,
			})
	}
	return receiveGoesOn
}

// readChunk reads the chunk of a frame of length bytes and keeps it.
func (r *chunkReceive) readChunk(length uint32) receiveEnd {
	// The record of the chunk is retained in chunks until the transfer
	// completes. Leaving it out of the account would let a flood of
	// minimum-size chunks hold multiples of the accounted memory.
	if err := r.memory.reserveRecord(); err != nil {
		return r.rejectChunk(length, err)
	}
	chunk, trailer, err := r.reader.ReadChunk(int(length))
	if err != nil {
		return r.rejectChunk(length, err)
	}
	if netFaultEnabled {
		// The bytes past the chunk are not part of it, so a frame is
		// read the same with or without the stream trailer an
		// integration sender stamps; the trailer is read only when
		// the frame carries one.
		r.nfStream = netFaultChunkStream(trailer, 0)
	}

	// Validate chunk fields (including consistency with the stream
	// header used for epoch pinning) to prevent cross-cluster data
	// corruption.
	if err := r.sr.validateChunk(&chunk, r.hdr); err != nil {
		return r.reject(snapshotRejectMalformed, "chunk validation failed", err)
	}

	r.chunks = append(r.chunks, chunk)
	r.totalBytes += int64(length)
	r.recent.add(time.Since(r.start), int64(length))

	// The final expected chunk arrived and passed validation: report
	// the reception now (integration builds only), before its
	// rate-limit sleep and before the handler, either of which can run
	// past a rejoin. The leak check judges this report;
	// SnapshotDelivered below counts recoveries.
	if uint64(len(r.chunks)) == r.hdr.ChunkCount {
		netFaultSnapshotReception(r.hdr.From, r.hdr.ReplicaID, r.nfStream)
	}
	return receiveGoesOn
}

// rejectChunk ends a transfer because a chunk, whose frame has length bytes,
// was not read: for the memory it was refused, for a failure of its stream, or
// because the decoder refused it.
func (r *chunkReceive) rejectChunk(length uint32, err error) receiveEnd {
	var refused *memoryRefusedError
	var failed *proto.SnapshotChunkReadError
	switch {
	case errors.As(err, &refused):
		r.sr.rejectSnapshot(r.hdr, snapshotRejectMemory, refused.detail, r.totalBytes+int64(length), refused.err)
		return receiveRejected
	case errors.As(err, &failed):
		return r.reject(readFailureReason(r.stopC), "chunk body read failed", failed.Err)
	default:
		return r.reject(snapshotRejectMalformed, "chunk unmarshal failed", err)
	}
}

// limitRate sleeps in proportion to the length of a frame, capped so a
// pathologically small configured rate cannot sleep for days while holding the
// concurrency semaphore and memory budget.
func (r *chunkReceive) limitRate(length uint32) receiveEnd {
	if r.sr.bytesPerSec <= 0 {
		return receiveGoesOn
	}
	d := rateLimitChunkSleep(length, r.sr.bytesPerSec)
	if d <= time.Microsecond {
		return receiveGoesOn
	}
	r.rateLimitTimer.Reset(d)
	select {
	case <-r.stopC:
		// Shutdown during the rate-limit sleep: the transfer is truncated, so
		// the discard is logged and reported like every other incomplete one.
		r.rateLimitTimer.Stop()
		return receiveTruncated
	case <-r.rateLimitTimer.C:
		return receiveGoesOn
	}
}

// discardIncomplete reports a transfer that ended before its last chunk.
//
// None of the paths that lead here called rejectSnapshot, so the transfer is
// counted here exactly once: as shutdown when the transport is stopping,
// otherwise as malformed when the header declared no chunks, and otherwise as
// an I/O failure (early EOF or a failed read deadline).
func (r *chunkReceive) discardIncomplete() {
	hdr, received := r.hdr, len(r.chunks)
	reason := readFailureReason(r.stopC)
	if reason != snapshotRejectShutdown && hdr.ChunkCount == 0 {
		reason = snapshotRejectMalformed
	}
	// The rejection is reported before its diagnostic, which is
	// contained (see rejectStream).
	r.sr.notifyRejected(config.SnapshotInfo{
		ShardID:   hdr.ShardID,
		ReplicaID: hdr.ReplicaID,
		Index:     hdr.Index,
		From:      hdr.From,
	})
	supervise.LogContained(func() {
		slog.Warn("snapshot receive incomplete, discarding partial transfer",
			"shard", hdr.ShardID,
			"replica", hdr.ReplicaID,
			"index", hdr.Index,
			"received_chunks", received,
			"expected_chunks", hdr.ChunkCount,
		)
	})
	if r.sr.metrics != nil {
		r.sr.metrics.IncSnapshotsRejected(hdr.ShardID, string(reason))
	}
}

// deliver hands a complete snapshot to the handler.
func (r *chunkReceive) deliver(peer PeerAuth) {
	sr, hdr, n := r.sr, r.hdr, len(r.chunks)
	if err := sr.handler.HandleSnapshot(r.chunks, peer); err != nil {
		// The transfer completed but the handler returned an error: a
		// refused chunk set, a refusal (paused or stopped shard, sender
		// not a member, identity mismatch, superseded install), a
		// failure to store the snapshot, or a recovery that could not be
		// queued after the snapshot was recorded. It is logged and counted as
		// io_error, but OnSnapshotRejected is not fired: that event fires only
		// for a transfer that did not complete. A nil return (a duplicate or
		// declined snapshot) is not a failure and is not counted.
		supervise.LogContained(func() {
			slog.Warn("snapshot handler failed",
				"shard", hdr.ShardID, "replica", hdr.ReplicaID, "chunks", n, "error", err)
		})
		if sr.metrics != nil {
			sr.metrics.IncSnapshotsRejected(hdr.ShardID, string(snapshotRejectIO))
		}
		return
	}
	// Report the stream only once the handler accepted its
	// snapshot, so a transfer the handler rejected is never
	// counted as delivered (integration builds only). A test ties
	// a recovery to the stream that supplied it by the snapshot
	// itself, not by the order of this report and the recovery.
	if netFaultEnabled {
		netFaultSnapshotDelivered(hdr.From, hdr.ReplicaID, r.nfStream)
	}
	// The snapshot is handed off; its report is diagnostics,
	// contained, then OnSnapshotReceived and the metric, each
	// isolated so neither can end this receive goroutine.
	supervise.LogContained(func() {
		slog.Info("snapshot received",
			"shard", hdr.ShardID, "replica", hdr.ReplicaID, "index", hdr.Index, "chunks", n)
	})
	info := config.SnapshotInfo{ShardID: hdr.ShardID, ReplicaID: hdr.ReplicaID, Index: hdr.Index, From: hdr.From}
	var notify, observe func()
	if l := sr.listener; l != nil && l.OnSnapshotReceived != nil {
		cb := l.OnSnapshotReceived
		notify = func() { cb(info) }
	}
	if m := sr.metrics; m != nil {
		elapsed, received := time.Since(r.start), r.totalBytes
		observe = func() { m.IncSnapshotsReceived(hdr.ShardID, received, elapsed) }
	}
	deliverEvent(notify, observe)
}

// rejectSnapshot records a discarded inbound snapshot transfer: the
// IncSnapshotsRejected counter bucketed by reason, a structured warning
// carrying the transfer's identity, size and free-form detail, plus the
// OnSnapshotRejected listener — the same failure signal the truncated-transfer
// path fires — so a dropped receive is observable instead of silently timing
// out the sender's ack wait.
//
// The rejection is reported first (notifyRejected, which hands it to the
// listener dispatcher), then the diagnostic, contained, then the metric:
// user code may not stand between a rejection and its report.
func (sr *snapshotReceiver) rejectSnapshot(hdr *SnapshotHeader, reason snapshotRejectReason, detail string, receivedBytes int64, err error) {
	sr.notifyRejected(config.SnapshotInfo{
		ShardID:   hdr.ShardID,
		ReplicaID: hdr.ReplicaID,
		Index:     hdr.Index,
		From:      hdr.From,
		Err:       err,
	})
	shardID, replicaID, index, chunkCount := hdr.ShardID, hdr.ReplicaID, hdr.Index, hdr.ChunkCount
	supervise.LogContained(func() {
		slog.Warn("snapshot receive rejected, discarding transfer",
			"reason", reason,
			"detail", detail,
			"shard", shardID,
			"replica", replicaID,
			"index", index,
			"received_bytes", receivedBytes,
			"expected_chunks", chunkCount,
			"error", err,
		)
	})
	if sr.metrics != nil {
		sr.metrics.IncSnapshotsRejected(shardID, string(reason))
	}
}

// rejectSnapshotStream records a snapshot transfer discarded before any chunk
// was read: an admission failure (shutdown, global or per-peer concurrency
// limit) or a header-stage failure, where the transfer's identity may not be
// known yet. It fires the same OnSnapshotRejected listener and structured
// warning as rejectSnapshot so every discarded transfer is observable through
// one signal, rather than some paths returning silently and leaving the sender
// to time out its ack wait. hdr may be nil when the header never parsed.
//
// The counter is attributed to shard 0: every caller rejects before the
// sender was authorized, when the shard the header names is whatever the peer
// wrote, and using it as a metric label would let any certificate holder mint
// unbounded series by cycling shard IDs. The log line and the listener still
// carry the shard the header named. A rejection after authorization goes
// through rejectAuthorizedStream.
func (sr *snapshotReceiver) rejectSnapshotStream(reason snapshotRejectReason, detail string, hdr *SnapshotHeader, err error) {
	sr.rejectStream(reason, detail, hdr, 0, err, slog.LevelWarn)
}

// rejectAuthorizedStream is rejectSnapshotStream for a transfer whose sender
// AuthorizeSnapshot has admitted: its shard is verified, and is counted.
func (sr *snapshotReceiver) rejectAuthorizedStream(reason snapshotRejectReason, detail string, hdr *SnapshotHeader) {
	sr.rejectStream(reason, detail, hdr, hdr.ShardID, nil, slog.LevelWarn)
}

// rejectStream records a stream-level rejection, counting it under
// countedShard and logging it at level.
func (sr *snapshotReceiver) rejectStream(reason snapshotRejectReason, detail string, hdr *SnapshotHeader, countedShard uint64, err error, level slog.Level) {
	info := config.SnapshotInfo{Err: err}
	if hdr != nil {
		info.ShardID, info.ReplicaID, info.Index, info.From = hdr.ShardID, hdr.ReplicaID, hdr.Index, hdr.From
	}
	// Reported first, then the diagnostic (contained) and the metric: see
	// rejectSnapshot.
	sr.notifyRejected(info)
	supervise.LogContained(func() {
		slog.Log(context.Background(), level, "snapshot stream rejected, discarding transfer",
			"reason", reason,
			"detail", detail,
			"shard", info.ShardID,
			"replica", info.ReplicaID,
			"index", info.Index,
			"error", err,
		)
	})
	if sr.metrics != nil {
		sr.metrics.IncSnapshotsRejected(countedShard, string(reason))
	}
}

// notifyRejected delivers OnSnapshotRejected on the host's listener
// dispatcher, the same delivery every other source of that event uses, so a
// listener may call any Host API from it, including StopShard, except
// Host.Close, which waits for the dispatcher, and a call that waits for a
// later notification. A slow listener does not hold this receive goroutine.
//
// The host always installs the dispatcher before the transport starts. Only a
// receiver built standalone by this package's tests has none, and there the
// listener runs inline: no engine exists for it to be reentrant against.
func (sr *snapshotReceiver) notifyRejected(info config.SnapshotInfo) {
	if sr.listener == nil || sr.listener.OnSnapshotRejected == nil {
		return
	}
	onRejected := sr.listener.OnSnapshotRejected
	deliver := func() { onRejected(info) }
	if sr.dispatchListener == nil {
		deliverEvent(deliver)
		return
	}
	if !sr.dispatchListener(deliver) {
		// Dropped on a full queue, as the engine drops its own notifications
		// (counted in ListenerNotificationsDropped); named so an operator can
		// tell which event a shard never delivered.
		supervise.LogContained(func() {
			slog.Error("listener notification dropped: the EventListener is not consuming",
				"event", "OnSnapshotRejected",
				"shard_id", info.ShardID)
		})
	}
}

// setListenerDispatcher installs the function that delivers OnSnapshotRejected
// off the receive goroutine. Must be called before any snapshot receives begin.
func (sr *snapshotReceiver) setListenerDispatcher(dispatch func(fn func()) bool) {
	sr.dispatchListener = dispatch
}

// SetEpochTracker sets the epoch tracker for in-flight epoch protection.
// Must be called before any snapshot receives begin. When set, the receiver
// will register/deregister epochs for all encrypted snapshot transfers to
// prevent premature DEK purge.
func (sr *snapshotReceiver) SetEpochTracker(tracker EpochTracker) {
	sr.epochTracker = tracker
}

// SetShardEpochTrackers sets a per-shard epoch tracker resolver. When non-nil
// it takes precedence over the single epochTracker, routing in-flight epoch
// protection to the barrier that owns the snapshot's shard. Must be called
// before any snapshot receives begin.
func (sr *snapshotReceiver) SetShardEpochTrackers(fn func(shardID uint64) EpochTracker) {
	sr.epochTrackerForShard = fn
}

// trackerForShard resolves the in-flight epoch tracker for a shard. A per-shard
// resolver takes precedence (falling through to the single tracker only when it
// returns nil); otherwise the single host-wide tracker is returned. Returns nil
// when no tracker is configured, in which case in-flight protection is skipped.
func (sr *snapshotReceiver) trackerForShard(shardID uint64) EpochTracker {
	if sr.epochTrackerForShard != nil {
		if t := sr.epochTrackerForShard(shardID); t != nil {
			return t
		}
	}
	return sr.epochTracker
}

// SetSnapshotTracker sets the shutdown tracker used to track in-flight
// snapshot receives. This allows Stop() to atomically reject new
// operations and wait for existing ones to complete before tearing down
// connections.
func (sr *snapshotReceiver) SetSnapshotTracker(tracker *shutdownTracker) {
	sr.snapshotTracker = tracker
}

// validateChunk checks bounds on deserialized snapshot chunk fields,
// verifies the DeploymentID matches this receiver's configured deployment,
// and binds the chunk to the stream header (hdr) that was used for epoch
// pinning: a chunk whose ShardID, Index, or Epoch diverges from the header
// could otherwise persist under a barrier epoch that was never pinned,
// letting a concurrent epoch purge strand an undecryptable snapshot.
func (sr *snapshotReceiver) validateChunk(chunk *proto.SnapshotChunk, hdr *SnapshotHeader) error {
	if len(chunk.Filepath) > maxSnapshotFilepathLen {
		return &ChunkFilepathTooLongError{
			ShardID: chunk.ShardID,
			Length:  len(chunk.Filepath),
			Max:     maxSnapshotFilepathLen,
		}
	}
	if chunk.Filepath != "" {
		// chunk.Filepath is INFORMATIONAL and attacker-controllable: the sender
		// sets it to the snapshot's on-disk directory (an ABSOLUTE path), and
		// the receiver ignores it when writing — the on-disk location is built
		// solely from shard/replica/snapshot-index. So absolute paths are
		// legitimate here and must NOT be rejected. We still reject relative
		// ".." traversal (which a clean legitimate path never contains) as
		// defense-in-depth. SECURITY INVARIANT: any future code that turns this
		// field into a write path MUST sanitize it (extract the base name, or
		// filepath.Join onto a fixed base then verify the result stays within
		// that base) — never use it directly.
		cleaned := filepath.Clean(chunk.Filepath)
		if cleaned == ".." ||
			strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) ||
			strings.Contains(cleaned, string(filepath.Separator)+".."+string(filepath.Separator)) {
			return &ChunkFilepathTraversalError{
				ShardID:  chunk.ShardID,
				Filepath: chunk.Filepath,
			}
		}
	}
	if len(chunk.Data) > maxSnapshotChunkDataLen {
		return &ChunkDataTooLargeError{
			ShardID: chunk.ShardID,
			Length:  len(chunk.Data),
			Max:     maxSnapshotChunkDataLen,
		}
	}
	if sr.deploymentID != 0 && chunk.DeploymentID != sr.deploymentID {
		return &ChunkDeploymentIDMismatchError{
			ShardID:  chunk.ShardID,
			Expected: sr.deploymentID,
			Got:      chunk.DeploymentID,
		}
	}
	if hdr != nil {
		if chunk.ShardID != hdr.ShardID {
			return &ChunkHeaderMismatchError{
				Field:       "shard_id",
				ChunkID:     chunk.ChunkID,
				HeaderValue: hdr.ShardID,
				ChunkValue:  chunk.ShardID,
			}
		}
		if chunk.Index != hdr.Index {
			return &ChunkHeaderMismatchError{
				Field:       "index",
				ChunkID:     chunk.ChunkID,
				HeaderValue: hdr.Index,
				ChunkValue:  chunk.Index,
			}
		}
		if chunk.Epoch != hdr.Epoch {
			return &ChunkHeaderMismatchError{
				Field:       "epoch",
				ChunkID:     chunk.ChunkID,
				HeaderValue: hdr.Epoch,
				ChunkValue:  chunk.Epoch,
			}
		}
		// The header's sender and target are what AuthorizeSnapshot admitted;
		// a chunk naming others would be persisted on an authorization it
		// never received.
		if chunk.From != hdr.From {
			return &ChunkHeaderMismatchError{
				Field:       "from",
				ChunkID:     chunk.ChunkID,
				HeaderValue: hdr.From,
				ChunkValue:  chunk.From,
			}
		}
		if chunk.ReplicaID != hdr.ReplicaID {
			return &ChunkHeaderMismatchError{
				Field:       "replica_id",
				ChunkID:     chunk.ChunkID,
				HeaderValue: hdr.ReplicaID,
				ChunkValue:  chunk.ReplicaID,
			}
		}
	}
	return nil
}

// maxAdmissibleChunkCount returns the largest declared ChunkCount this
// receiver can admit: the fixed protocol ceiling, lowered to what the
// configured memory budget could actually hold. The fixed ceiling alone is not
// a memory bound — a peer declaring it and sending minimum-size chunks holds
// ChunkCount * minSnapshotChunkResidentBytes, which for a small budget is
// orders of magnitude past it — so the transfer is refused at the header
// instead of after the memory has been committed.
//
// What the memory holds is the sum the chunks are charged to: as many records as
// fit the allowance, and as many more as fit the budget (see
// transferMemory.reserveRecord).
func (sr *snapshotReceiver) maxAdmissibleChunkCount() uint64 {
	limit := uint64(defaultMaxSnapshotChunkCount)
	if sr.maxMemory > 0 {
		allowed := sr.maxMemory / snapshotRecordShare / minSnapshotChunkResidentBytes
		limit = min(limit, uint64(allowed+sr.maxMemory/minSnapshotChunkResidentBytes))
	}
	return limit
}

// AvailableMemory returns the remaining memory budget for snapshot receives.
// Used for testing and monitoring.
func (sr *snapshotReceiver) AvailableMemory() int64 {
	return sr.memoryBudget.Load()
}
