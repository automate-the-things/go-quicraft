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

	// snapshotChunkFixedWireBytes is the smallest frame a valid chunk can
	// arrive in: its fields without a path, a member or data.
	snapshotChunkFixedWireBytes = int64((&proto.SnapshotChunk{}).Size())

	// minSnapshotChunkResidentBytes is the least memory one admitted chunk can
	// occupy: the smallest frame a valid chunk can arrive in, plus its
	// retained struct header. It is the record of a chunk, which the allowance
	// beside the budget is charged (see transferMemory), and converts a memory
	// budget into a chunk-count ceiling at admission time.
	minSnapshotChunkResidentBytes = snapshotChunkFixedWireBytes + snapshotChunkStructBytes

	// maxSnapshotChunkResidentBytes is the most memory one admitted chunk can
	// occupy without members: its record, plus the largest Data payload a chunk
	// may carry, plus the longest filepath it may name and the fields beside
	// it, which are kept encoded and decoded (see chunkFile.decodeMetadata). It is the FLOOR on the
	// derived per-peer memory ceiling (see snapshotReceiver.maxPerPeerMemory),
	// so an operator who configures a small MaxSnapshotReceiveMemory cannot end
	// up with a per-peer ceiling too tight for a single legal chunk — which
	// would refuse every transfer rather than only unfair ones.
	maxSnapshotChunkResidentBytes = minSnapshotChunkResidentBytes +
		int64(maxSnapshotChunkDataLen) + 2*int64(maxSnapshotFilepathLen) +
		2*snapshotChunkFixedWireBytes + 1<<10
)

const (
	// snapshotRecordShare is the part of the receive memory budget, and of a
	// peer's share of it, that is allowed on top for the records of the chunks.
	// Without it a host that paces its snapshots, and sends the same bytes in up
	// to 32 times the chunks, would use up a budget that admits them in large
	// ones.
	snapshotRecordShare = 64

	// snapshotFrontBufferBytes is what the allowance has for the buffer of one
	// transfer, which holds what stands before the data of a chunk. A longer
	// buffer takes the rest from the budget.
	snapshotFrontBufferBytes = 512 << 10
)

// maxRateLimitChunkSleep caps the per-chunk rate-limit sleep. A pathologically
// small MaxSnapshotReceiveRate (combined with a large chunk) could otherwise
// compute a multi-day sleep, holding the concurrency semaphore and memory
// budget for the entire duration and stalling availability. The ceiling bounds
// any single sleep to a few seconds; the configured rate is still honored on
// average across chunks. TransportConfig.Validate also enforces a sane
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

	// recordsUsed and buffersUsed are what the records of all chunks and the
	// buffers of all transfers hold of the allowance (see transferMemory).
	recordsUsed atomic.Int64
	buffersUsed atomic.Int64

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
// Both live in ONE entry, guarded by peerMu, because their lifetimes are the
// same: memory is only ever charged by a transfer that holds a slot, and every
// charge is refunded before the slot it was taken under is released (the
// refund runs inside receiveChunks, which returns before receiveSnapshot's
// deferred releasePeerSlot). Pruning the entry at zero slots therefore cannot
// discard a live reservation, and the map stays bounded across peer churn.
type peerSnapshotUse struct {
	slots    int
	reserved int64
	records  int64
	buffers  int64
}

// idle reports whether the peer holds nothing, so that its entry can go.
func (u *peerSnapshotUse) idle() bool {
	return u.slots == 0 && u.reserved == 0 && u.records == 0 && u.buffers == 0
}

// The amounts of memory an entry counts.
func peerReserved(u *peerSnapshotUse) *int64 { return &u.reserved }
func peerRecords(u *peerSnapshotUse) *int64  { return &u.records }
func peerBuffers(u *peerSnapshotUse) *int64  { return &u.buffers }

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
	return sr.reservePeer(peerKey, n, sr.maxPerPeerMemory, peerReserved)
}

// reservePeer adds n to one amount of a peer's use unless that passes limit.
func (sr *snapshotReceiver) reservePeer(peerKey string, n, limit int64, amount func(*peerSnapshotUse) *int64) bool {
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
	if *amount(use)+n > limit {
		if use.idle() {
			delete(sr.peerUse, peerKey)
		}
		return false
	}
	*amount(use) += n
	return true
}

// releasePeerMemory returns n charged bytes to peerKey's memory budget.
func (sr *snapshotReceiver) releasePeerMemory(peerKey string, n int64) {
	sr.releasePeer(peerKey, n, peerReserved)
}

// releasePeer takes n off one amount of a peer's use.
func (sr *snapshotReceiver) releasePeer(peerKey string, n int64, amount func(*peerSnapshotUse) *int64) {
	if peerKey == "" || sr.maxPerPeerMemory <= 0 {
		return
	}
	sr.peerMu.Lock()
	defer sr.peerMu.Unlock()
	use, ok := sr.peerUse[peerKey]
	if !ok {
		return
	}
	held := amount(use)
	*held = max(*held-n, 0)
	if use.idle() {
		delete(sr.peerUse, peerKey)
	}
}

// chunkMemoryRejection names the ceiling that refused one chunk's reservation,
// so the caller can report which of the two budgets ran out rather than
// attributing every exhaustion to the host-global one.
type chunkMemoryRejection struct {
	detail string
	budget int64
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
	if remaining := sr.memoryBudget.Add(-n); remaining < 0 {
		sr.memoryBudget.Add(n)
		return &chunkMemoryRejection{
			detail: "receive memory budget exhausted: raise TransportConfig.MaxSnapshotReceiveMemory",
			budget: sr.maxMemory,
		}
	}
	if !sr.reservePeerMemory(peerKey, n) {
		sr.memoryBudget.Add(n)
		return &chunkMemoryRejection{
			detail: "per-peer receive memory budget exhausted: one peer may use only " +
				"its share, ceil(n/2)/n of TransportConfig.MaxSnapshotReceiveMemory for " +
				"n = MaxConcurrentSnapshotReceives; raise MaxSnapshotReceiveMemory",
			budget: sr.maxPerPeerMemory,
		}
	}
	return nil
}

// releaseChunkMemory returns n previously-reserved bytes to both budgets.
func (sr *snapshotReceiver) releaseChunkMemory(peerKey string, n int64) {
	sr.memoryBudget.Add(n)
	sr.releasePeerMemory(peerKey, n)
}

// transferMemory is the memory one transfer holds: what it has charged to the
// budget, and to the allowance beside the budget for the records of its chunks
// and for its buffer. Every charge is made before the memory is allocated, and
// release returns all of them when the transfer ends, however it ends.
//
// The records have snapshotRecordShare of the budget and the buffers
// snapshotFrontBufferBytes for each transfer that may run at once. Neither part
// lends to the other, so a flood of records takes no buffer away. A peer has
// the same share of each part as of the budget: its records are limited to
// snapshotRecordShare of its budget, and its buffers to those of the transfers
// it may run, which are the same share of all transfers. Where its budget is
// raised to hold one chunk, it still runs no more transfers and needs no more
// buffers.
type transferMemory struct {
	sr      *snapshotReceiver
	peerKey string
	// charged is held of the budget. It includes overflow, the part of the
	// buffer that snapshotFrontBufferBytes does not cover.
	charged, overflow int64
	// records and buffer are held of the allowance.
	records, buffer int64
}

// memoryRefusedError is a charge that a budget or an allowance refused.
type memoryRefusedError struct {
	detail string
	err    *SnapshotMemoryBudgetExceededError
}

func (e *memoryRefusedError) Error() string { return e.detail }
func (e *memoryRefusedError) Unwrap() error { return e.err }

// refusal is the error for a rejection of a transfer that would have held
// accumulated bytes of what ran out.
func refusal(rejection *chunkMemoryRejection, accumulated int64) error {
	return &memoryRefusedError{
		detail: rejection.detail,
		err:    &SnapshotMemoryBudgetExceededError{Accumulated: accumulated, Budget: rejection.budget},
	}
}

// reserve charges n bytes to the budget.
func (m *transferMemory) reserve(n int64) error {
	if rejection := m.sr.reserveChunkMemory(m.peerKey, n); rejection != nil {
		return refusal(rejection, m.charged+n)
	}
	m.charged += n
	return nil
}

// giveBack returns n bytes of what reserve charged.
func (m *transferMemory) giveBack(n int64) {
	m.sr.releaseChunkMemory(m.peerKey, n)
	m.charged -= n
}

// reserveRecord charges the allowance for the record of one chunk, which the
// transfer keeps until it ends.
func (m *transferMemory) reserveRecord() error {
	sr, n := m.sr, minSnapshotChunkResidentBytes
	if rejection := sr.reservePart(m.peerKey, "chunk records", &sr.recordsUsed, peerRecords, n,
		sr.maxMemory/snapshotRecordShare, sr.maxPerPeerMemory/snapshotRecordShare); rejection != nil {
		return refusal(rejection, m.records+n)
	}
	m.records += n
	return nil
}

// holdBuffer makes what is charged for the buffer size bytes: as much as the
// allowance has for one transfer, and the rest from the budget.
func (m *transferMemory) holdBuffer(size int64) error {
	sr := m.sr
	inside := min(size, snapshotFrontBufferBytes)
	switch n := inside - m.buffer; {
	case n > 0:
		if rejection := sr.reservePart(m.peerKey, "frame buffers", &sr.buffersUsed, peerBuffers, n,
			int64(cap(sr.sem))*snapshotFrontBufferBytes, int64(sr.maxPerPeer)*snapshotFrontBufferBytes); rejection != nil {
			return refusal(rejection, inside)
		}
	case n < 0:
		sr.releasePart(m.peerKey, &sr.buffersUsed, peerBuffers, -n)
	}
	m.buffer = inside

	switch n := size - inside - m.overflow; {
	case n > 0:
		if err := m.reserve(n); err != nil {
			return err
		}
	case n < 0:
		m.giveBack(-n)
	}
	m.overflow = size - inside
	return nil
}

// release returns everything the transfer holds.
func (m *transferMemory) release() {
	m.sr.releaseChunkMemory(m.peerKey, m.charged)
	m.sr.releasePart(m.peerKey, &m.sr.recordsUsed, peerRecords, m.records)
	m.sr.releasePart(m.peerKey, &m.sr.buffersUsed, peerBuffers, m.buffer)
	m.charged, m.overflow, m.records, m.buffer = 0, 0, 0, 0
}

// reservePart charges n bytes to one part of the allowance, the host's and the
// sending peer's, and leaves nothing charged on refusal.
func (sr *snapshotReceiver) reservePart(peerKey, name string, used *atomic.Int64, of func(*peerSnapshotUse) *int64, n, limit, peerLimit int64) *chunkMemoryRejection {
	const advice = " exhausted: raise TransportConfig.MaxSnapshotReceiveMemory, or send larger chunks"
	if used.Add(n) > limit {
		used.Add(-n)
		return &chunkMemoryRejection{detail: "receive memory allowance for " + name + advice, budget: limit}
	}
	if !sr.reservePeer(peerKey, n, peerLimit, of) {
		used.Add(-n)
		return &chunkMemoryRejection{detail: "per-peer receive memory allowance for " + name + advice, budget: peerLimit}
	}
	return nil
}

// releasePart returns n bytes that reservePart charged.
func (sr *snapshotReceiver) releasePart(peerKey string, used *atomic.Int64, of func(*peerSnapshotUse) *int64, n int64) {
	used.Add(-n)
	sr.releasePeer(peerKey, n, of)
}

// chunkFile reads the chunks of one transfer. It keeps the data of a chunk and
// nothing else of its frame: what stands before the data goes into one buffer,
// and the data is read from the stream into memory of its own.
type chunkFile struct {
	memory *transferMemory
	// buf holds what stands before the data of the chunk in hand, and is used
	// again for the next one.
	buf []byte
	// metadata is the encoded path, file record and membership of the last
	// chunk, and repeated a chunk with these fields decoded and no other. The
	// chunks of a snapshot file all share them.
	metadata []byte
	repeated proto.SnapshotChunk
}

// minFrontBufferBytes is the shortest buffer made for a frame that is longer.
const minFrontBufferBytes = 4 << 10

// read reads a chunk from its frame of length bytes. trailer is what the frame
// holds after the chunk, when it is short; it is good until the next read. The
// error is a memoryRefusedError when the memory for the chunk is refused, a
// chunkReadError when the stream fails, and the decoder's otherwise.
//
// A length the peer declares is checked against the frame, and charged, before
// memory is taken for it.
func (f *chunkFile) read(stream io.Reader, length int, w proto.WireWindow) (chunk proto.SnapshotChunk, trailer []byte, err error) {
	front, err := f.readFront(stream, length, w)
	if err != nil {
		return chunk, nil, err
	}
	rest := length - front.Len() - front.DataLen()
	if rest < 0 {
		return chunk, nil, proto.ErrBufferTooSmall
	}
	if !front.MetadataEqual(f.buf, f.metadata) {
		if err := f.decodeMetadata(&front); err != nil {
			return chunk, nil, err
		}
	}
	chunk = f.repeated
	chunk.UnmarshalFront(f.buf, &front)
	if n := front.DataLen(); n > 0 {
		if err := f.memory.reserve(int64(n)); err != nil {
			return chunk, nil, err
		}
		chunk.Data = make([]byte, n)
		if err := readBody(stream, chunk.Data); err != nil {
			return chunk, nil, err
		}
	}
	trailer, err = f.readRest(stream, rest)
	return chunk, trailer, err
}

// readFront reads what stands before the data of a frame of length bytes into
// buf, and not one byte more.
func (f *chunkFile) readFront(stream io.Reader, length int, w proto.WireWindow) (front proto.SnapshotChunkFront, err error) {
	for held := 0; ; {
		more, err := front.Scan(f.buf[:held], w)
		if err != nil || more == 0 {
			return front, err
		}
		if more > length-held {
			return front, proto.ErrBufferTooSmall
		}
		if err := f.grow(held, held+more, length); err != nil {
			return front, err
		}
		if err := readBody(stream, f.buf[held:held+more]); err != nil {
			return front, err
		}
		held += more
	}
}

// grow makes buf at least need bytes long and keeps its first held bytes. The
// frame it is for has length bytes.
func (f *chunkFile) grow(held, need, length int) error {
	if need <= len(f.buf) {
		return nil
	}
	size := max(need, 2*len(f.buf), minFrontBufferBytes)
	if need <= snapshotFrontBufferBytes {
		size = min(size, snapshotFrontBufferBytes)
	}
	size = min(size, length)
	// Both are in memory while the bytes are copied.
	if err := f.memory.holdBuffer(int64(len(f.buf) + size)); err != nil {
		return err
	}
	longer := make([]byte, size)
	copy(longer, f.buf[:held])
	f.buf = longer
	return f.memory.holdBuffer(int64(size))
}

// decodeMetadata decodes the metadata in buf for this chunk and for those that
// repeat it. What the decoded copy can take is reserved first, and stays so
// until the transfer ends, because the chunks refer to it. The encoded copy of
// the metadata before is dropped.
func (f *chunkFile) decodeMetadata(front *proto.SnapshotChunkFront) error {
	if err := f.memory.reserve(int64(front.DecodedSize())); err != nil {
		return err
	}
	if n := front.MetadataLen() - cap(f.metadata); n > 0 {
		if err := f.memory.reserve(int64(n)); err != nil {
			return err
		}
		f.metadata = nil // first, because only the difference is charged
		f.metadata = make([]byte, 0, front.MetadataLen())
	}
	f.repeated = proto.SnapshotChunk{}
	if err := f.repeated.UnmarshalFrontMetadata(f.buf, front); err != nil {
		return err
	}
	f.metadata = front.AppendMetadata(f.metadata[:0], f.buf)
	return nil
}

// readRest reads the n bytes of a frame that follow its chunk. It returns them
// when buf holds them all, and drops them otherwise.
func (f *chunkFile) readRest(stream io.Reader, n int) ([]byte, error) {
	kept := n <= len(f.buf)
	for n > len(f.buf) {
		if err := readBody(stream, f.buf); err != nil {
			return nil, err
		}
		n -= len(f.buf)
	}
	if err := readBody(stream, f.buf[:n]); err != nil || !kept {
		return nil, err
	}
	return f.buf[:n], nil
}

// readBody fills p from stream.
func readBody(stream io.Reader, p []byte) error {
	if _, err := io.ReadFull(stream, p); err != nil {
		return &chunkReadError{err}
	}
	return nil
}

// chunkReadError is a failure to read a chunk from its stream.
type chunkReadError struct{ err error }

func (e *chunkReadError) Error() string { return e.err.Error() }
func (e *chunkReadError) Unwrap() error { return e.err }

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
//
//nolint:gocyclo // chunk streaming interleaves liveness accounting, frame checks, validation and rate limiting, and each of them ends the transfer in its own way
func (sr *snapshotReceiver) receiveChunks(stream chunkReader, hdr *SnapshotHeader, peerKey string, peer PeerAuth, stopC <-chan struct{}) { //nolint:gocognit // metrics instrumentation
	recvStart := time.Now()
	// Cap initial allocation to prevent a malicious header from causing an
	// oversized pre-allocation. The slice grows dynamically beyond this cap.
	const maxInitialChunkCap = 1024
	initCap := hdr.ChunkCount
	if initCap > maxInitialChunkCap {
		initCap = maxInitialChunkCap
	}
	chunks := make([]proto.SnapshotChunk, 0, initCap)
	// nfStream is the stream identity an integration build's sender stamps
	// on each chunk frame (see netFaultStampChunk); 0 in a normal build.
	var nfStream uint64
	// totalBytes counts WIRE bytes for the bytes-received metric, and recent
	// those of the last minute for the throughput floor.
	var totalBytes int64
	var recent recentBytes

	// memory holds every charge of the transfer. A missed release would be a
	// permanent leak that eventually rejects every inbound snapshot host-wide,
	// so this is the only one.
	memory := transferMemory{sr: sr, peerKey: peerKey}
	defer memory.release()
	file := chunkFile{memory: &memory}

	// Pre-allocate a stopped timer for rate limiting to avoid per-chunk
	// allocations that create GC pressure on large snapshots.
	rateLimitTimer := time.NewTimer(0)
	if !rateLimitTimer.Stop() {
		<-rateLimitTimer.C
	}
	defer rateLimitTimer.Stop()

	// The absolute deadline is derived from the work the sender DECLARED, so a
	// slot's lifetime is proportional to the transfer it was taken out for
	// rather than a flat ceiling every transfer inherits alike.
	transferLimit := sr.transferLimit(hdr.ChunkCount)

	// truncated tracks whether the transfer ended before all expected chunks
	// arrived (early EOF or stop). A truncated transfer must NOT be committed
	// as a snapshot: a partial snapshot persisted as the latest snapshot is
	// usable for recovery and would corrupt state.
	truncated := false

	// zeroFrames counts consecutive zero-length chunk frames, which no
	// legitimate sender produces.
	zeroFrames := 0

	for i := uint64(0); i < hdr.ChunkCount; i++ {
		// Bound the transfer as a whole. The per-frame deadline below is reset
		// on every iteration, so without these a peer can trickle one frame
		// header per deadline and hold its concurrency slot for years.
		elapsed := time.Since(recvStart)
		if transferLimit > 0 && elapsed > transferLimit {
			sr.rejectSnapshot(hdr, snapshotRejectLiveness, "transfer exceeded maximum duration", totalBytes,
				&SnapshotTransferTimeoutError{
					Elapsed:       elapsed,
					Limit:         transferLimit,
					ReceivedBytes: totalBytes,
				})
			return
		}
		window := min(elapsed, snapshotProgressWindow)
		if sr.minBytesPerSec > 0 && elapsed > sr.progressGracePeriod &&
			recent.total(elapsed) < int64(window/time.Second)*sr.minBytesPerSec {
			sr.rejectSnapshot(hdr, snapshotRejectLiveness, "transfer below minimum throughput", totalBytes,
				&SnapshotProgressStalledError{
					Elapsed:        window,
					ReceivedBytes:  recent.total(elapsed),
					MinBytesPerSec: sr.minBytesPerSec,
				})
			return
		}

		select {
		case <-stopC:
			// Stop requested: mark truncated and exit the loop. (A bare
			// break here would only break the select, not the for loop,
			// so set the flag and break the loop explicitly.)
			truncated = true
		default:
		}
		if truncated {
			break
		}

		if err := stream.SetReadDeadline(time.Now().Add(config.SnapshotChunkReadTimeout)); err != nil {
			truncated = true
			break
		}

		length, flags, err := readFrameHeaderWindow(stream, sr.wire)
		if err != nil {
			if errors.Is(err, io.EOF) {
				truncated = true
				break
			}
			// The header was read in full when its validation fails (bad
			// magic, version, flags or length): that is a malformed frame
			// from the peer, also while the transport is stopping.
			reason := readFailureReason(stopC)
			if isProtocolViolation(err) {
				reason = snapshotRejectMalformed
			}
			sr.rejectSnapshot(hdr, reason, "chunk frame read failed", totalBytes, err)
			return
		}
		// Chunk frames are always written with FlagNone; a compressed one
		// would be parsed as raw chunk bytes, so it is malformed.
		if flags&FlagCompressed != 0 {
			sr.rejectSnapshot(hdr, snapshotRejectMalformed, "compressed chunk frame", totalBytes,
				errors.New("transport: snapshot chunk frame sets FlagCompressed"))
			return
		}

		if length == 0 {
			zeroFrames++
			if zeroFrames > maxConsecutiveZeroLengthFrames {
				sr.rejectSnapshot(hdr, snapshotRejectLiveness, "zero-length chunk frame flood", totalBytes,
					&SnapshotZeroLengthFrameFloodError{
						Count: zeroFrames,
						Max:   maxConsecutiveZeroLengthFrames,
					})
				return
			}
			continue
		}
		zeroFrames = 0

		// The record of the chunk is retained in chunks until the transfer
		// completes. Leaving it out of the account would let a flood of
		// minimum-size chunks hold multiples of the accounted memory.
		if err := memory.reserveRecord(); err != nil {
			sr.rejectChunk(hdr, length, totalBytes, err, stopC)
			return
		}
		chunk, trailer, err := file.read(stream, int(length), sr.wire.Proto)
		if err != nil {
			sr.rejectChunk(hdr, length, totalBytes, err, stopC)
			return
		}
		if netFaultEnabled {
			// The bytes past the chunk are not part of it, so a frame is
			// read the same with or without the stream trailer an
			// integration sender stamps; the trailer is read only when
			// the frame carries one.
			nfStream = netFaultChunkStream(trailer, 0)
		}

		// Validate chunk fields (including consistency with the stream
		// header used for epoch pinning) to prevent oversized allocations
		// and cross-cluster data corruption.
		if err := sr.validateChunk(&chunk, hdr); err != nil {
			sr.rejectSnapshot(hdr, snapshotRejectMalformed, "chunk validation failed", totalBytes, err)
			return
		}

		chunks = append(chunks, chunk)
		totalBytes += int64(length)
		recent.add(time.Since(recvStart), int64(length))

		// The final expected chunk arrived and passed validation: report
		// the reception now (integration builds only), before its
		// rate-limit sleep and before the handler, either of which can run
		// past a rejoin. The leak check judges this report;
		// SnapshotDelivered below counts recoveries.
		if uint64(len(chunks)) == hdr.ChunkCount {
			netFaultSnapshotReception(hdr.From, hdr.ReplicaID, nfStream)
		}

		// Apply rate limiting: sleep proportional to chunk size, capped so a
		// pathologically small configured rate cannot sleep for days while
		// holding the concurrency semaphore and memory budget.
		if sr.bytesPerSec > 0 {
			chunkDuration := rateLimitChunkSleep(length, sr.bytesPerSec)
			if chunkDuration > time.Microsecond {
				rateLimitTimer.Reset(chunkDuration)
				select {
				case <-stopC:
					// Shutdown during the rate-limit sleep: flow into the
					// truncated-transfer path below so the discard is logged
					// and reported like every other incomplete transfer.
					rateLimitTimer.Stop()
					truncated = true
				case <-rateLimitTimer.C:
				}
			}
		}
		if truncated {
			break
		}
	}

	// Only commit a snapshot when the transfer is COMPLETE: every expected
	// chunk arrived. A truncated transfer (peer disconnect / early EOF /
	// shutdown) leaves fewer chunks than hdr.ChunkCount; committing it would
	// persist a partial snapshot as the latest snapshot, which recovery would
	// then load as if whole — data corruption. Treat it as a failed receive:
	// log, fire the rejection listener, and do NOT call HandleSnapshot.
	//
	// hdr.ChunkCount == 0 is named explicitly: the count comparison alone
	// (0 != 0) is false, so an empty transfer would otherwise fall through to
	// a silent return with no log and no listener callback.
	//
	// None of the paths that reach here called rejectSnapshot (each of those
	// returns at once), so the transfer is counted here exactly once: as
	// shutdown when the transport is stopping, otherwise as malformed when
	// the header declared no chunks, and otherwise as an I/O failure (early
	// EOF or a failed read deadline).
	if truncated || hdr.ChunkCount == 0 || uint64(len(chunks)) != hdr.ChunkCount {
		reason := readFailureReason(stopC)
		if reason != snapshotRejectShutdown && hdr.ChunkCount == 0 {
			reason = snapshotRejectMalformed
		}
		// The rejection is reported before its diagnostic, which is
		// contained (see rejectStream).
		sr.notifyRejected(config.SnapshotInfo{
			ShardID:   hdr.ShardID,
			ReplicaID: hdr.ReplicaID,
			Index:     hdr.Index,
			From:      hdr.From,
		})
		received := len(chunks)
		supervise.LogContained(func() {
			slog.Warn("snapshot receive incomplete, discarding partial transfer",
				"shard", hdr.ShardID,
				"replica", hdr.ReplicaID,
				"index", hdr.Index,
				"received_chunks", received,
				"expected_chunks", hdr.ChunkCount,
			)
		})
		if sr.metrics != nil {
			sr.metrics.IncSnapshotsRejected(hdr.ShardID, string(reason))
		}
		return
	}

	if len(chunks) > 0 {
		if err := sr.handler.HandleSnapshot(chunks, peer); err != nil {
			// The transfer completed but the handler returned an error: a
			// refused chunk set, a refusal (paused or stopped shard, sender
			// not a member, identity mismatch, superseded install), a
			// failure to store the snapshot, or a recovery that could not be
			// queued after the snapshot was recorded. It is logged and counted as io_error, but
			// OnSnapshotRejected is not fired: that event fires only for a
			// transfer that did not complete. A nil return (a duplicate or declined snapshot)
			// is not a failure and is not counted.
			n := len(chunks)
			supervise.LogContained(func() {
				slog.Warn("snapshot handler failed",
					"shard", hdr.ShardID, "replica", hdr.ReplicaID, "chunks", n, "error", err)
			})
			if sr.metrics != nil {
				sr.metrics.IncSnapshotsRejected(hdr.ShardID, string(snapshotRejectIO))
			}
		} else {
			// Report the stream only once the handler accepted its
			// snapshot, so a transfer the handler rejected is never
			// counted as delivered (integration builds only). A test ties
			// a recovery to the stream that supplied it by the snapshot
			// itself, not by the order of this report and the recovery.
			if netFaultEnabled {
				netFaultSnapshotDelivered(hdr.From, hdr.ReplicaID, nfStream)
			}
			// The snapshot is handed off; its report is diagnostics,
			// contained, then OnSnapshotReceived and the metric, each
			// isolated so neither can end this receive goroutine.
			n := len(chunks)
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
				elapsed := time.Since(recvStart)
				observe = func() { m.IncSnapshotsReceived(hdr.ShardID, totalBytes, elapsed) }
			}
			deliverEvent(notify, observe)
		}
	}
}

// rejectChunk ends a transfer because a chunk, whose frame has length bytes,
// was not read: for the memory it was refused, for a failure of its stream, or
// because the decoder refused it.
func (sr *snapshotReceiver) rejectChunk(hdr *SnapshotHeader, length uint32, receivedBytes int64, err error, stopC <-chan struct{}) {
	var refused *memoryRefusedError
	var failed *chunkReadError
	switch {
	case errors.As(err, &refused):
		sr.rejectSnapshot(hdr, snapshotRejectMemory, refused.detail, receivedBytes+int64(length), refused.err)
	case errors.As(err, &failed):
		sr.rejectSnapshot(hdr, readFailureReason(stopC), "chunk body read failed", receivedBytes, failed.err)
	default:
		sr.rejectSnapshot(hdr, snapshotRejectMalformed, "chunk unmarshal failed", receivedBytes, err)
	}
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
func (sr *snapshotReceiver) maxAdmissibleChunkCount() uint64 {
	limit := uint64(defaultMaxSnapshotChunkCount)
	if sr.maxMemory > 0 {
		if budgeted := uint64(sr.maxMemory / minSnapshotChunkResidentBytes); budgeted < limit {
			limit = budgeted
		}
	}
	return limit
}

// AvailableMemory returns the remaining memory budget for snapshot receives.
// Used for testing and monitoring.
func (sr *snapshotReceiver) AvailableMemory() int64 {
	return sr.memoryBudget.Load()
}
