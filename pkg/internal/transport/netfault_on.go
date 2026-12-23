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

//go:build quicraft_netfault

package transport

import "github.com/jeremyhahn/go-quicraft/test/netfault"

// netFaultEnabled gates the send-path check. See netfault_off.go for why this
// is a constant rather than a variable.
const netFaultEnabled = true

// netFaultDrop forwards to the injector.
//
// The state lives in test/netfault rather than here because the integration
// suites that drive it sit outside pkg/ and so cannot import an internal
// package. This file is the only thing that couples the two, and it exists
// only under the build tag, so a normal build never pulls test/netfault into
// the dependency graph.
func netFaultDrop(shardID, from, to uint64) bool {
	return netfault.Drop(shardID, from, to)
}

// netFaultAction is the injector's decision for one outbound message: drop,
// delay, or extra copies.
type netFaultAction = netfault.Action

// netFaultDecide forwards to the injector's seeded per-link plan, which
// includes the partition drop netFaultDrop reports.
func netFaultDecide(shardID, from, to uint64) netFaultAction {
	return netfault.Decide(shardID, from, to)
}

// netFaultSent registers with the injector that the send it identified id in
// plan generation gen, and numbered seq on the link from->to, is on its way,
// so the receiver's report of id can be judged against that send alone.
func netFaultSent(from, to, id, gen, seq uint64) { netfault.Sent(from, to, id, gen, seq) }

// netFaultReceived tells the injector the receiver of the link from->to took
// the send identified id in plan generation gen, so it can count reordering
// as received.
func netFaultReceived(from, to, id, gen uint64) { netfault.Received(from, to, id, gen) }

// netFaultRelease tells the injector a held copy was written or discarded.
func netFaultRelease() { netfault.Release() }

// netFaultSnapshotStarted asks the injector whether a snapshot stream from->to
// may start: if its link is cut it may not (ok false); otherwise it returns the
// identity the stream carries to its receiver. The check and the identity are
// one step against cut changes.
func netFaultSnapshotStarted(from, to uint64) (uint64, bool) {
	return netfault.SnapshotStarted(from, to)
}

// netFaultSnapshotChunkWrite runs write, the write of a chunk of the snapshot
// stream identified stream from->to, unless its link is cut, and reports
// whether the chunk cleared the cut. The final chunk is checked, written and
// recorded finished in one step against cut changes.
func netFaultSnapshotChunkWrite(from, to, stream uint64, final bool, write func() error) (bool, error) {
	return netfault.SnapshotChunkWrite(from, to, stream, final, write)
}

// netFaultSnapshotReceived tells the injector the receiver of the link
// from->to received every chunk of the snapshot stream identified stream,
// before the final chunk's rate-limit sleep and its handler run.
func netFaultSnapshotReceived(from, to, stream uint64) {
	netfault.SnapshotReceived(from, to, stream)
}

// netFaultSnapshotDelivered tells the injector the receiver of the link
// from->to completed the snapshot stream identified stream and is about to
// hand it to the recovery path.
func netFaultSnapshotDelivered(from, to, stream uint64) {
	netfault.SnapshotDelivered(from, to, stream)
}
