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

// netFaultSent registers with the injector that the message it decided
// fault for, keyed key by netFaultKey, is on its way, with the observer of the
// plan that numbered it, so the receiver's report can be matched to its send
// position.
func netFaultSent(fault netFaultAction, key uint64) { fault.Sent(key) }

// netFaultReceived tells the injector the receiver of the link from->to took
// a message keyed key, so it can count reordering as received.
func netFaultReceived(from, to, key uint64) { netfault.Received(from, to, key) }

// netFaultSettle tells the injector the timer of a held copy fired.
func netFaultSettle() { netfault.Settle() }

// netFaultSnapshotStarted tells the injector a snapshot stream from->to
// started.
func netFaultSnapshotStarted(from, to uint64) { netfault.SnapshotStarted(from, to) }
