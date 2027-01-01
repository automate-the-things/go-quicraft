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

import (
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestHandleSnapshot_DedupReportsFailedReDelivery: a repeated snapshot is
// answered by giving the recorded one to raft again. When raft's queue takes
// none of the attempts the receive fails, as a first delivery does, so the
// transport does not report a snapshot that raft never saw as received; the
// recovery a replica behind the snapshot needs is requested all the same.
func TestHandleSnapshot_DedupReportsFailedReDelivery(t *testing.T) {
	const shardID, localID, fromID, index = uint64(76), uint64(1), uint64(2), uint64(700)
	refuse := func(int, *engine.Node) bool { return false }
	for _, tc := range []struct {
		name string
		// applied is the replica's applied index; 0 leaves it behind.
		applied uint64
		// install answers the delivery with the given number, from 1.
		install func(call int, node *engine.Node) bool
		// recovery, when set, is what every recovery request fails with.
		recovery error

		// wantErr is the cause of the failed delivery, nil for a receive that
		// succeeds. notErr is a cause the result must not match.
		wantErr, notErr error
		// wantRecoverErr is the cause of a recovery that failed as well.
		wantRecoverErr error
		wantInstalls   int
		// wantRecoveries is the number of recovery requests; -1 stands for one
		// request for each attempt of the handler's retry budget.
		wantRecoveries int
	}{
		{
			name: "behind the snapshot", install: refuse,
			wantErr: ErrSystemBusy, notErr: ErrSnapshotInProgress,
			wantInstalls: snapshotCtrlDeliverAttempts, wantRecoveries: 1,
		},
		{
			name: "at the snapshot", applied: index, install: refuse,
			wantErr: ErrSystemBusy, notErr: ErrSnapshotInProgress,
			wantInstalls: snapshotCtrlDeliverAttempts, wantRecoveries: 0,
		},
		{
			name: "the recovery fails as well", install: refuse,
			recovery: errors.New("recovery pool full"),
			wantErr:  ErrSystemBusy, wantRecoverErr: ErrSnapshotInProgress,
			wantInstalls: snapshotCtrlDeliverAttempts, wantRecoveries: -1,
		},
		{
			name:         "taken at the second attempt",
			install:      func(call int, _ *engine.Node) bool { return call == 2 },
			wantInstalls: 2, wantRecoveries: 1,
		},
		{
			name: "the replica stops",
			install: func(_ int, node *engine.Node) bool {
				node.Stop()
				return false
			},
			wantErr: ErrShardNotReady, notErr: ErrSystemBusy,
			wantInstalls: 1, wantRecoveries: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, handler, node, _ := newRecoveryRearmFixture(t, shardID, localID, fromID)
			dir := seedPersistedSnapshot(t, h.logdb, shardID, localID, index, 3, []byte("persisted"))
			if tc.applied > 0 {
				node.SeedLastApplied(tc.applied, 3)
			}
			spy := &snapshotRecvSpy{engineDeliverer: handler.engine}
			spy.install = func(n *engine.Node, _ proto.Message) bool {
				return tc.install(len(spy.installs), n)
			}
			if tc.recovery != nil {
				spy.recovery = func(int) error { return tc.recovery }
			}
			handler.engine = spy

			err := receiveSnapshotWithin(t, handler, rearmSnapshotChunks(shardID, localID, fromID, index))

			if tc.wantErr == nil {
				if err != nil {
					t.Errorf("HandleSnapshot = %v, want nil", err)
				}
			} else {
				// errors.As finds the first error of a joined pair: the delivery.
				var recvErr *SnapshotReceiveError
				if !errors.As(err, &recvErr) {
					t.Fatalf("HandleSnapshot = %T (%v), want *SnapshotReceiveError", err, err)
				}
				if recvErr.ShardID != shardID || recvErr.ReplicaID != localID ||
					recvErr.Op != "deliver_install" || !errors.Is(recvErr, tc.wantErr) {
					t.Errorf("HandleSnapshot = %+v, want shard %d, replica %d, Op deliver_install, Err %v",
						*recvErr, shardID, localID, tc.wantErr)
				}
			}
			if tc.notErr != nil && errors.Is(err, tc.notErr) {
				t.Errorf("HandleSnapshot = %v, want no %v in it", err, tc.notErr)
			}
			if tc.wantRecoverErr != nil {
				if !errors.Is(err, tc.wantRecoverErr) {
					t.Errorf("HandleSnapshot = %v, want the failed recovery's %v in it", err, tc.wantRecoverErr)
				}
				for _, op := range []string{"receive deliver_install failed", "receive recover failed"} {
					if !strings.Contains(err.Error(), op) {
						t.Errorf("HandleSnapshot = %q, want %q in it", err, op)
					}
				}
			}

			if got := len(spy.installs); got != tc.wantInstalls {
				t.Errorf("%d deliveries, want %d", got, tc.wantInstalls)
			}
			wantRecoveries := tc.wantRecoveries
			if wantRecoveries < 0 {
				wantRecoveries = handler.recoveryRetryAttempts
			}
			if spy.recoveries != wantRecoveries {
				t.Errorf("%d recovery requests, want %d", spy.recoveries, wantRecoveries)
			}

			// The recorded snapshot stays, whatever became of the delivery: the
			// sender's next attempt is answered from it again.
			ss, err := h.logdb.GetSnapshot(shardID, localID)
			if err != nil {
				t.Fatalf("GetSnapshot: %v", err)
			}
			if ss.Index != index || ss.Filepath != dir {
				t.Errorf("record = index %d at %s, want index %d at %s", ss.Index, ss.Filepath, index, dir)
			}
		})
	}
}
