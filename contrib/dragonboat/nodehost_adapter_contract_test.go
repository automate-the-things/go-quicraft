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

package dragonboat

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	dbConfig "github.com/jeremyhahn/go-quicraft/contrib/dragonboat/config"
	dbSM "github.com/jeremyhahn/go-quicraft/contrib/dragonboat/statemachine"
	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// TestOrderedConfigChange_Index0RefusedByOtherAdds covers the add calls
// TestOrderedConfigChange_Index0RefusedAfterChange leaves out: each is
// refused with index 0 on an ordered shard whose membership has changed.
func TestOrderedConfigChange_Index0RefusedByOtherAdds(t *testing.T) {
	nh, shardID := startOrderedCCShard(t, true)
	before := asyncMembership(t, nh, shardID)

	const addr = "localhost:9997"
	// refused returns the refusal of an asynchronous add, whether the call
	// itself or its result reports it.
	refused := func(t *testing.T, rs *RequestState, err error) error {
		t.Helper()
		if err != nil {
			return err
		}
		defer rs.Release()
		if r := asyncMembershipResult(t, rs); !r.Rejected() {
			t.Fatalf("result code = %v, want rejected", r.code)
		}
		return ErrRejected
	}
	calls := []struct {
		name string
		add  func(ctx context.Context, t *testing.T) error
	}{
		{"SyncRequestAddReplica", func(ctx context.Context, _ *testing.T) error {
			return nh.SyncRequestAddReplica(ctx, shardID, 3, addr, 0)
		}},
		{"SyncRequestAddReplicaWithIdentity", func(ctx context.Context, _ *testing.T) error {
			return nh.SyncRequestAddReplicaWithIdentity(ctx, shardID, 3, addr, "index0-voter", 0)
		}},
		{"SyncRequestAddNonVotingWithIdentity", func(ctx context.Context, _ *testing.T) error {
			return nh.SyncRequestAddNonVotingWithIdentity(ctx, shardID, 3, addr, "index0-nonvoting", 0)
		}},
		{"SyncRequestAddWitnessWithIdentity", func(ctx context.Context, _ *testing.T) error {
			return nh.SyncRequestAddWitnessWithIdentity(ctx, shardID, 3, addr, "index0-witness", 0)
		}},
		{"RequestAddNonVoting", func(_ context.Context, t *testing.T) error {
			rs, err := nh.RequestAddNonVoting(shardID, 3, addr, 0, asyncMembershipTimeout)
			return refused(t, rs, err)
		}},
		{"RequestAddWitness", func(_ context.Context, t *testing.T) error {
			rs, err := nh.RequestAddWitness(shardID, 3, addr, 0, asyncMembershipTimeout)
			return refused(t, rs, err)
		}},
	}
	for _, c := range calls {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), asyncMembershipTimeout)
			defer cancel()
			if err := c.add(ctx, t); !isOrderedRefusal(err) {
				t.Fatalf("add with index 0 = %v, want stale or rejected", err)
			}
			if after := asyncMembership(t, nh, shardID); !reflect.DeepEqual(after, before) {
				t.Fatalf("membership after the refused add = %+v, want %+v", after, before)
			}
		})
	}
}

// TestDeleteReplica_UnorderedIgnoresStaleIndex pins that without
// OrderedConfigChange a delete commits whatever index it names.
func TestDeleteReplica_UnorderedIgnoresStaleIndex(t *testing.T) {
	nh, shardID := startOrderedCCShard(t, false)
	const staleIndex = uint64(99)
	ctx, cancel := context.WithTimeout(context.Background(), asyncMembershipTimeout)
	defer cancel()
	if err := nh.SyncRequestAddNonVoting(ctx, shardID, 3, "localhost:9997", 0); err != nil {
		t.Fatalf("SyncRequestAddNonVoting: %v", err)
	}
	if cur := asyncMembership(t, nh, shardID).ConfigChangeID; cur == staleIndex {
		t.Fatalf("ConfigChangeID = %d, so index %d is not stale", cur, staleIndex)
	}

	if err := nh.SyncRequestDeleteReplica(ctx, shardID, 2, staleIndex); err != nil {
		t.Fatalf("SyncRequestDeleteReplica: %v", err)
	}
	rs, err := nh.RequestDeleteReplica(shardID, 3, staleIndex, asyncMembershipTimeout)
	if err != nil {
		t.Fatalf("RequestDeleteReplica: %v", err)
	}
	defer rs.Release()
	if r := asyncMembershipResult(t, rs); !r.Completed() {
		t.Fatalf("RequestDeleteReplica result code = %v, want completed", r.code)
	}
	if m := asyncMembership(t, nh, shardID); len(m.NonVotings) != 0 {
		t.Fatalf("non-voting members after both deletes = %v, want none", m.NonVotings)
	}
}

// TestNewNodeHost_UnreadableRemovalMarkers pins that a NodeHost refuses to
// start when it cannot read which replicas were removed, and that the refused
// start leaves nothing open that would block the next one.
func TestNewNodeHost_UnreadableRemovalMarkers(t *testing.T) {
	tls := testpki.NewCA(t).LeafFiles(t, t.TempDir())
	constructors := map[string]func(dbConfig.NodeHostConfig) (*NodeHost, error){
		"NewNodeHost": func(cfg dbConfig.NodeHostConfig) (*NodeHost, error) {
			cfg.MutualTLS = true
			cfg.CAFile, cfg.CertFile, cfg.KeyFile = tls.CAFile, tls.CertFile, tls.KeyFile
			return NewNodeHost(cfg)
		},
		"NewNodeHostWithOptions": func(cfg dbConfig.NodeHostConfig) (*NodeHost, error) {
			return NewNodeHostWithOptions(cfg, quicraft.WithoutTransport(), quicraft.WithoutEncryption())
		},
	}
	for name, construct := range constructors {
		t.Run(name, func(t *testing.T) {
			cfg := testNodeHostConfig(t.TempDir())
			marker := filepath.Join(cfg.NodeHostDir, removedMarkerDirName)
			if err := os.MkdirAll(cfg.NodeHostDir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(marker, []byte("not a directory"), 0o600); err != nil {
				t.Fatal(err)
			}

			nh, err := construct(cfg)
			if err == nil {
				nh.Close()
				t.Fatal("a NodeHost started without reading its removal markers")
			}
			var constructionErr *NodeHostConstructionError
			if !errors.As(err, &constructionErr) {
				t.Fatalf("error = %T %v, want *NodeHostConstructionError", err, err)
			}
			var markerErr *RemovalMarkerError
			if !errors.As(constructionErr.Err, &markerErr) {
				t.Fatalf("construction error wraps %T, want *RemovalMarkerError", constructionErr.Err)
			}
			if markerErr.Op != "load" || markerErr.Path != marker {
				t.Errorf("RemovalMarkerError Op, Path = %q, %q, want %q, %q", markerErr.Op, markerErr.Path, "load", marker)
			}

			if err := os.Remove(marker); err != nil {
				t.Fatal(err)
			}
			nh, err = construct(cfg)
			if err != nil {
				t.Fatalf("open after the unreadable marker is gone: %v", err)
			}
			nh.Close()
		})
	}
}

// adapterBlockedCloseSM reports that Close was entered and holds it until
// release is closed, so its replica keeps stopping.
type adapterBlockedCloseSM struct {
	recordingSM
	entered chan struct{}
	release chan struct{}
}

func (m *adapterBlockedCloseSM) Close() error {
	close(m.entered)
	<-m.release
	return nil
}

// TestSyncRemoveData_DeadlineWhileReplicaCloses pins that SyncRemoveData
// gives up at its deadline while the replica is still closing, and that the
// replica is then not marked as removed.
func TestSyncRemoveData_DeadlineWhileReplicaCloses(t *testing.T) {
	setupCtx, cancelSetup := context.WithTimeout(context.Background(), contractTimeout)
	defer cancelSetup()
	entered, release := make(chan struct{}), make(chan struct{})
	nh := newSingleContractHost(setupCtx, t, func(uint64, uint64) dbSM.IStateMachine {
		return &adapterBlockedCloseSM{entered: entered, release: release}
	})
	stopped := make(chan error, 1)
	// Runs before the host's own cleanup, which waits for this Close.
	t.Cleanup(func() {
		close(release)
		select {
		case err := <-stopped:
			if err != nil {
				t.Errorf("StopShard: %v", err)
			}
		case <-time.After(contractTimeout):
			t.Error("StopShard did not return after the state machine closed")
		}
	})

	// StopShard returns only after the state machine closed.
	go func() { stopped <- nh.StopShard(contractShardID) }()
	select {
	case <-entered:
	case <-setupCtx.Done():
		t.Fatal("StopShard did not call the state machine's Close")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	done := make(chan error, 1)
	go func() { done <- nh.SyncRemoveData(ctx, contractShardID, 1) }()
	select {
	case err := <-done:
		if !errors.Is(err, ErrTimeout) {
			t.Fatalf("SyncRemoveData while the replica closes = %v, want ErrTimeout", err)
		}
		if elapsed := time.Since(start); elapsed >= time.Second {
			t.Errorf("SyncRemoveData with a 100ms deadline took %v, want under 1s", elapsed)
		}
	case <-setupCtx.Done():
		t.Fatal("SyncRemoveData did not return after its deadline")
	}
	if _, err := os.Stat(nh.removedMarkerPath(contractShardID, 1)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("removal marker after the timed-out removal: Stat = %v, want not exist", err)
	}
}

// TestSyncCloseSession_WrongResultIsClientIDMismatch pins that
// SyncCloseSession checks which client the applied close names.
func TestSyncCloseSession_WrongResultIsClientIDMismatch(t *testing.T) {
	nh := newTestNodeHost(t)
	startTestShard(t, nh, 1, 1)
	ctx, cancel := context.WithTimeout(context.Background(), contractTimeout)
	defer cancel()
	cs, err := nh.SyncGetSession(ctx, 1)
	if err != nil {
		t.Fatalf("SyncGetSession: %v", err)
	}

	orig := waitRequest
	t.Cleanup(func() { waitRequest = orig })
	waitRequest = func(ctx context.Context, rs *quicraft.RequestState) (quicraft.RequestResult, error) {
		result, err := orig(ctx, rs)
		result.Value = cs.ClientID() + 1
		return result, err
	}
	if err := nh.SyncCloseSession(ctx, cs); !errors.Is(err, ErrClientIDMismatch) {
		t.Fatalf("SyncCloseSession = %v, want ErrClientIDMismatch", err)
	}
}
