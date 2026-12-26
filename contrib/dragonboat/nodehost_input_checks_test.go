package dragonboat

import (
	"context"
	"errors"
	"testing"
	"time"

	dbClient "github.com/jeremyhahn/go-quicraft/contrib/dragonboat/client"
	dbConfig "github.com/jeremyhahn/go-quicraft/contrib/dragonboat/config"
)

// TestNodeHost_NilSessionRefused passes a session that holds nothing to every
// method that takes one: each refuses it with ErrInvalidSession, none panics.
func TestNodeHost_NilSessionRefused(t *testing.T) {
	const timeout = 5 * time.Second
	nh := newTestNodeHost(t)

	sessions := []struct {
		name    string
		session *dbClient.Session
	}{
		{"nil", nil},
		{"zero value", &dbClient.Session{}},
	}
	methods := []struct {
		name string
		call func(ctx context.Context, session *dbClient.Session) error
	}{
		{"SyncPropose", func(ctx context.Context, session *dbClient.Session) error {
			_, err := nh.SyncPropose(ctx, session, []byte("cmd"))
			return err
		}},
		{"Propose", func(_ context.Context, session *dbClient.Session) error {
			rs, err := nh.Propose(session, []byte("cmd"), timeout)
			if rs != nil {
				rs.Release()
			}
			return err
		}},
		{"ProposeSession", func(_ context.Context, session *dbClient.Session) error {
			rs, err := nh.ProposeSession(session, timeout)
			if rs != nil {
				rs.Release()
			}
			return err
		}},
		{"SyncCloseSession", func(ctx context.Context, session *dbClient.Session) error {
			return nh.SyncCloseSession(ctx, session)
		}},
	}

	for _, m := range methods {
		for _, tc := range sessions {
			t.Run(m.name+"/"+tc.name, func(t *testing.T) {
				defer func() {
					if r := recover(); r != nil {
						t.Errorf("%s with a %s session panicked: %v", m.name, tc.name, r)
					}
				}()
				ctx, cancel := context.WithTimeout(context.Background(), timeout)
				defer cancel()
				if err := m.call(ctx, tc.session); !errors.Is(err, ErrInvalidSession) {
					t.Errorf("%s with a %s session: err = %v, want ErrInvalidSession", m.name, tc.name, err)
				}
			})
		}
	}
}

// TestNodeHost_StartReplicaSmallestSnapshotInterval starts a replica with the
// smallest interval Dragonboat accepts and automatic compaction switched off.
func TestNodeHost_StartReplicaSmallestSnapshotInterval(t *testing.T) {
	nh := newTestNodeHost(t)
	err := nh.StartReplica(map[uint64]Target{1: nh.RaftAddress()}, false, testSMFactory(), dbConfig.Config{
		ShardID:                1,
		ReplicaID:              1,
		ElectionRTT:            5,
		HeartbeatRTT:           1,
		CheckQuorum:            true,
		SnapshotEntries:        1,
		DisableAutoCompactions: true,
	})
	if err != nil {
		t.Fatalf("StartReplica with SnapshotEntries 1 and DisableAutoCompactions: %v", err)
	}
}
