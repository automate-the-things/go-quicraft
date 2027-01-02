package dragonboat

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

// TestNodeHost_SyncCallsCancelledContext checks that every Sync call that
// takes a context returns ErrCanceled, and no deadline error, for a context
// that is cancelled while its deadline is still ahead, and that the call
// changes nothing.
func TestNodeHost_SyncCallsCancelledContext(t *testing.T) {
	nh := newTestNodeHost(t)
	startTestShard(t, nh, 1, 1)

	live, stop := context.WithTimeout(context.Background(), 30*time.Second)
	defer stop()
	session, err := nh.SyncGetSession(live, 1)
	if err != nil {
		t.Fatalf("SyncGetSession = %v", err)
	}
	before := shardMembership(live, t, nh, 1)

	calls := deadlineCalls()
	closeFound := false
	for i := range calls {
		if calls[i].name == "SyncCloseSession" {
			closeFound = true
			// A no-op session is refused as invalid before the context is
			// looked at, so this call closes a registered one.
			calls[i].call = func(ctx context.Context, nh *NodeHost, _ uint64) error {
				return nh.SyncCloseSession(ctx, session)
			}
		}
	}
	if !closeFound {
		t.Fatal("deadlineCalls has no SyncCloseSession entry")
	}
	// Shard 99 does not run here: a running replica is refused with
	// ErrShardNotStopped whatever the context.
	calls = append(calls, deadlineCall{"SyncRemoveData", func(ctx context.Context, nh *NodeHost, _ uint64) error {
		return nh.SyncRemoveData(ctx, 99, 1)
	}})

	for _, c := range calls {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(live, 5*time.Second)
			cancel()
			err := c.call(ctx, nh, 1)
			if !errors.Is(err, ErrCanceled) {
				t.Errorf("cancelled context: err = %v, want ErrCanceled", err)
			}
			if errors.Is(err, ErrDeadlineNotSet) || errors.Is(err, ErrInvalidDeadline) {
				t.Errorf("cancelled context: err = %v, want no deadline error", err)
			}
		})
	}

	if after := shardMembership(live, t, nh, 1); !reflect.DeepEqual(before, after) {
		t.Errorf("membership changed: before %+v, after %+v", before, after)
	}
	if nh.isRemoved(99, 1) {
		t.Error("the cancelled SyncRemoveData marked the replica as removed")
	}
	if err := nh.SyncCloseSession(live, session); err != nil {
		t.Errorf("SyncCloseSession after the cancelled one = %v, want nil", err)
	}
}
