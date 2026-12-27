// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"context"
	"testing"
)

// TestLocalReads_RoleChangeDuringPooledOrFollowerLookupRefused is
// TestLocalReads_RoleMismatchDuringLookupRefused for the two local reads with
// a check of their own: StaleReadBuf on a state machine that supports the
// pooled lookup, and FollowerRead.
func TestLocalReads_RoleChangeDuringPooledOrFollowerLookupRefused(t *testing.T) {
	t.Run("StaleReadBuf", func(t *testing.T) {
		f := newRoleChangeFixture(t, true)
		f.requireRefusedDuringLookup(t, f.n.host, func(ctx context.Context, h *Host) (any, error) {
			return roleChangeBufResult(h.StaleReadBuf(ctx, observerShard, []byte("k")))
		})
	})
	t.Run("FollowerRead", func(t *testing.T) {
		f := newRoleChangeFixture(t, false)
		f.requireRefusedDuringLookup(t, f.n.host, func(ctx context.Context, h *Host) (any, error) {
			return h.FollowerRead(ctx, observerShard, []byte("k"))
		})
	})
}
