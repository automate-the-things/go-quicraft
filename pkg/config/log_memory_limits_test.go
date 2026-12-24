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

package config

import (
	"errors"
	"math"
	"testing"
)

// TestLogMemoryLimits_ZeroNoLimitAndFloor pins the setting rules of the
// two log memory limits: 0 selects the default (still off), NoLimit means
// no limit, and a set shard limit has no floor in Validate: a limit below
// two maximum frames is accepted, because contrib/dragonboat accepts any
// limit above one entry header and its tests run with 129 bytes and 10 MiB.
// SnapshotLogBytes defaults to half a set per-shard limit and stays off
// when the per-shard limit is off.
func TestLogMemoryLimits_ZeroNoLimitAndFloor(t *testing.T) {
	if NoLimit != math.MaxUint64 {
		t.Fatalf("NoLimit = %d, want math.MaxUint64", NoLimit)
	}
	if DefaultMaxInMemLogSize != 0 || DefaultMaxTotalInMemLogSize != 0 {
		t.Fatalf("defaults must stay off in this slice: shard=%d host=%d",
			DefaultMaxInMemLogSize, DefaultMaxTotalInMemLogSize)
	}

	shardCases := []struct {
		name             string
		limit            uint64
		wantLimit        uint64
		wantSnapshotLogB uint64
	}{
		{name: "zero passes and stays off", limit: 0, wantLimit: 0, wantSnapshotLogB: 0},
		{name: "NoLimit passes", limit: NoLimit, wantLimit: NoLimit, wantSnapshotLogB: 0},
		{name: "small limit passes", limit: 16 * 1024, wantLimit: 16 * 1024, wantSnapshotLogB: 8 * 1024},
		{name: "large limit passes", limit: 64 << 20, wantLimit: 64 << 20, wantSnapshotLogB: 32 << 20},
		// Half of a one-byte limit is 0, which turns the trigger off; every
		// set limit gets a trigger of at least 1.
		{name: "one-byte limit gets trigger 1", limit: 1, wantLimit: 1, wantSnapshotLogB: 1},
		{name: "two-byte limit gets trigger 1", limit: 2, wantLimit: 2, wantSnapshotLogB: 1},
		{name: "three-byte limit gets trigger 1", limit: 3, wantLimit: 3, wantSnapshotLogB: 1},
	}
	for _, tc := range shardCases {
		t.Run("shard/"+tc.name, func(t *testing.T) {
			c := Config{ShardID: 1, ReplicaID: 1, MaxInMemLogSize: tc.limit}
			c.SetDefaults()
			err := c.Validate()
			if err != nil {
				t.Fatalf("Validate(MaxInMemLogSize=%d) = %v, want nil", tc.limit, err)
			}
			if c.MaxInMemLogSize != tc.wantLimit {
				t.Fatalf("MaxInMemLogSize after SetDefaults = %d, want %d", c.MaxInMemLogSize, tc.wantLimit)
			}
			if c.SnapshotLogBytes != tc.wantSnapshotLogB {
				t.Fatalf("SnapshotLogBytes after SetDefaults = %d, want %d", c.SnapshotLogBytes, tc.wantSnapshotLogB)
			}
		})
	}

	t.Run("shard/explicit SnapshotLogBytes kept", func(t *testing.T) {
		c := Config{ShardID: 1, ReplicaID: 1, MaxInMemLogSize: 64 << 20, SnapshotLogBytes: 1234}
		c.SetDefaults()
		if c.SnapshotLogBytes != 1234 {
			t.Fatalf("SnapshotLogBytes = %d, want the explicit 1234", c.SnapshotLogBytes)
		}
	})

	// A SnapshotLogBytes at or above a set shard limit would let the shard
	// fill and refuse the proposals whose apply triggers the snapshot that
	// frees it, so Validate refuses it.
	refusedCases := []struct {
		name             string
		snapshotLogBytes uint64
	}{
		{name: "equal to the limit", snapshotLogBytes: 64 << 20},
		{name: "above the limit", snapshotLogBytes: 64<<20 + 1},
	}
	for _, tc := range refusedCases {
		t.Run("shard/SnapshotLogBytes "+tc.name+" refused", func(t *testing.T) {
			c := Config{ShardID: 1, ReplicaID: 1, MaxInMemLogSize: 64 << 20, SnapshotLogBytes: tc.snapshotLogBytes}
			c.SetDefaults()
			err := c.Validate()
			var ve *ValidationError
			if !errors.As(err, &ve) {
				t.Fatalf("Validate(SnapshotLogBytes=%d) = %v, want *ValidationError", tc.snapshotLogBytes, err)
			}
			if ve.Field != "SnapshotLogBytes" {
				t.Fatalf("ValidationError.Field = %q, want %q", ve.Field, "SnapshotLogBytes")
			}
		})
	}

	// Trigger 1 under a one-byte limit is the only exception to the rule.
	for _, tc := range []struct{ limit, trigger uint64 }{{1, 2}, {2, 2}, {2, 3}} {
		c := Config{ShardID: 1, ReplicaID: 1, MaxInMemLogSize: tc.limit, SnapshotLogBytes: tc.trigger}
		c.SetDefaults()
		var ve *ValidationError
		if err := c.Validate(); !errors.As(err, &ve) || ve.Field != "SnapshotLogBytes" {
			t.Fatalf("Validate(MaxInMemLogSize=%d, SnapshotLogBytes=%d) = %v, want a SnapshotLogBytes ValidationError", tc.limit, tc.trigger, err)
		}
	}

	passCases := []struct {
		name             string
		limit            uint64
		snapshotLogBytes uint64
	}{
		{name: "1 with a one-byte limit", limit: 1, snapshotLogBytes: 1},
		{name: "NoLimit with a set limit", limit: 64 << 20, snapshotLogBytes: NoLimit},
		{name: "below the limit", limit: 64 << 20, snapshotLogBytes: 64<<20 - 1},
		{name: "any value with limit 0", limit: 0, snapshotLogBytes: 1 << 40},
		{name: "NoLimit with limit 0", limit: 0, snapshotLogBytes: NoLimit},
		{name: "any value with limit NoLimit", limit: NoLimit, snapshotLogBytes: 1 << 40},
		{name: "NoLimit with limit NoLimit", limit: NoLimit, snapshotLogBytes: NoLimit},
	}
	for _, tc := range passCases {
		t.Run("shard/SnapshotLogBytes "+tc.name+" passes", func(t *testing.T) {
			c := Config{ShardID: 1, ReplicaID: 1, MaxInMemLogSize: tc.limit, SnapshotLogBytes: tc.snapshotLogBytes}
			c.SetDefaults()
			if err := c.Validate(); err != nil {
				t.Fatalf("Validate(MaxInMemLogSize=%d, SnapshotLogBytes=%d) = %v, want nil",
					tc.limit, tc.snapshotLogBytes, err)
			}
			if c.SnapshotLogBytes != tc.snapshotLogBytes {
				t.Fatalf("SnapshotLogBytes after SetDefaults = %d, want %d", c.SnapshotLogBytes, tc.snapshotLogBytes)
			}
		})
	}

	hostCases := []struct {
		name  string
		limit uint64
	}{
		{name: "zero passes and stays off", limit: 0},
		{name: "NoLimit passes", limit: NoLimit},
	}
	for _, tc := range hostCases {
		t.Run("host/"+tc.name, func(t *testing.T) {
			hc := validHostConfig()
			hc.MaxTotalInMemLogSize = tc.limit
			hc.SetDefaults()
			if err := hc.Validate(); err != nil {
				t.Fatalf("Validate(MaxTotalInMemLogSize=%d) = %v, want nil", tc.limit, err)
			}
			if hc.MaxTotalInMemLogSize != tc.limit {
				t.Fatalf("MaxTotalInMemLogSize after SetDefaults = %d, want %d", hc.MaxTotalInMemLogSize, tc.limit)
			}
		})
	}
}
