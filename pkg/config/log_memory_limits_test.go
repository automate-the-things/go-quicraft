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

// TestLogMemoryLimits_ZeroNoLimitAndFloor pins the setting rules of the two
// log memory limits: 0 selects the default (still off), NoLimit means no
// limit, and a per-shard limit below two maximum transport frames is refused.
// SnapshotLogBytes defaults to half a set per-shard limit and stays off when
// the per-shard limit is off.
func TestLogMemoryLimits_ZeroNoLimitAndFloor(t *testing.T) {
	if NoLimit != math.MaxUint64 {
		t.Fatalf("NoLimit = %d, want math.MaxUint64", uint64(NoLimit))
	}
	if MinMaxInMemLogSize != 2*uint64(DefaultMaxDecompressedSize) {
		t.Fatalf("MinMaxInMemLogSize = %d, want two maximum frames (%d)",
			MinMaxInMemLogSize, 2*uint64(DefaultMaxDecompressedSize))
	}
	if MinMaxInMemLogSize != 32*1024*1024 {
		t.Fatalf("MinMaxInMemLogSize = %d, want 32 MiB", MinMaxInMemLogSize)
	}
	if DefaultMaxInMemLogSize != 0 || DefaultMaxTotalInMemLogSize != 0 {
		t.Fatalf("defaults must stay off in this slice: shard=%d host=%d",
			DefaultMaxInMemLogSize, DefaultMaxTotalInMemLogSize)
	}

	shardCases := []struct {
		name             string
		limit            uint64
		wantErr          bool
		wantLimit        uint64
		wantSnapshotLogB uint64
	}{
		{name: "zero passes and stays off", limit: 0, wantLimit: 0, wantSnapshotLogB: 0},
		{name: "NoLimit passes", limit: NoLimit, wantLimit: NoLimit, wantSnapshotLogB: 0},
		{name: "below floor refused", limit: MinMaxInMemLogSize - 1, wantErr: true},
		{name: "one byte refused", limit: 1, wantErr: true},
		{name: "floor passes", limit: MinMaxInMemLogSize, wantLimit: MinMaxInMemLogSize,
			wantSnapshotLogB: MinMaxInMemLogSize / 2},
		{name: "above floor passes", limit: 3 * MinMaxInMemLogSize, wantLimit: 3 * MinMaxInMemLogSize,
			wantSnapshotLogB: 3 * MinMaxInMemLogSize / 2},
	}
	for _, tc := range shardCases {
		t.Run("shard/"+tc.name, func(t *testing.T) {
			c := Config{ShardID: 1, ReplicaID: 1, MaxInMemLogSize: tc.limit}
			c.SetDefaults()
			err := c.Validate()
			if tc.wantErr {
				if err == nil {
					t.Fatalf("Validate(MaxInMemLogSize=%d) = nil, want error", tc.limit)
				}
				if !errors.Is(err, ErrMaxInMemLogSizeTooSmall) {
					t.Fatalf("errors.Is(%v, ErrMaxInMemLogSizeTooSmall) = false", err)
				}
				var tooSmall *MaxInMemLogSizeTooSmallError
				if !errors.As(err, &tooSmall) {
					t.Fatalf("errors.As(%v, *MaxInMemLogSizeTooSmallError) = false", err)
				}
				if tooSmall.Configured != tc.limit || tooSmall.Minimum != MinMaxInMemLogSize {
					t.Fatalf("error fields = {%d, %d}, want {%d, %d}",
						tooSmall.Configured, tooSmall.Minimum, tc.limit, MinMaxInMemLogSize)
				}
				return
			}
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
		c := Config{ShardID: 1, ReplicaID: 1, MaxInMemLogSize: MinMaxInMemLogSize, SnapshotLogBytes: 1234}
		c.SetDefaults()
		if c.SnapshotLogBytes != 1234 {
			t.Fatalf("SnapshotLogBytes = %d, want the explicit 1234", c.SnapshotLogBytes)
		}
	})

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
