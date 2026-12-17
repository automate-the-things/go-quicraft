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
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

// captureWarnings runs fn with the default logger writing warnings to a
// buffer and returns what was logged.
func captureWarnings(t *testing.T, fn func()) string {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	defer slog.SetDefault(prev)
	fn()
	return buf.String()
}

// TestLogMemoryLimits_ZeroNoLimitAndFloor pins the settings of the
// log-memory-bounds row: 0 leaves a limit off (until the row turns the
// defaults on), NoLimit survives SetDefaults and means no limit, a limit
// below LogMemoryLimitFloor is accepted with a warning, and a snapshot byte
// trigger at or above the shard limit is refused.
func TestLogMemoryLimits_ZeroNoLimitAndFloor(t *testing.T) {
	const mib = 1024 * 1024

	t.Run("shard zero is off and stays zero", func(t *testing.T) {
		c := validConfig()
		if c.MaxInMemLogSize != 0 || c.SnapshotLogBytes != 0 {
			t.Fatalf("defaults = %d/%d, want 0/0 (off until defaults turn on)",
				c.MaxInMemLogSize, c.SnapshotLogBytes)
		}
		if got := c.LogMemoryLimit(); got != 0 {
			t.Errorf("LogMemoryLimit() = %d, want 0 (none)", got)
		}
		if got := c.SnapshotLogBytesLimit(); got != 0 {
			t.Errorf("SnapshotLogBytesLimit() = %d, want 0 (none)", got)
		}
		if err := c.Validate(); err != nil {
			t.Errorf("Validate() = %v, want nil", err)
		}
	})

	t.Run("shard NoLimit survives SetDefaults and means none", func(t *testing.T) {
		c := Config{ShardID: 1, ReplicaID: 1, MaxInMemLogSize: NoLimit, SnapshotLogBytes: NoLimit}
		c.SetDefaults()
		if c.MaxInMemLogSize != NoLimit || c.SnapshotLogBytes != NoLimit {
			t.Fatalf("after SetDefaults = %d/%d, want NoLimit/NoLimit",
				c.MaxInMemLogSize, c.SnapshotLogBytes)
		}
		if got := c.LogMemoryLimit(); got != 0 {
			t.Errorf("LogMemoryLimit() = %d, want 0 (none)", got)
		}
		if got := c.SnapshotLogBytesLimit(); got != 0 {
			t.Errorf("SnapshotLogBytesLimit() = %d, want 0 (none)", got)
		}
		logged := captureWarnings(t, func() {
			if err := c.Validate(); err != nil {
				t.Errorf("Validate() = %v, want nil", err)
			}
		})
		if strings.Contains(logged, "MaxInMemLogSize") {
			t.Errorf("NoLimit warned as a small limit: %s", logged)
		}
	})

	t.Run("snapshot trigger defaults to half the shard limit", func(t *testing.T) {
		c := validConfig()
		c.MaxInMemLogSize = 256 * mib
		if got := c.LogMemoryLimit(); got != 256*mib {
			t.Errorf("LogMemoryLimit() = %d, want %d", got, 256*mib)
		}
		if got := c.SnapshotLogBytesLimit(); got != 128*mib {
			t.Errorf("SnapshotLogBytesLimit() = %d, want %d (half the shard limit)", got, 128*mib)
		}
		c.SnapshotLogBytes = 64 * mib
		if got := c.SnapshotLogBytesLimit(); got != 64*mib {
			t.Errorf("SnapshotLogBytesLimit() = %d, want the explicit %d", got, 64*mib)
		}
		c.SnapshotLogBytes = NoLimit
		if got := c.SnapshotLogBytesLimit(); got != 0 {
			t.Errorf("SnapshotLogBytesLimit() = %d, want 0 with NoLimit", got)
		}
		if err := c.Validate(); err != nil {
			t.Errorf("Validate() with SnapshotLogBytes NoLimit = %v, want nil", err)
		}
	})

	t.Run("explicit snapshot trigger without a shard limit", func(t *testing.T) {
		c := validConfig()
		c.SnapshotLogBytes = 64 * mib
		if got := c.SnapshotLogBytesLimit(); got != 64*mib {
			t.Errorf("SnapshotLogBytesLimit() = %d, want %d", got, 64*mib)
		}
		if err := c.Validate(); err != nil {
			t.Errorf("Validate() = %v, want nil", err)
		}
	})

	t.Run("snapshot trigger at or above the shard limit is refused", func(t *testing.T) {
		for _, snap := range []uint64{64 * mib, 65 * mib} {
			c := validConfig()
			c.MaxInMemLogSize = 64 * mib
			c.SnapshotLogBytes = snap
			err := c.Validate()
			var ve *ValidationError
			if !errors.As(err, &ve) || ve.Field != "SnapshotLogBytes" {
				t.Errorf("SnapshotLogBytes %d with limit %d: Validate() = %v, want a *ValidationError for SnapshotLogBytes",
					snap, 64*mib, err)
			}
		}
	})

	t.Run("shard limit below the floor warns, at the floor does not", func(t *testing.T) {
		c := validConfig()
		c.MaxInMemLogSize = LogMemoryLimitFloor - 1
		logged := captureWarnings(t, func() {
			if err := c.Validate(); err != nil {
				t.Errorf("Validate() = %v, want nil (a small limit is accepted)", err)
			}
		})
		if !strings.Contains(logged, "MaxInMemLogSize") {
			t.Errorf("no warning for MaxInMemLogSize below the floor; logged %q", logged)
		}
		c.MaxInMemLogSize = LogMemoryLimitFloor
		logged = captureWarnings(t, func() {
			if err := c.Validate(); err != nil {
				t.Errorf("Validate() = %v, want nil", err)
			}
		})
		if strings.Contains(logged, "MaxInMemLogSize") {
			t.Errorf("warned at the floor: %s", logged)
		}
	})

	t.Run("floor is two maximum frames", func(t *testing.T) {
		if LogMemoryLimitFloor != 2*MaxReplicationPayloadBytes {
			t.Errorf("LogMemoryLimitFloor = %d, want %d", LogMemoryLimitFloor, 2*MaxReplicationPayloadBytes)
		}
	})

	t.Run("host zero, NoLimit and floor", func(t *testing.T) {
		hc := validHostConfig()
		if hc.MaxTotalInMemLogSize != 0 || hc.LogMemoryLimit() != 0 {
			t.Fatalf("host default = %d (limit %d), want 0/0", hc.MaxTotalInMemLogSize, hc.LogMemoryLimit())
		}
		hc.MaxTotalInMemLogSize = NoLimit
		hc.SetDefaults()
		if hc.MaxTotalInMemLogSize != NoLimit {
			t.Fatalf("NoLimit did not survive SetDefaults: %d", hc.MaxTotalInMemLogSize)
		}
		if got := hc.LogMemoryLimit(); got != 0 {
			t.Errorf("LogMemoryLimit() = %d, want 0 (none)", got)
		}
		hc.MaxTotalInMemLogSize = 1024 * mib
		if got := hc.LogMemoryLimit(); got != 1024*mib {
			t.Errorf("LogMemoryLimit() = %d, want %d", got, 1024*mib)
		}
		hc.MaxTotalInMemLogSize = LogMemoryLimitFloor - 1
		logged := captureWarnings(t, func() {
			if err := hc.Validate(); err != nil {
				t.Errorf("Validate() = %v, want nil (a small limit is accepted)", err)
			}
		})
		if !strings.Contains(logged, "MaxTotalInMemLogSize") {
			t.Errorf("no warning for MaxTotalInMemLogSize below the floor; logged %q", logged)
		}
	})
}
