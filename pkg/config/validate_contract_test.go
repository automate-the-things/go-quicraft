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
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// countWarningsWith returns the number of messages that contain substr.
func countWarningsWith(msgs []string, substr string) int {
	n := 0
	for _, msg := range msgs {
		if strings.Contains(msg, substr) {
			n++
		}
	}
	return n
}

// TestConfig_Validate_ExpiryWarning checks that Validate accepts a session
// expiry above the snapshot interval and warns about it once, and that an
// expiry equal to the interval or disabled snapshots give no warning.
func TestConfig_Validate_ExpiryWarning(t *testing.T) {
	cases := []struct {
		name            string
		snapshotEntries uint64
		expiryEntries   uint64
		want            int
	}{
		{"expiry above interval", 10000, 20000, 1},
		{"expiry equal to interval", 10000, 10000, 0},
		{"snapshots unset", 0, 20000, 0},
		{"snapshots disabled", SnapshotsDisabled, 20000, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf := captureSafetyFlagWarnings(t)
			c := validConfig()
			c.SnapshotEntries = tc.snapshotEntries
			c.SessionExpiryEntries = tc.expiryEntries
			if err := c.Validate(); err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
			msgs := safetyFlagWarnings(t, buf)
			if got := countWarningsWith(msgs, "SessionExpiryEntries"); got != tc.want {
				t.Fatalf("SessionExpiryEntries warnings = %d, want %d; log: %q", got, tc.want, msgs)
			}
		})
	}
}

// TestHostConfig_Validate_RotationWithoutRetentionWarns checks that key
// rotation with no epoch retention limit is accepted with a warning, and that
// a limit or no rotation gives none.
func TestHostConfig_Validate_RotationWithoutRetentionWarns(t *testing.T) {
	cases := []struct {
		name     string
		interval time.Duration
		epochs   uint64
		want     int
	}{
		{"rotation without retention", 24 * time.Hour, 0, 1},
		{"rotation with retention", 24 * time.Hour, 5, 0},
		{"no rotation", 0, 0, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf := captureSafetyFlagWarnings(t)
			hc := validHostConfig()
			hc.KeyRotationInterval = tc.interval
			hc.MaxRetainedEpochs = tc.epochs
			if err := hc.Validate(); err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
			msgs := safetyFlagWarnings(t, buf)
			if got := countWarningsWith(msgs, "MaxRetainedEpochs"); got != tc.want {
				t.Fatalf("MaxRetainedEpochs warnings = %d, want %d; log: %q", got, tc.want, msgs)
			}
		})
	}
}

// TestTransportConfig_Validate_RejectsMismatchedKeypair checks that a valid
// certificate with a valid key of another certificate is refused.
func TestTransportConfig_Validate_RejectsMismatchedKeypair(t *testing.T) {
	tc := validTransportConfigWithMTLS()
	if err := tc.Validate(); err != nil {
		t.Fatalf("Validate() with the matching key = %v, want nil", err)
	}
	_, _, otherKey := testMTLSMaterial()
	tc.MTLSConfig.Key = otherKey
	assertTransportValidationError(t, tc.Validate(), "TransportConfig.MTLSConfig")
}

// TestTransportConfig_Validate_NegativeCountsRejected checks that each count
// limit refuses -1 under its own field name.
func TestTransportConfig_Validate_NegativeCountsRejected(t *testing.T) {
	cases := []struct {
		field string
		set   func(*TransportConfig)
	}{
		{"MaxConcurrentSnapshotReceives", func(tc *TransportConfig) { tc.MaxConcurrentSnapshotReceives = -1 }},
		{"MaxConnectionsPerIP", func(tc *TransportConfig) { tc.MaxConnectionsPerIP = -1 }},
		{"MaxIncomingConnections", func(tc *TransportConfig) { tc.MaxIncomingConnections = -1 }},
		{"SendBatchMaxSize", func(tc *TransportConfig) { tc.SendBatchMaxSize = -1 }},
		{"MaxStreamsPerConnection", func(tc *TransportConfig) { tc.MaxStreamsPerConnection = -1 }},
	}
	for _, c := range cases {
		t.Run(c.field, func(t *testing.T) {
			tc := validTransportConfig()
			c.set(&tc)
			assertTransportValidationError(t, tc.Validate(), "TransportConfig."+c.field)
		})
	}
	t.Run("one stream per connection is accepted", func(t *testing.T) {
		tc := validTransportConfig()
		tc.MaxStreamsPerConnection = 1
		if err := tc.Validate(); err != nil {
			t.Fatalf("Validate() = %v, want nil", err)
		}
	})
}

// TestTransportConfig_MessageReceiveBudgetFrames_Boundary checks the largest
// frame count whose budget fits in an int64, and the count one above it.
func TestTransportConfig_MessageReceiveBudgetFrames_Boundary(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("a 32-bit int cannot hold a frame count at the int64 budget limit")
	}
	charge := proto.FrameDecodeCharge(int64(DefaultMaxDecompressedSize), int64(DefaultMaxDecompressedSize))
	frames := math.MaxInt64 / charge

	fits := TransportConfig{TransportDisabled: true, MessageReceiveBudgetFrames: int(frames)}
	fits.SetDefaults()
	if want := frames * charge; want <= 0 || fits.MaxMessageReceiveMemory != want {
		t.Fatalf("MaxMessageReceiveMemory = %d, want %d frames * %d = %d and positive",
			fits.MaxMessageReceiveMemory, frames, charge, want)
	}
	if err := fits.Validate(); err != nil {
		t.Fatalf("Validate() at %d frames = %v, want nil", frames, err)
	}

	over := TransportConfig{TransportDisabled: true, MessageReceiveBudgetFrames: int(frames + 1)}
	over.SetDefaults()
	assertTransportValidationError(t, over.Validate(), "TransportConfig.MessageReceiveBudgetFrames")
}

// TestTransportConfig_Validate_LimitsBeforeMTLS checks the order in which
// Validate reports faults: limits, then mTLS material, then revocation.
func TestTransportConfig_Validate_LimitsBeforeMTLS(t *testing.T) {
	var tc TransportConfig
	tc.SetDefaults()
	tc.MTLSConfig = nil
	tc.RevocationConfig = &RevocationConfig{Mode: "x"}

	validBatch := tc.SendBatchMaxSize
	tc.SendBatchMaxSize = 0
	assertTransportValidationError(t, tc.Validate(), "TransportConfig.SendBatchMaxSize")

	tc.SendBatchMaxSize = validBatch
	if err := tc.Validate(); !errors.Is(err, ErrMTLSConfigRequired) {
		t.Fatalf("Validate() with valid limits = %v, want ErrMTLSConfigRequired", err)
	}
}
