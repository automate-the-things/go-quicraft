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
	"math"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
)

// TestBuildTransportConfig_SendQueueLimit checks that the host setting
// MaxSendQueueSize reaches the transport as its per-queue byte limit:
// a set value unchanged, zero as the default (no limit), and NoLimit as
// math.MaxUint64, which the transport also reads as no limit.
func TestBuildTransportConfig_SendQueueLimit(t *testing.T) {
	cases := []struct {
		name string
		set  uint64
		want uint64
	}{
		{name: "set", set: 1 << 20, want: 1 << 20},
		{name: "small", set: 1, want: 1},
		{name: "default", set: 0, want: config.DefaultMaxSendQueueSize},
		{name: "no_limit", set: config.NoLimit, want: math.MaxUint64},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hc := config.HostConfig{
				ListenAddress:    ":4001",
				DeploymentID:     1,
				MaxSendQueueSize: tc.set,
			}
			hc.SetDefaults()
			if got := buildTransportConfig(hc).MaxSendQueueBytes; got != tc.want {
				t.Fatalf("MaxSendQueueBytes = %d, want %d", got, tc.want)
			}
		})
	}
}
