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

package quicraft_perf

import (
	"testing"

	"github.com/jeremyhahn/go-quicraft/test/performance/perfresult"
)

// TestShardConfigMatchesPublishedConfiguration ties the Raft timing every
// QuicRaft benchmark replica runs with to the run configuration the comparison
// document prints, which comes from the suite and not from the harness.
func TestShardConfigMatchesPublishedConfiguration(t *testing.T) {
	published := perfresult.NewBenchmarkSuite("quicraft", "test").Config
	cfg := benchShardConfig(1, map[uint64]string{1: "test"})

	for _, setting := range []struct {
		name      string
		used      uint64
		published int
	}{
		{"RTT in ms", quicraftRTT, published.RTTMs},
		{"election RTT", cfg.ElectionRTT, published.ElectionRTT},
		{"heartbeat RTT", cfg.HeartbeatRTT, published.HeartbeatRTT},
	} {
		if setting.published <= 0 || setting.used != uint64(setting.published) {
			t.Errorf("%s: the harness uses %d, the document prints %d", setting.name, setting.used, setting.published)
		}
	}
	if !cfg.GetCheckQuorum() {
		t.Error("CheckQuorum is off")
	}
	if !cfg.GetPreVote() {
		t.Error("PreVote is off")
	}
}
