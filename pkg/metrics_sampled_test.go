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
	"testing"
	"time"
)

// TestSampledMetricsCollector_ZeroValueRate: a collector built as a literal
// without a SampleRate samples at the documented default, 1 in 100.
func TestSampledMetricsCollector_ZeroValueRate(t *testing.T) {
	inner := &recordingCollector{}
	s := &SampledMetricsCollector{MetricsCollector: inner}
	for range 100 {
		s.ObserveCommitLatency(1, time.Millisecond)
	}
	if got := len(inner.called); got != 1 {
		t.Fatalf("recorded %d of 100 observations, want 1", got)
	}
}

// TestPrometheus_ReRegisterLiftsTombstoneForDropCounters: a shard that is
// registered again after it was unregistered counts its drops and rejections
// again, each on a series that starts from zero.
func TestPrometheus_ReRegisterLiftsTombstoneForDropCounters(t *testing.T) {
	c := newPerShardTestCollector()
	const shard = uint64(5)
	drop := func() {
		c.IncProposalDropped(shard)
		c.IncSnapshotsRejected(shard, "malformed")
		c.IncMessagesDropped(shard, 2, "queue_full")
		c.IncUnauthorizedMessageDropped(shard, 2, dropUnknownMember)
		c.IncUnauthorizedSnapshotDropped(shard, 2)
	}

	c.RegisterShard(shard)
	drop()
	c.UnregisterShard(shard)
	c.RegisterShard(shard)
	drop()

	for _, tc := range []struct {
		name   string
		reason string
	}{
		{"quicraft_raft_proposals_dropped_total", ""},
		{"quicraft_transport_snapshots_rejected_total", "malformed"},
		{"quicraft_transport_messages_dropped_total", "queue_full"},
		{"quicraft_security_unauthorized_messages_dropped_total", dropUnknownMember},
		{"quicraft_security_unauthorized_snapshots_dropped_total", ""},
	} {
		labels := map[string]string{"shard_id": "5"}
		if tc.reason != "" {
			labels["reason"] = tc.reason
		}
		if v := counterValue(t, gatherMetric(t, c.Registry, tc.name), labels); v != 1 {
			t.Errorf("%s = %v after the shard was registered again, want 1", tc.name, v)
		}
	}
}
