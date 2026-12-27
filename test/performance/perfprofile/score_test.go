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

package perfprofile

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/test/performance/perfresult"
)

// scoreSuite builds a suite whose scenarios ran at the given operations per
// second.
func scoreSuite(system string, opsPerSec map[string]int) *perfresult.BenchmarkSuite {
	suite := perfresult.NewBenchmarkSuite(system, "test")
	for scenario, ops := range opsPerSec {
		rec := perfresult.NewLatencyRecorder(1)
		rec.Record(time.Millisecond)
		suite.AddResult(scenario, ops, time.Second, rec)
	}
	return suite
}

// scoreRows returns the scenario, winner and ratio of each row of the
// document's head-to-head table.
func scoreRows(t *testing.T, doc string) map[string][2]string {
	t.Helper()
	_, section, ok := strings.Cut(doc, "## Head-to-head\n\n")
	if !ok {
		t.Fatalf("the document has no head-to-head section:\n%s", doc)
	}
	table, _, _ := strings.Cut(section, "\n\n")
	lines := strings.Split(table, "\n")
	if len(lines) < 2 {
		t.Fatalf("the head-to-head section has no table:\n%s", section)
	}
	rows := make(map[string][2]string)
	for _, line := range lines[2:] { // after the header and its rule
		cells := strings.Split(strings.Trim(line, "|"), "|")
		if len(cells) != 5 {
			t.Fatalf("head-to-head row %q has %d cells, want 5", line, len(cells))
		}
		rows[strings.TrimSpace(cells[0])] = [2]string{strings.TrimSpace(cells[3]), strings.TrimSpace(cells[4])}
	}
	return rows
}

// TestPairwiseScoreFollowsThroughput checks the published verdict: in each
// scenario both engines ran, the one with the higher throughput wins by the
// ratio of the two, and the score counts those wins and nothing else.
func TestPairwiseScoreFollowsThroughput(t *testing.T) {
	const other = "dragonboat"
	twiceA, twiceB := perfresult.ScenarioProposeSEQWAL, perfresult.ScenarioProposeConc8WAL
	fourTimes := perfresult.ScenarioSyncReadWAL
	exclusive := perfresult.ScenarioSyncRead3NWALLeaseRead

	fast := map[string]int{twiceA: 2000, twiceB: 6000, fourTimes: 1000}
	slow := map[string]int{twiceA: 1000, twiceB: 3000, fourTimes: 4000}

	profile, err := Open("score")
	if err != nil {
		t.Fatalf("open profile: %v", err)
	}

	for _, tc := range []struct {
		name            string
		quicraft, other map[string]int
		twice, four     string // winner of the 2x scenarios, and of the 4x one
		score           string
	}{
		{
			name: "quicraft ahead", quicraft: fast, other: slow,
			twice: BaselineSystem, four: other,
			score: "**Score: QuicRaft 2, Dragonboat 1, across 3 head-to-head scenarios.**",
		},
		{
			name: "numbers exchanged", quicraft: slow, other: fast,
			twice: other, four: BaselineSystem,
			score: "**Score: QuicRaft 1, Dragonboat 2, across 3 head-to-head scenarios.**",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			baseline := scoreSuite(BaselineSystem, tc.quicraft)
			rec := perfresult.NewLatencyRecorder(1)
			rec.Record(time.Millisecond)
			baseline.AddResult(exclusive, 9000, time.Second, rec)

			doc := renderPairwise(profile, nil, false, false, baseline, scoreSuite(other, tc.other),
				[]string{BaselineSystem, other}, nil, time.Unix(0, 0))

			want := map[string][2]string{
				scenarioLabel(twiceA):    {tc.twice, "2.00x"},
				scenarioLabel(twiceB):    {tc.twice, "2.00x"},
				scenarioLabel(fourTimes): {tc.four, "4.00x"},
			}
			got := scoreRows(t, doc)
			for scenario, verdict := range want {
				if got[scenario] != verdict {
					t.Errorf("%s: winner and ratio = %q, want %q", scenario, got[scenario], verdict)
				}
			}
			if _, ok := got[scenarioLabel(exclusive)]; ok {
				t.Errorf("%s was run by quicraft only but is in the head-to-head table", scenarioLabel(exclusive))
			}
			if len(got) != len(want) {
				t.Errorf("head-to-head table has %d scenarios, want %d: %q", len(got), len(want), got)
			}
			if !slices.Contains(strings.Split(doc, "\n"), tc.score) {
				t.Errorf("the document lacks the line %q:\n%s", tc.score, doc)
			}
		})
	}
}
