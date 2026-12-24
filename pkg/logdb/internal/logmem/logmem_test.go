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

package logmem

import (
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestEntrySize_MatchesProtoEntrySize pins the measure to proto.Entry.Size:
// the header counts whatever the other fields hold, and only the payload
// length varies the result.
func TestEntrySize_MatchesProtoEntrySize(t *testing.T) {
	for _, n := range []int{0, 1, 100, 4096} {
		e := logdb.Entry{Index: 1 << 40, Term: 1 << 30, SeriesID: 9, Cmd: make([]byte, n)}
		pe := proto.Entry{Cmd: e.Cmd}
		if got, want := EntrySize(&e), uint64(pe.Size()); got != want {
			t.Fatalf("EntrySize(len %d) = %d, want %d", n, got, want)
		}
		if got, want := EntrySize(&e), EntrySize(&logdb.Entry{Cmd: e.Cmd}); got != want {
			t.Fatalf("EntrySize(len %d) depends on header fields: %d vs %d", n, got, want)
		}
	}
}
