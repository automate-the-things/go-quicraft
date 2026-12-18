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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
)

// TestSnapshotFoldBehind_IsTemporary pins the public form of the error the
// snapshot pool sends while the membership fold is behind the snapshot's
// index: a *SnapshotError for a save wrapping a *SnapshotMembershipBehindError.
// The peer reads the window again on its own, so a caller's retry loop must see
// it as Temporary, and it must not surface as a snapshot failure.
func TestSnapshotFoldBehind_IsTemporary(t *testing.T) {
	poolErr := &engine.SnapshotError{
		ShardID:   7,
		ReplicaID: 1,
		Save:      true,
		Err: &engine.SnapshotMembershipBehindError{
			ShardID:       7,
			ReplicaID:     1,
			SnapshotIndex: 100,
			FoldedThrough: 40,
		},
	}
	got := translateSnapshotError(poolErr)
	if !Temporary(got) {
		t.Fatalf("Temporary(%v) = false while the fold is behind, want true", got)
	}
	if !errors.Is(got, ErrAborted) {
		t.Fatalf("translateSnapshotError = %v (%T), want ErrAborted", got, got)
	}
	var failed *SnapshotFailedError
	if errors.As(got, &failed) {
		t.Fatalf("translateSnapshotError = %v: a fold behind the snapshot is not a snapshot failure", got)
	}
	if MaybeApplied(got) {
		t.Fatal("a refused snapshot save reported MaybeApplied")
	}
}
