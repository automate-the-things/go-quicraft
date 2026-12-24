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

package waldb

import (
	"encoding/binary"
	"errors"
	"testing"
)

// TestOpenRefusesSnapshotRecordWithUnknownCompression changes only the
// compression field of a valid snapshot record. A value this library has no
// reader for has to stop Open; accepted, it would surface only when the
// snapshot is needed.
func TestOpenRefusesSnapshotRecordWithUnknownCompression(t *testing.T) {
	const (
		shardID, replicaID = uint64(1), uint64(1)
		index, term        = uint64(10), uint64(2)
		// The field follows the payload type byte and seven 8-byte fields.
		compressionOffset = 1 + 7*8
	)
	writeStore := func(t *testing.T, compression uint16) string {
		t.Helper()
		dir := t.TempDir()
		payload := make([]byte, 1+snapshotRecordBaseSize+minMembershipSize)
		payload[0] = payloadTypeSnapshot
		binary.LittleEndian.PutUint64(payload[1:], shardID)
		binary.LittleEndian.PutUint64(payload[9:], replicaID)
		binary.LittleEndian.PutUint64(payload[17:], index)
		binary.LittleEndian.PutUint64(payload[25:], term)
		binary.LittleEndian.PutUint16(payload[compressionOffset:], compression)
		payload[1+snapshotRecordBaseSize] = membershipSectionVersion
		writeRawShardRecord(t, dir, int(shardID), payload)
		return dir
	}
	open := func(dir string) (*DB, error) {
		return Open(dir, WithNoSync(true), WithBlockSize(1024), WithMaxFileSize(64*1024))
	}

	t.Run("known", func(t *testing.T) {
		db, err := open(writeStore(t, 0))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer db.Close()
		snap, err := db.GetSnapshot(shardID, replicaID)
		if err != nil {
			t.Fatalf("GetSnapshot: %v", err)
		}
		if snap.Index != index || snap.Term != term {
			t.Fatalf("GetSnapshot = index %d term %d, want index %d term %d",
				snap.Index, snap.Term, index, term)
		}
	})

	t.Run("unknown", func(t *testing.T) {
		dir := writeStore(t, 0xFFFF)
		for _, attempt := range []string{"first", "second"} {
			db, err := open(dir)
			if err == nil {
				db.Close()
				t.Fatalf("%s Open accepted a snapshot record with an unknown compression", attempt)
			}
			if !errors.Is(err, ErrUnsupportedSnapshotCompression) {
				t.Fatalf("%s Open = %v, want ErrUnsupportedSnapshotCompression", attempt, err)
			}
			var recovery *RecoveryError
			if !errors.As(err, &recovery) {
				t.Fatalf("%s Open = %v, want a *RecoveryError", attempt, err)
			}
		}
	})
}
