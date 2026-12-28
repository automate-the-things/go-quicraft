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

package session

import (
	"errors"
	"fmt"
)

// Session-specific sentinel errors. These are independent of the quicraft
// package to avoid import cycles (quicraft imports session transitively
// via rsm, session must not import quicraft). The quicraft package
// defines equivalent errors for the public API, except for
// ErrResponseEvicted and ErrSnapshotCorrupted; these are the
// session-internal variants.
var (
	// ErrSessionLimitExceeded is returned when either the shard-wide
	// session total or the owner's concurrent-session cap is reached.
	ErrSessionLimitExceeded = errors.New("session: session limit exceeded")

	// ErrSessionNotFound is returned when an operation references a
	// client session that does not exist.
	ErrSessionNotFound = errors.New("session: session not found")

	// ErrSessionAlreadyExists is returned when registering a client
	// session that is already registered.
	ErrSessionAlreadyExists = errors.New("session: session already exists")

	// ErrResponseLimitExceeded is returned when a session's response
	// cache has no room under the configured maximum for another response,
	// indicating a misbehaving client.
	ErrResponseLimitExceeded = errors.New("session: response limit exceeded")

	// ErrResponseEvicted is returned by CheckDuplicate when the
	// seriesID has already been completed and its cached response was
	// evicted (seriesID <= respondedTo). Re-applying this entry would
	// violate at-most-once semantics. Per Raft PhD Figure 6.1 step 3,
	// the caller should treat this the same as SESSION_EXPIRED.
	ErrResponseEvicted = errors.New("session: response already evicted")

	// ErrSnapshotCorrupted is the sentinel for BoundsError, enabling
	// errors.Is(err, ErrSnapshotCorrupted) checks.
	ErrSnapshotCorrupted = errors.New("session: snapshot data corrupted or malicious")
)

// maxResponseDataSize is the maximum allowed size for a single response
// data payload during unmarshal. This prevents OOM from corrupted or
// malicious snapshots that specify huge data lengths. MarshalTo refuses
// a longer response, so a snapshot it writes stays within the limit.
const maxResponseDataSize = 64 << 20 // 64 MiB

// BoundsError is returned during snapshot unmarshal when a decoded count
// exceeds the configured or hardcoded limit. This guards against OOM
// from corrupted or malicious snapshot data.
type BoundsError struct {
	Field string
	Value uint64
	Limit uint64
}

// Error returns a human-readable description of the bounds violation.
func (e *BoundsError) Error() string {
	return fmt.Sprintf(
		"session: snapshot bounds exceeded: %s = %d, limit = %d",
		e.Field, e.Value, e.Limit,
	)
}

// Is reports whether target matches the sentinel ErrSnapshotCorrupted.
func (e *BoundsError) Is(target error) bool {
	return target == ErrSnapshotCorrupted
}

// responseTooLargeError reports a cached response whose data is longer than
// the limit the snapshot reader enforces (maxResponseDataSize). MarshalTo
// returns it, wrapped in a *MarshalError, before it writes the first byte, so
// a snapshot that could never be read back is not written. It is a save-time
// refusal of the local table, not a sign of corrupted input, so it does not
// match ErrSnapshotCorrupted.
type responseTooLargeError struct {
	ClientID uint64
	SeriesID uint64
	Size     uint64
	Limit    uint64
}

// Error returns a human-readable description of the oversized response.
func (e *responseTooLargeError) Error() string {
	return fmt.Sprintf(
		"session: cached response of client %d series %d is %d bytes, above the snapshot limit of %d; snapshots fail until the client acknowledges it or its session ends",
		e.ClientID, e.SeriesID, e.Size, e.Limit,
	)
}
