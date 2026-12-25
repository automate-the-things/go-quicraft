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

package dragonboat

import (
	"context"
	"errors"
	"fmt"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
)

// TestTranslateError_FirstMatchWins pins that the order of errorMappings, not
// the order inside the error, picks the sentinel of an error matching two
// mappings.
func TestTranslateError_FirstMatchWins(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want error
	}{
		{"timeout before canceled context", errors.Join(quicraft.ErrTimeout, context.Canceled), ErrTimeout},
		{"closed before expired context", fmt.Errorf("%w: %w", context.DeadlineExceeded, quicraft.ErrClosed), ErrClosed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			//nolint:errorlint // the contract is the bare sentinel, not a wrapper of it
			if got := translateError(tt.err); got != tt.want {
				t.Fatalf("translateError(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

// TestTranslateError_AllAdapterSentinelsPassThrough pins that translating an
// already translated error returns the same value. The sentinels are listed
// here again, so that one dropped from adapterSentinels is noticed.
func TestTranslateError_AllAdapterSentinelsPassThrough(t *testing.T) {
	sentinels := []error{
		ErrReplicaRemoved,
		ErrShardClosed,
		ErrShardNotInitialized,
		ErrShardNotBootstrapped,
		ErrInvalidShardSettings,
		ErrInvalidAddress,
		ErrDirNotExist,
		ErrInvalidOption,
		ErrInvalidTarget,
		ErrDeadlineNotSet,
		ErrInvalidDeadline,
		ErrTimeoutTooSmall,
		ErrClientIDMismatch,
		ErrLogDBNotCreatedOrClosed,
		ErrNoSnapshot,
	}
	if got, want := len(adapterSentinels), len(sentinels); got != want {
		t.Errorf("adapterSentinels has %d entries, this test lists %d", got, want)
	}
	for _, sentinel := range sentinels {
		t.Run(sentinel.Error(), func(t *testing.T) {
			//nolint:errorlint // the contract is the same value, not a wrapper of it
			if got := translateError(sentinel); got != sentinel {
				t.Fatalf("translateError(%v) = %T %v, want the same value", sentinel, got, got)
			}
		})
	}
}

// TestIsTempError_ProgrammingErrorsAreNotTemporary pins that an error only a
// changed call or configuration can clear does not ask the caller to retry.
func TestIsTempError_ProgrammingErrorsAreNotTemporary(t *testing.T) {
	for _, err := range []error{
		ErrDeadlineNotSet,
		ErrInvalidDeadline,
		ErrTimeoutTooSmall,
		ErrReplicaRemoved,
		ErrInvalidAddress,
		ErrClientIDMismatch,
		ErrInvalidShardSettings,
		ErrInvalidTarget,
	} {
		t.Run(err.Error(), func(t *testing.T) {
			if IsTempError(err) {
				t.Fatalf("IsTempError(%v) = true, want false", err)
			}
		})
	}
}
