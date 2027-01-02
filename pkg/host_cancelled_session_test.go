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
	"context"
	"errors"
	"testing"
	"time"
)

// TestEndedContextLeavesSessionUsable checks that CloseSession and
// RegisterSession, called with a context that has already ended, leave the
// series ID and the responded-to value of the caller's session as they were,
// and that the session still proposes.
func TestEndedContextLeavesSessionUsable(t *testing.T) {
	h, csm := startRegisterSessionShard(t, testShardConfig(1, 1))

	live, stop := context.WithTimeout(context.Background(), 30*time.Second)
	defer stop()
	cancelled, cancel := context.WithCancel(live)
	cancel()
	expired, cancelExpired := context.WithDeadline(live, time.Now().Add(-time.Second))
	defer cancelExpired()

	contexts := []struct {
		name string
		ctx  context.Context
		want error
	}{
		{"cancelled", cancelled, ErrCanceled},
		{"expired", expired, ErrTimeout},
	}
	calls := []struct {
		name string
		call func(context.Context, *Session) error
	}{
		{"CloseSession", func(ctx context.Context, s *Session) error {
			_, err := h.CloseSession(ctx, 1, s)
			return err
		}},
		{"RegisterSession", func(ctx context.Context, s *Session) error {
			_, err := h.RegisterSession(ctx, s)
			return err
		}},
	}

	for _, call := range calls {
		for _, c := range contexts {
			name := call.name + "/" + c.name
			t.Run(name, func(t *testing.T) {
				s, err := h.NewSession(live, 1)
				if err != nil {
					t.Fatalf("NewSession: %v", err)
				}
				// Two proposals move both values off their initial ones.
				proposeAppliedOnce(live, t, h, csm, s, name+" first")
				proposeAppliedOnce(live, t, h, csm, s, name+" second")
				series, responded := s.SeriesID(), s.RespondedTo()

				if err := call.call(c.ctx, s); !errors.Is(err, c.want) {
					t.Fatalf("%s = %v, want %v", name, err, c.want)
				}
				if got := s.SeriesID(); got != series {
					t.Errorf("SeriesID after the call = %d, want %d", got, series)
				}
				if got := s.RespondedTo(); got != responded {
					t.Errorf("RespondedTo after the call = %d, want %d", got, responded)
				}
				proposeAppliedOnce(live, t, h, csm, s, name+" after")
				closeSessionWait(live, t, h, s)
			})
		}
	}
}
