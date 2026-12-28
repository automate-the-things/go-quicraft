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

package batch

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// ctxWaitingSyncProposer reports the deadline it was called under and returns
// only when its context ends.
type ctxWaitingSyncProposer struct {
	deadline chan time.Time // buffered 1; the zero time when there was none
}

func (p *ctxWaitingSyncProposer) SyncPropose(ctx context.Context, _ uint64, _ []byte) (sm.Result, error) {
	deadline, _ := ctx.Deadline()
	p.deadline <- deadline
	<-ctx.Done()
	return sm.Result{}, ctx.Err()
}

// TestHostProposer_ForwardsContext: the host proposes under the caller's own
// context, so the caller's deadline ends the propose.
func TestHostProposer_ForwardsContext(t *testing.T) {
	host := &ctxWaitingSyncProposer{deadline: make(chan time.Time, 1)}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	want, _ := ctx.Deadline()

	done := make(chan error, 1)
	go func() { done <- HostProposer{Host: host}.SyncPropose(ctx, 1, []byte("x")) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("SyncPropose = %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(time.Second):
		t.Fatal("SyncPropose did not return within 1s of a 50ms deadline")
	}
	if got := <-host.deadline; !got.Equal(want) {
		t.Fatalf("the host saw deadline %v, want the caller's %v", got, want)
	}
}
