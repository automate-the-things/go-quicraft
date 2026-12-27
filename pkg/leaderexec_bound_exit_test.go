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
	"runtime"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestLeaderExecBoundExit_ReleasedAfterPanicAndGoexit: an in-process handler
// that panics or ends its goroutine releases the call's default bound, both
// while the call still waits for it and after a later leader has answered the
// call. In the second case the bound stays held until the handler ends.
func TestLeaderExecBoundExit_ReleasedAfterPanicAndGoexit(t *testing.T) {
	exits := []struct {
		name string
		exit func()
	}{
		{"panic", func() { panic("handler panics") }},
		{"goexit", runtime.Goexit},
	}
	for _, e := range exits {
		for _, abandoned := range []bool{false, true} {
			name := e.name + "/call waits"
			if abandoned {
				name = e.name + "/call answered by a later leader"
			}
			t.Run(name, func(t *testing.T) {
				c := newExecCluster(t)
				c.serve(nil)
				started := make(chan struct{}, 1)
				gate := make(chan struct{})
				err := c.hosts[1].RegisterLeaderHandler(execShard, func(ctx context.Context, _ uint64, _ []byte) ([]byte, error) {
					started <- struct{}{}
					// The harness cancels ctx at cleanup, so a failed test
					// does not leave the handler blocked.
					select {
					case <-gate:
					case <-ctx.Done():
					}
					e.exit()
					return nil, nil
				})
				if err != nil {
					t.Fatalf("RegisterLeaderHandler: %v", err)
				}
				c.elect(1, 5, 1, 2, 3)
				parent := newAfterFuncCtx(t)
				res := c.execute(parent, 1, "req")
				select {
				case <-started:
				case <-time.After(10 * time.Second):
					t.Fatal("handler on replica 1 never started")
				}

				if abandoned {
					c.elect(3, 6, 1, 3)
					c.deliver(c.expect(proto.LeaderExec, 1, 3, 6))
					c.deliver(c.expect(proto.LeaderExecResp, 3, 1, 6))
					wantReply(t, c.result(res), "3@6:req")
					if live := parent.live.Load(); live != 1 {
						t.Fatalf("%d context(s) derived from the caller's held while the abandoned handler runs, want 1", live)
					}
					close(gate)
				} else {
					close(gate)
					r := c.result(res)
					var failed *LeaderHandlerError
					if !errors.As(r.err, &failed) {
						t.Fatalf("ExecuteOnLeader = (%q, %v), want *LeaderHandlerError", r.reply, r.err)
					}
				}
				parent.awaitReleased(t)
			})
		}
	}
}
