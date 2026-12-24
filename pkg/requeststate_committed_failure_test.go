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
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// A request that fails after it was admitted (registered as a pending
// proposal) but before its entry is saved locally reports its error on
// ResultC and never signals CommittedC, even with NotifyCommit on and a commit
// callback for its entry arriving after the failure. A caller that waits on
// CommittedC alone would wait forever, which is why the CommittedC comment
// tells callers to select on ResultC as well.
func TestCommittedC_FailedAdmittedRequestNeverSignals(t *testing.T) {
	failures := []struct {
		name string
		fail func(cb *hostEngineCallback, entries []proto.Entry, err error)
	}{
		{"failed", func(cb *hostEngineCallback, e []proto.Entry, err error) { cb.OnProposalFailed(1, e, err) }},
		{"rejected", func(cb *hostEngineCallback, e []proto.Entry, err error) { cb.OnProposalRejected(1, e, err) }},
	}
	h := newNotifyCommitTestHost(t, true)
	ns := testLoadNode(h, 1)
	cb := &hostEngineCallback{h: h}
	pool := NewRequestStatePool()

	for i, f := range failures {
		t.Run(f.name, func(t *testing.T) {
			key := uint64(9100 + i)
			rs := newRequestState(pool, key, time.Time{}, true)
			// Registration holds a map reference, as Propose does.
			rs.acquireRef()
			ns.pendingProposals.Store(key, &pendingProposal{rs: rs})
			entries := []proto.Entry{{Index: 10, Key: key}}

			f.fail(cb, entries, errors.New("injected proposal failure"))
			// A commit callback that arrives after the failure finds the
			// request already claimed.
			cb.OnCommitted(1, entries)

			select {
			case r := <-rs.ResultC():
				if r.Err == nil {
					t.Fatalf("ResultC delivered %+v, want an error", r)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("ResultC delivered nothing within 10s for a failed request")
			}
			select {
			case c := <-rs.CommittedC():
				t.Fatalf("CommittedC signalled a failed request: %+v", c)
			default:
			}
			rs.Release()
		})
	}
}

// A signal on CommittedC is not a final outcome: a request whose commit was
// signalled can still fail afterwards, and that error arrives on ResultC.
// OnCommitted then OnProposalFailed gives exactly one value on CommittedC and
// an error on ResultC.
func TestCommittedC_SignalIsNotFinalOutcome(t *testing.T) {
	h := newNotifyCommitTestHost(t, true)
	ns := testLoadNode(h, 1)
	cb := &hostEngineCallback{h: h}
	pool := NewRequestStatePool()

	key := uint64(9200)
	rs := newRequestState(pool, key, time.Time{}, true)
	// Registration holds a map reference, as Propose does.
	rs.acquireRef()
	ns.pendingProposals.Store(key, &pendingProposal{rs: rs})
	entries := []proto.Entry{{Index: 11, Key: key}}

	cb.OnCommitted(1, entries)
	select {
	case c := <-rs.CommittedC():
		if c.Err != nil {
			t.Fatalf("CommittedC delivered %+v, want a commit without an error", c)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("CommittedC delivered nothing within 10s after OnCommitted")
	}

	cb.OnProposalFailed(1, entries, errors.New("injected failure after commit"))
	select {
	case r := <-rs.ResultC():
		if r.Err == nil {
			t.Fatalf("ResultC delivered %+v, want the failure after the commit", r)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("ResultC delivered nothing within 10s for a request that failed after its commit")
	}
	select {
	case c := <-rs.CommittedC():
		t.Fatalf("CommittedC signalled a second time: %+v", c)
	default:
	}
	rs.Release()
}
