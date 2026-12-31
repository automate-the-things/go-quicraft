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

package dragonboat_perf

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jeremyhahn/dragonboat/v4"
	"github.com/jeremyhahn/go-quicraft/test/performance/benchutil"
)

// The floor's verdict and its thresholds are shared by every harness and
// tested in benchutil (TestFloorVerdict).

// TestTolerableAdmitsWeatherAndRefusesRealResults pins the boundary the
// tolerant loops must not cross.
//
// Counting every error as weather would let a PERMANENT failure at 5% -- a
// payload the engine refuses, a session it does not know -- be published as a
// clean run with a note. That is the engine answering, and a
// benchmark that averages past it reports a throughput the engine never
// delivered. The rule is test/proposer's: a loop may absorb only the
// conditions that clear on their own.
func TestTolerableAdmitsWeatherAndRefusesRealResults(t *testing.T) {
	// The two transient failures actually observed, which the loops MUST keep
	// tolerating or a single transient aborts the run.
	for _, err := range []error{dragonboat.ErrShardNotReady, dragonboat.ErrTimeout} {
		if !tolerable(err) {
			t.Errorf("tolerable(%v) = false; this is transient Raft weather the loops "+
				"must survive, and refusing it aborts the run on the first transient", err)
		}
	}
	// Real answers from the engine: none of these clears by waiting.
	for _, err := range []error{
		dragonboat.ErrPayloadTooBig,
		dragonboat.ErrRejected,
		dragonboat.ErrInvalidSession,
		dragonboat.ErrInvalidOperation,
	} {
		if tolerable(err) {
			t.Errorf("tolerable(%v) = true; a permanent error would be counted as "+
				"weather and published at up to 20%%", err)
		}
	}
}

// TestWaitForDragonboatLeaderHonoursItsTimeout pins that the single-node
// leader wait gives up at the timeout it is given, not at the 30-second
// cluster timeout: a caller asking for a shorter wait must get it.
func TestWaitForDragonboatLeaderHonoursItsTimeout(t *testing.T) {
	dir := t.TempDir()
	tlsDir := filepath.Join(dir, "tls")
	if err := os.MkdirAll(tlsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	certs := generateTLSCerts(t, tlsDir, 1)
	nh, err := dragonboat.NewNodeHost(nodeHostConfig(dir, benchutil.MustReserveTCPPort(t.Fatalf), certs[0]))
	if err != nil {
		t.Fatalf("NewNodeHost: %v", err)
	}
	defer nh.Close()

	const timeout = 50 * time.Millisecond
	start := time.Now()
	// No shard is started, so no leader ever appears.
	err = waitForDragonboatLeader(nh, 424242, timeout)
	elapsed := time.Since(start)
	var timeoutErr *LeaderElectionTimeoutError
	if !errors.As(err, &timeoutErr) {
		t.Fatalf("error = %T (%v); want *LeaderElectionTimeoutError", err, err)
	}
	if elapsed >= clusterLeaderTimeout/2 {
		t.Fatalf("waited %v for a %v timeout: the argument is ignored", elapsed, timeout)
	}
}
