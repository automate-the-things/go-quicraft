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
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
)

// plainLogStore hides every optional interface of the wrapped LogDB, so a
// host over it has no LogMemoryReporter and installs no log-memory source.
type plainLogStore struct {
	logdb.LogDB
}

// TestHostClose_LogMemorySourceOwnedByInstallingHost: hosts sharing one
// collector each clear only the log-memory source they installed.
func TestHostClose_LogMemorySourceOwnedByInstallingHost(t *testing.T) {
	prom := NewPrometheusMetricsCollector()
	newHost := func(store logdb.LogDB) *Host {
		t.Helper()
		h, err := NewHost(testHostConfig(t), WithLogDB(store), WithoutTransport(), WithoutEncryption(), WithMetrics(prom))
		if err != nil {
			t.Fatalf("NewHost: %v", err)
		}
		return h
	}

	older := newHost(&fixedLogMemoryStore{LogDB: memdb.New(), total: 1111})
	newer := newHost(&fixedLogMemoryStore{LogDB: memdb.New(), total: 2222})
	if got := logMemoryGauge(t, prom); got != 2222 {
		t.Fatalf("gauge with two hosts = %d, want 2222 (the newer host's bytes)", got)
	}

	if err := older.Close(); err != nil {
		t.Fatalf("Close older: %v", err)
	}
	if got := logMemoryGauge(t, prom); got != 2222 {
		t.Fatalf("gauge after closing the older host = %d, want 2222: it cleared the newer host's source", got)
	}

	if _, ok := logdb.LogDB(&plainLogStore{}).(logdb.LogMemoryReporter); ok {
		t.Fatal("plainLogStore implements LogMemoryReporter: the case below would prove nothing")
	}
	plain := newHost(&plainLogStore{LogDB: memdb.New()})
	if got := logMemoryGauge(t, prom); got != 2222 {
		t.Fatalf("gauge after a host without a reporter started = %d, want 2222", got)
	}
	if err := plain.Close(); err != nil {
		t.Fatalf("Close plain: %v", err)
	}
	if got := logMemoryGauge(t, prom); got != 2222 {
		t.Fatalf("gauge after closing a host without a reporter = %d, want 2222: it cleared a source it never installed", got)
	}

	if err := newer.Close(); err != nil {
		t.Fatalf("Close newer: %v", err)
	}
	if got := logMemoryGauge(t, prom); got != 0 {
		t.Fatalf("gauge after closing the owning host = %d, want 0", got)
	}
}
