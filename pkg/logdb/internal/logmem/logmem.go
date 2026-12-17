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

// Package logmem holds the entry-size measure the LogDB backends share when
// they report the entries they hold (logdb.LogMemoryReporter). It is internal
// to pkg/logdb so the accounting formula is not part of the public API.
package logmem

import (
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// EntrySize returns the bytes an entry is counted as when a store reports
// the entries it holds: proto.Entry.Size, the fixed header plus the command
// payload, the measure the raft in-memory log and rate limiter use.
func EntrySize(e *logdb.Entry) uint64 {
	pe := proto.Entry{Cmd: e.Cmd}
	return uint64(pe.Size())
}
