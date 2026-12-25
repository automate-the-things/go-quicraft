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
	"fmt"
	"strings"
	"testing"
)

// TestNotLeader_WrappedSentinel: the sentinel is recognised through a wrapping
// error, and carries no leader there either.
func TestNotLeader_WrappedSentinel(t *testing.T) {
	for name, err := range map[string]error{
		"fmt wrap":      fmt.Errorf("a: %w", ErrNotLeader),
		"maybe applied": &MaybeAppliedError{Err: ErrNotLeader},
	} {
		t.Run(name, func(t *testing.T) {
			if id, ok := NotLeader(err); !ok || id != 0 {
				t.Fatalf("NotLeader(%v) = (%d, %v), want (0, true)", err, id, ok)
			}
		})
	}
}

// sentinelOwners are the packages a declared sentinel comes from: this one, and
// those whose sentinels it re-exports.
var sentinelOwners = map[string]bool{
	"quicraft":      true,
	"quicraft/seal": true,
	"raft":          true,
	"engine":        true,
	"transport":     true,
	"fsutil":        true,
}

// TestSentinelErrors_CoversEveryDeclaredSentinel holds every sentinel the
// package declares, not a hand-kept subset, to the message and distinctness
// rules: a message that starts with the name of the package it comes from, and
// no match between two sentinels other than the pairs knownHierarchy lists.
func TestSentinelErrors_CoversEveryDeclaredSentinel(t *testing.T) {
	table := sentinelTable()
	listed := make(map[string]bool, len(table))
	for _, s := range table {
		listed[s.name] = true
	}
	for name, file := range declaredSentinels(t) {
		if !listed[name] {
			t.Errorf("%s, declared in %s, is not in sentinelTable", name, file)
		}
	}

	for _, a := range table {
		if owner, _, ok := strings.Cut(a.err.Error(), ": "); !ok || !sentinelOwners[owner] {
			t.Errorf("%s message %q does not start with the name of its package", a.name, a.err.Error())
		}
		for _, b := range table {
			if a.name == b.name || knownHierarchy[[2]string{a.name, b.name}] {
				continue
			}
			if errors.Is(a.err, b.err) {
				t.Errorf("errors.Is(%s, %s) = true, want distinct sentinels", a.name, b.name)
			}
			if a.err.Error() == b.err.Error() && !knownHierarchy[[2]string{b.name, a.name}] {
				t.Errorf("%s and %s share the message %q", a.name, b.name, a.err.Error())
			}
		}
	}
}
