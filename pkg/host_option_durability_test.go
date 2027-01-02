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
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// hostOptionsWeakeningDurability names each exported HostOption that changes
// what an acknowledged write guarantees, with the reason. Each one must have a
// row in docs/durable-by-default/README.md.
var hostOptionsWeakeningDurability = map[string]string{
	"WithMemoryLogDB": "keeps the Raft log and vote in memory; snapshots, the host identity, the lock file and an on-disk SM's own files are still written",
	"WithLogDB":       "replaces the WAL with a caller's store, whose own write guarantee applies and to which NoSyncWAL and its refusal do not",
}

// hostOptionsNeutralToDurability names each exported HostOption that leaves
// the default durability guarantee unchanged, with the reason.
var hostOptionsNeutralToDurability = map[string]string{
	"WithBarrier":           "encrypts what the WAL and snapshots store; when a write is acknowledged is unchanged",
	"WithShardBarriers":     "encrypts each shard under its own barrier; when a write is acknowledged is unchanged",
	"WithMetrics":           "observes the pipelines; it does not change when a write is synced or acknowledged",
	"WithLogger":            "chooses where log lines go",
	"WithoutEncryption":     "stores the log in plaintext; the WAL is still synced before acknowledgement",
	"WithoutTransport":      "drops remote messages, so a multi-replica shard cannot reach a quorum and acknowledges nothing; it never acknowledges earlier",
	"WithPeerAuthenticator": "refuses unauthenticated peers; it does not change what a quorum persists",
	"WithPeerVerifier":      "refuses unverified peers; it does not change what a quorum persists",
	"WithNextWireWindow":    "changes the wire version window, refused outside test binaries; storage is unchanged",
	"WithMemberAdmission":   "refuses entries other members forward; it does not change what a quorum persists",
}

// exportedHostOptions parses the non-test Go files in dir and returns the
// name of every exported top-level function whose single result is
// HostOption.
func exportedHostOptions(t *testing.T, dir string) []string {
	t.Helper()
	fset := token.NewFileSet()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	var names []string
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, parseErr := parser.ParseFile(fset, filepath.Join(dir, name), nil, parser.SkipObjectResolution)
		if parseErr != nil {
			t.Fatalf("parse %s: %v", name, parseErr)
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || !fn.Name.IsExported() || fn.Type.Results == nil {
				continue
			}
			res := fn.Type.Results.List
			if len(res) != 1 || len(res[0].Names) > 1 {
				continue
			}
			if id, isIdent := res[0].Type.(*ast.Ident); isIdent && id.Name == "HostOption" {
				names = append(names, fn.Name.Name)
			}
		}
	}
	sort.Strings(names)
	return names
}

// TestHostOption_EveryOptionIsClassified fails when an exported HostOption is
// not classified as weakening or neutral to durability, when a classification
// names a function that no longer exists, or when a weakening option has no
// row in the docs/durable-by-default/README.md table. A new option therefore
// cannot ship until someone has decided whether it weakens durability.
func TestHostOption_EveryOptionIsClassified(t *testing.T) {
	found := exportedHostOptions(t, ".")
	if len(found) == 0 {
		t.Fatal("no exported HostOption functions found: the check would be vacuous")
	}
	exists := make(map[string]bool, len(found))
	for _, name := range found {
		exists[name] = true
		_, weak := hostOptionsWeakeningDurability[name]
		_, neutral := hostOptionsNeutralToDurability[name]
		switch {
		case weak && neutral:
			t.Errorf("%s is in both hostOptionsWeakeningDurability and hostOptionsNeutralToDurability", name)
		case !weak && !neutral:
			t.Errorf("%s is an exported HostOption in neither hostOptionsWeakeningDurability nor hostOptionsNeutralToDurability: decide whether it weakens durability", name)
		}
	}
	for _, m := range []struct {
		name    string
		entries map[string]string
	}{
		{"hostOptionsWeakeningDurability", hostOptionsWeakeningDurability},
		{"hostOptionsNeutralToDurability", hostOptionsNeutralToDurability},
	} {
		for name, reason := range m.entries {
			if !exists[name] {
				t.Errorf("%s names %s, which is not an exported HostOption in package pkg", m.name, name)
			}
			if strings.TrimSpace(reason) == "" {
				t.Errorf("%s gives no reason for %s", m.name, name)
			}
		}
	}

	readme := filepath.Join("..", "docs", "durable-by-default", "README.md")
	data, err := os.ReadFile(readme)
	if err != nil {
		t.Fatalf("read %s: %v", readme, err)
	}
	lines := strings.Split(string(data), "\n")
	for name := range hostOptionsWeakeningDurability {
		prefix := "| `" + name + "("
		var row bool
		for _, line := range lines {
			if strings.HasPrefix(line, prefix) {
				row = true
				break
			}
		}
		if !row {
			t.Errorf("%s weakens durability but %s has no table row starting %q", name, readme, prefix)
		}
	}
}
