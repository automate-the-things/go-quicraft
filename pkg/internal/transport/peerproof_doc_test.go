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

package transport

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// TestPeerProof_LabelsDocumented: a hook in another language or project is
// written from the engineering document, so the two exporter labels and the
// proof version there are the ones on the wire.
func TestPeerProof_LabelsDocumented(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", "quic-transport", "engineering.md"))
	if err != nil {
		t.Fatalf("read the engineering document: %v", err)
	}
	doc := string(raw)
	for _, want := range []string{
		fmt.Sprintf("`%s` (`PeerProofDialerLabel`)", PeerProofDialerLabel),
		fmt.Sprintf("`%s` (`PeerProofAcceptorLabel`)", PeerProofAcceptorLabel),
		fmt.Sprintf("`PeerProofVersion` (`0x%02x`)", PeerProofVersion),
	} {
		if !strings.Contains(doc, want) {
			t.Errorf("docs/quic-transport/engineering.md does not contain %q", want)
		}
	}
}

// peerProofAlgorithmName matches a signature or key-exchange algorithm named
// as a word of its own, so "traversal" is not taken for RSA.
var peerProofAlgorithmName = regexp.MustCompile(
	`(?i)(^|[^a-z0-9])(ml-?dsa|slh-?dsa|ml-?kem|dilithium|kyber|falcon|sphincs|ed25519|ed448|ecdsa|rsa)`)

// peerProofCryptoImport matches an import path that names cryptography.
var peerProofCryptoImport = regexp.MustCompile(`(?i)(^|/)(crypto|circl|liboqs|pqc|pqcrypto|seal)(/|-|$)`)

// peerProofImportsAllowed are the crypto imports that name no signature or
// key-exchange algorithm: the TLS state and the certificate chain the hook is
// given, the random source of the transport's own send identifiers, and the
// hash recv.go takes of a peer's public key.
var peerProofImportsAllowed = []string{"crypto/tls", "crypto/x509", "crypto/rand", "crypto/sha256"}

// peerProofHookNames are the identifiers a file that handles the hook uses:
// the type and Config field, the transport's field, and the two sides of the
// exchange.
var peerProofHookNames = []string{"PeerVerifier", "peerVerifier", "verifyPeerOutbound", "verifyPeerInbound"}

// peerProofAlgorithmFaults returns what in file names an algorithm.
func peerProofAlgorithmFaults(file *ast.File) []string {
	var faults []string
	imports := map[*ast.BasicLit]bool{}
	for _, imp := range file.Imports {
		imports[imp.Path] = true
		path, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			faults = append(faults, "unreadable import "+imp.Path.Value)
			continue
		}
		if slices.Contains(peerProofImportsAllowed, path) {
			continue
		}
		if peerProofCryptoImport.MatchString(path) || peerProofAlgorithmName.MatchString(path) {
			faults = append(faults, "import "+path)
		}
	}
	ast.Inspect(file, func(n ast.Node) bool {
		lit, ok := n.(*ast.BasicLit)
		if ok && lit.Kind == token.STRING && !imports[lit] && peerProofAlgorithmName.MatchString(lit.Value) {
			faults = append(faults, "string "+lit.Value)
		}
		return true
	})
	return faults
}

// peerProofUsesHook reports whether file uses one of peerProofHookNames.
func peerProofUsesHook(file *ast.File) bool {
	used := false
	ast.Inspect(file, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok && slices.Contains(peerProofHookNames, id.Name) {
			used = true
		}
		return !used
	})
	return used
}

// TestPeerProof_NoAlgorithmInTransport: the transport carries proof bytes and
// leaves the algorithm to the host. No file of the package that handles the
// hook imports an algorithm or names one.
func TestPeerProof_NoAlgorithmInTransport(t *testing.T) {
	fset := token.NewFileSet()

	// The check sees each kind of fault, and nothing in a clean file.
	for _, c := range []struct {
		src    string
		faults int
	}{
		{"package p\nimport \"crypto/tls\"\nconst s = \"path traversal\"\n", 0},
		{"package p\nimport \"crypto/ed25519\"\n", 1},
		{"package p\nimport \"crypto/mldsa\"\n", 1},
		{"package p\nimport \"golang.org/x/crypto/sha3\"\n", 1},
		{"package p\nimport \"github.com/cloudflare/circl/sign\"\n", 1},
		{"package p\nconst s = \"proof is ML-DSA-65\"\n", 1},
		{"package p\nconst s = `RSA`\n", 1},
		{"package p\nimport \"crypto/sha256\"\n", 0},
	} {
		file, err := parser.ParseFile(fset, "sample.go", c.src, 0)
		if err != nil {
			t.Fatalf("parse sample %q: %v", c.src, err)
		}
		if got := peerProofAlgorithmFaults(file); len(got) != c.faults {
			t.Fatalf("sample %q: found %q, want %d faults", c.src, got, c.faults)
		}
	}

	// A file is picked by any one of the hook's names, and not without one.
	for _, c := range []struct {
		src  string
		want bool
	}{
		{"package p\nvar v PeerVerifier\n", true},
		{"package p\nfunc f(t *T) bool { return t.peerVerifier != nil }\n", true},
		{"package p\nfunc f() error { return verifyPeerOutbound() }\n", true},
		{"package p\nfunc f() error { return verifyPeerInbound() }\n", true},
		{"package p\n\n// f has no peerVerifier.\nfunc f() {}\n", false},
	} {
		file, err := parser.ParseFile(fset, "sample.go", c.src, parser.ParseComments)
		if err != nil {
			t.Fatalf("parse sample %q: %v", c.src, err)
		}
		if got := peerProofUsesHook(file); got != c.want {
			t.Fatalf("sample %q: picked = %v, want %v", c.src, got, c.want)
		}
	}

	paths, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("list the package files: %v", err)
	}
	var checked []string
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		if path != "peerproof.go" && !peerProofUsesHook(file) {
			continue
		}
		checked = append(checked, path)
		for _, fault := range peerProofAlgorithmFaults(file) {
			t.Errorf("%s handles the peer-verification hook and names an algorithm: %s", path, fault)
		}
	}
	for _, need := range []string{"peerproof.go", "config.go", "quic.go", "conn.go", "recv.go"} {
		if !slices.Contains(checked, need) {
			t.Errorf("%s was not checked; checked %v", need, checked)
		}
	}
}
