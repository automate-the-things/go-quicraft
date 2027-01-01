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
	"path"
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
// given, and the random source of the transport's own send identifiers.
var peerProofImportsAllowed = []string{"crypto/tls", "crypto/x509", "crypto/rand"}

// peerProofScopedImport is a crypto import that one function of a file uses for
// a purpose other than the proof.
type peerProofScopedImport struct{ path, function string }

// peerProofImportsScoped holds, per file, the import that is allowed in the
// named function alone. recv.go hashes a leaf certificate's public key into the
// node identity; the proof is not involved.
var peerProofImportsScoped = map[string]peerProofScopedImport{
	"recv.go": {path: "crypto/sha256", function: "NodeIdentityFromCertificate"},
}

// usedOnlyInFunction reports whether no declaration of file other than the
// named function uses the import. A renamed import does not qualify.
func (s peerProofScopedImport) usedOnlyInFunction(file *ast.File, imp *ast.ImportSpec) bool {
	if imp.Name != nil {
		return false
	}
	name := path.Base(s.path)
	only := true
	for _, decl := range file.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil && fn.Name.Name == s.function {
			continue
		}
		ast.Inspect(decl, func(n ast.Node) bool {
			if sel, ok := n.(*ast.SelectorExpr); ok {
				if id, ok := sel.X.(*ast.Ident); ok && id.Name == name {
					only = false
				}
			}
			return only
		})
	}
	return only
}

// peerProofAlgorithmFaults returns what in file names an algorithm. The import
// scoped names is no fault while only its function uses it.
func peerProofAlgorithmFaults(file *ast.File, scoped peerProofScopedImport) []string {
	var faults []string
	imports := map[*ast.BasicLit]bool{}
	for _, imp := range file.Imports {
		imports[imp.Path] = true
		pkg, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			faults = append(faults, "unreadable import "+imp.Path.Value)
			continue
		}
		if slices.Contains(peerProofImportsAllowed, pkg) {
			continue
		}
		if pkg == scoped.path && scoped.usedOnlyInFunction(file, imp) {
			continue
		}
		if peerProofCryptoImport.MatchString(pkg) || peerProofAlgorithmName.MatchString(pkg) {
			faults = append(faults, "import "+pkg)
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

// peerProofHookNames are the identifiers a file handles a hook by. For each of
// the two versions: its type and Config field, the transport's field, and the
// two sides of the exchange; and verifyPeer, which picks the version.
var peerProofHookNames = []string{
	"PeerVerifier", "peerVerifier", "verifyPeerOutbound", "verifyPeerInbound",
	"PeerAuthenticator", "peerAuthenticator", "authenticatePeerOutbound", "authenticatePeerInbound",
	"verifyPeer",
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
// hook imports an algorithm or names one, apart from peerProofImportsScoped.
func TestPeerProof_NoAlgorithmInTransport(t *testing.T) {
	fset := token.NewFileSet()

	// The check sees each kind of fault, and nothing in a clean file.
	scoped := peerProofScopedImport{path: "crypto/sha256", function: "id"}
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
		{"package p\nimport \"crypto/sha256\"\nfunc id() { sha256.New() }\n", 0},
		{"package p\nimport \"crypto/sha256\"\nfunc id() {}\nfunc prove() { sha256.New() }\n", 1},
		{"package p\nimport \"crypto/sha256\"\nfunc (t *T) id() { sha256.New() }\n", 1},
		{"package p\nimport h \"crypto/sha256\"\nfunc id() {}\nfunc prove() { h.New() }\n", 1},
	} {
		file, err := parser.ParseFile(fset, "sample.go", c.src, 0)
		if err != nil {
			t.Fatalf("parse sample %q: %v", c.src, err)
		}
		if got := peerProofAlgorithmFaults(file, scoped); len(got) != c.faults {
			t.Fatalf("sample %q: found %q, want %d faults", c.src, got, c.faults)
		}
	}
	// A file is read when it handles the hook, also without naming its type.
	for _, c := range []struct {
		src  string
		uses bool
	}{
		{"package p\nvar v PeerVerifier\n", true},
		{"package p\nfunc (t *T) f() bool { return t.peerVerifier != nil }\n", true},
		{"package p\nfunc f() { v := hook(); verifyPeerInbound(v) }\n", true},
		{"package p\nfunc f() { v := hook(); verifyPeerOutbound(v) }\n", true},
		{"package p\nvar a PeerAuthenticator\n", true},
		{"package p\nfunc (t *T) f() bool { return t.peerAuthenticator != nil }\n", true},
		{"package p\nfunc f() { a := hook(); authenticatePeerInbound(a) }\n", true},
		{"package p\nfunc f() { a := hook(); authenticatePeerOutbound(a) }\n", true},
		{"package p\nfunc (t *T) f() error { return t.verifyPeer() }\n", true},
		{"package p\nfunc f() { v := hook(); use(v) }\n", false},
	} {
		file, err := parser.ParseFile(fset, "sample.go", c.src, 0)
		if err != nil {
			t.Fatalf("parse sample %q: %v", c.src, err)
		}
		if got := peerProofUsesHook(file); got != c.uses {
			t.Fatalf("sample %q: handles the hook = %t, want %t", c.src, got, c.uses)
		}
	}

	names, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("list the package files: %v", err)
	}
	var checked []string
	for _, name := range names {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		if name != "peerproof.go" && !peerProofUsesHook(file) {
			continue
		}
		checked = append(checked, name)
		for _, fault := range peerProofAlgorithmFaults(file, peerProofImportsScoped[name]) {
			t.Errorf("%s handles the peer-verification hook and names an algorithm: %s", name, fault)
		}
	}
	for _, need := range []string{"peerproof.go", "peerauth.go", "config.go", "quic.go", "conn.go", "recv.go"} {
		if !slices.Contains(checked, need) {
			t.Errorf("%s was not checked; checked %v", need, checked)
		}
	}
}
