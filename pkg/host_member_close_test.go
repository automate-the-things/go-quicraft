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
	"crypto/x509"
	"encoding/pem"
	"errors"
	"strings"
	"testing"
)

// validTestIdentity is an identity of the right form that no host presents.
var validTestIdentity = "spki:" + strings.Repeat("ab", 32)

// TestHostCloseMemberConnections_ClosedHost: a closed host refuses the call.
func TestHostCloseMemberConnections_ClosedHost(t *testing.T) {
	cfg := sanHostConfig(t, "127.0.0.1:5000")
	h, err := NewHost(cfg, WithMemoryLogDB(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost failed: %v", err)
	}
	identity := h.NodeIdentity()
	h.Close()
	if n, err := h.CloseMemberConnections(identity); !errors.Is(err, ErrClosed) || n != 0 {
		t.Fatalf("CloseMemberConnections on a closed host = (%d, %v), want (0, ErrClosed)", n, err)
	}
}

// TestHostCloseMemberConnections_InvalidIdentity: only "spki:" and 64 hex
// digits is accepted; upper-case hex is lowered and accepted.
func TestHostCloseMemberConnections_InvalidIdentity(t *testing.T) {
	cfg := sanHostConfig(t, "127.0.0.1:5000")
	h, err := NewHost(cfg, WithMemoryLogDB(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost failed: %v", err)
	}
	defer h.Close()
	digits := strings.Repeat("ab", 32)
	for _, tc := range []struct {
		name     string
		identity string
		valid    bool
	}{
		{name: "empty", identity: ""},
		{name: "no prefix", identity: digits},
		{name: "other prefix", identity: "sha256:" + digits},
		{name: "short", identity: "spki:" + digits[:63]},
		{name: "long", identity: "spki:" + digits + "a"},
		{name: "non-hex", identity: "spki:" + digits[:63] + "g"},
		{name: "lower case", identity: "spki:" + digits, valid: true},
		{name: "upper case", identity: "spki:" + strings.ToUpper(digits), valid: true},
		{name: "own identity in upper case", identity: "spki:" + strings.ToUpper(strings.TrimPrefix(h.NodeIdentity(), "spki:")), valid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, err := h.CloseMemberConnections(tc.identity)
			if tc.valid {
				if err != nil || n != 0 {
					t.Fatalf("CloseMemberConnections(%q) = (%d, %v), want (0, nil)", tc.identity, n, err)
				}
				return
			}
			if !errors.Is(err, ErrInvalidNodeIdentity) || n != 0 {
				t.Fatalf("CloseMemberConnections(%q) = (%d, %v), want (0, ErrInvalidNodeIdentity)", tc.identity, n, err)
			}
		})
	}
	if got, ok := normalizeNodeIdentity("spki:" + strings.ToUpper(digits)); !ok || got != "spki:"+digits {
		t.Fatalf("normalizeNodeIdentity(upper case) = (%q, %v), want (%q, true)", got, ok, "spki:"+digits)
	}
}

// TestHostCloseMemberConnections_NoTransport: a host without a transport
// holds no connection, so a valid identity closes nothing.
func TestHostCloseMemberConnections_NoTransport(t *testing.T) {
	h := newTestHost(t)
	if n, err := h.CloseMemberConnections(validTestIdentity); err != nil || n != 0 {
		t.Fatalf("CloseMemberConnections without a transport = (%d, %v), want (0, nil)", n, err)
	}
	if _, err := h.CloseMemberConnections("spki:"); !errors.Is(err, ErrInvalidNodeIdentity) {
		t.Fatalf("CloseMemberConnections(invalid) without a transport = %v, want ErrInvalidNodeIdentity", err)
	}
}

// TestNodeIdentityFromCertificate_MatchesHostNodeIdentity: the exported
// function on a host's leaf equals Host.NodeIdentity.
func TestNodeIdentityFromCertificate_MatchesHostNodeIdentity(t *testing.T) {
	cfg := sanHostConfig(t, "127.0.0.1:5000")
	h, err := NewHost(cfg, WithMemoryLogDB(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost failed: %v", err)
	}
	defer h.Close()
	block, _ := pem.Decode(cfg.TransportConfig.MTLSConfig.Cert)
	if block == nil {
		t.Fatal("the host's certificate is not PEM")
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parse the host's leaf: %v", err)
	}
	want := h.NodeIdentity()
	if want == "" {
		t.Fatal("the host reports no node identity")
	}
	if got := NodeIdentityFromCertificate(leaf); got != want {
		t.Fatalf("NodeIdentityFromCertificate = %q, want Host.NodeIdentity %q", got, want)
	}
	if got := NodeIdentityFromCertificate(nil); got != "" {
		t.Fatalf("NodeIdentityFromCertificate(nil) = %q, want \"\"", got)
	}
}
