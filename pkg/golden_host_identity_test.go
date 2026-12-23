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
	"bytes"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/golden"
)

var goldenHostIdentity = hostIdentity{deploymentID: 0x0102030405060708, raftAddress: "10.0.0.1:63001"}

// TestGoldenHostIdentity pins the NodeHostDir/host.identity record every
// release since v1.0.0-rc.2 writes, which NewHost reads on each start and
// refuses to start past when it does not parse. Encoding the fixed input
// reproduces the fixture, the production reader decodes the fixture to the
// input, and checkHostIdentity, the startup check, accepts a directory that
// holds the fixture and leaves it as it was.
func TestGoldenHostIdentity(t *testing.T) {
	enc, err := marshalHostIdentity(goldenHostIdentity)
	if err != nil {
		t.Fatalf("marshalHostIdentity: %v", err)
	}
	golden.Check(t, "host-identity.bin", enc)

	raw := golden.Load(t, "host-identity.bin")
	got, err := parseHostIdentity(raw)
	if err != nil {
		t.Fatalf("parseHostIdentity: %v", err)
	}
	if got != goldenHostIdentity {
		t.Fatalf("decoded identity = %+v, want %+v", got, goldenHostIdentity)
	}

	dir := t.TempDir()
	path := filepath.Join(dir, hostIdentityFileName)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := checkHostIdentity(logger, dir, goldenHostIdentity); err != nil {
		t.Fatalf("checkHostIdentity refused the pinned identity record: %v", err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if !bytes.Equal(after, raw) {
		t.Fatalf("checkHostIdentity rewrote the identity record:\n got  %x\n want %x", after, raw)
	}
}
