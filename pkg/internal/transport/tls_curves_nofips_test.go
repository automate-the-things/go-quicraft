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

//go:build !fips

package transport

import (
	"crypto/tls"
	"slices"
	"testing"
)

// otherBuildCurves is the list a `-tags fips` build offers, pinned literally
// in tls_curves_fips_test.go's assertHandshakeCurves.
var otherBuildCurves = []tls.CurveID{tls.SecP256r1MLKEM768, tls.CurveP256, tls.CurveP384}

// selfCurve is the group two standard nodes negotiate, and crossBuildCurve
// the one a standard node and a FIPS node agree on.
const (
	selfCurve       = tls.X25519MLKEM768
	crossBuildCurve = tls.SecP256r1MLKEM768
)

// assertHandshakeCurves pins what the standard build's list must hold, in any
// order, since crypto/tls ignores the order: X25519MLKEM768, the hybrid two
// standard nodes land on; SecP256r1MLKEM768, because it is the hybrid a FIPS build offers;
// P-256, because it is the classical group shared with a FIPS build
// and a cluster has to be convertible one node at a time.
func assertHandshakeCurves(t *testing.T, role string, curves []tls.CurveID) {
	t.Helper()

	if !slices.Contains(curves, tls.X25519MLKEM768) {
		t.Errorf("%s: curve list %v does not offer X25519MLKEM768, the post-quantum "+
			"hybrid of a standard build (RFC 10024).", role, curves)
	}

	for _, need := range []tls.CurveID{tls.SecP256r1MLKEM768, tls.CurveP256} {
		if !slices.Contains(curves, need) {
			t.Errorf("%s: curve list %v does not offer %v. It is shared with a FIPS "+
				"build; without the hybrid a mixed cluster falls back to classical "+
				"key exchange, and without P-256 the two builds share nothing with a "+
				"peer that offers no hybrid.", role, curves, need)
		}
	}
}

// sameCurveSet reports whether a and b hold the same groups in any order.
func sameCurveSet(a, b []tls.CurveID) bool {
	a, b = slices.Clone(a), slices.Clone(b)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}

// TestHandshakeCurvesExactSetNoFIPS pins the standard build's whole set of
// groups: one added or dropped changes what two nodes negotiate, which the
// presence checks above do not see. The order is not compared, because
// crypto/tls ignores it; TestHandshakeCurvesHybridsOfferedFirstNoFIPS checks
// the order on the wire.
func TestHandshakeCurvesExactSetNoFIPS(t *testing.T) {
	want := []tls.CurveID{
		tls.X25519MLKEM768,
		tls.SecP256r1MLKEM768,
		tls.X25519,
		tls.CurveP256,
		tls.CurveP384,
	}
	if got := handshakeCurves(); !sameCurveSet(got, want) {
		t.Fatalf("handshakeCurves() = %v, want exactly the groups %v", got, want)
	}
	pair, err := buildMTLSTLS(testMTLSConfig(t), nil)
	if err != nil {
		t.Fatalf("buildMTLSTLS: %v", err)
	}
	if got := pair.client.CurvePreferences; !sameCurveSet(got, want) {
		t.Fatalf("dialer CurvePreferences = %v, want exactly the groups %v", got, want)
	}
	if got := pair.server.CurvePreferences; !sameCurveSet(got, want) {
		t.Fatalf("listener CurvePreferences = %v, want exactly the groups %v", got, want)
	}
}

// TestHandshakeCurvesHybridsOfferedFirstNoFIPS reads the ClientHello a dialer
// sends: it offers exactly the groups of handshakeCurves, both hybrids before
// every classical group.
func TestHandshakeCurvesHybridsOfferedFirstNoFIPS(t *testing.T) {
	pair, err := buildMTLSTLS(testMTLSConfig(t), nil)
	if err != nil {
		t.Fatalf("buildMTLSTLS: %v", err)
	}
	hellos := make(chan []tls.CurveID, 1)
	server := pair.server.Clone()
	server.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		select {
		case hellos <- slices.Clone(hello.SupportedCurves):
		default:
		}
		return nil, nil
	}
	if _, _, err := handshake(t, server, pair.client); err != nil {
		t.Fatalf("handshake: %v", err)
	}
	var offered []tls.CurveID
	select {
	case offered = <-hellos:
	default:
		t.Fatal("the handshake completed and the server read no ClientHello")
	}
	if !sameCurveSet(offered, handshakeCurves()) {
		t.Fatalf("the ClientHello offers %v, want exactly the groups %v", offered, handshakeCurves())
	}
	hybrids := []tls.CurveID{tls.X25519MLKEM768, tls.SecP256r1MLKEM768}
	if !sameCurveSet(offered[:len(hybrids)], hybrids) {
		t.Errorf("the ClientHello offers %v, want the hybrids %v before every classical group", offered, hybrids)
	}
}
