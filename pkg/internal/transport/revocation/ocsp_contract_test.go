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

package revocation

import (
	"bytes"
	"context"
	"crypto/x509/pkix"
	"encoding/asn1"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/crypto/ocsp"
)

// countingTransport counts the requests a checker sends and the response
// body bytes it reads.
type countingTransport struct {
	requests  atomic.Int64
	bodyBytes atomic.Int64
}

func (ct *countingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ct.requests.Add(1)
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	resp.Body = &countingBody{ReadCloser: resp.Body, read: &ct.bodyBytes}
	return resp, nil
}

type countingBody struct {
	io.ReadCloser
	read *atomic.Int64
}

func (b *countingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.read.Add(int64(n))
	return n, err
}

// TestQueryOCSPOversizedBody verifies that the checker stops reading a
// response body at 1 MiB and reports the status as unavailable.
func TestQueryOCSPOversizedBody(t *testing.T) {
	const limit = 1 << 20
	ca := newTestCA(t)
	leaf := ca.issueLeaf(t, 1700)

	// The body is finite, so a checker without the limit reads all of it and
	// fails on the count below instead of on the request timeout.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/ocsp-response")
		chunk := make([]byte, 64<<10)
		for sent := 0; sent < 4*limit; sent += len(chunk) {
			if _, err := w.Write(chunk); err != nil {
				return
			}
		}
	}))
	defer server.Close()

	checker := NewChecker(Config{
		Mode:               ModeOCSP,
		OCSPResponderURL:   server.URL,
		OCSPTimeoutSeconds: 30,
	}, ca.cert)
	defer checker.Stop()
	transport := &countingTransport{}
	checker.httpClient.Transport = transport

	revoked, err := checker.IsRevoked(leaf)
	if revoked {
		t.Fatal("an oversized response must not yield a revoked verdict")
	}
	if !errors.Is(err, ErrOCSPUnavailable) {
		t.Fatalf("IsRevoked error = %v, want ErrOCSPUnavailable", err)
	}
	if got := transport.bodyBytes.Load(); got != limit {
		t.Fatalf("read %d response body bytes, want %d", got, limit)
	}
}

// TestStopCancelsInflightOCSP verifies that Stop cancels a request the
// responder has received but not answered, long before the request timeout.
func TestStopCancelsInflightOCSP(t *testing.T) {
	ca := newTestCA(t)
	leaf := ca.issueLeaf(t, 1701)

	received := make(chan struct{}, 1)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		received <- struct{}{}
		<-release
	}))
	defer server.Close()
	defer close(release) // runs before server.Close, which waits for the handler

	checker := NewChecker(Config{
		Mode:               ModeOCSP,
		OCSPResponderURL:   server.URL,
		OCSPTimeoutSeconds: 30,
	}, ca.cert)
	defer checker.Stop()

	type result struct {
		revoked bool
		err     error
	}
	done := make(chan result, 1)
	go func() {
		revoked, err := checker.IsRevoked(leaf)
		done <- result{revoked, err}
	}()

	select {
	case <-received:
	case res := <-done:
		t.Fatalf("IsRevoked returned before the responder had the request: %+v", res)
	case <-time.After(10 * time.Second):
		t.Fatal("the responder never received the request")
	}
	checker.Stop()

	select {
	case res := <-done:
		if res.revoked {
			t.Fatal("a cancelled request must not yield a revoked verdict")
		}
		var unavailable *OCSPUnavailableError
		if !errors.As(res.err, &unavailable) {
			t.Fatalf("IsRevoked error = %v (%T), want *OCSPUnavailableError", res.err, res.err)
		}
		if !errors.Is(res.err, context.Canceled) {
			t.Fatalf("IsRevoked error = %v, want it to wrap context.Canceled", res.err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Stop did not cancel the in-flight request")
	}
}

// TestOCSPCacheExpiryRequeries verifies that an expired cache entry, good or
// negative, is not served: the responder is asked again and its verdict wins.
func TestOCSPCacheExpiryRequeries(t *testing.T) {
	for _, tc := range []struct {
		name  string
		entry ocspCacheEntry
	}{
		{"good", ocspCacheEntry{}},
		{"negative", ocspCacheEntry{unavailable: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ca := newTestCA(t)
			leaf := ca.issueLeaf(t, 1702)
			server := newMockOCSPServer(t, ca, map[string]bool{leaf.SerialNumber.Text(16): true})
			defer server.Close()

			checker := NewChecker(Config{
				Mode:               ModeOCSP,
				OCSPResponderURL:   server.URL,
				OCSPCacheSeconds:   300,
				OCSPTimeoutSeconds: 30,
			}, ca.cert)
			defer checker.Stop()
			transport := &countingTransport{}
			checker.httpClient.Transport = transport

			entry := tc.entry
			entry.expiresAt = time.Now().Add(-time.Second)
			checker.ocspMu.Lock()
			checker.ocspCache[ocspKey(checker, leaf)] = &entry
			checker.ocspMu.Unlock()

			revoked, err := checker.IsRevoked(leaf)
			if err != nil {
				t.Fatalf("IsRevoked error: %v", err)
			}
			if !revoked {
				t.Fatal("IsRevoked = false, want the responder's revoked verdict")
			}
			if got := transport.requests.Load(); got != 1 {
				t.Fatalf("sent %d requests, want 1", got)
			}
		})
	}
}

// TestOCSPRequestIssuerKeyHash pins the CertID of the request the checker
// sends: issuerKeyHash covers the contents of the issuer's subjectPublicKey
// BIT STRING without its tag, length and unused-bits octet (RFC 6960 section
// 4.1.1).
func TestOCSPRequestIssuerKeyHash(t *testing.T) {
	skipOCSPUnderFIPS(t, true)
	ca := newTestCA(t)
	leaf := ca.issueLeaf(t, 1703)

	bodies := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read OCSP request: %v", err)
		}
		select {
		case bodies <- body:
		default:
		}
		http.Error(w, "no answer", http.StatusServiceUnavailable)
	}))
	defer server.Close()

	checker := NewChecker(Config{
		Mode:               ModeOCSP,
		OCSPResponderURL:   server.URL,
		OCSPTimeoutSeconds: 30,
	}, ca.cert)
	defer checker.Stop()
	if _, err := checker.IsRevoked(leaf); !errors.Is(err, ErrOCSPUnavailable) {
		t.Fatalf("IsRevoked error = %v, want ErrOCSPUnavailable", err)
	}

	var body []byte
	select {
	case body = <-bodies:
	default:
		t.Fatal("the responder never received a request")
	}
	req, err := ocsp.ParseRequest(body)
	if err != nil {
		t.Fatalf("parse OCSP request: %v", err)
	}

	var spki struct {
		Algorithm        pkix.AlgorithmIdentifier
		SubjectPublicKey asn1.BitString
	}
	if rest, err := asn1.Unmarshal(ca.cert.RawSubjectPublicKeyInfo, &spki); err != nil || len(rest) != 0 {
		t.Fatalf("parse SubjectPublicKeyInfo: %v (%d trailing bytes)", err, len(rest))
	}
	h := req.HashAlgorithm.New()
	h.Write(spki.SubjectPublicKey.Bytes)
	if want := h.Sum(nil); !bytes.Equal(req.IssuerKeyHash, want) {
		t.Fatalf("IssuerKeyHash = %x, want %x", req.IssuerKeyHash, want)
	}
}
