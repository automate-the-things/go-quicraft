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
	"crypto/sha256"
	"crypto/x509"
	"encoding/asn1"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/crypto/ocsp"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/supervise"
)

// Mode determines which revocation checking methods to use.
type Mode string

const (
	// ModeCRL checks only CRL files. Under enforcement a CRL error refuses
	// the certificate: no fresh CRL loaded (ErrCRLStale), or no loaded CRL
	// signed by the certificate's issuer (ErrNoCRLForIssuer).
	ModeCRL Mode = "crl"

	// ModeOCSP checks only OCSP responders. CRL files do not decide its
	// verdict, so a CRL error never applies.
	ModeOCSP Mode = "ocsp"

	// ModeBoth consults both CRL and OCSP; a certificate reported revoked
	// by EITHER source is treated as revoked. (Requiring both sources to
	// agree would let a CRL-revoked certificate with a stale OCSP "good"
	// pass — the weakest possible composition.) Under enforcement a CRL
	// error or an OCSP error refuses the certificate.
	ModeBoth Mode = "both"

	// ModeAny passes if either CRL or OCSP confirms revocation (default).
	// Under enforcement a CRL error refuses the certificate, with or
	// without a responder: a good OCSP answer does not admit a certificate
	// over a CRL error.
	ModeAny Mode = "any"
)

// ValidModes lists the recognized revocation mode strings (plus the empty
// string, which selects the default). Configuration validation uses this
// to reject typos that would otherwise silently select the default mode.
var ValidModes = []Mode{ModeCRL, ModeOCSP, ModeBoth, ModeAny}

// IsValidMode reports whether m is a recognized revocation mode. The
// empty string is valid and selects the default (ModeAny).
func IsValidMode(m Mode) bool {
	if m == "" {
		return true
	}
	for _, v := range ValidModes {
		if m == v {
			return true
		}
	}
	return false
}

// Default configuration values.
const (
	defaultOCSPCacheSeconds   = 300
	defaultOCSPTimeoutSeconds = 5
	defaultCheckInterval      = 60 * time.Second
	defaultMode               = ModeAny

	// maxOCSPResponseSize limits the OCSP response body to prevent
	// memory exhaustion from a malicious or misconfigured responder.
	maxOCSPResponseSize = 1 << 20 // 1 MB

	// ocspUnavailableTTL is the negative-cache TTL for "responder
	// unavailable" results. When an OCSP query fails (responder down,
	// timeout, network error), the failure is cached for this short window
	// so a flood of reconnect handshakes does not re-query a dead responder
	// on every connection, adding the full OCSP timeout to each handshake.
	// It is intentionally short so the responder is retried promptly once it
	// recovers, and far shorter than the positive-result cache TTL so a
	// genuine revocation that the responder reports after recovery is picked
	// up quickly. This cache only suppresses re-queries; it never turns an
	// unavailable result into "revoked" or "good".
	//
	// Soft-fail tradeoff: under AllowSoftFail, a cached unavailable
	// entry causes the peer to be accepted (status unknown). After the
	// responder recovers and would report a cert as revoked, that revocation
	// can go undetected for at most ocspUnavailableTTL (until the negative
	// entry expires and the next handshake re-queries). This bounded delay is
	// inherent to soft-fail: with no reachable responder there is by
	// definition no fresh verdict to act on. It is NOT a masking of a verdict
	// already known to this checker — a definitive cached "revoked" (or
	// "good") is never overwritten by a later unavailable result (see
	// checkOCSPRaw). Under enforcement the cached unavailable entry fails
	// closed regardless.
	ocspUnavailableTTL = 10 * time.Second

	// revocationClockSkew is the allowance applied when comparing CRL/OCSP
	// validity timestamps against the local clock, absorbing small clock
	// differences between this node and the CA/responder.
	revocationClockSkew = 5 * time.Minute

	// ocspNoNextUpdateMaxAge bounds acceptance of OCSP responses that omit
	// NextUpdate. RFC 6960 §2.4 defines an absent NextUpdate as "newer
	// revocation information is available all the time", which gives a
	// replayed response no expiry at all; clients must impose their own
	// bound, so responses older than this are treated as stale.
	ocspNoNextUpdateMaxAge = 24 * time.Hour

	// maxOCSPCacheEntries bounds ocspCache. Each handshake with a distinct
	// peer serial inserts one entry, and a churning (or hostile) peer set
	// would otherwise grow the map without limit. When full, expired
	// entries are pruned first, then the entry closest to expiry.
	maxOCSPCacheEntries = 4096
)

// Config holds revocation checking configuration.
type Config struct {
	// CRLPaths are file paths to PEM-encoded CRL files. Watched for
	// content changes on each CheckInterval tick.
	CRLPaths []string

	// OCSPResponderURL is the URL of an OCSP responder. When empty,
	// OCSP checking is disabled.
	OCSPResponderURL string

	// OCSPCacheSeconds controls how long to cache OCSP responses.
	// Default: 300 (5 minutes).
	OCSPCacheSeconds int

	// OCSPTimeoutSeconds is the timeout for OCSP HTTP requests.
	// Default: 5.
	OCSPTimeoutSeconds int

	// CheckInterval controls how often CRL files are reloaded from disk.
	// Default: 60s.
	CheckInterval time.Duration

	// Mode determines the revocation checking strategy. Default: "any".
	Mode Mode

	// AllowSoftFail, when true, admits a peer whose revocation status cannot
	// be determined (OCSP responder unreachable, CRL stale or unreadable, no
	// revocation source configured at all). A definitive "revoked" verdict
	// still rejects regardless of this flag.
	//
	// THE ZERO VALUE ENFORCES. Fail-closed is intrinsic to this package: a
	// Config nobody configured rejects unknown status, and soft-fail has to
	// be asked for. Every construction path — Host, an embedding of the
	// transport, a tool, a test — therefore inherits the safe posture, rather
	// than the posture depending on one caller remembering to set a field.
	//
	// The name and sense match config.RevocationConfig.AllowSoftFail, which
	// is the operator-facing knob, so the two layers cannot drift apart
	// through a mistaken negation.
	AllowSoftFail bool

	// OnCertRevoked is called when a certificate is found to be revoked
	// during a TLS handshake. The serial number is passed as a lowercase
	// hex string. May be nil.
	OnCertRevoked func(serial string)

	// ReadCRLFile reads one of CRLPaths. Nil means os.ReadFile. It lets
	// an embedding supply the bytes from elsewhere, and a test hold a
	// read in progress on any platform.
	ReadCRLFile func(path string) ([]byte, error)
}

// enforcing reports whether a revocation status that cannot be determined
// must reject the peer. It is the inverse of AllowSoftFail, named for the
// policy the call sites apply so none of them has to spell the negation.
func (c *Config) enforcing() bool {
	return !c.AllowSoftFail
}

// Validate reports whether the selected Mode has the sources it requires.
// Call SetDefaults first. Without this check a mode can be silently
// unsatisfiable: ModeBoth/ModeOCSP with no responder URL fails every
// handshake under enforcement, and ModeCRL/ModeBoth with no CRL file
// can never observe a file-published revocation.
func (c *Config) Validate() error {
	if !IsValidMode(c.Mode) {
		return ErrInvalidRevocationMode
	}
	switch c.Mode {
	case ModeOCSP, ModeBoth:
		if c.OCSPResponderURL == "" {
			return ErrNoOCSPResponderURL
		}
	}
	switch c.Mode {
	case ModeCRL, ModeBoth:
		if len(c.CRLPaths) == 0 {
			return ErrNoCRLSources
		}
	}
	// ModeAny (and the empty string that selects it) names no specific source,
	// so it is the one mode the per-mode checks above cannot catch: with
	// nothing configured it consults nothing and reports every certificate as
	// not revoked. Reject that only when enforcing — soft-fail is the
	// documented opt-out for "revocation status may be unknown", which
	// includes having no source at all.
	if (c.Mode == ModeAny || c.Mode == "") && c.enforcing() &&
		len(c.CRLPaths) == 0 && c.OCSPResponderURL == "" {
		return ErrNoRevocationSources
	}
	return nil
}

// SetDefaults applies default values to zero-valued fields.
func (c *Config) SetDefaults() {
	if c.OCSPCacheSeconds == 0 {
		c.OCSPCacheSeconds = defaultOCSPCacheSeconds
	}
	if c.OCSPTimeoutSeconds == 0 {
		c.OCSPTimeoutSeconds = defaultOCSPTimeoutSeconds
	}
	if c.CheckInterval == 0 {
		c.CheckInterval = defaultCheckInterval
	}
	if c.Mode == "" {
		c.Mode = defaultMode
	}
}

// ocspCacheEntry holds a cached OCSP result with expiry. It represents either
// a definitive status (revoked true/false) or, when unavailable is true, a
// short-lived negative cache of a responder failure so repeated handshakes do
// not re-query a down responder. The two cases use different TTLs: definitive
// results use OCSPCacheSeconds; unavailable results use the much shorter
// ocspUnavailableTTL.
type ocspCacheEntry struct {
	revoked     bool
	unavailable bool
	expiresAt   time.Time
}

// issuerSets is one publication of the Checker's issuer sets. trusted holds
// every candidate issuing CA parsed from the configured CA bundle: a
// deployment with a root plus one or more issuing intermediates presents
// leaves signed by an intermediate, so the issuer is selected per leaf and per
// CRL at check time. retained holds the issuers a CA reload dropped from
// trusted while an established session may still present a leaf they signed.
// They back the revocation verdicts of those sessions only
// (IsRevokedEstablished and CRL signature checks) and never a new handshake:
// the handshake path resolves against the bundle of the TLS config that
// verified its chain (IsRevokedUnder). PruneRetainedIssuers drops a retained
// entry once no live leaf needs it. A value is never modified once stored.
type issuerSets struct {
	trusted  []*x509.Certificate
	retained []*x509.Certificate
}

// Checker performs certificate revocation checking using CRL files and/or
// OCSP responders. CRL files are periodically reloaded from disk using
// content-hash change detection for hot-reload support. OCSP responses
// are cached with configurable TTL to avoid per-handshake HTTP calls.
//
// Checker is safe for concurrent use by multiple goroutines. The TLS
// handshake path (IsRevokedUnder) gets its issuers from the caller and takes
// only read locks on the CRL state and the OCSP cache, to minimize contention
// with the background CRL reload goroutine. An OCSP cache miss takes the
// cache's write lock for the moment it stores the verdict.
type Checker struct {
	// mu protects revokedSet, adminRevoked, crlHashes, and crlCurrent.
	mu         sync.RWMutex
	revokedSet map[string]struct{} // scopedSerial(issuer, serial) -> revoked
	// adminRevoked holds the serials AddRevokedSerial revoked. It is kept
	// apart from revokedSet, which every CRL reload replaces wholesale:
	// sharing it silently undid each runtime revocation at the next reload.
	adminRevoked map[string]struct{}
	crlHashes    map[string][32]byte // path -> SHA-256 content hash
	// crlCurrent is true while revokedSet reflects a fully-successful
	// load of every configured CRL file. It is false before the first
	// successful load and after any failed reload (unreadable or
	// unparseable file). While false, the previous set keeps serving
	// revocations (a stale "revoked" is still trustworthy) but a
	// not-found result cannot be trusted as "not revoked"; under
	// enforcement that surfaces as ErrCRLStale.
	crlCurrent bool
	// crlSigners holds the issuers that signed the CRLs of the last
	// successful reload. A configured CRL file outlives the CA reload that
	// dropped its signer, so PruneRetainedIssuers keeps a retained issuer
	// while it is here: pruning it would leave the next ReloadCRLs unable to
	// verify a still-configured CRL and mark the whole set stale.
	crlSigners []*x509.Certificate
	// pendingMu guards pendingSigners. The early signature check holds it
	// from its issuer snapshot to its record, and PruneRetainedIssuers from
	// its read of pendingSigners to its store, so a sweep either completes
	// before the snapshot or sees the record. Lock order: issuerMu before
	// pendingMu before mu.
	pendingMu sync.Mutex
	// pendingSigners holds the issuers the early signature check of the
	// reload in progress verified a CRL against. PruneRetainedIssuers keeps
	// a retained issuer while it is here, so the sweep never prunes a
	// signer between the early check and the final one under issuerMu.
	// ReloadCRLs clears it when it returns.
	pendingSigners []*x509.Certificate

	// ocspMu protects ocspCache.
	ocspMu    sync.RWMutex
	ocspCache map[string]*ocspCacheEntry // scopedSerial(issuer, serial) -> result

	// issuers holds the trusted and retained issuer sets as one value
	// (see issuerSets). Writers build a new value and store it once, and
	// readers take one snapshot per lookup, so no reader sees one set of a
	// publication with the other set of another.
	issuers atomic.Pointer[issuerSets]
	// issuerMu serializes the writers of issuers, which read the current
	// sets to compute the next ones, and ReloadCRLs, so a CRL signer cannot
	// be pruned between its verification and its record in crlSigners.
	// ReloadCRLs takes it only once every CRL file is read, so a read in
	// progress never holds up an issuer update. Readers load issuers
	// lock-free. Lock order: reloadMu before issuerMu before mu.
	issuerMu sync.Mutex
	// reloadMu serializes whole reloads, file reads included, so a reload
	// never commits over a later one. Only ReloadCRLs takes it.
	reloadMu sync.Mutex
	// crlSignatureChecked, when set by a test before the reload it observes
	// begins, runs after the early check of each CRL of a file. It is per
	// checker, so a periodic reload of another checker never runs it, and
	// nil in production.
	crlSignatureChecked func()
	cfg                 Config
	httpClient          *http.Client
	started             atomic.Bool
	stopped             atomic.Bool
	stopC               chan struct{}
	shutdownCtx         context.Context
	shutdownCancel      context.CancelFunc
}

// NewChecker creates a new revocation checker. The issuers are the CA
// certificates (the full trust bundle, root and intermediates) used to
// verify OCSP responses and CRL signatures; the one that actually issued a
// given leaf or CRL is selected at check time. Nil entries are ignored.
//
// The issuer list may be empty only for purely programmatic use
// (AddRevokedSerial with no CRL files and no OCSP responder): loading a CRL
// file requires an issuer to verify the CRL signature, and reloads fail
// closed (stale set) without one.
func NewChecker(cfg Config, issuers ...*x509.Certificate) *Checker {
	cfg.SetDefaults()
	ctx, cancel := context.WithCancel(context.Background())
	c := &Checker{
		revokedSet:   make(map[string]struct{}),
		adminRevoked: make(map[string]struct{}),
		crlHashes:    make(map[string][32]byte),
		ocspCache:    make(map[string]*ocspCacheEntry),
		cfg:          cfg,
		httpClient: &http.Client{
			Timeout: time.Duration(cfg.OCSPTimeoutSeconds) * time.Second,
		},
		stopC:          make(chan struct{}),
		shutdownCtx:    ctx,
		shutdownCancel: cancel,
	}
	c.SetIssuers(issuers...)
	return c
}

// setIssuersPublishHook, when set by a test, runs right after every
// publication of the issuer sets (see publishIssuers), while the
// publisher still holds issuerMu: a lookup it makes sees each state a
// concurrent lookup could see. It is nil in production.
var setIssuersPublishHook func()

// publishIssuers makes next the checker's issuer sets. Callers hold
// issuerMu and publish each update with exactly one call: the trusted and
// retained sets change together, so a concurrent lookup never sees an
// issuer missing from both while it moves from one to the other.
func (c *Checker) publishIssuers(next *issuerSets) {
	c.issuers.Store(next)
	if setIssuersPublishHook != nil {
		setIssuersPublishHook()
	}
}

// SetIssuers replaces the candidate issuing CAs the checker selects from
// when it builds OCSP requests and verifies CRL signatures. The transport
// calls it when the CA bundle is reloaded, so a CRL or OCSP responder of a
// newly trusted CA verifies. Nil entries are ignored. Revocation state
// already loaded is kept: the next CRL reload re-verifies every file.
//
// An issuer the new set drops moves to the retained set rather than being
// forgotten: sessions established under it are still live, and their
// revocation status must stay checkable against the CA that issued them.
// A retained issuer never resolves a new handshake (see IsRevokedUnder); it is
// released by PruneRetainedIssuers once no live leaf needs it.
func (c *Checker) SetIssuers(issuers ...*x509.Certificate) {
	kept := make([]*x509.Certificate, 0, len(issuers))
	for _, issuer := range issuers {
		if issuer != nil {
			kept = append(kept, issuer)
		}
	}

	c.issuerMu.Lock()
	defer c.issuerMu.Unlock()
	cur := c.issuerSnapshot()
	var retained []*x509.Certificate
	for _, prev := range [][]*x509.Certificate{cur.trusted, cur.retained} {
		for _, issuer := range prev {
			if !containsCert(kept, issuer) && !containsCert(retained, issuer) {
				retained = append(retained, issuer)
			}
		}
	}
	c.publishIssuers(&issuerSets{trusted: kept, retained: retained})
}

// PruneRetainedIssuers releases every retained issuer that IsRevokedEstablished
// would not select for any certificate in live. The transport passes the leaves of all its established
// connections after each revocation sweep, so an issuer a CA reload dropped
// is held exactly as long as a session that needs it, or as long as a
// configured CRL file it signed: such a source retires together with its
// issuer once a successful ReloadCRLs no longer finds a CRL it signed.
func (c *Checker) PruneRetainedIssuers(live []*x509.Certificate) {
	c.issuerMu.Lock()
	defer c.issuerMu.Unlock()
	cur := c.issuerSnapshot()
	if len(cur.retained) == 0 {
		return
	}
	var needed []*x509.Certificate
	for _, leaf := range live {
		if leaf == nil {
			continue
		}
		if issuer, _, fromRetained := establishedIssuer(leaf, cur.trusted, cur.retained); fromRetained && !containsCert(needed, issuer) {
			needed = append(needed, issuer)
		}
	}
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	c.mu.RLock()
	signers := slices.Concat(c.crlSigners, c.pendingSigners)
	c.mu.RUnlock()
	for _, signer := range signers {
		if containsCert(cur.retained, signer) && !containsCert(needed, signer) {
			needed = append(needed, signer)
		}
	}
	c.publishIssuers(&issuerSets{trusted: cur.trusted, retained: needed})
}

// containsCert reports whether set holds a certificate equal to cert.
func containsCert(set []*x509.Certificate, cert *x509.Certificate) bool {
	return slices.ContainsFunc(set, cert.Equal)
}

// issuerSnapshot returns the current issuer sets as one value. A lookup that
// needs both sets reads them from one snapshot. It never returns nil.
func (c *Checker) issuerSnapshot() *issuerSets {
	if p := c.issuers.Load(); p != nil {
		return p
	}
	return &issuerSets{}
}

// empty reports whether the snapshot holds no issuer at all.
func (s *issuerSets) empty() bool {
	return len(s.trusted) == 0 && len(s.retained) == 0
}

func (c *Checker) issuerSet() []*x509.Certificate {
	return c.issuerSnapshot().trusted
}

// retainedSet returns the current retained-issuer snapshot (see retained).
func (c *Checker) retainedSet() []*x509.Certificate {
	return c.issuerSnapshot().retained
}

// anyIssuerScope keys revocation records that carry no issuer: the
// programmatic AddRevokedSerial admin path. Lookups consult the leaf's own
// issuer scope AND this one, so a hand-revoked serial stays revoked whichever
// configured CA issued the certificate. Over-revoking fails closed; binding
// the admin path to a single issuer it cannot name would fail open.
const anyIssuerScope = "*"

// issuerScope returns a stable identifier for an issuing CA: the SHA-256 of
// the exact DER bytes of its subject name (length-prefixed) followed by its
// RawSubjectPublicKeyInfo, the same name bytes hasSubject matches a leaf or
// a CRL to the CA by. X.509 serial numbers
// are unique only per ISSUER, so a bundle holding several intermediates can
// legitimately contain two certificates with the same serial; keying
// revocation records or cached OCSP verdicts on the serial alone lets one
// intermediate's verdict decide the other's leaf. SubjectKeyId is not used as
// the identity: it is an optional extension chosen by whoever issued the CA.
func issuerScope(issuer *x509.Certificate) string {
	h := sha256.New()
	name := issuer.RawSubject
	var n [binary.MaxVarintLen64]byte
	h.Write(n[:binary.PutUvarint(n[:], uint64(len(name)))])
	h.Write(name)
	h.Write(issuer.RawSubjectPublicKeyInfo)
	return string(h.Sum(nil))
}

// scopedSerial builds the (issuer scope, hex serial) key used by revokedSet
// and ocspCache.
func scopedSerial(scope, serial string) string {
	return scope + "|" + serial
}

// scopeFor returns the issuer scope to look leaf up under, falling back to
// anyIssuerScope when no configured CA verifies it — nothing issuer-specific
// can match such a leaf, so only issuer-agnostic records apply.
func (c *Checker) scopeFor(leaf *x509.Certificate) string {
	if issuer := c.issuerFor(leaf); issuer != nil {
		return issuerScope(issuer)
	}
	return anyIssuerScope
}

// issuerFor selects the configured CA that issued leaf: the candidate whose
// subject is the leaf's issuer name and whose key verifies the leaf's
// signature, falling back to an AuthorityKeyId match when the signature check
// is inconclusive (e.g. an unsupported algorithm).
// Returns nil when no candidate qualifies; callers fail closed.
func (c *Checker) issuerFor(leaf *x509.Certificate) *x509.Certificate {
	return matchIssuer(leaf, c.issuerSet())
}

// matchIssuer returns the candidate in set that signed leaf, falling back to
// an AuthorityKeyId match, or nil when none did.
func matchIssuer(leaf *x509.Certificate, set []*x509.Certificate) *x509.Certificate {
	issuer, _ := resolveIssuer(leaf, set)
	return issuer
}

// resolveIssuer selects leaf's issuer from set like matchIssuer and reports
// whether the selected candidate's signature verifies leaf. A candidate
// chosen only because its SubjectKeyId equals the leaf's AuthorityKeyId is
// returned with verified false.
func resolveIssuer(leaf *x509.Certificate, set []*x509.Certificate) (*x509.Certificate, bool) {
	for _, candidate := range set {
		if hasSubject(leaf.RawIssuer, candidate) && leaf.CheckSignatureFrom(candidate) == nil {
			return candidate, true
		}
	}
	if len(leaf.AuthorityKeyId) > 0 {
		for _, candidate := range set {
			if bytes.Equal(candidate.SubjectKeyId, leaf.AuthorityKeyId) {
				return candidate, false
			}
		}
	}
	return nil, false
}

// crlIssuer selects, from one snapshot of the issuer sets, the configured CA
// that signed crl: the candidate whose subject is the CRL's issuer name and
// whose key verifies it, or nil when none qualifies.
func (s *issuerSets) crlIssuer(crl *x509.RevocationList) *x509.Certificate {
	for _, set := range [][]*x509.Certificate{s.trusted, s.retained} {
		for _, candidate := range set {
			if hasSubject(crl.RawIssuer, candidate) && crl.CheckSignatureFrom(candidate) == nil {
				return candidate
			}
		}
	}
	return nil
}

// hasSubject reports whether candidate's subject is the issuer name rawIssuer.
// A signature check alone cannot tell apart two CAs that share a key, and
// issuerScope keys revocation state by subject and key together, so the
// issuer of a leaf or a CRL is chosen by both: a bundle that lists a
// same-key CA first must neither strip a leaf of its own issuer's CRL nor
// lend that CRL to the other CA.
//
// Names are compared by their exact DER bytes, as Go's certificate chain
// building compares RawIssuer with RawSubject: a CRL or leaf whose issuer
// name encodes the CA's subject any other way names no configured CA. A CA
// reissued with a differently encoded subject needs a CRL signed under the
// new encoding.
func hasSubject(rawIssuer []byte, candidate *x509.Certificate) bool {
	return bytes.Equal(rawIssuer, candidate.RawSubject)
}

// Extensions the CRL loader handles. A critical CRL or entry extension not
// listed here is refused (see unhandledCriticalExtension).
var (
	// oidAuthorityKeyID and oidCRLNumber are the CRL extensions
	// x509.ParseRevocationList decodes.
	oidAuthorityKeyID = asn1.ObjectIdentifier{2, 5, 29, 35}
	oidCRLNumber      = asn1.ObjectIdentifier{2, 5, 29, 20}
	// oidReasonCode and oidInvalidityDate are informational entry
	// extensions: every listed serial is revoked whatever its reason or
	// invalidity date.
	oidReasonCode     = asn1.ObjectIdentifier{2, 5, 29, 21}
	oidInvalidityDate = asn1.ObjectIdentifier{2, 5, 29, 24}

	// Extensions that narrow a CRL's scope; refused whatever their
	// critical bit (see scopeExtension).
	oidDeltaCRLIndicator        = asn1.ObjectIdentifier{2, 5, 29, 27}
	oidIssuingDistributionPoint = asn1.ObjectIdentifier{2, 5, 29, 28}
	oidCertificateIssuer        = asn1.ObjectIdentifier{2, 5, 29, 29}
)

// unhandledCriticalExtension returns the dotted OID of the first critical
// extension of crl, or of one of its entries, that the checker does not
// handle, or "" when there is none. Such an extension narrows or redirects
// what the CRL covers (an Issuing Distribution Point partitions it, a
// Certificate Issuer entry makes it indirect, a Delta CRL Indicator makes it
// partial), and a CRL whose scope the checker cannot honour must not be
// taken as complete for its issuer (RFC 5280 section 5.2 and 5.3).
func unhandledCriticalExtension(crl *x509.RevocationList) string {
	for _, ext := range crl.Extensions {
		if ext.Critical && !ext.Id.Equal(oidAuthorityKeyID) && !ext.Id.Equal(oidCRLNumber) {
			return ext.Id.String()
		}
	}
	for _, entry := range crl.RevokedCertificateEntries {
		for _, ext := range entry.Extensions {
			if ext.Critical && !ext.Id.Equal(oidReasonCode) && !ext.Id.Equal(oidInvalidityDate) {
				return ext.Id.String()
			}
		}
	}
	return ""
}

// scopeExtension returns the dotted OID of the first extension of crl, or
// of one of its entries, that narrows the CRL below every certificate of
// its issuer, or "" when there is none: a Delta CRL Indicator (the CRL
// lists only changes since a base), an Issuing Distribution Point (the CRL
// covers one partition, or one class or reason), or a Certificate Issuer
// entry extension (the CRL is indirect). These are refused whatever their
// critical bit (RFC 5280 section 5.2.4, 5.2.5 and 5.3.3 require it set, so
// a clear bit is a malformed CRL, not a complete one); an absent serial's
// status under such a CRL is unknown. Other non-critical extensions are
// ignored.
func scopeExtension(crl *x509.RevocationList) string {
	for _, ext := range crl.Extensions {
		if ext.Id.Equal(oidDeltaCRLIndicator) || ext.Id.Equal(oidIssuingDistributionPoint) {
			return ext.Id.String()
		}
	}
	for _, entry := range crl.RevokedCertificateEntries {
		for _, ext := range entry.Extensions {
			if ext.Id.Equal(oidCertificateIssuer) {
				return ext.Id.String()
			}
		}
	}
	return ""
}

// Start performs the initial CRL load and begins the periodic CRL reload
// goroutine. Idempotent: only the first call has any effect; subsequent
// calls return without starting a second reload goroutine. Start returns
// only once the first load has, and no start timeout applies: a read that
// does not return holds Start for as long as the reader (os.ReadFile, or
// Config.ReadCRLFile) does. Such a read holds no lock that an issuer update
// or Stop takes.
func (c *Checker) Start() {
	if !c.started.CompareAndSwap(false, true) {
		return
	}
	err := c.ReloadCRLs()
	// The reload loop is started before the diagnostic, which is contained:
	// a log handler that panicked or called runtime.Goexit here left the
	// loop unstarted, so the CRL was never loaded and a set loaded earlier
	// never went stale.
	go c.reloadLoop()
	if err != nil {
		supervise.LogContained(func() { slog.Warn("initial CRL reload failed", "error", err) })
	}
}

// Stop terminates the CRL reload goroutine and cancels any in-flight OCSP
// requests. Safe to call multiple times.
func (c *Checker) Stop() {
	if c.stopped.CompareAndSwap(false, true) {
		close(c.stopC)
		if c.shutdownCancel != nil {
			c.shutdownCancel()
		}
	}
}

// reloadLoop periodically reloads CRL files from disk. Exits when stopC
// is closed.
func (c *Checker) reloadLoop() {
	ticker := time.NewTicker(c.cfg.CheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.stopC:
			return
		case <-ticker.C:
			if err := c.ReloadCRLs(); err != nil {
				// Contained: the loop must outlive any log handler, or the
				// revocation set is never refreshed — nor marked stale —
				// again.
				supervise.LogContained(func() { slog.Warn("CRL reload failed", "error", err) })
			}
		}
	}
}

// ReloadCRLs reads all configured CRL files, parses them, verifies each
// CRL's signature against the issuing CA, checks freshness (NextUpdate),
// and rebuilds the revoked serial set. This method is exported to support
// manual refresh (e.g., from an admin API or signal handler).
//
// The reload is all-or-nothing: on ANY per-file failure (read, parse,
// signature, scope, or expiry) the previous revoked set and hashes are kept
// and the first error is returned. The entries of every CRL whose
// signature verified are added to the kept set (see keepSignedLocked), so
// a refused load never drops a revocation a CA signed. Replacing the full set with a partial one would
// silently un-revoke every certificate listed in the unreadable file — a
// transiently missing file, permission change, or NFS blip must never
// widen access. A failed reload also marks the set as stale (see
// crlCurrent), which enforcement surfaces as a handshake failure
// until a reload succeeds. Because the loop re-runs every CheckInterval,
// a CRL that passes its NextUpdate while loaded is detected within one
// interval and the set goes stale — a frozen CRL file cannot serve an
// ever-staler view of revocations indefinitely.
func (c *Checker) ReloadCRLs() error {
	if len(c.cfg.CRLPaths) == 0 {
		return nil
	}

	c.reloadMu.Lock()
	defer c.reloadMu.Unlock()
	defer func() {
		c.pendingMu.Lock()
		c.pendingSigners = nil
		c.pendingMu.Unlock()
	}()

	var firstErr error
	fail := func(err error) {
		if firstErr == nil {
			firstErr = err
		}
		// Under enforcement the set stops being current at the first
		// failure, not once every later file has been read: a later read
		// can take arbitrarily long.
		if c.cfg.enforcing() {
			c.markCRLStale()
		}
	}

	// Every file is read and parsed before issuerMu is taken: a read can
	// take arbitrarily long, and issuerMu holds up issuer updates.
	files, newHashes := c.readCRLFiles(fail)
	// The time that decides whether a CRL is current is taken once the
	// last read has returned: a CRL that expired during a read is expired.
	now := time.Now()

	c.issuerMu.Lock()
	defer c.issuerMu.Unlock()

	newSet := make(map[string]struct{})
	var reloaded []reloadedCRL
	var signers []*x509.Certificate
	// signed collects the entries of every CRL whose signature verified,
	// that is not post-dated, and whose entries are attributable to its
	// signer (see attributableRevocations), including CRLs refused for
	// expiry, for a narrowed scope or as malformed: each entry is a CA's
	// definitive refusal, kept when the reload fails (see
	// keepSignedLocked). Whole-issuer coverage is tracked apart, by the
	// CRLs acceptCRL accepts.
	signed := make(map[string]struct{})
	for _, f := range files {
		path, hash, crls := f.path, f.hash, f.crls
		serialCount := 0
		for _, crl := range crls {
			crlIssuer, keys, ok := c.acceptCRL(path, crl, now, signed, fail)
			if !ok {
				continue
			}
			if !containsCert(signers, crlIssuer) {
				signers = append(signers, crlIssuer)
			}
			for _, k := range keys {
				newSet[k] = struct{}{}
				serialCount++
			}
		}

		// Log only when content changed, and only once the new set is
		// committed below: a log handler that panicked or called
		// runtime.Goexit here used to keep the reloaded CRL from ever
		// taking effect.
		c.mu.RLock()
		oldHash, existed := c.crlHashes[path]
		c.mu.RUnlock()
		if !existed || oldHash != hash {
			reloaded = append(reloaded, reloadedCRL{path: path, serials: serialCount})
		}
	}

	if firstErr != nil {
		c.mu.Lock()
		c.keepSignedLocked(signed)
		c.crlCurrent = false
		c.mu.Unlock()
		return firstErr
	}

	c.mu.Lock()
	c.revokedSet = newSet
	c.crlHashes = newHashes
	c.crlSigners = signers
	c.crlCurrent = true
	c.mu.Unlock()

	if len(reloaded) > 0 {
		supervise.LogContained(func() {
			for _, r := range reloaded {
				slog.Info("CRL reloaded", "path", r.path, "revoked_serials", r.serials)
			}
		})
	}
	return nil
}

// crlFile is one configured CRL file a reload read: its content hash and
// the CRL blocks that parsed.
type crlFile struct {
	path string
	hash [32]byte
	crls []*x509.RevocationList
}

// readCRLFiles reads and parses every configured CRL file, in order,
// reporting each read, parse or empty-file failure through fail as it is
// found. It takes no lock: ReloadCRLs calls it before issuerMu. The files
// that yielded at least one CRL block are returned with the hash of every
// file read.
func (c *Checker) readCRLFiles(fail func(error)) ([]crlFile, map[string][32]byte) {
	readFile := c.cfg.ReadCRLFile
	if readFile == nil {
		readFile = os.ReadFile
	}
	var files []crlFile
	hashes := make(map[string][32]byte)
	for _, path := range c.cfg.CRLPaths {
		data, err := readFile(path)
		if err != nil {
			// Stale first, then the diagnostic, contained: a log handler
			// that panicked or called runtime.Goexit before the mark left
			// the set current — revocation fail-open.
			c.markCRLStale()
			supervise.LogContained(func() {
				slog.Warn("CRL file read failed; keeping previous revocation set",
					"path", path, "error", err)
			})
			fail(&CRLReadError{Path: path, Err: err})
			continue
		}

		hash := sha256.Sum256(data)
		hashes[path] = hash

		// Parse PEM-encoded CRL blocks.
		// An unparsable block fails the file, but the blocks that did parse
		// are still checked by ReloadCRLs: their verified revocations are kept.
		crls, parseErr := parseCRLs(data)
		if parseErr != nil {
			fail(&CRLParseError{Path: path, Err: parseErr})
		}
		// A configured CRL file that yields zero CRL blocks must NOT commit a
		// fresh empty revoked set: swapping a real CRL for an unrelated PEM
		// (or a truncated file) would otherwise un-revoke everything and mark
		// the set current, defeating fail-closed enforcement.
		if len(crls) == 0 {
			if parseErr == nil {
				fail(&CRLEmptyError{Path: path})
			}
			continue
		}
		// The signature is checked here too, as soon as the file is read:
		// under enforcement, a CRL no configured issuer signed marks the
		// set stale before a later file is read. It does not fail the
		// reload: an issuer update during a later read can add the
		// signer, and acceptCRL decides under issuerMu, against the
		// issuers the reload commits with, whether the CRL is refused.
		_ = c.checkCRLSignatures(path, crls)
		files = append(files, crlFile{path: path, hash: hash, crls: crls})
	}
	return files, hashes
}

// checkCRLSignatures reports a CRLSignatureError when no issuer
// certificate is configured or when a CRL of the file at path verifies
// against none of them. Under enforcement the set is marked stale at the
// first failure, before any later CRL of the file is verified: a
// concurrent check must not take the previous set as current meanwhile.
// The final check of a successful reload restores it. The issuer sets are read atomically, and each
// issuer a CRL of the file verified against, before or after one that
// verifies against none, is recorded in pendingSigners under the same
// pendingMu hold, so the sweep keeps it until the reload's final check.
func (c *Checker) checkCRLSignatures(path string, crls []*x509.RevocationList) error {
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	sets := c.issuerSnapshot()
	if sets.empty() {
		if c.cfg.enforcing() {
			c.markCRLStale()
		}
		return &CRLSignatureError{Path: path, Err: ErrNoIssuerCertificate}
	}
	// Every CRL of the file is checked, even after one whose signer is
	// unknown: an issuer update during a later read can add that signer,
	// and the final check then needs each recognised signer kept.
	var err error
	for _, crl := range crls {
		issuer := sets.crlIssuer(crl)
		if issuer == nil {
			if err == nil {
				err = &CRLSignatureError{Path: path, Err: ErrCRLSignature}
				if c.cfg.enforcing() {
					c.markCRLStale()
				}
			}
		} else if !containsCert(c.pendingSigners, issuer) {
			c.pendingSigners = append(c.pendingSigners, issuer)
		}
		if c.crlSignatureChecked != nil {
			c.crlSignatureChecked()
		}
	}
	return err
}

// acceptCRL runs the issuer, scope and freshness checks on one CRL block of
// the file at path, in order, reporting the first that fails through fail.
// The entries of a CRL whose signature verified and whose scope is its
// signer's whole population go into signed whatever its freshness. ok is
// true when the CRL is current: its signer and revoked keys are returned.
func (c *Checker) acceptCRL(path string, crl *x509.RevocationList, now time.Time, signed map[string]struct{}, fail func(error)) (*x509.Certificate, []string, bool) {
	// A CRL whose signature does not verify against one of the
	// configured issuing CAs must never replace the revoked set: a
	// forged (or foreign) file could silently un-revoke certificates.
	// No issuer certificate means no way to verify, which fails closed
	// the same way. Every bundle candidate is tried because an
	// intermediate — not the root — signs the CRL in a two-tier PKI.
	sets := c.issuerSnapshot()
	if sets.empty() {
		fail(&CRLSignatureError{Path: path, Err: ErrNoIssuerCertificate})
		return nil, nil, false
	}
	crlIssuer := sets.crlIssuer(crl)
	if crlIssuer == nil {
		fail(&CRLSignatureError{Path: path, Err: ErrCRLSignature})
		return nil, nil, false
	}
	// Scope every entry to the CA that actually signed this CRL: a
	// serial is unique only per issuer, so an unscoped entry would
	// revoke a same-serial certificate issued by a different
	// intermediate in the same bundle.
	scope := issuerScope(crlIssuer)
	// A post-dated CRL (CA clock skew, or a deliberately future-dated
	// file) proves nothing about the present, so it is treated the same
	// as an expired one, and none of its entries is taken as a
	// revocation: the check comes before any entry is collected.
	if crl.ThisUpdate.IsZero() || now.Add(revocationClockSkew).Before(crl.ThisUpdate) {
		fail(&CRLNotYetValidError{Path: path, ThisUpdate: crl.ThisUpdate})
		return nil, nil, false
	}
	// Positive revocations are tracked apart from whole-issuer coverage:
	// an entry whose issuer and applicability are verified is the CA's
	// definitive refusal of that certificate even when the CRL covers
	// less than every certificate of its issuer (a direct partitioned
	// CRL, a delta CRL) or is refused below. Such entries are kept when
	// the reload fails (see keepSignedLocked); coverage is not.
	for _, k := range attributableRevocations(scope, crl) {
		signed[k] = struct{}{}
	}
	// removeFromCRL is permitted only in a delta CRL (RFC 5280 §5.3.1).
	// A complete CRL carrying one is malformed; taking it would clear
	// that serial's earlier revocation.
	if !hasExtension(crl, oidDeltaCRLIndicator) && hasRemovalEntry(crl) {
		fail(&CRLParseError{Path: path, Err: ErrCRLRemovalEntry})
		return nil, nil, false
	}
	// A critical extension the checker does not handle restricts
	// what the CRL covers in a way it cannot honour; taking the CRL
	// as complete for its issuer would pass revoked certificates.
	if oid := unhandledCriticalExtension(crl); oid != "" {
		fail(&CRLCriticalExtensionError{Path: path, Extension: oid})
		return nil, nil, false
	}
	// An extension that narrows the CRL below every certificate of
	// its issuer (a delta, a partition, an indirect entry) makes an
	// absent serial's status unknown even when its critical bit is
	// clear: such a CRL is never complete coverage for its issuer.
	if oid := scopeExtension(crl); oid != "" {
		fail(&CRLScopeExtensionError{Path: path, Extension: oid})
		return nil, nil, false
	}
	// A CRL past NextUpdate marks the set stale; the old revoked set is
	// kept, with this CRL's revocations added to it.
	if !crl.NextUpdate.IsZero() && now.After(crl.NextUpdate.Add(revocationClockSkew)) {
		fail(&CRLExpiredError{Path: path, NextUpdate: crl.NextUpdate})
		return nil, nil, false
	}
	return crlIssuer, revokedKeys(scope, crl), true
}

// reloadedCRL names a CRL file whose content a reload found changed, for the
// diagnostic emitted once the reload has committed.
type reloadedCRL struct {
	path    string
	serials int
}

// markCRLStale records that the revoked set no longer reflects a fully successful load.
func (c *Checker) markCRLStale() {
	c.mu.Lock()
	c.crlCurrent = false
	c.mu.Unlock()
}

// keepSignedLocked adds signed, the entries of every CRL whose signature
// verified during a failed reload, to the revoked set. A failed reload
// never commits a new set, but a revocation its issuer signed is definitive
// whatever else is wrong with the load: OCSP mode consults the set before
// the responder, so a load refused at startup must not leave it empty and
// let a responder admit a certificate a CRL revokes. The set is replaced,
// never mutated in place. Caller holds c.mu.
func (c *Checker) keepSignedLocked(signed map[string]struct{}) {
	if len(signed) == 0 {
		return
	}
	merged := make(map[string]struct{}, len(c.revokedSet)+len(signed))
	for k := range c.revokedSet {
		merged[k] = struct{}{}
	}
	for k := range signed {
		merged[k] = struct{}{}
	}
	c.revokedSet = merged
}

// parseCRLs extracts parsed revocation lists from PEM-encoded CRL data.
// Supports multiple CRL blocks in a single file. Non-CRL PEM blocks are
// skipped, so a nil error with an empty result means the file held no CRL
// at all; ReloadCRLs rejects that case rather than committing an empty
// revoked set. An unparsable CRL block does not stop the scan: the blocks
// that parse are returned with the first parse error, so the caller fails
// the file and still keeps their revocations. Signature and freshness
// validation are also the caller's responsibility (ReloadCRLs).
func parseCRLs(data []byte) ([]*x509.RevocationList, error) {
	var crls []*x509.RevocationList
	var firstErr error
	// Each CRL begin line starts a block of its own, decoded apart from
	// the others: pem.Decode on the whole file would let a cut-off block
	// run on into the next one and drop that valid block with it. A
	// begin line that does not yield one well-framed CRL block fails the
	// file, the same as a block whose DER does not parse. Only a begin
	// line counts, as in the PEM rule: a marker that does not start a
	// line is text.
	for start := crlBeginLine(data, 0); start >= 0; {
		segment := data[start:]
		next := crlBeginLine(data, start+len(crlPEMBegin))
		if next >= 0 {
			segment = data[start:next]
		}
		start = next
		block, malformed := decodeCRLSegment(segment)
		if malformed && firstErr == nil {
			firstErr = ErrCRLMalformedPEM
		}
		if block == nil {
			continue
		}
		crl, err := x509.ParseRevocationList(block.Bytes)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		crls = append(crls, crl)
	}
	return crls, firstErr
}

// decodeCRLSegment decodes the CRL block of segment, which runs from one
// CRL begin line to the next. malformed is true when the begin line does
// not frame one well-formed CRL block. A begin marker after a cut-off
// block that does not start a line is text inside that block: the
// complete CRL behind it is not taken.
func decodeCRLSegment(segment []byte) (block *pem.Block, malformed bool) {
	// The segment runs from one begin line to the next, so any later
	// begin marker in it does not start a line: it is text inside this
	// block, never the start of another one.
	b, _ := pem.Decode(segment)
	if b != nil && b.Type == crlPEMType {
		return b, false
	}
	return nil, true
}

// crlBeginLine returns the offset of the first CRL begin marker in data at
// or after from that starts a line (at offset 0 or after a newline), or -1.
func crlBeginLine(data []byte, from int) int {
	for from <= len(data) {
		i := bytes.Index(data[from:], crlPEMBegin)
		if i < 0 {
			return -1
		}
		i += from
		if i == 0 || data[i-1] == '\n' {
			return i
		}
		from = i + 1
	}
	return -1
}

// crlPEMType is the PEM block type of a CRL; crlPEMBegin is its begin line.
const crlPEMType = "X509 CRL"

var crlPEMBegin = []byte("-----BEGIN " + crlPEMType + "-----")

// reasonRemoveFromCRL is the CRLReason removeFromCRL (RFC 5280 §5.3.1).
const reasonRemoveFromCRL = 8

// revokedKeys returns the issuer-scoped keys of crl's revocations. An entry
// whose reason is removeFromCRL withdraws an earlier entry and is never a
// revocation.
func revokedKeys(scope string, crl *x509.RevocationList) []string {
	keys := make([]string, 0, len(crl.RevokedCertificateEntries))
	for _, entry := range crl.RevokedCertificateEntries {
		if entry.ReasonCode == reasonRemoveFromCRL {
			continue
		}
		keys = append(keys, scopedSerial(scope, entry.SerialNumber.Text(16)))
	}
	return keys
}

// hasExtension reports whether the CRL carries the extension id.
func hasExtension(crl *x509.RevocationList, id asn1.ObjectIdentifier) bool {
	for _, ext := range crl.Extensions {
		if ext.Id.Equal(id) {
			return true
		}
	}
	return false
}

// hasRemovalEntry reports whether any entry of the CRL has the
// removeFromCRL reason.
func hasRemovalEntry(crl *x509.RevocationList) bool {
	for _, entry := range crl.RevokedCertificateEntries {
		if entry.ReasonCode == reasonRemoveFromCRL {
			return true
		}
	}
	return false
}

// attributableRevocations returns the scoped serials of the CRL's entries
// that are revocations of certificates of the CRL's signer, whatever the
// CRL's coverage: nil when the CRL is indirect (an entry names another
// issuer, or the Issuing Distribution Point says indirectCRL), lists
// attribute certificates, carries a critical CRL extension the checker
// cannot interpret, or has an Issuing Distribution Point it cannot parse.
// An entry with removeFromCRL or with an unhandled critical entry
// extension is not a revocation and is left out.
func attributableRevocations(scope string, crl *x509.RevocationList) []string {
	for _, ext := range crl.Extensions {
		switch {
		case ext.Id.Equal(oidIssuingDistributionPoint):
			if !directIDP(ext.Value) {
				return nil
			}
		case ext.Id.Equal(oidAuthorityKeyID), ext.Id.Equal(oidCRLNumber), ext.Id.Equal(oidDeltaCRLIndicator):
		default:
			if ext.Critical {
				return nil
			}
		}
	}
	keys := make([]string, 0, len(crl.RevokedCertificateEntries))
	for _, entry := range crl.RevokedCertificateEntries {
		usable := entry.ReasonCode != reasonRemoveFromCRL
		for _, ext := range entry.Extensions {
			if ext.Id.Equal(oidCertificateIssuer) {
				return nil
			}
			if ext.Critical && !ext.Id.Equal(oidReasonCode) && !ext.Id.Equal(oidInvalidityDate) {
				usable = false
			}
		}
		if usable {
			keys = append(keys, scopedSerial(scope, entry.SerialNumber.Text(16)))
		}
	}
	return keys
}

// directIDP reports whether an Issuing Distribution Point extension value
// parses and leaves its CRL's entries revocations of public-key
// certificates issued by the CRL's signer: neither indirectCRL nor
// onlyContainsAttributeCerts is set, and no field is unknown.
//
//	IssuingDistributionPoint ::= SEQUENCE {
//	    distributionPoint          [0] DistributionPointName OPTIONAL,
//	    onlyContainsUserCerts      [1] BOOLEAN DEFAULT FALSE,
//	    onlyContainsCACerts        [2] BOOLEAN DEFAULT FALSE,
//	    onlySomeReasons            [3] ReasonFlags OPTIONAL,
//	    indirectCRL                [4] BOOLEAN DEFAULT FALSE,
//	    onlyContainsAttributeCerts [5] BOOLEAN DEFAULT FALSE }
func directIDP(der []byte) bool {
	var seq asn1.RawValue
	rest, err := asn1.Unmarshal(der, &seq)
	if err != nil || len(rest) != 0 || seq.Class != asn1.ClassUniversal ||
		seq.Tag != asn1.TagSequence || !seq.IsCompound {
		return false
	}
	in := seq.Bytes
	for len(in) > 0 {
		var field asn1.RawValue
		in, err = asn1.Unmarshal(in, &field)
		if err != nil || field.Class != asn1.ClassContextSpecific {
			return false
		}
		switch field.Tag {
		case 0, 3:
			// The distribution point and the reasons narrow which
			// certificates or reasons the CRL covers; a listed entry
			// is still a revocation by the signer.
		case 1, 2, 4, 5:
			if field.IsCompound || len(field.Bytes) != 1 {
				return false
			}
			if field.Bytes[0] != 0 && (field.Tag == 4 || field.Tag == 5) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// AddRevokedSerial programmatically adds a serial number to the revoked
// set. The serial should be a lowercase hex string. This is useful for
// runtime revocation via admin API without modifying CRL files on disk.
//
// The entry is issuer-agnostic, so it revokes the serial no matter which
// configured CA issued the certificate: the admin API names no issuer, and
// over-revoking is the fail-closed direction. It survives CRL reloads.
func (c *Checker) AddRevokedSerial(serial string) {
	c.mu.Lock()
	c.adminRevoked[serial] = struct{}{}
	c.mu.Unlock()
}

// RemoveRevokedSerial programmatically removes a serial number from the
// revoked set. This is useful for undoing a programmatic revocation. It
// removes only the entry AddRevokedSerial created: a CRL-published revocation
// is owned by the CA and is unaffected.
func (c *Checker) RemoveRevokedSerial(serial string) {
	c.mu.Lock()
	delete(c.adminRevoked, serial)
	c.mu.Unlock()
}

// RevokedCount returns the number of revocation records currently held: CRL
// entries plus programmatic (AddRevokedSerial) revocations.
func (c *Checker) RevokedCount() int {
	c.mu.RLock()
	n := len(c.revokedSet) + len(c.adminRevoked)
	c.mu.RUnlock()
	return n
}

// IsRevoked checks whether the given certificate has been revoked.
// Returns (true, nil) if revoked, (false, nil) if not revoked or status
// unknown in soft-fail mode, or (false, error) if the status could not
// be established and the config enforces (AllowSoftFail is false).
//
// A "revoked" verdict from ANY consulted source always wins, in every
// mode. "Unknown" (stale CRL, unreachable OCSP responder) is governed by
// AllowSoftFail: fail closed when enforcing, accept when soft-fail.
func (c *Checker) IsRevoked(cert *x509.Certificate) (bool, error) {
	issuer, verified := resolveIssuer(cert, c.issuerSet())
	return c.isRevoked(cert, issuer, verified)
}

// IsRevokedEstablished is IsRevoked for the leaf of a session that is
// already established. It resolves the issuer against the trusted set first
// and then against the issuers a CA reload retained, so a session admitted
// under a CA the bundle has since dropped keeps its issuer-scoped CRL entries
// and its OCSP lookups. It must never be used to admit a new handshake.
func (c *Checker) IsRevokedEstablished(cert *x509.Certificate) (bool, error) {
	sets := c.issuerSnapshot()
	issuer, verified, _ := establishedIssuer(cert, sets.trusted, sets.retained)
	return c.isRevoked(cert, issuer, verified)
}

// establishedIssuer selects the issuer an established-session check uses: a
// signature-verified trusted issuer first, then a retained one when it
// verifies the leaf or the trusted set offers no candidate at all. It reports
// whether the choice verifies the leaf and whether it came from retained, so
// PruneRetainedIssuers keeps exactly the retained issuers a check would use.
func establishedIssuer(leaf *x509.Certificate, trusted, retained []*x509.Certificate) (issuer *x509.Certificate, verified, fromRetained bool) {
	issuer, verified = resolveIssuer(leaf, trusted)
	if verified {
		return issuer, true, false
	}
	if r, ok := resolveIssuer(leaf, retained); r != nil && (ok || issuer == nil) {
		return r, ok, true
	}
	return issuer, false, false
}

// IsRevokedUnder reports whether cert is revoked, resolving its issuer in
// issuers rather than in the checker's current set. A handshake passes the
// CA bundle its own TLS config verified the chain against: one in flight
// across a CA reload was verified against the bundle it started under, and
// resolving its leaf in the replaced set would miss the issuer-scoped
// revocations of the CA it actually chains to.
func (c *Checker) IsRevokedUnder(cert *x509.Certificate, issuers []*x509.Certificate) (bool, error) {
	issuer, verified := resolveIssuer(cert, issuers)
	return c.isRevoked(cert, issuer, verified)
}

// isRevoked dispatches on the mode with the issuer the caller resolved for
// cert; nil means none is known. Under enforcement a CRL-consulting mode then
// fails closed unless an issuer-agnostic entry revokes the serial; otherwise
// the CRL lookup is scoped to the issuer-agnostic entries and OCSP has no
// request to build.
func (c *Checker) isRevoked(cert, issuer *x509.Certificate, verified bool) (bool, error) {
	serial := cert.SerialNumber.Text(16)
	if issuer == nil {
		return c.unresolvedIssuerResult(c.dispatchMode(cert, nil, revocationQuery{scope: anyIssuerScope, serial: serial}))
	}
	// Matched only by AuthorityKeyId (not verified): the candidate's
	// signature does not verify the leaf, so a candidate without a loaded
	// CRL does not make the issuer known. Its coverage error is dropped
	// before the mode selects an error, so another source's error (an
	// unavailable responder) still reaches the caller, and the answer is
	// the unresolved issuer's, not ErrNoCRLForIssuer.
	q := revocationQuery{scope: issuerScope(issuer), serial: serial, coverage: verified}
	revoked, err := c.dispatchMode(cert, issuer, q)
	if !verified {
		return c.unresolvedIssuerResult(revoked, err)
	}
	return revoked, err
}

// revocationQuery is the CRL lookup a mode policy runs for one leaf: the
// issuer scope and serial to look up, and whether a missing CRL from that
// issuer is reported (ErrNoCRLForIssuer). Coverage is reported only for an
// issuer whose signature verifies the leaf.
type revocationQuery struct {
	scope    string
	serial   string
	coverage bool
}

// crlStatus runs checkCRLStatus for q, dropping ErrNoCRLForIssuer when q does
// not report coverage.
func (c *Checker) crlStatus(q revocationQuery) (bool, error) {
	revoked, err := c.checkCRLStatus(q.scope, q.serial)
	if !q.coverage && errors.Is(err, ErrNoCRLForIssuer) {
		err = nil
	}
	return revoked, err
}

// dispatchMode runs the configured mode's policy. Each mode's policy lives in
// its own method: the bodies differ in which sources they consult and in what
// a "not found" means when nothing was consulted, and inlining all four put
// isRevoked over the cyclomatic limit without making any one policy easier
// to read.
func (c *Checker) dispatchMode(cert, issuer *x509.Certificate, q revocationQuery) (bool, error) {
	switch c.cfg.Mode {
	case ModeCRL:
		return c.isRevokedCRL(q)
	case ModeOCSP:
		return c.isRevokedOCSP(cert, issuer, q.scope, q.serial)
	case ModeBoth:
		return c.isRevokedBoth(cert, issuer, q)
	default: // ModeAny
		return c.isRevokedAny(cert, issuer, q)
	}
}

// unresolvedIssuerResult finishes the answer for a leaf whose issuer is not in
// the trusted bundle. A "revoked" or an error from the mode policy stands
// unchanged; only a clean "not found" under the gate becomes an error, since
// only issuer-agnostic entries could be consulted.
func (c *Checker) unresolvedIssuerResult(revoked bool, err error) (bool, error) {
	if revoked || err != nil || !c.unresolvedIssuerGated() {
		return revoked, err
	}
	return false, fmt.Errorf("revocation: no issuer for the certificate was found in the trusted bundle: %w", ErrNoIssuerCertificate)
}

// unresolvedIssuerGated reports whether an unresolved issuer must fail
// closed: enforcement is on and the mode consults CRLs, whose entries are
// scoped to the issuer that signed them. Without the issuer only the
// issuer-agnostic entries can be consulted, which is not a full answer.
func (c *Checker) unresolvedIssuerGated() bool {
	return c.cfg.Mode != ModeOCSP && c.cfg.enforcing()
}

// noSourceBackstop reports the missing-source failure when enforcement is on
// and this checker holds no CRL path to consult.
//
// It exists because "serial not found" is only evidence of "not revoked" when
// something was actually consulted. checkCRLStatus cannot even report
// staleness without a path to go stale, so with no paths configured it returns
// a clean not-found that is indistinguishable from a real answer.
// Config.Validate rejects the combination up front; this is the runtime
// backstop for a checker constructed without it, or whose paths were lost in a
// refactor, so the gap surfaces as a handshake failure rather than admitting
// every revoked certificate in silence.
func (c *Checker) noSourceBackstop() error {
	if len(c.cfg.CRLPaths) == 0 {
		return ErrNoRevocationSources
	}
	return nil
}

// isRevokedCRL consults CRL state only.
func (c *Checker) isRevokedCRL(q revocationQuery) (bool, error) {
	revoked, crlErr := c.crlStatus(q)
	if revoked {
		return true, nil
	}
	if c.cfg.enforcing() {
		if crlErr != nil {
			return false, crlErr
		}
		if err := c.noSourceBackstop(); err != nil {
			return false, err
		}
	}
	return false, nil
}

// revokedLocked reports whether serial is revoked by a CRL entry under the
// leaf's issuer scope or the issuer-agnostic scope, or by AddRevokedSerial.
// The caller holds c.mu.
func (c *Checker) revokedLocked(scope, serial string) bool {
	if _, ok := c.revokedSet[scopedSerial(scope, serial)]; ok {
		return true
	}
	if _, ok := c.revokedSet[scopedSerial(anyIssuerScope, serial)]; ok {
		return true
	}
	_, ok := c.adminRevoked[serial]
	return ok
}

// isRevokedOCSP consults OCSP, plus the programmatic revoked set.
//
// The programmatic set (AddRevokedSerial, the runtime admin revocation path) is
// consulted in every mode; ignoring it here would make an operator-issued
// revocation a silent no-op whenever OCSP is the selected mode. CRL staleness
// is NOT consulted: this mode does not derive its verdict from CRL files.
func (c *Checker) isRevokedOCSP(cert, issuer *x509.Certificate, scope, serial string) (bool, error) {
	c.mu.RLock()
	revoked := c.revokedLocked(scope, serial)
	c.mu.RUnlock()
	if revoked {
		return true, nil
	}
	return c.checkOCSP(cert, issuer)
}

// isRevokedBoth consults CRL and OCSP, revoked-by-either.
//
// Requiring agreement of both sources would let a CRL-revoked certificate
// slide through on a stale OCSP "good". Unknown status from either source is
// per AllowSoftFail.
func (c *Checker) isRevokedBoth(cert, issuer *x509.Certificate, q revocationQuery) (bool, error) {
	crlRevoked, crlErr := c.crlStatus(q)
	if crlRevoked {
		return true, nil
	}
	ocspRevoked, ocspErr := c.checkOCSPRaw(cert, issuer)
	if ocspErr == nil && ocspRevoked {
		return true, nil
	}
	if c.cfg.enforcing() {
		if crlErr != nil {
			return false, crlErr
		}
		if ocspErr != nil {
			return false, ocspErr
		}
	}
	return false, nil
}

// isRevokedAny consults whichever sources are configured.
//
// With a responder configured, unknown from either source fails closed under
// enforcement: a revocation could be hiding behind the stale CRL, the CRL
// the leaf's issuer did not supply (ErrNoCRLForIssuer), or the unreachable
// responder. A good OCSP answer therefore does not admit a leaf over a CRL
// error. With no responder it degenerates to the CRL policy, including the
// missing-source backstop.
//
// Once no source reports "revoked", ErrNoCRLForIssuer takes precedence over
// an OCSP error: the missing CRL for a verified issuer is the configuration
// fault an operator must see, and an unavailable responder must not hide it
// from handshake and sweep diagnostics.
func (c *Checker) isRevokedAny(cert, issuer *x509.Certificate, q revocationQuery) (bool, error) {
	crlRevoked, crlErr := c.crlStatus(q)
	if crlRevoked {
		return true, nil
	}
	if c.cfg.OCSPResponderURL == "" {
		return c.isRevokedCRLTail(crlErr)
	}

	ocspRevoked, ocspErr := c.checkOCSPRaw(cert, issuer)
	if ocspErr == nil && ocspRevoked {
		return true, nil
	}
	if c.cfg.enforcing() {
		if errors.Is(crlErr, ErrNoCRLForIssuer) {
			return false, crlErr
		}
		if ocspErr != nil {
			return false, ocspErr
		}
		if crlErr != nil {
			return false, crlErr
		}
	}
	return false, nil
}

// isRevokedCRLTail applies the enforcement tail shared by the CRL-only paths:
// a CRL error wins, then the missing-source backstop.
func (c *Checker) isRevokedCRLTail(crlErr error) (bool, error) {
	if !c.cfg.enforcing() {
		return false, nil
	}
	if crlErr != nil {
		return false, crlErr
	}
	if err := c.noSourceBackstop(); err != nil {
		return false, err
	}
	return false, nil
}

// checkCRLStatus tests whether the serial is in the revoked set. The
// second return value is non-nil when a not-found result cannot be
// trusted as "not revoked":
//   - ErrCRLStale: CRL paths are configured but no fresh, fully-successful
//     load is in effect (initial load pending, or the most recent reload
//     failed).
//   - ErrNoCRLForIssuer: the set is current, but none of the loaded CRLs is
//     signed by the leaf's resolved issuer, so the lookup could not have
//     found an entry for it. Issuers are compared by subject and key
//     (issuerScope), so a cross-signed copy of the signer matches. An
//     unresolved issuer (anyIssuerScope) is left to the caller, which
//     reports ErrNoIssuerCertificate.
//
// A found (revoked) result is always trustworthy, even from a stale set.
// Enforcement policy is applied by the caller, which gives both errors the
// same treatment. The lookup consults the leaf's own issuer scope and the
// issuer-agnostic scope used by AddRevokedSerial.
func (c *Checker) checkCRLStatus(scope, serial string) (bool, error) {
	c.mu.RLock()
	revoked := c.revokedLocked(scope, serial)
	current := c.crlCurrent
	covered := scope == anyIssuerScope || c.crlSignedByLocked(scope)
	c.mu.RUnlock()
	if revoked {
		// Found in the set: revoked, whether the set came from CRL files
		// or a programmatic AddRevokedSerial, and even when stale.
		return true, nil
	}
	// Staleness and coverage only apply when CRL files are configured; a
	// checker used purely programmatically (no paths) has nothing to go
	// stale and no CRL signer to match.
	if len(c.cfg.CRLPaths) == 0 {
		return false, nil
	}
	if !current {
		return false, ErrCRLStale
	}
	if !covered {
		return false, ErrNoCRLForIssuer
	}
	return false, nil
}

// crlSignedByLocked reports whether one of the loaded CRLs is signed by the
// issuer with the given scope. The caller holds c.mu.
func (c *Checker) crlSignedByLocked(scope string) bool {
	for _, signer := range c.crlSigners {
		if issuerScope(signer) == scope {
			return true
		}
	}
	return false
}

// checkOCSP queries the OCSP responder for the certificate's revocation
// status, using the cache when available. When the OCSP check fails
// (unreachable, no URL, no issuer cert), behavior depends on AllowSoftFail:
// when unset (enforcing) it returns the error (fail closed, including on a
// negative-cache hit); under soft-fail it returns (false, nil).
//
// In soft-fail mode an unavailable result accepts the peer, so a revocation
// the responder would report only after it recovers can go undetected for at
// most ocspUnavailableTTL. This bounded latency is inherent to soft-fail and
// is distinct from masking a known verdict: a definitive cached "revoked" is
// never overwritten by a later unavailable result, so checkOCSPRaw still
// returns the revoked verdict from cache even while the responder is down.
func (c *Checker) checkOCSP(cert, issuer *x509.Certificate) (bool, error) {
	revoked, err := c.checkOCSPRaw(cert, issuer)
	if err != nil {
		if c.cfg.enforcing() {
			return false, err
		}
		return false, nil
	}
	return revoked, nil
}

// checkOCSPRaw queries the OCSP responder without applying enforcement
// policy. Returns the raw error on failure so callers (e.g., ModeBoth)
// can distinguish "OCSP says good" from "OCSP is unavailable". issuer is
// the CA the caller resolved for cert, nil when none is known.
func (c *Checker) checkOCSPRaw(cert, issuer *x509.Certificate) (bool, error) {
	if c.cfg.OCSPResponderURL == "" {
		return false, &OCSPUnavailableError{
			URL: "(none configured)",
			Err: ErrNoOCSPResponderURL,
		}
	}

	// The issuer is required before touching the cache: the cache key is scoped to
	// it, because a serial identifies a certificate only together with its
	// issuer. Without an issuer no request can be built and no verdict can be
	// scoped, so this fails immediately rather than caching under a key that
	// would collide across intermediates.
	if issuer == nil {
		return false, &OCSPUnavailableError{URL: c.cfg.OCSPResponderURL, Err: ErrNoIssuerCertificate}
	}
	key := scopedSerial(issuerScope(issuer), cert.SerialNumber.Text(16))

	// Check cache first (read lock for concurrent handshakes). A cached
	// unavailable entry short-circuits the query so a down responder does not
	// add its full timeout to every reconnect handshake during its negative
	// TTL window.
	c.ocspMu.RLock()
	entry, cached := c.ocspCache[key]
	c.ocspMu.RUnlock()
	if cached && time.Now().Before(entry.expiresAt) {
		if entry.unavailable {
			return false, &OCSPUnavailableError{URL: c.cfg.OCSPResponderURL, Err: ErrOCSPNegativeCached}
		}
		return entry.revoked, nil
	}

	// Query the OCSP responder.
	revoked, nextUpdate, err := c.queryOCSP(cert, issuer)
	if err != nil {
		// Negative-cache the failure only when no unexpired definitive verdict exists for the serial.
		c.ocspMu.Lock()
		if existing, ok := c.ocspCache[key]; !ok || existing.unavailable || !time.Now().Before(existing.expiresAt) {
			c.evictOCSPCacheLocked(time.Now())
			c.ocspCache[key] = &ocspCacheEntry{
				unavailable: true,
				expiresAt:   time.Now().Add(ocspUnavailableTTL),
			}
		}
		c.ocspMu.Unlock()
		return false, &OCSPUnavailableError{URL: c.cfg.OCSPResponderURL, Err: err}
	}

	// Cache the definitive result. The entry must never outlive the response
	// that produced it: a large OCSPCacheSeconds would otherwise serve a
	// "good" verdict past the responder's own NextUpdate, exactly the window
	// in which a revocation is published.
	now := time.Now()
	expiresAt := now.Add(time.Duration(c.cfg.OCSPCacheSeconds) * time.Second)
	if !nextUpdate.IsZero() && nextUpdate.Before(expiresAt) {
		expiresAt = nextUpdate
	}
	c.ocspMu.Lock()
	c.evictOCSPCacheLocked(now)
	c.ocspCache[key] = &ocspCacheEntry{
		revoked:   revoked,
		expiresAt: expiresAt,
	}
	c.ocspMu.Unlock()

	return revoked, nil
}

// evictOCSPCacheLocked bounds ocspCache to maxOCSPCacheEntries ahead of an
// insert: expired entries are pruned first, and if the cache is still full
// the entries closest to expiry are evicted. The caller must hold ocspMu.
func (c *Checker) evictOCSPCacheLocked(now time.Time) {
	if len(c.ocspCache) < maxOCSPCacheEntries {
		return
	}
	for serial, entry := range c.ocspCache {
		if !now.Before(entry.expiresAt) {
			delete(c.ocspCache, serial)
		}
	}
	for len(c.ocspCache) >= maxOCSPCacheEntries {
		var oldestSerial string
		var oldestExpiry time.Time
		for serial, entry := range c.ocspCache {
			if oldestSerial == "" || entry.expiresAt.Before(oldestExpiry) {
				oldestSerial = serial
				oldestExpiry = entry.expiresAt
			}
		}
		delete(c.ocspCache, oldestSerial)
	}
}

// queryOCSP sends an OCSP request to the configured responder and parses
// the response. issuerCert is the CA the caller selected for cert (also the
// cache scope), so request construction and response verification cannot
// diverge from the key the verdict is stored under. It returns whether the
// certificate is revoked plus the response's NextUpdate (zero when absent),
// which bounds the cache TTL. An RFC 6960 "unknown" status is returned as an
// error, never as "not revoked".
func (c *Checker) queryOCSP(cert, issuerCert *x509.Certificate) (bool, time.Time, error) {
	// Build the OCSP request using golang.org/x/crypto/ocsp.
	//
	// Nonce note: this x/crypto/ocsp version cannot attach a nonce
	// extension (RFC 8954, RFC 9654) — CreateRequest's RequestOptions carries only a
	// Hash field and no extension support — so request/response binding via
	// nonce is not possible here. Replay protection instead relies on the
	// freshness validation below (validateOCSPFreshness): a captured "good"
	// response is only replayable within its ThisUpdate/NextUpdate window,
	// and anything outside that window is treated as status-unavailable.
	reqBytes, err := ocsp.CreateRequest(cert, issuerCert, nil)
	if err != nil {
		return false, time.Time{}, err
	}

	// Derive the timeout from the checker's shutdown context so in-flight
	// OCSP requests are cancelled promptly during transport shutdown instead
	// of blocking for the full timeout duration. Use the CONFIGURED timeout:
	// a hardcoded value here would silently cap (or extend past) the
	// operator's OCSPTimeoutSeconds.
	ctx, cancel := context.WithTimeout(c.shutdownCtx, c.ocspRequestTimeout())
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.cfg.OCSPResponderURL, bytes.NewReader(reqBytes))
	if err != nil {
		return false, time.Time{}, err
	}
	req.Header.Set("Content-Type", "application/ocsp-request")

	resp, err := c.httpClient.Do(req) // #nosec G704 -- OCSPResponderURL is from validated config, not user input
	if err != nil {
		return false, time.Time{}, err
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			// Contained: this runs inside a TLS handshake's revocation check
			// and inside the transport's cleanup sweep.
			supervise.LogContained(func() { slog.Debug("failed to close OCSP response body", "error", closeErr) })
		}
	}()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, maxOCSPResponseSize))
	if err != nil {
		return false, time.Time{}, err
	}

	// ParseResponseForCert verifies the responder signature chains to the
	// issuer certificate.
	ocspResp, err := ocsp.ParseResponseForCert(respBody, cert, issuerCert)
	if err != nil {
		return false, time.Time{}, err
	}
	if err := validateOCSPResponder(ocspResp, issuerCert, time.Now()); err != nil {
		return false, time.Time{}, err
	}

	// Reject responses outside their validity window. Without this, a
	// replayed stale "good" response (captured before a revocation) would
	// defeat fail-closed revocation checking indefinitely. The error return
	// makes checkOCSPRaw treat the result as status-unavailable, never as
	// "good".
	if err := validateOCSPFreshness(ocspResp, time.Now()); err != nil {
		return false, time.Time{}, err
	}

	// RFC 6960 defines three statuses. "Unknown" means the responder has no
	// record of this certificate — it is NOT a "not revoked" verdict, and
	// must never be cached as one: doing so admits a leaf the responder does
	// not know and pins that admission for the full cache TTL. Returning an
	// error routes it through the short-TTL negative cache and fails closed
	// under enforcement.
	switch ocspResp.Status {
	case ocsp.Revoked:
		return true, ocspResp.NextUpdate, nil
	case ocsp.Good:
		return false, ocspResp.NextUpdate, nil
	default:
		return false, time.Time{}, &OCSPStatusUnknownError{Serial: cert.SerialNumber.Text(16)}
	}
}

// ocspRequestTimeout returns the per-request OCSP timeout from the
// configured OCSPTimeoutSeconds (SetDefaults guarantees a positive value;
// the default is used as a backstop for a zero value).
func (c *Checker) ocspRequestTimeout() time.Duration {
	if c.cfg.OCSPTimeoutSeconds > 0 {
		return time.Duration(c.cfg.OCSPTimeoutSeconds) * time.Second
	}
	return defaultOCSPTimeoutSeconds * time.Second
}

// validateOCSPFreshness checks that an OCSP response's validity window
// covers now, with revocationClockSkew allowance on both edges. Per RFC
// 6960, an absent NextUpdate means newer information is available all the
// time; since that gives a replayed response no expiry, a bounded maximum
// age (ocspNoNextUpdateMaxAge) is applied instead. A stale or not-yet-valid
// response returns a typed error so callers treat the status as
// unavailable (fail-closed under enforcement), never as "good".
func validateOCSPFreshness(resp *ocsp.Response, now time.Time) error {
	if resp.ThisUpdate.IsZero() || now.Add(revocationClockSkew).Before(resp.ThisUpdate) {
		return &OCSPResponseStaleError{
			Reason:     "ThisUpdate in the future",
			ThisUpdate: resp.ThisUpdate,
			NextUpdate: resp.NextUpdate,
		}
	}
	if resp.NextUpdate.IsZero() {
		if now.Sub(resp.ThisUpdate) > ocspNoNextUpdateMaxAge {
			return &OCSPResponseStaleError{
				Reason:     "no NextUpdate and response older than bounded maximum age",
				ThisUpdate: resp.ThisUpdate,
				NextUpdate: resp.NextUpdate,
			}
		}
		return nil
	}
	if now.After(resp.NextUpdate.Add(revocationClockSkew)) {
		return &OCSPResponseStaleError{
			Reason:     "NextUpdate in the past",
			ThisUpdate: resp.ThisUpdate,
			NextUpdate: resp.NextUpdate,
		}
	}
	return nil
}

// validateOCSPResponder rejects a response signed by a delegated responder
// that is not authorized to sign OCSP responses (RFC 6960 §4.2.2.2). A
// response signed by the issuer itself is authorized whether or not it embeds
// the issuer's certificate — a CA answering OCSP directly commonly includes
// it, and ParseResponseForCert has verified the signature. Any other embedded
// certificate is a delegate, accepted only if it carries id-kp-OCSPSigning and
// is within its validity period: ParseResponseForCert checks nothing but the
// issuer's signature on it, so a node's own CA-issued certificate would
// otherwise let a revoked node vouch "good" for itself.
func validateOCSPResponder(resp *ocsp.Response, issuer *x509.Certificate, now time.Time) error {
	responder := resp.Certificate
	if responder == nil || (issuer != nil && responder.Equal(issuer)) {
		return nil
	}
	if !slices.Contains(responder.ExtKeyUsage, x509.ExtKeyUsageOCSPSigning) {
		return ErrOCSPResponderUnauthorized
	}
	if now.Add(revocationClockSkew).Before(responder.NotBefore) || now.After(responder.NotAfter.Add(revocationClockSkew)) {
		return ErrOCSPResponderUnauthorized
	}
	return nil
}

// OnCertRevoked returns the configured revocation-notification callback, or nil
// when none was set. It is the single field the TLS wiring needs from the
// config.
//
// This deliberately returns the callback rather than a *Config. The previous
// CfgRef handed out a mutable pointer to the checker's own config, so any
// holder could flip AllowSoftFail on a live checker while IsRevoked was reading
// it concurrently -- an unsynchronised write whose losing side is a silent
// downgrade from fail-closed to fail-open. Nothing needed that reach: the only
// caller wanted OnCertRevoked. Handing out the callback removes the write path
// instead of documenting it.
func (c *Checker) OnCertRevoked() func(string) {
	return c.cfg.OnCertRevoked
}
