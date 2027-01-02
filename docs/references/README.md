# Reference standards

> **Status: REFERENCE** · Scope: every standard this library implements, its
> pinned copy and the package that implements it · Last verified: 2026-12-31

**Standards first:** where an industry standard such as an RFC exists,
go-quicraft implements it precisely and designs nothing in its place. The
standard's text is copied into this directory. A draft is adopted at one pinned
revision; [ROADMAP.md](../../ROADMAP.md#dependencies) `## Dependencies` watches
the drafts that no RFC has replaced.

A standard is listed only when go-quicraft code chooses, configures or
implements it. One a library uses internally, without this code choosing it,
is not listed.

The thesis is followed together with its author's corrections. Each correction has
its own row below the thesis. Those files are summaries that link to the original,
because the originals are mailing list posts and repository pages. Where a
correction and the thesis differ, the correction applies. A row marked "statement"
is the author's comment, not a correction, and changes no rule. The code differs
from the thesis on two rules: a membership change
[takes effect on commit](../membership-changes/engineering.md#a-config-change-takes-effect-on-commit),
not on append, and a voter
[refuses a candidate](../raft-consensus/engineering.md#vote-granting-handlevoterequest)
that its committed configuration does not list as a voter
([#2041](../../../../issues/2041) tracks both).

| File | Standard (title, revision) | Implementing package | Pinned draft revision |
|---|---|---|---|
| [raft.pdf](raft.pdf) | Ongaro and Ousterhout, *In Search of an Understandable Consensus Algorithm (Extended Version)*, USENIX ATC 2014 | [pkg/internal/raft](../../pkg/internal/raft) | — |
| [OngaroPhD.pdf](OngaroPhD.pdf) | Ongaro, *Consensus: Bridging Theory and Practice*, PhD dissertation, Stanford University, 2014 (PreVote, CheckQuorum, ReadIndex, leader transfer, membership change) | [pkg/internal/raft](../../pkg/internal/raft) | — |
| [ongaro-single-server-change-fix.md](ongaro-single-server-change-fix.md) | Ongaro, *bug in single-server membership changes*, raft-dev, 10 July 2015; corrects thesis §4.1 (a leader commits an entry of its own term before it appends a configuration entry) | [pkg/internal/raft](../../pkg/internal/raft) | — |
| [ongaro-last-applied.md](ongaro-last-applied.md) | Ongaro, thesis *Updates and Errata*, chapter 3, 15 September 2015; corrects thesis Figure 3.1 and applies to paper Figure 2 (`lastApplied` is as durable as the state machine) | [pkg/internal/raft](../../pkg/internal/raft) | — |
| [ongaro-tla-specification-updates.md](ongaro-tla-specification-updates.md) | Ongaro, *raft.tla*, commit `6ecbdbcf`, 18 February 2025; updates thesis appendix B.2 (the formal specification) | [pkg/internal/raft](../../pkg/internal/raft) | — |
| [ongaro-minor-errata.md](ongaro-minor-errata.md) | Ongaro, thesis *Updates and Errata*, commit `0c10ea1b`, 24 May 2016 (the entries that change no rule) | [pkg/internal/raft](../../pkg/internal/raft) | — |
| [ongaro-request-vote-rule-required.md](ongaro-request-vote-rule-required.md) | Ongaro, *leader election questions*, raft-dev, 17 and 18 June 2015; statement on thesis §4.2.3 and §9.6 (the RequestVote rule is required with membership changes) | [pkg/internal/raft](../../pkg/internal/raft) | — |
| [rfc9000.txt](rfc9000.txt) | RFC 9000, *QUIC: A UDP-Based Multiplexed and Secure Transport*, May 2021 | [pkg/internal/transport](../../pkg/internal/transport) | — |
| [rfc9001.txt](rfc9001.txt) | RFC 9001, *Using TLS to Secure QUIC*, May 2021 (0-RTT and its §9.2 replay rules) | [pkg/internal/transport](../../pkg/internal/transport) | — |
| [rfc8446.txt](rfc8446.txt) | RFC 8446, *The Transport Layer Security (TLS) Protocol Version 1.3*, August 2018; superseded by RFC 9846 | [pkg/internal/transport](../../pkg/internal/transport) | — |
| [rfc9261.txt](rfc9261.txt) | RFC 9261, *Exported Authenticators in TLS*, July 2022 (the exporter values of its §5.1) | [pkg/internal/transport](../../pkg/internal/transport) | — |
| [rfc9846.txt](rfc9846.txt) | RFC 9846, *The Transport Layer Security (TLS) Protocol Version 1.3*, July 2026 | [pkg/internal/transport](../../pkg/internal/transport) | — |
| [rfc7301.txt](rfc7301.txt) | RFC 7301, *Transport Layer Security (TLS) Application-Layer Protocol Negotiation Extension*, July 2014 (ALPN `quicraft`) | [pkg/internal/transport](../../pkg/internal/transport) | — |
| [rfc7748.txt](rfc7748.txt) | RFC 7748, *Elliptic Curves for Security*, January 2016 (X25519, non-FIPS build) | [pkg/internal/transport](../../pkg/internal/transport) | — |
| [NIST.SP.800-186.pdf](NIST.SP.800-186.pdf) | NIST SP 800-186, *Recommendations for Discrete Logarithm-based Cryptography: Elliptic Curve Domain Parameters*, February 2023 (P-256, P-384) | [pkg/internal/transport](../../pkg/internal/transport) | — |
| [rfc10024.txt](rfc10024.txt) | RFC 10024, *Post-Quantum Traditional (PQ/T) Hybrid Key Agreement Mechanisms for TLS 1.3*, August 2026 (`X25519MLKEM768`, `SecP256r1MLKEM768`) | [pkg/internal/transport](../../pkg/internal/transport) | — |
| [draft-ietf-tls-ecdhe-mlkem-05.txt](draft-ietf-tls-ecdhe-mlkem-05.txt) | draft-ietf-tls-ecdhe-mlkem, *Post-quantum hybrid ECDHE-MLKEM Key Agreement for TLSv1.3* (Internet-Draft; `X25519MLKEM768`, `SecP256r1MLKEM768`); superseded by RFC 10024 | [pkg/internal/transport](../../pkg/internal/transport) | -05 (26 May 2026) |
| [NIST.FIPS.203.pdf](NIST.FIPS.203.pdf) | NIST FIPS 203, *Module-Lattice-Based Key-Encapsulation Mechanism Standard*, August 2024 (ML-KEM-768, the post-quantum half of both hybrids) | [pkg/internal/transport](../../pkg/internal/transport) | — |
| [rfc5280.txt](rfc5280.txt) | RFC 5280, *Internet X.509 Public Key Infrastructure Certificate and Certificate Revocation List (CRL) Profile*, May 2008 | [pkg/internal/transport](../../pkg/internal/transport), [pkg/internal/transport/revocation](../../pkg/internal/transport/revocation) | — |
| [rfc6960.txt](rfc6960.txt) | RFC 6960, *X.509 Internet Public Key Infrastructure Online Certificate Status Protocol - OCSP*, June 2013 | [pkg/internal/transport/revocation](../../pkg/internal/transport/revocation) | — |
| [NIST.FIPS.197-upd1.pdf](NIST.FIPS.197-upd1.pdf) | NIST FIPS 197, *Advanced Encryption Standard (AES)*, updated May 2023 (AES-128/192/256; also the GF(2^8) reduction polynomial 0x11B) | [pkg/seal](../../pkg/seal), [pkg/crypto/shamir](../../pkg/crypto/shamir) | — |
| [nistspecialpublication800-38d.pdf](nistspecialpublication800-38d.pdf) | NIST SP 800-38D, *Recommendation for Block Cipher Modes of Operation: Galois/Counter Mode (GCM) and GMAC*, November 2007 (AES-GCM and its invocation limit) | [pkg/seal](../../pkg/seal) | — |
| [rfc8439.txt](rfc8439.txt) | RFC 8439, *ChaCha20 and Poly1305 for IETF Protocols*, June 2018 | [pkg/seal](../../pkg/seal) | — |
| [draft-irtf-cfrg-xchacha-03.txt](draft-irtf-cfrg-xchacha-03.txt) | draft-irtf-cfrg-xchacha, *XChaCha: eXtended-nonce ChaCha and AEAD_XChaCha20_Poly1305* (expired Internet-Draft) | [pkg/seal](../../pkg/seal) | -03 (January 2020) |
| [rfc5869.txt](rfc5869.txt) | RFC 5869, *HMAC-based Extract-and-Expand Key Derivation Function (HKDF)*, May 2010 | [pkg/seal](../../pkg/seal) | — |
| [rfc2104.txt](rfc2104.txt) | RFC 2104, *HMAC: Keyed-Hashing for Message Authentication*, February 1997 | [pkg/seal](../../pkg/seal) | — |
| [NIST.FIPS.180-4.pdf](NIST.FIPS.180-4.pdf) | NIST FIPS 180-4, *Secure Hash Standard (SHS)*, August 2015 (SHA-256 under HKDF, HMAC and PBKDF2) | [pkg/seal](../../pkg/seal) | — |
| [rfc9106.txt](rfc9106.txt) | RFC 9106, *Argon2 Memory-Hard Function for Password Hashing and Proof-of-Work Applications*, September 2021 (Argon2id, non-FIPS build) | [pkg/seal](../../pkg/seal) | — |
| [rfc8018.txt](rfc8018.txt) | RFC 8018, *PKCS #5: Password-Based Cryptography Specification Version 2.1*, January 2017 (PBKDF2) | [pkg/seal](../../pkg/seal) | — |
| [nistspecialpublication800-132.pdf](nistspecialpublication800-132.pdf) | NIST SP 800-132, *Recommendation for Password-Based Key Derivation, Part 1: Storage Applications*, December 2010 (PBKDF2 as the FIPS build's KDF) | [pkg/seal](../../pkg/seal) | — |
| [NIST.FIPS.140-3.pdf](NIST.FIPS.140-3.pdf) | NIST FIPS 140-3, *Security Requirements for Cryptographic Modules*, March 2019 (`RequireFIPS`, the `fips` build) | [pkg/seal](../../pkg/seal), [pkg/internal/transport](../../pkg/internal/transport) | — |
| not copied: the paper is published by the ACM and is not freely redistributable | Shamir, *How to Share a Secret*, Communications of the ACM 22(11):612–613, 1979, <https://doi.org/10.1145/359168.359176> | [pkg/crypto/shamir](../../pkg/crypto/shamir) | — |
| [rfc4648.txt](rfc4648.txt) | RFC 4648, *The Base16, Base32, and Base64 Data Encodings*, October 2006 (§4 base64, the share encoding) | [pkg/crypto/shamir](../../pkg/crypto/shamir) | — |
| [rfc7143.txt](rfc7143.txt) | RFC 7143, *Internet Small Computer System Interface (iSCSI) Protocol (Consolidated)*, April 2014 (§13.1: the CRC32C polynomial 0x11EDC6F41) | [pkg/logdb/waldb](../../pkg/logdb/waldb), [pkg](../../pkg) (the host identity file) | — |

The CRC32C polynomial is Castagnoli, Brauer and Herrmann, *Optimization of
Cyclic Redundancy-Check Codes with 24 and 32 Parity Bits*, IEEE Transactions on
Communications 41(6), 1993. That paper is not freely redistributable, so the
copy here is RFC 7143, which specifies the same polynomial and cites the paper.

RFC 9846 replaces RFC 8446 and keeps the TLS 1.3 wire version. The results below
say which of the requirements it adds apply to go-quicraft, and what shows that
each of those is met.

## Updates and verified errata

A pinned RFC is read together with the RFCs that update it and with its verified
technical errata. This table lists both, as the
[RFC Editor](https://www.rfc-editor.org/) publishes them; an RFC that is not
listed has neither. An updating RFC is named because it updates the pinned
document; [Results](#results) says which of them apply to go-quicraft.

| Pinned RFC | Updated by | Verified technical errata | What they concern |
|---|---|---|---|
| [RFC 9000](https://www.rfc-editor.org/errata/rfc9000) | — | 6811, 7861, 8240, 9274, 9281 | 6811: first sequence number in NEW_CONNECTION_ID; 7861: invalid Retry tokens; 8240: CONNECTION_CLOSE does not count toward congestion control; 9274: wording of the error code registry; 9281: packet number length in the sample algorithm |
| [RFC 9001](https://www.rfc-editor.org/errata/rfc9001) | — | 9272 | §5.4.3 defines header protection, not packet protection |
| [RFC 8446](https://www.rfc-editor.org/errata/rfc8446) | — (replaced by RFC 9846) | 5483, 5868, 6123, 6142, 6146, 7250, 7303, 8423, 8795, 8799, 8803 | 5483: X25519 and X448 public values; 5868: ECDSA signature encoding; 6123: only client authentication is optional; 6142, 7250, 8799: session tickets; 6146: the selected version in early data; 7303: `close_notify` is sent as a warning; 8423: minimum size of the ClientHello extensions; 8795: CertificateRequest after the handshake; 8803: PSK binders |
| [RFC 9846](https://www.rfc-editor.org/errata/rfc9846) | — | 9040 | version negotiation without `supported_versions` |
| [RFC 7301](https://www.rfc-editor.org/errata/rfc7301) | RFC 8447 | — | IANA registries for TLS |
| [RFC 7748](https://www.rfc-editor.org/errata/rfc7748) | — | 4730, 7625 | 4730: curve448 base point; 7625: XOR notation in the ladder |
| [RFC 5280](https://www.rfc-editor.org/errata/rfc5280) | RFC 6818, 8398, 8399, 9549, 9598, 9608, 9618, 9925, 10007 | 5802, 5938, 6414, 7661, 9259 | RFC 6818: general updates to the profile; RFC 9549 and 9598 (which replace 8399 and 8398): internationalized names and email addresses; RFC 9608: no revocation available; RFC 9618: policy validation; RFC 9925: unsigned certificates; RFC 10007: key usage in CRL validation; 5802, 6414: extended key usage comments; 5938: names bound by path validation; 7661: cross-certification; 9259: failure of step 6.1.5 (f) |
| [RFC 6960](https://www.rfc-editor.org/errata/rfc6960) | RFC 8954, 9654 | 6165, 6166, 6167, 7961, 7962 | RFC 9654 (which replaces 8954): the nonce extension; 6165, 6166, 6167: what `KeyHash` covers; 7961, 7962: ASN.1 modules |
| [RFC 8439](https://www.rfc-editor.org/errata/rfc8439) | — | 5689, 5989, 6025, 7880 | 5689, 5989, 7880: block bounds and concatenation in the pseudocode; 6025: integer size for Poly1305 arithmetic |
| [RFC 2104](https://www.rfc-editor.org/errata/rfc2104) | RFC 6151 | — | security considerations for MD5 and HMAC-MD5 |
| [RFC 8018](https://www.rfc-editor.org/errata/rfc8018) | RFC 9579, 9879 | 5808, 5809 | RFC 9879 (which replaces 9579): PBMAC1 in PKCS #12; 5808, 5809: ASN.1 module syntax |

### Results

Except for RFC 10007, each updating RFC and each erratum above was compared with
the code: with go-quicraft, and with the Go standard library, quic-go and
golang.org/x/crypto at the versions [go.mod](../../go.mod) pins. A result names the
test that shows it. "By quic-go" and the like mean that the library alone decides
the behaviour, so there is no test here.

RFC 10007 has no result here yet.

| RFC | Requirement or erratum | Result |
|---|---|---|
| RFC 9846 | §4.3.8: a client uses no key share on two connections | applies, met: `TestClientKeySharesFresh_QUIC` |
| RFC 9846 | §4.3.8: a server uses no key share on two connections | applies, met: `TestUpdatingRFCs_KeyShareReuse` |
| RFC 9846 | §4.3.8: client and server permit a peer that reuses its share | applies, met: `TestUpdatingRFCs_ReusedShareHandshakes`; see [reused key shares](#reused-key-shares) |
| RFC 9846 | §4.7.1: a client without resumption ignores tickets | applies, met: `TestUpdatingRFCs_ProductionClientReceivesTicket` |
| RFC 9846 | §5.5: keys change before the usage limit | does not apply: the limit counts TLS records, and QUIC protects packets in their place (RFC 9001 §5); see [packet limits](#packet-limits) |
| RFC 9846 | §4.7.3: limit on the number of KeyUpdate messages | does not apply: QUIC forbids the message (RFC 9001 §6) |
| RFC 9846 | §6.2: `general_error` | does not apply: the alert is optional, and go-quicraft chooses no alert |
| RFC 9846 | 9040 | applies, met: `TestUpdatingRFCs_ClientHelloWithoutSupportedVersions` |
| RFC 8446 | 5483, 5868, 8423, 8795 | apply, met by crypto/tls, crypto/ecdh and crypto/ecdsa |
| RFC 8446 | 6123 | applies, met: `TestListenerRefusesUnauthenticatedClients` |
| RFC 8446 | 7250 | applies, met: `TestUpdatingRFCs_ProductionClientReceivesTicket` |
| RFC 8446 | 6142, 8799, 8803 | do not apply, no tickets or PSKs: `TestMTLSConfig_NoTicketsNoCache` |
| RFC 8446 | 6146 | does not apply, no early data: `TestEarlyData_ListenerConfigLeavesItOff` |
| RFC 8446 | 7303 | does not apply: QUIC does not close with `close_notify` |
| RFC 9000 | 6811, 7861, 8240, 9281 | apply, met by quic-go |
| RFC 9000, RFC 9001 | 9274; 9272 | do not apply: wording only |
| RFC 7301 | RFC 8447 | does not apply: rules for IANA registries |
| RFC 7748 | 4730, 7625 | do not apply: curve448 is not used; notation only |
| RFC 5280 | RFC 6818 | does not apply: rules for the CA and scope notes |
| RFC 5280 | RFC 8398, 9598 | do not apply: no email address is read from a certificate |
| RFC 5280 | RFC 8399, 9549: comparison of DNS names and of name constraints | apply, met by the certificate check: `TestUpdatingRFCs_InternationalizedNames`; see [internationalized names](#internationalized-names) |
| RFC 5280 | RFC 8399, 9549: email addresses, domain components and display of names | do not apply: no email address or domain component is read from a certificate, and there is no user interface |
| RFC 5280 | RFC 9608 §4: a `noRevAvail` leaf | applies, met: `TestCRLIssuerCoverage_NoRevAvailLeafCheckedAsAnyOther`; the RFC allows leaving the revocation check out, and go-quicraft keeps it |
| RFC 5280 | RFC 9608 §3: `noRevAvail` together with a CA flag, a CRL location or an OCSP location makes a certificate invalid | applies, met: `TestNoRevAvailContradiction_RefusedInHandshake`; both sides of a handshake refuse the combination, also without a revocation check, in every certificate of the chain but the trust anchor |
| RFC 5280 | RFC 9618 | applies, met by crypto/x509 |
| RFC 5280 | RFC 9925 §4: an unsigned certificate is refused | applies, met: `TestUpdatingRFCs_LeafRefusedInHandshake` |
| RFC 5280 | 9259 | applies, met: `TestUpdatingRFCs_LeafRefusedInHandshake` |
| RFC 5280 | 5802, 5938, 6414, 7661 | do not apply: comments, wording and a definition |
| RFC 6960 | RFC 8954, 9654 | do not apply: the nonce is optional and not sent; the age of a response is checked instead, `TestValidateOCSPFreshness` |
| RFC 6960 | 6165, 6166, 6167 | do not apply: a responder is not chosen by its `KeyHash` |
| RFC 6960 | 7961, 7962 | do not apply: text of the ASN.1 modules |
| RFC 8439 | 5689, 5989, 6025, 7880 | do not apply: pseudocode and advice for an implementation; golang.org/x/crypto implements the cipher |
| RFC 2104 | RFC 6151 | does not apply: MD5 is not used |
| RFC 8018 | RFC 9579, 9879 | do not apply: PKCS #12 is not used |
| RFC 8018 | 5808, 5809 | do not apply: text of the ASN.1 module |

#### Reused key shares

`TestUpdatingRFCs_ReusedShareHandshakes` has a peer that sends the same key share
on two QUIC connections. The running production listener completes both
handshakes, and so does the production dial. Each side verifies the certificate of
the other. The test reads the shares from the packets: those of the peer are equal,
and those of go-quicraft differ.

- The result holds for the hybrid group that a build prefers and for the ECDH
  group in it: X25519MLKEM768 and X25519 in a standard build, SecP256r1MLKEM768
  and P-256 in a `-tags fips` build. The other groups of the build are not tested.
- A client can reuse a whole hybrid share. A server can reuse only the ECDH part:
  the other part is an ML-KEM ciphertext for the client's key, which go-quicraft
  renews for each connection.
- The production client dials the same address both times. The first connection
  has ended before the second dial, which opens a connection of its own. While a
  connection to an address is open, a dial to it returns that connection, and no
  second handshake takes place. With identity pinning, that holds only when the
  peer of the open connection presented the identity the dial asks for.
  Otherwise the dial is refused while the identity that peer presented is still
  bound to a replica at the address. When it is not, the open connection is
  closed and the dial opens a new one. A refusal is remembered for one second:
  in that time, a further dial for the same address and identity can get the same
  refusal, also when the identity of the open connection is no longer bound.

#### Packet limits

RFC 9001 §6.6 limits the packets one key may protect (the confidentiality limit)
and the packets that may fail authentication (the integrity limit). This is what
the source of quic-go does at the pinned version; no test here shows it.

For the keys of 1-RTT packets:

- It starts a key update after 100 packets sent or received with the first key,
  and after 100,000 with each later one. The first update waits until the
  handshake is confirmed, and each later one until the peer has acknowledged a
  packet of the current key. The confidentiality limit for AES-GCM is 2^23
  packets.
- It has no hard stop at the confidentiality limit: while a key update is not
  possible, it goes on sending with the current key. The RFC requires an endpoint
  to stop using the connection then, so this requirement is not met.
- It counts the packets that fail authentication over all these keys, and closes
  the connection with AEAD_LIMIT_REACHED before the integrity limit of the cipher
  suite: 2^52 for AES-GCM, 2^36 for ChaCha20-Poly1305.

For Initial and Handshake keys:

- It does not count the packets it protects with them. The RFC requires a count
  for each key, so this requirement is not met.
- It counts the packets that fail authentication with each key, and closes the
  connection with AEAD_LIMIT_REACHED at 2^32 − 1 of them.

RFC 9001 §6.6 asks for one count of failed authentications over all keys of a
connection, Initial and Handshake keys included. quic-go does not keep one. It
counts each Initial, Handshake and 0-RTT key on its own
(`internal/handshake/aead.go`), and sets the limit of the 1-RTT count lower by
four times 2^32 − 1, the limits of two Initial keys, the Handshake key and the
0-RTT key (`internal/handshake/updatable_aead.go`). So the counts together do not
pass the integrity limit before the connection closes, as the RFC requires. This
follows from the source alone: no test checks the count over a whole connection.

#### Internationalized names

A certificate carries a host name with letters outside ASCII as A-labels
(`xn--…`). This is what the certificate check makes of a server name, with the
production TLS configuration. The test sets the name itself and uses no QUIC
dial, so it does not show how a dial resolves such a host or passes it on:

- Names are compared whole and without regard to case, A-labels included. A name
  constraint of a CA is compared label by label, also without regard to case.
- A U-label (`bücher.example`) is not converted and matches no certificate;
  configure the A-label.
- Any other name outside ASCII is refused in the same way, and so is a
  certificate that carries such a name without A-labels.
