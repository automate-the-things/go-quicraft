### Added

- `quicraft.ErrNoRevAvailContradiction` is the sentinel for a peer refused for
  a certificate that the next entry describes.
  `quicraft.NoRevAvailContradictionError` names the serial number of that
  certificate and what contradicts its `noRevAvail` extension. The error of a
  refused dial matches both (#2042).

### Changed

- transport: a node refuses a peer whose certificate has the `noRevAvail`
  extension together with the CA flag, a CRL distribution point, a freshest-CRL
  extension or an OCSP location. RFC 9608 section 3 makes such a certificate
  invalid. The rule holds for accepted and for dialed connections, with and
  without `RevocationConfig`, and for the intermediate certificates of the chain
  too. **A certificate that was accepted before can now be refused.** Before the
  upgrade, run `openssl x509 -noout -text -in cert.pem` on each leaf and
  intermediate certificate. When it lists `X509v3 No Revocation Available` (an
  older OpenSSL prints `2.5.29.56`), it must not also list `CA:TRUE`,
  `X509v3 CRL Distribution Points`, `X509v3 Freshest CRL` or an `OCSP` entry
  under `Authority Information Access`. Re-issue a certificate that does, on the
  same key (#2042).
