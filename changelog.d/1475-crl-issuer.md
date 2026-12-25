### Security

- Under revocation enforcement, a mode that consults CRLs now refuses a peer
  certificate whose issuer signed none of the loaded CRLs, with the new
  `ErrNoCRLForIssuer`, instead of reporting it not revoked (#1475). Upgrade
  note: a deployment that trusts two issuers but configures a CRL file for
  only one must load the second issuer's CRL before upgrading, as a file in
  `CRLPaths` or as another PEM block in a configured file. Otherwise that issuer's peers are refused, and their live
  sessions close at the next 30-second revocation check.
- A CRL now matches its CA by the exact DER bytes of its issuer name against
  the CA's subject, plus the CA's signature, as Go matches a leaf to its CA
  (#1475). Upgrade note: a CA reissued with a differently encoded subject
  needs a CRL signed under the new encoding.
- A CRL, or a CRL entry, carrying a critical extension the checker does not
  handle, such as the Issuing Distribution Point of a partitioned CRL, is now
  refused at load with the new `*CRLCriticalExtensionError`
  (`ErrCRLUnhandledCriticalExtension`) and never counts as its issuer's
  coverage (#1475). A delta CRL, a CRL with an Issuing Distribution Point,
  or a CRL with an indirect entry is refused with the new
  `*CRLScopeExtensionError` (`ErrCRLScopeExtension`) whatever the
  extension's critical bit. Publish one complete CRL per CA.
- A failed CRL reload keeps the revocations of every complete CRL a
  configured CA signed, so in OCSP mode a refused CRL at startup no longer
  drops the revocations of the other configured CRLs (#1475). A CRL refused
  for its scope adds no revocation, and an entry with reason removeFromCRL
  is never a revocation.
- The three errors named above are internal: they appear in error text and
  logs, and callers cannot match them with `errors.Is` or `errors.As`.
- A CRL file with an unparsable block now counts as failed while its valid
  blocks' revocations are kept (#1475).
- Under enforcement, a CRL reload marks the revocation set not current at
  its first failed file, not after the last file is read (#1475).
- The transport's first CRL load now completes before its listener starts,
  so every inbound handshake is judged against it (#1475).
