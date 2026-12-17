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
  coverage (#1475). Publish one complete CRL per CA.
