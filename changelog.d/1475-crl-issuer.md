### Security

- Under revocation enforcement, a mode that consults CRLs now refuses a peer
  certificate whose issuer signed none of the loaded CRLs, with the new
  `ErrNoCRLForIssuer`, instead of reporting it not revoked (#1475). Upgrade
  note: a deployment that trusts two issuers but configures a CRL file for
  only one must load the second issuer's CRL before upgrading, as a file in
  `CRLPaths` or as another PEM block in a configured file. Otherwise that issuer's peers are refused, and their live
  sessions close at the next 30-second revocation check.
