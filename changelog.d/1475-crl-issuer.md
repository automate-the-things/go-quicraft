### Security

- Under revocation enforcement, a mode that consults CRLs now refuses a peer
  certificate whose issuer signed none of the loaded CRLs, with the new
  `ErrNoCRLForIssuer`, instead of reporting it not revoked (#1475). Upgrade
  note: a deployment that trusts two issuers but configures a CRL file for
  only one must add the second issuer's CRL file to `CRLPaths` before
  upgrading. Otherwise that issuer's peers are refused, and their live
  sessions close at the next 30-second revocation check.
