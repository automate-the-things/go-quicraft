### Changed

- transport: next to the `noRevAvail` extension, a node now also refuses an
  `Authority Information Access` extension with a malformed name in an entry.
  Before, it read only the type and the length of the name. Examples are a URI or
  a DNS name with a byte outside ASCII, an IP address that does not have 4 or 16
  bytes, and a directory name that is not a sequence of sets of attributes (RFC
  5280 section 4.2.1.6). The attributes of a relative name must be in DER order.
  A UTF8String, PrintableString, BMPString or UniversalString in an EDI party
  name must be in the encoding of its type. A value of any type in a directory
  name or an `otherName`, and an X.400 address, must consist of complete DER
  elements, with at most 16 constructed elements inside one another. An empty
  URI, DNS name or email address is still accepted. A certificate without
  `noRevAvail` is not affected. Before the upgrade, look at the names that
  `openssl x509 -noout -text -in cert.pem` prints under
  `Authority Information Access`. It prints most malformed names as raw
  bytes or as `<invalid length=...>`, but it prints a DNS name or a URI with a
  byte outside ASCII as it is. It does not show a wrong order of the attributes
  that it joins with `+` in a `DirName`, nor the contents of a name it prints as
  `<unsupported>`: ask your CA about those. Re-issue a certificate that has a
  malformed name, on the same key (#2042).

### Documentation

- The index of the pinned references says that, with identity pinning, a dial
  uses an open connection again only when its peer presented the requested
  identity, and that a refused dial is remembered for one second (#2042).
