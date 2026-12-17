### Security

- Under enforcement, a CRL reload now checks each file's CRL signatures as
  soon as the file is read, so a file signed by no configured CA marks the
  revocation set not current before a later file is read (#1475).
- In a CRL file, a begin marker that does not start a line is text inside
  the block before it, also after a cut-off block: the CRL that follows it
  is not loaded (#1475). Start each PEM block on a line of its own.
