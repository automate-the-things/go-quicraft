### Security

- ci: the release gates and the nightly run install Trivy, where the scan
  action is not available, from the pinned release and compare the archive with
  its published SHA-256 first (Refs #1961). Before, they piped an installer from
  a moving branch to a shell.
