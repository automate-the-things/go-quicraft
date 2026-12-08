### Changed

- Tool pins (#1202): golang.org/x/tools v0.52.0 -> v0.53.0 for the gosec
  build (`XTOOLS_VERSION` in `scripts/tool-pins.sh`), and the root module's
  indirect requirements golang.org/x/tools v0.52.0 -> v0.53.0 and
  golang.org/x/mod v0.42.0 -> v0.43.0, which x/tools v0.53.0 needs.
