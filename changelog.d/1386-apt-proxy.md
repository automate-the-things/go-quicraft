### Changed

- Benchmark images use the apt cache (#1386): `perfcompare` passes
  `DEVCACHE_APT_PROXY`, when set, to `docker build` as the `APT_PROXY` build
  arg, and the quicraft, dragonboat, etcd and openraft Dockerfiles point apt at
  it for their runtime-stage install. The setting is removed in the same layer,
  so it never stays in the image. With the variable unset the builds run as
  before.
