### Changed

- Benchmark images use the apt cache (#1386): `perfcompare` passes
  `DEVCACHE_APT_PROXY`, when set, to `docker build` as the `apt_proxy` BuildKit
  secret (`--secret id=apt_proxy,env=DEVCACHE_APT_PROXY`), and the quicraft,
  dragonboat, etcd and openraft Dockerfiles mount it for their runtime-stage
  apt-get RUN only and point apt at it there. The proxy is never a build arg,
  so it never enters the image history, and the apt setting is removed in the
  same layer, so it never stays in the image. With the variable unset the
  builds run as before.
