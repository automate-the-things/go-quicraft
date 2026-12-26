#!/usr/bin/env bash
# install-trivy: installs the trivy release binary at one exact version.
#
# Usage: scripts/install-trivy.sh <install-dir> [version]
#   Without a version it takes TRIVY_VERSION from scripts/tool-pins.sh, the one
#   pin. Linux on x86_64 and arm64 only.
#
# Checked: the archive's SHA-256 against the one line for it in the checksum
# file of the same release, before anything is unpacked. Nothing downloaded
# runs here. Not checked: who made the release. The checksum file comes from
# the same place as the archive, so this is no signature check: it finds a
# damaged or mixed-up download, not a release replaced together with its
# checksums.
set -euo pipefail

fail() {
  echo "FAIL: install-trivy: $*" >&2
  exit 1
}

if [ $# -lt 1 ] || [ $# -gt 2 ] || [ -z "$1" ]; then
  fail "usage: scripts/install-trivy.sh <install-dir> [version]"
fi
dir=$1

if [ $# -eq 2 ]; then
  version=$2
else
  pins="$(dirname -- "${BASH_SOURCE[0]}")/tool-pins.sh"
  unset TRIVY_VERSION
  # shellcheck source=/dev/null
  . "$pins"
  version=${TRIVY_VERSION:-}
fi
version=${version#v}
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || fail "version '$version' is not X.Y.Z"

platform="$(uname -s)/$(uname -m)"
case "$platform" in
  Linux/x86_64) asset=Linux-64bit ;;
  Linux/aarch64 | Linux/arm64) asset=Linux-ARM64 ;;
  *) fail "no pinned trivy for $platform, only for Linux on x86_64 and arm64" ;;
esac

archive="trivy_${version}_${asset}.tar.gz"
checksums="trivy_${version}_checksums.txt"
release="https://github.com/aquasecurity/trivy/releases/download/v${version}"

tmp=$(mktemp -d)
trap 'rm -rf -- "${tmp:?}"' EXIT

for file in "$archive" "$checksums"; do
  curl -sSfL --proto '=https' --tlsv1.2 -o "${tmp:?}/${file:?}" "$release/$file" ||
    fail "cannot download $release/$file"
done

found=0
sum=
while read -r hash name _ || [ -n "$hash" ]; do
  if [ "$name" = "$archive" ]; then
    found=$((found + 1))
    sum=$hash
  fi
done < "${tmp:?}/${checksums:?}"
[ "$found" -eq 1 ] || fail "$checksums has $found lines for $archive, want 1"
[[ $sum =~ ^[0-9a-f]{64}$ ]] || fail "$checksums has no SHA-256 for $archive"

(cd -- "${tmp:?}" && printf '%s  %s\n' "$sum" "$archive" | sha256sum -c -) >&2 ||
  fail "$archive does not match its published SHA-256"

mkdir -- "${tmp:?}/unpacked"
tar -xzf "${tmp:?}/${archive:?}" -C "${tmp:?}/unpacked" --no-same-owner trivy ||
  fail "$archive has no file trivy"
mkdir -p -- "$dir"
install -m 0755 -T -- "${tmp:?}/unpacked/trivy" "${dir:?}/trivy"
echo "trivy $version installed in $dir"
