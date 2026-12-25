#!/bin/sh
# Install a pinned trivy whose SHA-256 was checked.
#
#   usage: scripts/install-trivy.sh <install-dir> [version]
#
# From the handbook, software/templates/github-actions/install-trivy.sh. One
# difference: the version comes from TRIVY_VERSION in scripts/tool-pins.sh,
# where every pinned tool version of this repository lives, not from a
# .trivy-version file.
#
# It replaces `curl .../install.sh | sh`, which ran a script from a branch that
# anyone who can change it controls, unread, on the release runner.
#
# The version is fixed, the archive is checked against the SHA-256 that the
# release publishes before anything is unpacked, and nothing that was
# downloaded runs as a script. The checksums come from the same origin as the
# archive, so this is no defence against a release whose both files were
# replaced. That needs a check of the sigstore bundle, and cosign.

set -eu

SCRIPT_DIR=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)

INSTALL_DIR=${1:-}
if [ -z "${INSTALL_DIR}" ]; then
	echo "usage: $0 <install-dir> [version]" >&2
	exit 2
fi

VERSION=${2:-}
if [ -z "${VERSION}" ]; then
	# shellcheck source=scripts/tool-pins.sh
	. "${SCRIPT_DIR}/tool-pins.sh"
	VERSION=${TRIVY_VERSION#v}
fi

# The version goes into a URL, so it must be a plain semantic version. The
# whole string is matched: grep would accept a second line after a good one.
case "${VERSION}" in
	*[!0-9.]*) plain=false ;;
	*) plain=true ;;
esac
if [ "${plain}" = false ] || ! printf '%s\n' "${VERSION}" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+$'; then
	echo "error: trivy version '${VERSION}' is not a bare semantic version (for example 0.77.0)" >&2
	exit 1
fi

for tool in curl tar sha256sum; do
	command -v "${tool}" > /dev/null 2>&1 || {
		echo "error: ${tool} is required and was not found" >&2
		exit 1
	}
done

OS=$(uname -s)
ARCH=$(uname -m)
case "${OS}:${ARCH}" in
	Linux:x86_64) ARTIFACT="trivy_${VERSION}_Linux-64bit.tar.gz" ;;
	Linux:aarch64 | Linux:arm64) ARTIFACT="trivy_${VERSION}_Linux-ARM64.tar.gz" ;;
	*)
		echo "error: unsupported platform ${OS}/${ARCH}: add its artifact name here" >&2
		exit 1
		;;
esac

# A trivy that is already there is replaced, whatever version it reports: the
# version a binary prints about itself proves nothing.
BASE_URL="https://github.com/aquasecurity/trivy/releases/download/v${VERSION}"
TMP=$(mktemp -d)
trap 'rm -rf -- "${TMP:?}"' EXIT
trap 'exit 1' INT TERM

echo "downloading trivy ${VERSION} (${ARTIFACT})"
curl -sSfL --proto '=https' --tlsv1.2 -o "${TMP}/${ARTIFACT}" "${BASE_URL}/${ARTIFACT}"
curl -sSfL --proto '=https' --tlsv1.2 -o "${TMP}/checksums.txt" "${BASE_URL}/trivy_${VERSION}_checksums.txt"

# Only the line of this artifact: with the whole list, sha256sum reports every
# other artifact as missing.
awk -v name="${ARTIFACT}" 'NF == 2 && $2 == name' "${TMP}/checksums.txt" > "${TMP}/expected.sha256"
if [ "$(wc -l < "${TMP}/expected.sha256")" -ne 1 ]; then
	echo "error: the published checksums do not list ${ARTIFACT} exactly once" >&2
	exit 1
fi
if ! (cd "${TMP}" && sha256sum --check --strict expected.sha256); then
	echo "error: CHECKSUM MISMATCH for ${ARTIFACT}: nothing is installed." >&2
	echo "       The download is not the file published for v${VERSION}. Run this again;" >&2
	echo "       if it happens again, treat it as an attack on the supply chain." >&2
	exit 1
fi

mkdir -p "${INSTALL_DIR}"
tar -xzf "${TMP}/${ARTIFACT}" -C "${TMP}" trivy
install -m 0755 "${TMP}/trivy" "${INSTALL_DIR}/trivy"
"${INSTALL_DIR}/trivy" --version
echo "trivy ${VERSION} installed at ${INSTALL_DIR}/trivy"
