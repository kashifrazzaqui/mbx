#!/bin/sh
# Auditable installer for mbx (agent-mbx) prebuilt binaries.
# Usage: curl -fsSL https://raw.githubusercontent.com/kashifrazzaqui/mbx/main/install.sh | sh
# Optional env vars:
#   MBX_VERSION      - release tag to install (default: latest release)
#   MBX_INSTALL_DIR  - install directory (default: ~/.local/bin)
#   MBX_SKILL_DIR    - agent skill install directory (default: ~/.agents/skills/mbx)
set -eu

REPO="kashifrazzaqui/mbx"
INSTALL_DIR="${MBX_INSTALL_DIR:-$HOME/.local/bin}"
SKILL_DIR="${MBX_SKILL_DIR:-$HOME/.agents/skills/mbx}"

OS="$(uname -s)"
ARCH="$(uname -m)"

case "$OS" in
  Darwin) OS_PART="apple-darwin" ;;
  Linux)  OS_PART="unknown-linux-gnu" ;;
  *)
    echo "error: unsupported OS '$OS' (mbx supports macOS and Linux)" >&2
    exit 1
    ;;
esac

case "$ARCH" in
  arm64|aarch64) ARCH_PART="aarch64" ;;
  x86_64|amd64)  ARCH_PART="x86_64" ;;
  *)
    echo "error: unsupported CPU architecture '$ARCH' (expected arm64/aarch64 or x86_64)" >&2
    exit 1
    ;;
esac

TARGET="${ARCH_PART}-${OS_PART}"

if [ -n "${MBX_VERSION:-}" ]; then
  VERSION="$MBX_VERSION"
else
  EFFECTIVE_URL="$(curl -fsSLI -o /dev/null -w '%{url_effective}' "https://github.com/${REPO}/releases/latest")"
  VERSION="${EFFECTIVE_URL##*/}"
  if [ -z "$VERSION" ] || [ "$VERSION" = "releases" ] || [ "$VERSION" = "latest" ]; then
    echo "error: could not resolve latest release tag from GitHub" >&2
    exit 1
  fi
fi

ARCHIVE="mbx-${VERSION}-${TARGET}.tar.gz"
BASE_URL="https://github.com/${REPO}/releases/download/${VERSION}"

TMPDIR="$(mktemp -d)"
trap 'rm -rf "$TMPDIR"' EXIT INT TERM

echo "Downloading ${ARCHIVE}..."
curl -fsSL "${BASE_URL}/${ARCHIVE}" -o "${TMPDIR}/${ARCHIVE}"
curl -fsSL "${BASE_URL}/SHA256SUMS.txt" -o "${TMPDIR}/SHA256SUMS.txt"

EXPECTED="$(awk -v f="$ARCHIVE" '$2 == f { print $1 }' "${TMPDIR}/SHA256SUMS.txt")"
if [ -z "$EXPECTED" ]; then
  echo "error: checksum entry for '${ARCHIVE}' not found in SHA256SUMS.txt" >&2
  exit 1
fi

if command -v sha256sum >/dev/null 2>&1; then
  ACTUAL="$(sha256sum "${TMPDIR}/${ARCHIVE}" | awk '{ print $1 }')"
elif command -v shasum >/dev/null 2>&1; then
  ACTUAL="$(shasum -a 256 "${TMPDIR}/${ARCHIVE}" | awk '{ print $1 }')"
else
  echo "error: neither sha256sum nor shasum found to verify download" >&2
  exit 1
fi

if [ "$EXPECTED" != "$ACTUAL" ]; then
  echo "error: SHA-256 mismatch for ${ARCHIVE} (expected ${EXPECTED}, got ${ACTUAL})" >&2
  exit 1
fi

tar -xzf "${TMPDIR}/${ARCHIVE}" -C "${TMPDIR}"
mkdir -p "$INSTALL_DIR"
install -m 755 "${TMPDIR}/mbx" "${INSTALL_DIR}/mbx"
install -m 755 "${TMPDIR}/agent-mbx" "${INSTALL_DIR}/agent-mbx"

if [ -f "${TMPDIR}/SKILL.md" ]; then
  mkdir -p "$SKILL_DIR"
  install -m 644 "${TMPDIR}/SKILL.md" "${SKILL_DIR}/SKILL.md"
fi

echo "Installed mbx ${VERSION} to ${INSTALL_DIR}/mbx (and ${INSTALL_DIR}/agent-mbx)"

case ":${PATH}:" in
  *":${INSTALL_DIR}:"*) ;;
  *)
    echo ""
    echo "Add ${INSTALL_DIR} to your PATH to run 'mbx' directly:"
    echo "  export PATH=\"${INSTALL_DIR}:\$PATH\""
    ;;
esac
