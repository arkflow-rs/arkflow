#!/bin/sh
# Install the ArkFlow Agent (arkflow-agent) from an ArkFlow GitHub Release.
#
# Usage:
#   install.sh [--version vX.Y.Z] [--dir PATH] [--dry-run]
#
# - Resolves the platform to one of the four released targets
#   (Linux/macOS x x86_64/aarch64) and refuses anything else with a hint.
# - Downloads arkflow-agent-<version>-<target>.tar.gz plus its .sha256 from
#   the release, verifies the checksum, and copies the binary into the
#   install directory (default ${ARKFLOW_AGENT_INSTALL_DIR:-$HOME/.local/bin}).
# - Never uses sudo; if the directory is outside PATH it prints the export
#   line to add.
#
# Requires: sh, curl, tar, and sha256sum (Linux) or shasum (macOS).
set -eu

REPO=arkflow-rs/arkflow

usage() {
    echo "usage: install.sh [--version vX.Y.Z] [--dir PATH] [--dry-run]" >&2
    exit 2
}

VERSION=""
INSTALL_DIR="${ARKFLOW_AGENT_INSTALL_DIR:-$HOME/.local/bin}"
DRY_RUN=0
while [ $# -gt 0 ]; do
    case "$1" in
        --version)
            [ $# -ge 2 ] || usage
            VERSION="$2"
            shift 2
            ;;
        --dir)
            [ $# -ge 2 ] || usage
            INSTALL_DIR="$2"
            shift 2
            ;;
        --dry-run)
            DRY_RUN=1
            shift
            ;;
        --help|-h)
            usage
            ;;
        *)
            echo "unknown argument: $1" >&2
            usage
            ;;
    esac
done

# Map the running platform onto a released target triple.
OS=$(uname -s)
ARCH=$(uname -m)
case "$OS" in
    Linux) machine=unknown-linux-gnu ;;
    Darwin) machine=apple-darwin ;;
    *)
        echo "error: unsupported operating system '$OS'." >&2
        echo "The ArkFlow Agent publishes archives for Linux and macOS only." >&2
        echo "Build from source instead: cd tools/arkflow-agent && cargo build --locked --release" >&2
        exit 1
        ;;
esac
case "$ARCH" in
    x86_64|amd64) ARCH=x86_64 ;;
    aarch64|arm64) ARCH=aarch64 ;;
    *)
        echo "error: unsupported CPU architecture '$ARCH'." >&2
        echo "The ArkFlow Agent publishes x86_64 and aarch64 archives only." >&2
        echo "Build from source instead: cd tools/arkflow-agent && cargo build --locked --release" >&2
        exit 1
        ;;
esac
TARGET="${ARCH}-${machine}"

# Resolve the release version: an explicit --version wins; otherwise the
# latest published release.
if [ -z "$VERSION" ]; then
    LATEST_URL="https://api.github.com/repos/${REPO}/releases/latest"
    VERSION=$(curl -fsSL "$LATEST_URL" | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p')
    if [ -z "$VERSION" ]; then
        echo "error: could not resolve the latest release; pass --version v0.8.0 explicitly." >&2
        exit 1
    fi
fi
case "$VERSION" in
    v*) ;;
    *) VERSION="v$VERSION" ;;
esac
PLAIN_VERSION=${VERSION#v}

ARCHIVE="arkflow-agent-${PLAIN_VERSION}-${TARGET}.tar.gz"
BASE_URL="https://github.com/${REPO}/releases/download/${VERSION}"
ARCHIVE_URL="${BASE_URL}/${ARCHIVE}"
SHA_URL="${ARCHIVE_URL}.sha256"

if [ "$DRY_RUN" -eq 1 ]; then
    echo "target:      $TARGET"
    echo "version:     $VERSION"
    echo "archive:     $ARCHIVE_URL"
    echo "checksum:    $SHA_URL"
    echo "install dir: $INSTALL_DIR"
    exit 0
fi

if [ -z "$INSTALL_DIR" ]; then
    echo "error: install directory resolves to an empty path." >&2
    exit 1
fi

# Checksum tool availability (macOS ships shasum, Linux coreutils sha256sum).
if command -v sha256sum >/dev/null 2>&1; then
    SHA_TOOL="sha256sum"
elif command -v shasum >/dev/null 2>&1; then
    SHA_TOOL="shasum -a 256"
else
    echo "error: neither sha256sum nor shasum is available; install one and retry." >&2
    exit 1
fi

WORK=$(mktemp -d)
trap 'rm -rf -- "$WORK"' EXIT

echo "Downloading $ARCHIVE_URL"
curl -fSL --retry 2 -o "$WORK/$ARCHIVE" "$ARCHIVE_URL"
curl -fSL --retry 2 -o "$WORK/$ARCHIVE.sha256" "$SHA_URL"

# The release pipeline writes "<sha>  <archive>" in sha256sum format; strip
# the filename so the check works regardless of the current directory.
(cd "$WORK" && $SHA_TOOL -c "$ARCHIVE.sha256" >/dev/null) || {
    echo "error: checksum verification failed for $ARCHIVE; refusing to install." >&2
    exit 1
}

tar -xzf "$WORK/$ARCHIVE" -C "$WORK"
BINARY="$WORK/arkflow-agent-${PLAIN_VERSION}-${TARGET}/arkflow-agent"
if [ ! -f "$BINARY" ]; then
    echo "error: archive did not contain the arkflow-agent binary." >&2
    exit 1
fi

mkdir -p "$INSTALL_DIR"
mv "$BINARY" "$INSTALL_DIR/arkflow-agent"
chmod 755 "$INSTALL_DIR/arkflow-agent"
"$INSTALL_DIR/arkflow-agent" --version

case ":$PATH:" in
    *":$INSTALL_DIR:"*) ;;
    *)
        echo "note: $INSTALL_DIR is not in PATH. Add it with:"
        echo "  export PATH=\"$INSTALL_DIR:\$PATH\""
        ;;
esac
echo "Installed arkflow-agent $VERSION to $INSTALL_DIR/arkflow-agent"
