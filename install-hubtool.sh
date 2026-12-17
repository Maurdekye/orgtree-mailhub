#!/bin/sh
# install-hubtool.sh: connect the Claude Code and Codex sessions on this
# computer to an orgtree mail hub with hubtool, the Rust mail hub client.
#
#   curl -fsSL https://github.com/Maurdekye/orgtree-mailhub/releases/latest/download/install-hubtool.sh | sh
#
# The hub address is asked for. To give it up front, or to uninstall:
#
#   curl -fsSL <the same url> | sh -s -- --hub home-pc:7371
#   curl -fsSL <the same url> | sh -s -- --uninstall
#
# This file is a thin wrapper: it downloads the installer of the hubtool
# release pinned below (HUBTOOL_TAG) and runs it with the same arguments.
# That installer verifies the hubtool executable for Linux x86-64, macOS
# arm64 or macOS x86-64 against the checksums it was released with,
# registers it as the "mailhub" MCP server and pre-approves its tools; on
# any other system it explains how to build hubtool from source.
#
# Everything runs from main() on the last line, so a download cut short
# runs nothing.

set -eu

# The hubtool release this Mail hub release installs: the version in
# hubtool/Cargo.toml (tools/hubtool-assets.py --check keeps them equal).
HUBTOOL_TAG=hubtool-v1.0.1

main() {
    base=${HUBTOOL_BASE_URL:-https://github.com/Maurdekye/orgtree-mailhub/releases/download/$HUBTOOL_TAG}
    base=${base%/}
    tmp=$(mktemp "${TMPDIR:-/tmp}/install-hubtool.XXXXXXXX")
    trap 'rm -f "$tmp"' EXIT
    if command -v curl >/dev/null 2>&1; then
        curl -fsSL "$base/install-hubtool.sh" -o "$tmp" || {
            printf 'install-hubtool: could not download %s\n' "$base/install-hubtool.sh" >&2; exit 1; }
    elif command -v wget >/dev/null 2>&1; then
        wget -qO "$tmp" "$base/install-hubtool.sh" || {
            printf 'install-hubtool: could not download %s\n' "$base/install-hubtool.sh" >&2; exit 1; }
    else
        printf 'install-hubtool: neither curl nor wget is available\n' >&2
        exit 1
    fi
    status=0
    sh "$tmp" "$@" || status=$?
    exit "$status"
}

main "$@"
