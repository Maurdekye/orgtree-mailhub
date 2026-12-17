#!/bin/sh
# Install the verified hubtool executable for Linux x86-64, macOS arm64 or
# macOS x86-64. Registers mailhub in Claude Code and Codex and pre-approves
# this server only. Other systems get instructions to build it from source.
set -eu
SERVER=mailhub

say() { printf '%s\n' "$*"; }
fail() { printf 'install-hubtool: %s\n' "$*" >&2; }

download() {
    if command -v curl >/dev/null 2>&1; then
        curl -fsSL "$1" -o "$2"
    elif command -v wget >/dev/null 2>&1; then
        wget -qO "$2" "$1"
    else
        fail "neither curl nor wget is available"
        return 1
    fi
}

# The SHA-256 of a file, with sha256sum or, where there is none (macOS
# before 15), shasum -a 256.
sha256() {
    if command -v sha256sum >/dev/null 2>&1; then
        hash=$(sha256sum < "$1")
    elif command -v shasum >/dev/null 2>&1; then
        hash=$(shasum -a 256 < "$1")
    else
        fail "neither sha256sum nor shasum is available"
        return 1
    fi
    printf '%s' "${hash%% *}"
}

# One field of the JSON `hubtool defaulthub` printed, '' when absent.
field() {
    printf '%s' "$1" | "$DEST" --installer-field "$2"
}

# Sessions use the mailhub tools without asking each time (the user's
# choice): hubtool writes the one setting a client reads for that. Sets
# APPROVAL_ERROR ('' when it worked), APPROVAL_CHANGED (yes or '') and
# APPROVAL_FILE.
approve() {
    res=$("$DEST" preapprove "$@" 2>/dev/null) || true
    APPROVAL_ERROR=$(field "$res" error)
    APPROVAL_CHANGED=$(field "$res" changed)
    APPROVAL_FILE=$(field "$res" file)
    if [ -z "$APPROVAL_ERROR" ] && [ -z "$(field "$res" client)" ]; then
        APPROVAL_ERROR="hubtool preapprove answered: $res"
    fi
}

uninstall() {
    APPROVAL_ERROR= APPROVAL_CHANGED= APPROVAL_FILE=
    if [ -f "$DEST" ]; then
        approve claude --remove
    fi
    if command -v claude >/dev/null 2>&1; then
        claude mcp remove -s user "$SERVER" >/dev/null 2>&1 || true
        say "Claude Code: removed the $SERVER MCP server."
    fi
    if [ -n "$APPROVAL_CHANGED" ]; then
        say "Claude Code: removed the pre-approval of the $SERVER tools from $APPROVAL_FILE."
    elif [ -n "$APPROVAL_ERROR" ]; then
        fail "Claude Code: the pre-approval of the $SERVER tools stays: $APPROVAL_ERROR"
    fi
    if command -v codex >/dev/null 2>&1; then
        codex mcp remove "$SERVER" >/dev/null 2>&1 || true
        say "Codex: removed the $SERVER MCP server and the pre-approval of its tools."
    fi
    if [ -d "$DIR" ]; then
        rm -f "$DEST"
        say "Removed $DEST."
    fi
    say "Kept $HOME/.orgtree/hub-clients: it holds your hub identities (the secrets"
    say "of your addresses) and the hub address. Delete it too if you no longer want them."
}

# No release build for this system: how to build and register it by hand.
from_source() {
    fail "there is no hubtool release build for $(uname -s) $(uname -m)."
    say "Build it from source with Rust (https://rustup.rs), then register it:"
    say "  git clone https://github.com/Maurdekye/orgtree-mailhub"
    say "  cargo install --locked --path orgtree-mailhub/hubtool"
    say "  ~/.cargo/bin/hubtool defaulthub <hub address>"
    say "  claude mcp add -s user $SERVER -- ~/.cargo/bin/hubtool"
    say "  ~/.cargo/bin/hubtool preapprove claude"
    say "  codex mcp add $SERVER -- ~/.cargo/bin/hubtool"
    say "  ~/.cargo/bin/hubtool preapprove codex"
    say "Nothing was changed."
}

main() {
    HUB=${HUBTOOL_HUB:-}
    UNINSTALL=
    while [ $# -gt 0 ]; do
        case "$1" in
            --hub) [ $# -ge 2 ] || { fail "--hub needs an address"; exit 2; }
                   HUB=$2; shift ;;
            --hub=*) HUB=${1#--hub=} ;;
            --uninstall) UNINSTALL=1 ;;
            -h|--help) say "usage: install-hubtool.sh [--hub <address>] [--uninstall]"
                       say "  installs hubtool in ~/.orgtree/hubtool and registers it as the"
                       say "  \"$SERVER\" MCP server with Claude Code and/or Codex"
                       exit 0 ;;
            *) fail "unknown option: $1 (use --hub <address> or --uninstall)"; exit 2 ;;
        esac
        shift
    done
    [ -n "${HOME:-}" ] || { fail "HOME is not set"; exit 1; }
    BASE=${HUBTOOL_BASE_URL:-https://github.com/Maurdekye/orgtree-mailhub/releases/download/@TAG@}
    BASE=${BASE%/}
    DIR=$HOME/.orgtree/hubtool
    DEST=$DIR/hubtool
    case "$(uname -s) $(uname -m)" in
        "Linux x86_64") asset=hubtool-linux-x64; HUBTOOL_SHA256=@LINUX_SHA@ ;;
        "Darwin arm64") asset=hubtool-macos-arm64; HUBTOOL_SHA256=@MACOS_ARM64_SHA@ ;;
        "Darwin x86_64") asset=hubtool-macos-x64; HUBTOOL_SHA256=@MACOS_X64_SHA@ ;;
        *) asset=; HUBTOOL_SHA256= ;;
    esac

    if [ -n "$UNINSTALL" ]; then
        uninstall
        exit 0
    fi
    if [ -z "$asset" ]; then
        from_source
        exit 1
    fi

    # Program: downloaded beside its final place, checked, then moved over it.
    mkdir -p "$DIR"
    tmp=$(mktemp "$DIR/.download.XXXXXXXX")
    if ! download "$BASE/$asset" "$tmp"; then
        rm -f "$tmp"
        fail "could not download $BASE/$asset"
        exit 1
    fi
    sha=$(sha256 "$tmp") || { rm -f "$tmp"; exit 1; }
    if [ "$sha" != "$HUBTOOL_SHA256" ]; then
        rm -f "$tmp"
        fail "the downloaded $asset is not the one this installer was released with"
        say "(sha256 $sha, expected $HUBTOOL_SHA256). A new release may have come out a"
        say "moment ago: run the command again. Nothing was changed."
        exit 1
    fi
    chmod 755 "$tmp"
    mv -f "$tmp" "$DEST"

    # The hub address: --hub, else HUBTOOL_HUB, else ask (the current one is the default).
    set -- "$DEST"
    suggest=$("$DEST" --installer-default)
    command_text="\"$DEST\""
    if [ -z "$HUB" ]; then
        if (exec </dev/tty) 2>/dev/null; then
            printf 'Hub address (host, host:port or https://...) [%s]: ' "$suggest" >/dev/tty
            IFS= read -r HUB </dev/tty || HUB=
        else
            say "No hub address given and none can be asked for here; using $suggest."
        fi
        [ -n "$HUB" ] || HUB=$suggest
    fi
    if res=$("$DEST" defaulthub "$HUB" 2>/dev/null); then :; else
        why=$(field "$res" error)
        fail "the hub address was not set: ${why:-$res}"
        say "hubtool is installed; run this command again with a valid address."
        exit 1
    fi
    hub=$(field "$res" default_hub)
    if [ "$(field "$res" reachable)" = yes ]; then
        name=$(field "$res" hub_name)
        version=$(field "$res" hub_version)
        who=${name}${version:+${name:+, }version $version}
        hubline="$hub (it answers${who:+: $who})"
    else
        hubline="$hub (no answer from it right now; it is used once it answers)"
    fi
    note=$(field "$res" note)

    # The MCP server, registered with whichever client is installed, and its
    # tools pre-approved there.
    lines=
    notes=
    found=
    if command -v claude >/dev/null 2>&1; then
        found=1
        claude mcp remove -s user "$SERVER" >/dev/null 2>&1 || true
        if out=$(claude mcp add -s user "$SERVER" -- "$@" 2>&1); then
            approve claude
            if [ -z "$APPROVAL_ERROR" ]; then
                lines="$lines  Claude Code  the $SERVER MCP server is registered (user scope), its tools pre-approved
"
            else
                lines="$lines  Claude Code  the $SERVER MCP server is registered (user scope)
"
                notes="$notes  note         Claude Code will ask before each mailhub tool call: $APPROVAL_ERROR
"
            fi
        else
            fail "Claude Code refused the server: $out"
        fi
    fi
    if command -v codex >/dev/null 2>&1; then
        found=1
        codex mcp remove "$SERVER" >/dev/null 2>&1 || true
        if out=$(codex mcp add "$SERVER" -- "$@" 2>&1); then
            approve codex
            if [ -z "$APPROVAL_ERROR" ]; then
                lines="$lines  Codex        the $SERVER MCP server is registered, its tools pre-approved
"
            else
                lines="$lines  Codex        the $SERVER MCP server is registered
"
                notes="$notes  note         Codex will ask before each mailhub tool call: $APPROVAL_ERROR
"
            fi
        else
            fail "Codex refused the server: $out"
        fi
    fi

    say ""
    say "hubtool is installed."
    say "  hubtool      $DEST"
    say "  hub          $hubline"
    [ -z "$note" ] || say "  note         $note"
    printf '%s' "$lines$notes"
    if [ -z "$found" ]; then
        say ""
        say "Neither Claude Code nor Codex was found on PATH. Once one is installed,"
        say "run this command again, or register the server yourself:"
        say "  claude mcp add -s user $SERVER -- $command_text"
        say "  codex mcp add $SERVER -- $command_text"
        exit 0
    fi
    say ""
    say "Start a new Claude Code or Codex session: its mailhub tools are there. Ask it"
    say "to join the hub under a name of its own (hub_register), then hub_list,"
    say "hub_send, hub_read and hub_wait. Run this command again to update hubtool"
    say "or change the hub. To remove it:"
    say "  curl -fsSL $BASE/install-hubtool.sh | sh -s -- --uninstall"
}

main "$@"
