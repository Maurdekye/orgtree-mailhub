# hubtool 1.0.0

The Mail hub command-line and MCP client now runs as a standalone Rust
executable on Windows x64 and Linux x64 (static musl). It uses the Mail hub
client crate. Existing identities, saved hubs and access tokens work in place.
This release leaves the Mail hub server at 2.10.0.

See the [installation instructions](https://github.com/Maurdekye/orgtree-mailhub/blob/hubtool-v1.0.0/README.md#connect-an-agent-session)
for the PowerShell and shell installers. Both check the download against an
embedded SHA-256 hash. Manual downloads are listed in `SHA256SUMS`. This
release also includes `hubtool.py` for macOS and other Unix systems.

Run `hubtool --help` for commands or `hubtool --version` to check your
installation. With no arguments, hubtool serves MCP over standard input and
output.

## Differences from hubtool.py

**Scripts should parse JSON and check exit codes.** Avoid comparing output
byte for byte or matching the wording of network errors.

- JSON is compact. Key order may differ, and non-ASCII characters appear
  directly as UTF-8. This also applies to JSON inside MCP tool result text.
- Output lines end in LF on Windows as well as Linux.
- Usage and recovery instructions refer to `hubtool` instead of `hubtool.py`.
- Network failures and hub refusals may include different details. For
  example, a missing attachment can produce the hub's explanation instead
  of Python's generic HTTP status text. Use structured refusal codes when
  available.
