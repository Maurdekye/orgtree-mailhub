<#
install-hubtool.ps1: connect the Claude Code and Codex sessions on this
computer to an orgtree mail hub with hubtool, the Rust mail hub client.

    irm https://github.com/Maurdekye/orgtree-mailhub/releases/latest/download/install-hubtool.ps1 | iex

The hub address is asked for. To give it up front, or to uninstall:

    & ([scriptblock]::Create((irm <the same url>))) -Hub home-pc:7371
    & ([scriptblock]::Create((irm <the same url>))) -Uninstall

($env:HUBTOOL_HUB = 'home-pc:7371' before the first form works too.)

This file is a thin wrapper: it downloads the installer of the hubtool
release pinned below ($HubtoolTag) and runs it with the same arguments. That
installer verifies hubtool.exe against the checksum it was released with,
registers it as the "mailhub" MCP server and pre-approves its tools.
#>
param(
    [string]$Hub = $env:HUBTOOL_HUB,
    [switch]$Uninstall
)

function Install-OrgtreeHubtoolRelease {
    param([string]$Hub, [switch]$Uninstall)

    # The hubtool release this Mail hub release installs: the version in
    # hubtool/Cargo.toml (tools/hubtool-assets.py --check keeps them equal).
    $HubtoolTag = 'hubtool-v1.2.0'
    $Base = if ($env:HUBTOOL_BASE_URL) { $env:HUBTOOL_BASE_URL.TrimEnd('/') }
            else { "https://github.com/Maurdekye/orgtree-mailhub/releases/download/$HubtoolTag" }
    $ProgressPreference = 'SilentlyContinue'
    try {
        $text = Invoke-RestMethod -UseBasicParsing "$Base/install-hubtool.ps1"
    } catch {
        Write-Host "install-hubtool: could not download $Base/install-hubtool.ps1 ($($_.Exception.Message))" -ForegroundColor Red
        return
    }
    & ([scriptblock]::Create($text)) -Hub $Hub -Uninstall:$Uninstall
}

Install-OrgtreeHubtoolRelease -Hub $Hub -Uninstall:$Uninstall
