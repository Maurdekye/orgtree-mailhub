# Install the verified x64 executable as the mailhub MCP server for Claude Code
# and Codex, pre-approving only this server. -Uninstall keeps hub identities.
param(
    [string]$Hub = $env:HUBTOOL_HUB,
    [switch]$Uninstall
)

function Install-OrgtreeHubtool {
    param([string]$Hub, [switch]$Uninstall)

    $HubtoolSha256 = '@WINDOWS_SHA@'
    $Base = if ($env:HUBTOOL_BASE_URL) { $env:HUBTOOL_BASE_URL.TrimEnd('/') }
            else { 'https://github.com/Maurdekye/orgtree-mailhub/releases/download/@TAG@' }
    $Server = 'mailhub'
    $UserHome = if ($env:USERPROFILE) { $env:USERPROFILE } else { $HOME }
    $Dir = Join-Path $UserHome '.orgtree\hubtool'
    $Dest = Join-Path $Dir 'hubtool.exe'
    $Identities = Join-Path $UserHome '.orgtree\hub-clients'
    $ErrorActionPreference = 'Continue'
    $ProgressPreference = 'SilentlyContinue'

    function Say([string]$Text) { Write-Host $Text }
    function Fail([string]$Text) { Write-Host "install-hubtool: $Text" -ForegroundColor Red }

    # A native program by name, never a .ps1 shim (a Restricted execution
    # policy would refuse to run one).
    function Find-Program([string]$Name) {
        Get-Command $Name -CommandType Application -ErrorAction SilentlyContinue |
            Where-Object { $_.Extension -in '.exe', '.cmd', '.bat' } |
            Select-Object -First 1
    }

    function Approve([string]$Client, [switch]$Remove) {
        $verb = @('preapprove', $Client)
        if ($Remove) { $verb += '--remove' }
        $text = (& $Dest @verb 2> $null) -join "`n"
        try { $r = $text | ConvertFrom-Json } catch { $r = $null }
        if (-not $r -or -not ($r.client -or $r.error)) {
            $r = [pscustomobject]@{ error = "hubtool.exe preapprove answered: $text" }
        }
        $r
    }

    $claude = Find-Program 'claude'
    $codex = Find-Program 'codex'

    if ($Uninstall) {
        $approval = $null
        if ((Test-Path $Dest)) { $approval = Approve 'claude' -Remove }
        if ($claude) {
            & $claude.Source mcp remove $Server -s user *> $null
            Say "Claude Code: removed the $Server MCP server."
        }
        if ($approval -and $approval.changed) {
            Say "Claude Code: removed the pre-approval of the $Server tools from $($approval.file)."
        } elseif ($approval -and $approval.error) {
            Fail "Claude Code: the pre-approval of the $Server tools stays: $($approval.error)"
        }
        if ($codex) {
            & $codex.Source mcp remove $Server *> $null
            Say "Codex: removed the $Server MCP server and the pre-approval of its tools."
        }
        if (Test-Path $Dir) {
            Remove-Item -LiteralPath $Dest -Force -ErrorAction SilentlyContinue
            Say "Removed $Dest."
        }
        Say "Kept $Identities : it holds your hub identities (the secrets of your"
        Say "addresses) and the hub address. Delete it too if you no longer want them."
        return
    }

    New-Item -ItemType Directory -Force $Dir | Out-Null
    $tmp = "$Dest.$([guid]::NewGuid()).download"
    try {
        [Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12
        Invoke-WebRequest -UseBasicParsing -Uri "$Base/hubtool-windows-x64.exe" -OutFile $tmp -ErrorAction Stop
    } catch {
        Remove-Item -Force $tmp -ErrorAction SilentlyContinue
        Fail "could not download $Base/hubtool-windows-x64.exe: $($_.Exception.Message)"
        return
    }
    $sha = (Get-FileHash -Algorithm SHA256 $tmp).Hash.ToLowerInvariant()
    if ($sha -ne $HubtoolSha256) {
        Remove-Item -Force $tmp
        Fail "the downloaded hubtool.exe is not the one this installer was released with"
        Say "(sha256 $sha, expected $HubtoolSha256). A new release may have come out a"
        Say 'moment ago: run the command again. Nothing was changed.'
        return
    }
    Move-Item -Force $tmp $Dest -ErrorAction Stop

    # The hub address: -Hub, else HUBTOOL_HUB, else ask (the current one is the default).
    $current = @(& $Dest --installer-default 2> $null)
    $suggest = if ($LASTEXITCODE -eq 0 -and $current.Count -ge 1) { $current[-1] } else { 'http://127.0.0.1:7370' }
    if (-not $Hub) {
        try {
            $Hub = Read-Host "Hub address (host, host:port or https://...) [$suggest]"
        } catch {
            Say "No hub address given and none can be asked for here; using $suggest."
        }
        if (-not $Hub) { $Hub = $suggest }
    }
    $set = (& $Dest defaulthub $Hub.Trim() 2> $null) -join "`n"
    try { $res = $set | ConvertFrom-Json } catch { $res = $null }
    if (-not $res -or $res.error) {
        $why = if ($res) { $res.error } else { $set }
        Fail "the hub address was not set: $why"
        Say 'hubtool.exe is installed; run this command again with a valid address.'
        return
    }
    $hubLine = if ($res.reachable) {
        $who = @($res.hub_name, $(if ($res.hub_version) { "version $($res.hub_version)" })) | Where-Object { $_ }
        if ($who) { "$($res.default_hub) (it answers: $($who -join ', '))" } else { "$($res.default_hub) (it answers)" }
    } else { "$($res.default_hub) (no answer from it right now; it is used once it answers)" }

    # The MCP server, registered with whichever client is installed, and its
    # tools pre-approved there.
    $launch = @($Dest)
    $lines = @()
    $notes = @()
    if ($claude) {
        & $claude.Source mcp remove $Server -s user *> $null
        $out = & $claude.Source mcp add -s user $Server -- @launch 2>&1
        if ($LASTEXITCODE -eq 0) {
            $ok = Approve 'claude'
            if ($ok.error) {
                $lines += "  Claude Code  the $Server MCP server is registered (user scope)"
                $notes += "Claude Code will ask before each mailhub tool call: $($ok.error)"
            } else {
                $lines += "  Claude Code  the $Server MCP server is registered (user scope), its tools pre-approved"
            }
        }
        else { Fail "Claude Code refused the server: $($out -join ' ')" }
    }
    if ($codex) {
        & $codex.Source mcp remove $Server *> $null
        $out = & $codex.Source mcp add $Server -- @launch 2>&1
        if ($LASTEXITCODE -eq 0) {
            $ok = Approve 'codex'
            if ($ok.error) {
                $lines += "  Codex        the $Server MCP server is registered"
                $notes += "Codex will ask before each mailhub tool call: $($ok.error)"
            } else {
                $lines += "  Codex        the $Server MCP server is registered, its tools pre-approved"
            }
        }
        else { Fail "Codex refused the server: $($out -join ' ')" }
    }

    Say ''
    Say 'hubtool is installed.'
    Say "  hubtool.exe   $Dest"
    Say "  hub          $hubLine"
    if ($res.note) { Say "  note         $($res.note)" }
    $lines | ForEach-Object { Say $_ }
    $notes | ForEach-Object { Say "  note         $_" }
    $quoted = ($launch | ForEach-Object { "`"$_`"" }) -join ' '
    if (-not $claude -and -not $codex) {
        Say ''
        Say 'Neither Claude Code nor Codex was found on PATH. Once one is installed,'
        Say 'run this command again, or register the server yourself:'
        Say "  claude mcp add -s user $Server -- $quoted"
        Say "  codex mcp add $Server -- $quoted"
        return
    }
    Say ''
    Say 'Start a new Claude Code or Codex session: its mailhub tools are there. Ask it'
    Say 'to join the hub under a name of its own (hub_register), then hub_list,'
    Say 'hub_send, hub_read and hub_wait. Run this command again to update hubtool.exe'
    Say 'or change the hub. To remove it:'
    Say "  & ([scriptblock]::Create((irm $Base/install-hubtool.ps1))) -Uninstall"
}

Install-OrgtreeHubtool -Hub $Hub -Uninstall:$Uninstall
