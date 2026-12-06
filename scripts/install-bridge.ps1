# Connect your own hc to a herdr-cluster from Windows (PowerShell 5.1 or 7):
#
#   irm https://github.com/tyevco/herdr-cluster/releases/latest/download/install-bridge.ps1 -OutFile $env:TEMP\install-bridge.ps1
#   powershell -ExecutionPolicy Bypass -File $env:TEMP\install-bridge.ps1 <cluster-host>
#
# 1. downloads herdr-bridge.exe from the GitHub release, checks it against the
#    release's SHA256SUMS (and against -Sha256 if given), and installs it into
#    %LOCALAPPDATA%\Programs\herdr-bridge;
# 2. checks hc (herdr-core) is installed; if not, says how to install it;
# 3. adds the cluster as an hc machine:
#      hc machine add --via "<bridge> --addr <cluster-host>:9478" --name k3s
#
# Safe to run again: an up-to-date bridge and an identical machine are left
# alone. A machine of the same name that points elsewhere is replaced only with
# -Force. In WSL, use install-bridge.sh with the Linux hc instead.
#
# -WithSkill also installs the herdr-cluster skill for Claude Code into
# $env:CLAUDE_CONFIG_DIR (default ~\.claude)\skills\herdr-cluster\SKILL.md,
# checked against SHA256SUMS too.
#
# Env: HERDR_BRIDGE_REPO (default tyevco/herdr-cluster) for forks;
#      HERDR_BRIDGE_BASE_URL serves the release assets from elsewhere (an
#      http(s) URL or a local folder; tests).
param(
    [Parameter(Position = 0)] [string] $ClusterHost = "herdr",
    [int] $Port = 9478,
    [string] $Name = "k3s",
    [string] $Version = "latest",
    [string] $Sha256 = "",
    [string] $Dir = "",
    [switch] $NoMachine,
    [switch] $Force,
    [switch] $WithSkill
)

$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"
$HcVersion = "0.1.23"
$HcSha256 = "453e31fdb4827b087ae0e8e596e73882fe66be0d6c9e9d27afe4a90f8b31d723"

function Fail($why) { throw "install-bridge: $why" }

if ($ClusterHost -notmatch '^[A-Za-z0-9.:_-]+$') { Fail "not a host name: $ClusterHost" }
$arch = if ($env:PROCESSOR_ARCHITEW6432) { $env:PROCESSOR_ARCHITEW6432 } else { $env:PROCESSOR_ARCHITECTURE }
# x64 only, like hc; Windows on Arm runs it emulated.
if ($arch -ne "AMD64" -and $arch -ne "ARM64") { Fail "no herdr-bridge build for $arch Windows" }
$target = "x86_64-pc-windows-msvc"
$asset = "herdr-bridge-$target.zip"

$repo = if ($env:HERDR_BRIDGE_REPO) { $env:HERDR_BRIDGE_REPO } else { "tyevco/herdr-cluster" }
$base = "https://github.com/$repo/releases/download/$Version"
if ($Version -eq "latest") { $base = "https://github.com/$repo/releases/latest/download" }
if ($env:HERDR_BRIDGE_BASE_URL) { $base = $env:HERDR_BRIDGE_BASE_URL.TrimEnd("/", "\") }
if (-not $Dir) { $Dir = Join-Path $env:LOCALAPPDATA "Programs\herdr-bridge" }

function Fetch($file, $to) {
    if ($base -match '^https?://') {
        [Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12
        Invoke-WebRequest -UseBasicParsing -Uri "$base/$file" -OutFile $to
    } else {
        Copy-Item (Join-Path $base $file) $to
    }
}

# .NET, not Get-FileHash: that one is missing when PowerShell 7 starts 5.1.
function Sha256Of($path) {
    $s = [IO.File]::OpenRead($path)
    try {
        $h = [Security.Cryptography.SHA256]::Create()
        -join ($h.ComputeHash($s) | ForEach-Object { $_.ToString("x2") })
    } finally { $s.Dispose() }
}

# --- 1. herdr-bridge ---------------------------------------------------------
$tmp = Join-Path ([IO.Path]::GetTempPath()) "herdr-bridge-install-$PID"
New-Item -ItemType Directory -Force $tmp | Out-Null
try {
    try { Fetch "SHA256SUMS" "$tmp\SHA256SUMS" } catch { Fail "cannot fetch $base/SHA256SUMS ($_)" }
    $want = $null
    foreach ($line in Get-Content "$tmp\SHA256SUMS") {
        $f = $line -split '\s+'
        if ($f.Count -ge 2 -and $f[1].TrimStart("*") -eq $asset) { $want = $f[0].ToLower() }
    }
    if (-not $want) { Fail "no $asset in the $Version release" }
    if ($Sha256 -and $Sha256.ToLower() -ne $want) {
        Fail "SHA256SUMS lists $want for $asset, not the -Sha256 you gave ($Sha256)"
    }
    try { Fetch $asset "$tmp\$asset" } catch { Fail "cannot fetch $base/$asset ($_)" }
    $got = Sha256Of "$tmp\$asset"
    if ($got -ne $want) { Fail "checksum mismatch for ${asset}: got $got, want $want" }
    Expand-Archive -Force -Path "$tmp\$asset" -DestinationPath "$tmp\x"
    $new = "$tmp\x\herdr-bridge.exe"
    if (-not (Test-Path $new)) { Fail "$asset holds no herdr-bridge.exe" }

    New-Item -ItemType Directory -Force $Dir | Out-Null
    $bridge = Join-Path (Resolve-Path $Dir).Path "herdr-bridge.exe"
    if ((Test-Path $bridge) -and ((Sha256Of $bridge) -eq (Sha256Of $new))) {
        Write-Host "herdr-bridge is up to date in $bridge"
    } else {
        & $new --version | Out-Null
        if ($LASTEXITCODE) { Fail "the downloaded herdr-bridge does not run here" }
        # A running bridge (hc connected) locks the .exe; it can still be renamed.
        if (Test-Path $bridge) {
            Remove-Item -Force "$bridge.old" -ErrorAction SilentlyContinue
            Move-Item -Force $bridge "$bridge.old"
        }
        Copy-Item $new $bridge
        Remove-Item -Force "$bridge.old" -ErrorAction SilentlyContinue
        Write-Host "installed $(& $bridge --version) into $bridge"
    }

    # --- 1b. the Claude Code skill (-WithSkill) -------------------------------
    if ($WithSkill) {
        $skillAsset = "herdr-cluster-SKILL.md"
        $skillWant = $null
        foreach ($line in Get-Content "$tmp\SHA256SUMS") {
            $f = $line -split '\s+'
            if ($f.Count -ge 2 -and $f[1].TrimStart("*") -eq $skillAsset) { $skillWant = $f[0].ToLower() }
        }
        if (-not $skillWant) { Fail "no $skillAsset in the $Version release" }
        try { Fetch $skillAsset "$tmp\$skillAsset" } catch { Fail "cannot fetch $base/$skillAsset ($_)" }
        if ((Sha256Of "$tmp\$skillAsset") -ne $skillWant) { Fail "checksum mismatch for $skillAsset" }
        $text = [IO.File]::ReadAllText("$tmp\$skillAsset")
        if ($Name -ne "k3s") {
            # The skill says `k3s`; this hc calls the cluster something else.
            $note = "> On this computer the cluster is the hc machine ``$Name``: read ``k3s`` below as ``$Name``."
            $end = $text.IndexOf("`n---", 3)
            if ($end -ge 0) {
                $cut = $end + 4
                $text = $text.Substring(0, $cut) + "`n`n" + $note + $text.Substring($cut)
            }
        }
        $config = if ($env:CLAUDE_CONFIG_DIR) { $env:CLAUDE_CONFIG_DIR } else { Join-Path $HOME ".claude" }
        $skillDir = Join-Path $config "skills\herdr-cluster"
        New-Item -ItemType Directory -Force $skillDir | Out-Null
        $skillFile = Join-Path $skillDir "SKILL.md"
        if ((Test-Path $skillFile) -and ([IO.File]::ReadAllText($skillFile) -ceq $text)) {
            Write-Host "the herdr-cluster skill is up to date in $skillDir"
        } else {
            [IO.File]::WriteAllText($skillFile, $text, (New-Object Text.UTF8Encoding $false))
            Write-Host "installed the herdr-cluster skill into $skillDir"
        }
    }
} finally {
    Remove-Item -Recurse -Force $tmp -ErrorAction SilentlyContinue
}
if ($NoMachine) { return }

# --- 2. hc ------------------------------------------------------------------
$hc = $null
foreach ($n in "hc", "herdr-core") {
    $c = Get-Command $n -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($c) { $hc = $c.Source; break }
}
# hc's installer puts it here and adds it to PATH, which this window may not see yet.
$hcDir = Join-Path $env:LOCALAPPDATA "Programs\herdr-core"
if (-not $hc -and (Test-Path "$hcDir\herdr-core.exe")) { $hc = "$hcDir\herdr-core.exe" }
if (-not $hc) {
    Write-Host @"
hc (herdr-core) is not installed. Install hc $HcVersion with its own installer,
which checks the download against the release manifest:

  `$env:HC_VERSION = "$HcVersion"; irm https://releases.herdr.dev/core/install.ps1 | iex

or by hand: https://releases.herdr.dev/core/$HcVersion/herdr-core-windows-x86_64.zip
  sha256 $HcSha256

Then run this script again (in a new window, so PATH has hc).
"@
    Fail "hc is not installed"
}
$have = ((& $hc --version) -split '\s+')[1]
if ($have -ne $HcVersion) {
    Write-Warning "hc is $have; the cluster is tested with hc $HcVersion"
}

# --- 3. the machine -----------------------------------------------------------
# hc splits --via like CommandLineToArgvW (no shell): quote the path only when
# it has a space. It cannot end in a backslash, so no escaping is needed.
$qbridge = if ($bridge -match '\s') { "`"$bridge`"" } else { $bridge }
$via = "$qbridge --addr ${ClusterHost}:$Port"

$machines = (& $hc machine ls --json | Out-String | ConvertFrom-Json).machines
$current = $machines | Where-Object { $_.name -eq $Name } | Select-Object -First 1
if ($current) {
    if ($current.via -and $current.target -eq $via) {
        Write-Host "hc machine $Name already reaches the cluster ($via)"
        return
    }
    if (-not $Force) {
        Fail "hc already has a machine named $Name that points elsewhere; rerun with -Force to replace it, or pick another -Name"
    }
    & $hc machine rm $Name | Out-Null
    if ($LASTEXITCODE) { Fail "hc machine rm $Name failed" }
    Write-Host "removed the old hc machine $Name"
}

# Started by hand so the quotes inside --via reach hc intact (PowerShell 5.1
# drops embedded quotes from native arguments).
$psi = New-Object Diagnostics.ProcessStartInfo
$psi.FileName = $hc
$psi.Arguments = "machine add --name `"$Name`" --via `"$($via.Replace('"', '\"'))`""
$psi.UseShellExecute = $false
$p = [Diagnostics.Process]::Start($psi)
$p.WaitForExit()
if ($p.ExitCode) { Fail "hc machine add failed (exit $($p.ExitCode))" }
Write-Host "done: try  hc ls  and  hc run --bg --on $Name claude"
