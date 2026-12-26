param(
    [string]$Version = "latest",
    [int]$Port = 8090,
    [string]$InstallDir = "$env:LOCALAPPDATA\torrserver-rsx",
    [switch]$Uninstall
)

$ErrorActionPreference = "Stop"
$Repo = "beermix/torrserver-rsx"
$Asset = "torrserver-rsx-windows-amd64.exe"
$ExePath = Join-Path $InstallDir "torrserver-rsx.exe"

if ($Uninstall) {
    if (Test-Path $ExePath) {
        Remove-Item $ExePath -Force
        Write-Host "[torrserver-rsx] Removed $ExePath (data files preserved)."
    } else {
        Write-Host "[torrserver-rsx] Not installed at $ExePath."
    }
    exit 0
}

$BaseUrl = if ($Version -eq "latest") {
    "https://github.com/$Repo/releases/latest/download"
} else {
    "https://github.com/$Repo/releases/download/$Version"
}

New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null
$TmpExe = Join-Path $InstallDir "torrserver-rsx.exe.new"
$TmpSums = Join-Path $env:TEMP "torrserver-rsx-checksums.txt"

Write-Host "[torrserver-rsx] Downloading $Asset ($Version)..."
Invoke-WebRequest -Uri "$BaseUrl/$Asset" -OutFile $TmpExe -UseBasicParsing

try {
    Invoke-WebRequest -Uri "$BaseUrl/checksums.txt" -OutFile $TmpSums -UseBasicParsing
    $line = Get-Content $TmpSums | Where-Object { $_ -match "\s+\*?$([regex]::Escape($Asset))$" } | Select-Object -First 1
    if ($line) {
        $expected = ($line -split '\s+')[0].ToLowerInvariant()
        $actual = (Get-FileHash -Path $TmpExe -Algorithm SHA256).Hash.ToLowerInvariant()
        if ($actual -ne $expected) {
            Remove-Item $TmpExe -Force -ErrorAction SilentlyContinue
            throw "SHA-256 mismatch for $Asset (expected $expected, got $actual)"
        }
        Write-Host "[torrserver-rsx] SHA-256 verified."
    }
} finally {
    Remove-Item $TmpSums -Force -ErrorAction SilentlyContinue
}

Move-Item -Path $TmpExe -Destination $ExePath -Force

# Add install directory to user PATH if missing.
$userPath = [Environment]::GetEnvironmentVariable("Path", "User")
if (-not $userPath) { $userPath = "" }
$parts = $userPath -split ';' | Where-Object { $_ -ne "" }
if ($parts -notcontains $InstallDir) {
    $newPath = (($parts + $InstallDir) -join ';')
    [Environment]::SetEnvironmentVariable("Path", $newPath, "User")
    $env:Path = "$env:Path;$InstallDir"
    Write-Host "[torrserver-rsx] Added $InstallDir to user PATH."
}

Write-Host "[torrserver-rsx] Installed to $ExePath"
Write-Host "[torrserver-rsx] Run: `"$ExePath`" --port $Port --path `"$InstallDir`""
