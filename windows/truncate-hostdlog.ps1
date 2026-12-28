# truncate-hostdlog.ps1 -- Windows-safe "rotation" for hostd.log (v2.11 has none,
# and rename-rotation cannot work while hostd holds the file open).
# In-place truncation is safe: hostd (Go, append-mode) writes at the current EOF,
# and the siastats agent detects truncation and re-reads from 0 by design.
#
# Usage:
#   powershell -File truncate-hostdlog.ps1            -> truncate NOW (keeps last 32MB as .tail.bak)
#   powershell -File truncate-hostdlog.ps1 -Guard     -> truncate only if over $MaxBytes (weekly task mode)
# Also registers the weekly guard task (Sunday 05:00, SYSTEM) the first time it runs.

param([string]$LogPath = "C:\hostd_windows_amd64\hostd.log",
      [int]$MaxBytes = 268435456,     # guard threshold: 256 MB
      [switch]$Guard)

$ErrorActionPreference = "Stop"

if (-not (Test-Path $LogPath)) { Write-Host "not found: $LogPath"; exit 1 }
$size = (Get-Item $LogPath).Length
$mb = [math]::Round($size / 1MB, 1)

if ($Guard -and $size -lt $MaxBytes) { Write-Host "guard: log is $mb MB (under $([math]::Round($MaxBytes/1MB)) MB) - nothing to do"; exit 0 }
if ($size -lt 32MB) { Write-Host "log is $mb MB - nothing to do"; exit 0 }

# keep the last 32 MB as a one-shot debugging backup
$tail = "$LogPath.tail.bak"
$fsIn = [System.IO.File]::Open($LogPath, 'Open', 'Read', 'ReadWrite')
$keep = [System.Math]::Min($size, 32MB)
[void]$fsIn.Seek(-$keep, [System.IO.SeekOrigin]::End)
$buf = New-Object byte[] 65536
$fsOut = [System.IO.File]::Create($tail)
try {
    while (($n = $fsIn.Read($buf, 0, $buf.Length)) -gt 0) { $fsOut.Write($buf, 0, $n) }
} finally { $fsOut.Close(); $fsIn.Close() }

# truncate in place with matching share flags (hostd holds it open - that's fine)
$fs = [System.IO.File]::Open($LogPath, 'Open', 'ReadWrite', 'ReadWrite')
try { $fs.SetLength(0) } finally { $fs.Close() }

Write-Host "truncated hostd.log: $mb MB -> 0 (last 32 MB kept at $tail)"

# register the weekly guard task (idempotent)
$me = $PSCommandPath
if ($me) {
    $tr = "powershell.exe -NoProfile -ExecutionPolicy Bypass -File `"$me`" -Guard"
    schtasks /Create /TN "hostd-log-truncate" /TR $tr /SC WEEKLY /D SUN /ST 05:00 /RU SYSTEM /F | Out-Null
    Write-Host "weekly guard task registered: hostd-log-truncate (Sun 05:00, truncates over $([math]::Round($MaxBytes/1MB)) MB)"
}
