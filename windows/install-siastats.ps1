# install-siastats.ps1  --  siastats agent installer for the Windows box (tested on hostd v2.11)
# Run in an ELEVATED (Administrator) PowerShell. Idempotent: safe to re-run.
# Agent: pure-stdlib Python (no pip packages needed), scheduled task at startup,
# serves :8787 (hub pulls from Z-hills), env config in Machine scope.
#
# hostd v2.11 needs NO hostd.yml: it runs on defaults + HOSTD_* env vars and
# writes hostd.log (JSON) into its data dir. This installer locates the log via:
#   -LogPath param > hostd process cmdline (-dir) > HOSTD_LOG_FILE_PATH /
#   HOSTD_DATA_DIR env (Machine+User) > exe folder > hostd.yml directory: field
#   > shallow drive search (depth 2). API password: -ApiPass >
#   HOSTD_API_PASSWORD env > hostd.yml (if one exists) > interactive prompt.
#
# Optional params: -LogPath <path>  -ApiPass <password>  -ApiPort <port>

param([string]$LogPath = "", [string]$ApiPass = "", [int]$ApiPort = 0)

$ErrorActionPreference = "Stop"

function Section($t) { Write-Host ""; Write-Host "== $t" -ForegroundColor Cyan }

# --- 0. admin check -----------------------------------------------------------
Section "Checking privileges"
$isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()
           ).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
if (-not $isAdmin) { throw "Run this from an ELEVATED PowerShell (right-click -> Run as Administrator)." }
Write-Host "OK: elevated" -ForegroundColor Green

# --- 1. locate hostd log -------------------------------------------------------
Section "Locating hostd"
$proc = Get-CimInstance Win32_Process | Where-Object { $_.Name -like "*hostd*" } | Select-Object -First 1
$procDir = $null
if ($proc) {
    Write-Host "hostd process: $($proc.Name) pid=$($proc.ProcessId)"
    Write-Host "  cmdline: $($proc.CommandLine)"
    Write-Host "  exe:     $($proc.ExecutablePath)"
    $m = [regex]::Match($proc.CommandLine, '(?i)-dir[= ]+"?([^" ]+)')
    if ($m.Success) { $procDir = $m.Groups[1].Value; Write-Host "  -dir:    $procDir" }
} else {
    Write-Warning "hostd process not found (is it running?)"
}

function EnvAny($name) {
    foreach ($scope in @("Machine", "User")) {
        $v = [Environment]::GetEnvironmentVariable($name, $scope)
        if ($v) { return @{ val = $v; scope = $scope } }
    }
    return $null
}

$log = $null
if ($LogPath) {
    if (-not (Test-Path $LogPath)) { throw "LogPath param '$LogPath' does not exist" }
    $log = (Resolve-Path $LogPath).Path; Write-Host "log: $log (param)"
}
if (-not $log -and $procDir -and (Test-Path (Join-Path $procDir "hostd.log"))) {
    $log = Join-Path $procDir "hostd.log"; Write-Host "log: $log (from process -dir)"
}
if (-not $log) {
    $v = EnvAny "HOSTD_LOG_FILE_PATH"
    if ($v -and (Test-Path $v.val)) { $log = $v.val; Write-Host "log: $log (HOSTD_LOG_FILE_PATH, $($v.scope))" }
}
if (-not $log) {
    $v = EnvAny "HOSTD_DATA_DIR"
    if ($v -and (Test-Path (Join-Path $v.val "hostd.log"))) { $log = Join-Path $v.val "hostd.log"; Write-Host "log: $log (HOSTD_DATA_DIR, $($v.scope))" }
}
if (-not $log -and $proc) {
    $exeDir = Split-Path $proc.ExecutablePath
    if (Test-Path (Join-Path $exeDir "hostd.log")) { $log = Join-Path $exeDir "hostd.log"; Write-Host "log: $log (exe dir)" }
}
$ymlCandidates = @()
if (-not $log) {
    $ymlCandidates = @("$env:APPDATA\hostd\hostd.yml",
                       "C:\Windows\System32\config\systemprofile\AppData\Roaming\hostd\hostd.yml") +
                     @(Get-ChildItem "C:\Users\*\AppData\Roaming\hostd\hostd.yml" -ErrorAction SilentlyContinue | ForEach-Object FullName)
    foreach ($y in $ymlCandidates) {
        if ($y -and (Test-Path $y)) {
            $c = Get-Content $y -Raw
            $d = [regex]::Match($c, '(?m)^directory:\s*(\S+)').Groups[1].Value
            if ($d -and (Test-Path (Join-Path $d "hostd.log"))) { $log = Join-Path $d "hostd.log"; Write-Host "log: $log (from $y)"; break }
        }
    }
}
if (-not $log) {
    Write-Host "shallow-searching drive roots for hostd.log (depth 2)..."
    foreach ($drive in (Get-PSDrive -PSProvider FileSystem | Where-Object { $_.Free -ne $null })) {
        $hit = Get-ChildItem -Path $drive.Root -Filter "hostd.log" -Depth 2 -File -ErrorAction SilentlyContinue | Select-Object -First 1
        if ($hit) { $log = $hit.FullName; Write-Host "log: $log (drive search $($drive.Root))"; break }
    }
}
if (-not $log) { throw "hostd.log not found. Re-run with: -LogPath <full path to hostd.log>" }
Write-Host "hostd log: $log"

# --- 2. API port + password ----------------------------------------------------
Section "hostd API"
if ($ApiPort -eq 0) { $ApiPort = 9980 }   # v2.11 default API port
$apiUrl = "http://localhost:$ApiPort/api"

if (-not $ApiPass) {
    $v = EnvAny "HOSTD_API_PASSWORD"
    if ($v) { $ApiPass = $v.val; Write-Host "API password: from HOSTD_API_PASSWORD ($($v.scope))" }
}
if (-not $ApiPass -and $ymlCandidates.Count -eq 0) {
    $ymlCandidates = @("$env:APPDATA\hostd\hostd.yml",
                      "C:\Windows\System32\config\systemprofile\AppData\Roaming\hostd\hostd.yml") +
                    @(Get-ChildItem "C:\Users\*\AppData\Roaming\hostd\hostd.yml" -ErrorAction SilentlyContinue | ForEach-Object FullName)
}
if (-not $ApiPass) {
    foreach ($y in $ymlCandidates) {
        if ($y -and (Test-Path $y)) {
            $c = Get-Content $y -Raw
            $httpBlk = [regex]::Match($c, '(?ms)^http:\s*\r?\n((?:[ \t]+.*\r?\n?)+)').Groups[1].Value
            $p = [regex]::Match($httpBlk, 'password:\s*(\S+)').Groups[1].Value
            if ($p) { $ApiPass = $p; Write-Host "API password: from $y"; break }
        }
    }
}
if (-not $ApiPass) {
    Write-Warning "API password not found automatically."
    $ApiPass = Read-Host "Enter the hostd admin/API password (ENTER to skip - wallet/volume/revenue stats disabled)"
    if (-not $ApiPass) { Write-Warning "No API password - agent runs log-only" }
}

# --- 3. python -----------------------------------------------------------------
Section "Ensuring Python 3"
$py = $null
try { $py = (Get-Command python -ErrorAction Stop).Source } catch {}
# reject the Microsoft Store execution-alias stub (cannot run under SYSTEM tasks)
if ($py -and $py -like "*WindowsApps*") { $py = $null }
if (-not $py -or -not ((& $py --version 2>&1) -match "Python 3")) {
    # a real install may already exist from a previous run - look there FIRST
    $py = Get-ChildItem "C:\Program Files\Python*\python.exe" -ErrorAction SilentlyContinue |
          Sort-Object FullName -Descending | Select-Object -First 1 -ExpandProperty FullName
    if ($py) { Write-Host "found existing install: $py" }
}
if (-not $py -or -not ((& $py --version 2>&1) -match "Python 3")) {
    Write-Host "Installing Python (winget, fallback python.org)..."
    try {
        winget install --id Python.Python.3.13 --silent --accept-package-agreements `
             --accept-source-agreements --scope machine | Out-Null
    } catch {
        $installer = "$env:TEMP\python-installer.exe"
        Invoke-WebRequest "https://www.python.org/ftp/python/3.13.1/python-3.13.1-amd64.exe" `
            -OutFile $installer -UseBasicParsing
        Start-Process $installer -Wait -ArgumentList "/quiet InstallAllUsers=1 PrependPath=1"
    }
    # resolve the REAL binary explicitly - Get-Command may still return the Store stub
    $py = Get-ChildItem "C:\Program Files\Python*\python.exe" -ErrorAction SilentlyContinue |
          Sort-Object FullName -Descending | Select-Object -First 1 -ExpandProperty FullName
    if (-not $py) {
        $cand = Get-Command python -ErrorAction SilentlyContinue
        if ($cand -and $cand.Source -notlike "*WindowsApps*") { $py = $cand.Source }
    }
}
if (-not $py -or -not ((& $py --version 2>&1) -match "Python 3")) {
    throw "Python 3 not available. Install it manually from python.org (tick 'Add to PATH'), then re-run this installer."
}
# smoke test the exact binary the task will run
& $py -c "import sqlite3, json, http.server; print('stdlib ok')"
if ($LASTEXITCODE -ne 0) { throw "python smoke test failed at: $py" }
Write-Host "Python: $py ($(& $py --version 2>&1))" -ForegroundColor Green

# --- 4. agent files ------------------------------------------------------------
Section "Installing agent"
$base = "C:\siastats"
New-Item -ItemType Directory -Force -Path $base | Out-Null
Invoke-WebRequest "https://holdfastdns.com/siastats.py" -OutFile "$base\siastats.py" -UseBasicParsing
Write-Host "agent: $base\siastats.py ($((Get-Item "$base\siastats.py").Length) bytes)"

@"
@echo off
"$py" "$base\siastats.py" >> "$base\agent.log" 2>&1
"@ | Set-Content "$base\run-agent.cmd" -Encoding ASCII

# --- 5. environment (Machine scope) -------------------------------------------
Section "Setting environment"
[Environment]::SetEnvironmentVariable("SIASTATS_LOG",     $log, "Machine")
[Environment]::SetEnvironmentVariable("SIASTATS_DB",      "$base\stats.db", "Machine")
[Environment]::SetEnvironmentVariable("SIASTATS_PORT",    "8787", "Machine")
[Environment]::SetEnvironmentVariable("SIASTATS_API_URL", $apiUrl, "Machine")
if ($ApiPass) { [Environment]::SetEnvironmentVariable("SIASTATS_API_PASS", $ApiPass, "Machine") }
else { [Environment]::SetEnvironmentVariable("SIASTATS_API_PASS", $null, "Machine") }
Write-Host "SIASTATS_LOG=$log  PORT=8787  API=$apiUrl"

# --- 6. firewall (idempotent, hub-only) ----------------------------------------
Section "Firewall"
if (-not (Get-NetFirewallRule -DisplayName "siastats agent from hub only" -ErrorAction SilentlyContinue)) {
    New-NetFirewallRule -DisplayName "siastats agent from hub only" `
        -Direction Inbound -Protocol TCP -LocalPort 8787 `
        -RemoteAddress 192.168.254.206,10.250.250.1 -Action Allow | Out-Null
    Write-Host "added: 8787 from Z-hills hub only"
} else { Write-Host "rule already present" }

# --- 7. scheduled task ----------------------------------------------------------
Section "Scheduled task"
$action   = New-ScheduledTaskAction -Execute "$base\run-agent.cmd"
$trigger  = New-ScheduledTaskTrigger -AtStartup
$settings = New-ScheduledTaskSettingsSet -RestartCount 3 `
            -RestartInterval (New-TimeSpan -Minutes 1) `
            -ExecutionTimeLimit ([TimeSpan]::Zero)
Register-ScheduledTask -TaskName "siastats-agent" -Action $action -Trigger $trigger `
    -Settings $settings -User "SYSTEM" -RunLevel Highest -Force | Out-Null
Write-Host "registered (at startup, auto-restart) - starting now..."
Start-ScheduledTask -TaskName "siastats-agent"

# --- 8. verify -------------------------------------------------------------------
Section "Verification"
$ok = $false
foreach ($i in 1..10) {
    Start-Sleep 2
    try {
        $resp = Invoke-WebRequest "http://localhost:8787/api/summary" -UseBasicParsing -TimeoutSec 5
        $ok = $true; break
    } catch {}
}
if ($ok) {
    Write-Host "AGENT LIVE on :8787 (attempt $i)" -ForegroundColor Green
    Write-Host ("summary: " + ($resp.Content.Substring(0, [Math]::Min(200, $resp.Content.Length))))
} else {
    Write-Warning "Agent did not answer on :8787 yet. Check $base\agent.log"
    if (Test-Path "$base\agent.log") { Get-Content "$base\agent.log" -Tail 15 }
    throw "install verify failed"
}
Write-Host ""
Write-Host "DONE. The hub (Z-hills) picks this node up at http://192.168.250.252:8787" -ForegroundColor Green
