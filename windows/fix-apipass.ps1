# fix-apipass.ps1 -- diagnose + fix the siastats API poller 401 (Windows box).
# Tests the stored hostd API password against the configured port (plus common
# alternates), fixes whichever side is wrong, restarts the agent, tails the log.
$ErrorActionPreference = "Continue"

function Test-Pass($port, $pass) {
    if (-not $pass) { return "no-password-stored" }
    $h = @{ Authorization = 'Basic ' + [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes(':' + $pass)) }
    try { return (iwr "http://localhost:$port/api/wallet" -Headers $h -UseBasicParsing -TimeoutSec 8).StatusCode }
    catch {
        $code = $_.Exception.Response.StatusCode.value__
        if ($code) { return $code } else { return "conn-refused" }
    }
}

$pass = [Environment]::GetEnvironmentVariable('SIASTATS_API_PASS', 'Machine')
$url  = [Environment]::GetEnvironmentVariable('SIASTATS_API_URL', 'Machine')
if (-not $url) { $url = 'http://localhost:9980/api' }
$port = if ($url -match ':(\d+)/') { $Matches[1] } else { '9980' }
"agent API URL: $url (port $port)"
"stored password test -> $(Test-Pass $port $pass)"

$fixed = $false
if ((Test-Pass $port $pass) -ne 200) {
    # password might be right but the port wrong -- probe alternates
    foreach ($p in @($port, 9984, 9980)) {
        if ((Test-Pass $p $pass) -eq 200) {
            "password is CORRECT - hostd API is on port $p, fixing URL"
            [Environment]::SetEnvironmentVariable('SIASTATS_API_URL', "http://localhost:$p/api", 'Machine')
            $fixed = $true; break
        }
    }
    if (-not $fixed) {
        $np = Read-Host 'Stored password is REJECTED. Re-type the hostd API password (the one you log into the hostd web UI with)'
        if ((Test-Pass $port $np) -eq 200) {
            [Environment]::SetEnvironmentVariable('SIASTATS_API_PASS', $np, 'Machine')
            "password updated and verified on port $port"
            $fixed = $true
        } else {
            foreach ($p in @(9984, 9980)) {
                if ((Test-Pass $p $np) -eq 200) {
                    [Environment]::SetEnvironmentVariable('SIASTATS_API_PASS', $np, 'Machine')
                    [Environment]::SetEnvironmentVariable('SIASTATS_API_URL', "http://localhost:$p/api", 'Machine')
                    "password + port updated (hostd API on :$p)"
                    $fixed = $true; break
                }
            }
        }
        if (-not $fixed) { "still rejected on all ports - verify the password via the hostd web UI in a browser, then re-run this script"; exit 1 }
    }
}

schtasks /End /TN siastats-agent 2>$null
schtasks /Run /TN siastats-agent
Start-Sleep -Seconds 10
"--- agent.log tail (should show NO 'poll failed' after the restart) ---"
Get-Content C:\siastats\agent.log -Tail 6
