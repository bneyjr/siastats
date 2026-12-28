# update-siastats.ps1 -- one-shot siastats agent updater for the Windows box.
# Pulls the current siastats.py from the Holdfast lane, restarts the agent
# task (schtasks = works on every Win10 build), then tails agent.log.
$ErrorActionPreference = "Stop"
$dst = "C:\siastats\siastats.py"

# download to a temp file first -- a partial download never replaces a working agent
iwr https://holdfastdns.com/siastats.py -UseBasicParsing -OutFile "$dst.new"
if ((Get-Item "$dst.new").Length -lt 50000) { throw "download too small - aborting, existing agent untouched" }
Move-Item "$dst.new" $dst -Force

# restart via schtasks (Restart-ScheduledTask is not present on all Win10 builds)
schtasks /End /TN siastats-agent 2>$null
schtasks /Run /TN siastats-agent

Start-Sleep -Seconds 10
"--- agent.log tail ---"
Get-Content C:\siastats\agent.log -Tail 8
