# Registers the daily live refresh (scripts\refresh_live.py) in Task Scheduler as "SkySeaRefreshLive".
# Run once:  powershell -ExecutionPolicy Bypass -File scripts\register_refresh_task.ps1
#
# 09:30 daily, same time as SkySeaPullFromPi (refresh_live.py waits for the pull to finish).
# PC off at 09:30 -> runs as soon as it is on again (StartWhenAvailable).
# Vault not mounted -> run_if_mounted.ps1 skips it and catches up after the next mount.
# Priority 7 = below normal CPU + I/O, like the other collectors. Max 2 h.
$repo   = Split-Path $PSScriptRoot -Parent
$python = Join-Path $repo '.venv\Scripts\pythonw.exe'
$script = Join-Path $repo 'scripts\refresh_live.py'
$guard  = 'C:\Users\emira\Vault\run_if_mounted.ps1'

$args_ = "--headless powershell.exe -NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -File `"$guard`"" +
         " -Exe `"$python`" -WorkDir `"$repo`" `"-Arguments:$script`""
$action   = New-ScheduledTaskAction -Execute 'conhost.exe' -Argument $args_
$trigger  = New-ScheduledTaskTrigger -Daily -At '09:30'
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -Priority 7 -ExecutionTimeLimit (New-TimeSpan -Hours 2) `
            -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -MultipleInstances IgnoreNew
$principal = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType Interactive -RunLevel Limited
Register-ScheduledTask -TaskName 'SkySeaRefreshLive' -Action $action -Trigger $trigger -Settings $settings `
    -Principal $principal -Description 'Sky & Sea live build: new days -> bronze/silver/gold -> Postgres skysea_live (scripts\refresh_live.py)' -Force
