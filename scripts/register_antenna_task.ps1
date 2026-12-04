# Registers scripts\load_antenna.py in Task Scheduler as "SkySeaAntennaLoad": every 5 min,
# at :02/:07/... = 2 min after each Pi snapshot (:00/:05/...). Same vault guard as SkySeaRefreshLive.
# Run once:  powershell -ExecutionPolicy Bypass -File scripts\register_antenna_task.ps1
$repo   = Split-Path $PSScriptRoot -Parent
$python = Join-Path $repo '.venv\Scripts\pythonw.exe'
$script = Join-Path $repo 'scripts\load_antenna.py'
$guard  = 'C:\Users\emira\Vault\run_if_mounted.ps1'

$args_ = "--headless powershell.exe -NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -File `"$guard`"" +
         " -Exe `"$python`" -WorkDir `"$repo`" `"-Arguments:$script`""
$action  = New-ScheduledTaskAction -Execute 'conhost.exe' -Argument $args_
$start   = (Get-Date).Date.AddMinutes(2)
$trigger = New-ScheduledTaskTrigger -Once -At $start -RepetitionInterval (New-TimeSpan -Minutes 5)
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -Priority 7 -ExecutionTimeLimit (New-TimeSpan -Minutes 4) `
            -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -MultipleInstances IgnoreNew
$principal = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType Interactive -RunLevel Limited
Register-ScheduledTask -TaskName 'SkySeaAntennaLoad' -Action $action -Trigger $trigger -Settings $settings `
    -Principal $principal -Description 'Own AIS antenna (Pi 5) -> Postgres skysea_live gold.antenna_ais_* (scripts\load_antenna.py)' -Force
