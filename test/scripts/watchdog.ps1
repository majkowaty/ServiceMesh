param(
    [double]$LimitGB = 25,        # abort, gdy wolne miejsce na C: spadnie o tyle GB wzgledem startu
    [int]$MinFreeRamMB = 400,     # abort, gdy wolny RAM spadnie ponizej tej wartosci
    [string]$Csv = "$(Split-Path (Split-Path $PSScriptRoot))\reports\przeciazenie\watchdog.csv",
    [string]$Flag = "$(Split-Path (Split-Path $PSScriptRoot))\reports\przeciazenie\ABORT.flag"
)
$ErrorActionPreference = "SilentlyContinue"
New-Item -ItemType Directory -Force (Split-Path $Csv) | Out-Null
Remove-Item $Flag -ErrorAction SilentlyContinue
$c0 = (Get-PSDrive C).Free / 1GB
"time,c_free_gb,c_drop_gb,ram_free_mb,pagefile_used_mb,java_count,java_ws_mb" | Set-Content $Csv

function Kill-Project {
    Get-CimInstance Win32_Process | Where-Object {
        ($_.Name -match 'java') -and ($_.CommandLine -match 'Managers\.|Nodes\.|Forecast\.|Dns\.Dns|Tools\.LoadGenerator|Client')
    } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force }
    Get-CimInstance Win32_Process | Where-Object {
        ($_.Name -match 'powershell') -and ($_.CommandLine -match 'run-manager|series\.ps1')
    } | Where-Object { $_.ProcessId -ne $PID } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force }
}

while ($true) {
    $cFree = (Get-PSDrive C).Free / 1GB
    $drop = $c0 - $cFree
    $os = Get-CimInstance Win32_OperatingSystem
    $ram = [math]::Round($os.FreePhysicalMemory / 1024)
    $pf = (Get-CimInstance Win32_PageFileUsage | Measure-Object CurrentUsage -Sum).Sum
    $j = Get-Process java
    $cnt = @($j).Count
    $ws = [math]::Round((($j | Measure-Object WorkingSet64 -Sum).Sum) / 1MB)
    ("{0:HH:mm:ss},{1:N2},{2:N2},{3},{4},{5},{6}" -f (Get-Date), $cFree, $drop, $ram, $pf, $cnt, $ws) | Add-Content $Csv
    $reason = $null
    if ($drop -ge $LimitGB) { $reason = "wolne miejsce na C: spadlo o $([math]::Round($drop,1)) GB (limit $LimitGB GB)" }
    elseif ($ram -lt $MinFreeRamMB) { $reason = "wolny RAM spadl do $ram MB (minimum $MinFreeRamMB MB)" }
    if ($reason) {
        "{0:HH:mm:ss} ABORT: {1}" -f (Get-Date), $reason | Set-Content $Flag
        Kill-Project
        break
    }
    Start-Sleep -Seconds 3
}
