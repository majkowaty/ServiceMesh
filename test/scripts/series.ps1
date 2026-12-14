param(
    [string]$Only = ""    # opcjonalnie: tylko jeden test (lekki|sredni|duzy)
)
$ErrorActionPreference = "Continue"
Set-Location (Split-Path (Split-Path $PSScriptRoot))
$root = "$(Split-Path (Split-Path $PSScriptRoot))\reports\przeciazenie"
$flag = Join-Path $root "ABORT.flag"
$mysql = "C:\xampp\mysql\bin\mysql.exe"
$d = Join-Path $env:TEMP "smclients"
$accounts = (1..5 | ForEach-Object { $u = (Get-Content (Join-Path $d "in$_.txt") -TotalCount 1); "${u}:pass$_" }) -join ","

$tests = @(
    @{ Name = "lekki";  Rate = 2;  Duration = 180 },
    @{ Name = "sredni"; Rate = 20; Duration = 180 },
    @{ Name = "duzy";   Rate = 60; Duration = 360 }
)
if ($Only) { $tests = $tests | Where-Object { $_.Name -eq $Only } }

function Kill-Project {
    Get-CimInstance Win32_Process | Where-Object {
        ($_.Name -match 'java') -and ($_.CommandLine -match 'Managers\.|Nodes\.|Forecast\.|Dns\.Dns|Tools\.LoadGenerator')
    } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
    Get-CimInstance Win32_Process | Where-Object { ($_.Name -match 'powershell') -and ($_.CommandLine -match 'run-manager') } |
        ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
}
function PortCount($lo, $hi) {
    @(Get-NetTCPConnection -State Listen -ErrorAction SilentlyContinue | Where-Object { $_.LocalPort -ge $lo -and $_.LocalPort -le $hi }).Count
}
function RoleStats {
    # liczba procesow i suma Working Set (MB) per rola
    $roles = [ordered]@{ API = 'Nodes\.API'; Login = 'Nodes\.Login'; Register = 'Nodes\.Register'; Agent = 'Managers\.Agent'; Manager = 'Managers\.Manager'; Forecaster = 'Forecast\.Forecaster'; DNS = 'Dns\.Dns'; Generator = 'Tools\.LoadGenerator' }
    $procs = Get-CimInstance Win32_Process | Where-Object { $_.Name -match 'java' }
    $out = @()
    foreach ($r in $roles.Keys) {
        $m = @($procs | Where-Object { $_.CommandLine -match $roles[$r] })
        $mb = [math]::Round((($m | Measure-Object WorkingSetSize -Sum).Sum) / 1MB)
        $out += "$($m.Count)|$mb"
    }
    $out -join ","
}

# watchdog (osobny proces): limit spadku wolnego miejsca na C: = 25 GB
Remove-Item $flag -ErrorAction SilentlyContinue
$wd = Start-Process powershell -ArgumentList '-ExecutionPolicy', 'Bypass', '-File', "$PSScriptRoot\watchdog.ps1" -WindowStyle Minimized -PassThru
Start-Sleep 5

foreach ($t in $tests) {
    if (Test-Path $flag) { break }
    $dir = Join-Path $root $t.Name
    New-Item -ItemType Directory -Force $dir | Out-Null
    Get-ChildItem $dir -File | Remove-Item -Force
    Write-Host "=== TEST $($t.Name): $($t.Rate) req/s, $($t.Duration) s ==="
    Kill-Project
    Start-Sleep 3
    & $mysql -uroot -e "TRUNCATE TABLE sieci.traffic_slots; TRUNCATE TABLE sieci.traffic_plan;" 2>&1 | Out-Null

    # Manager w widocznym oknie z logiem do pliku
    $mlog = Join-Path $dir "manager.log"
    $runner = Join-Path $dir "run-manager.ps1"
    $l1 = '$Host.UI.RawUI.WindowTitle = "Manager - test ' + $t.Name + '"'
    $l2 = "Set-Location '$((Get-Location).Path)'"
    $l3 = 'java "-Dforecast.slotMinutes=3" "-Dservice.maxInstances=12" -Xmx128m -cp "out;lib/*" Managers.Manager 2>&1 | Tee-Object -FilePath "' + $mlog + '"'
    $lines = @($l1, $l2, $l3)
    Set-Content -Path $runner -Value $lines
    Start-Process powershell -ArgumentList '-NoExit', '-ExecutionPolicy', 'Bypass', '-File', $runner

    $ready = $false
    for ($i = 0; $i -lt 40; $i++) {
        Start-Sleep 2
        if ((PortCount 6767 6767) -and (PortCount 5353 5353) -and (PortCount 6868 6868) -and ((PortCount 11111 11199) -ge 2) -and (PortCount 12111 12111) -and (PortCount 13111 13111)) { $ready = $true; break }
    }
    if (-not $ready) { Write-Host "System nie wystartowal"; "System nie wystartowal" | Set-Content (Join-Path $dir "BLAD.txt"); Kill-Project; continue }
    Start-Sleep 5

    # start generatora na najblizszej granicy 3-minutowego slotu (min. 10 s w przod)
    $now = Get-Date
    $next = $now.Date.AddMinutes([math]::Floor($now.TimeOfDay.TotalMinutes / 3) * 3 + 3)
    if (($next - $now).TotalSeconds -lt 10) { $next = $next.AddMinutes(3) }
    $startMs = [DateTimeOffset]::new($next.ToUniversalTime()).ToUnixTimeMilliseconds()
    $prefix = Join-Path $dir "generator"
    $gen = Start-Process java -ArgumentList '-Xmx256m', '-cp', 'out;lib/*', 'Tools.LoadGenerator', $t.Rate, $t.Duration, $accounts, $prefix, $startMs `
        -RedirectStandardOutput (Join-Path $dir "generator.out") -RedirectStandardError (Join-Path $dir "generator.err") -WindowStyle Hidden -PassThru
    "start ruchu: {0:HH:mm:ss}, slot: {0:HH:mm}" -f $next | Set-Content (Join-Path $dir "przebieg.txt")

    # probkowanie instancji i pamieci co 5 s: w trakcie ruchu i 50 s po nim (zrzut bufora do bazy)
    $csv = Join-Path $dir "instances.csv"
    "time,phase,API,Login,Register,Agent|MB..." | Set-Content $csv
    "time,phase,API(n|MB),Login,Register,Agent,Manager,Forecaster,DNS,Generator" | Set-Content (Join-Path $dir "memory.csv")
    $endSampling = $next.AddSeconds($t.Duration + 50)
    while ((Get-Date) -lt $endSampling) {
        if (Test-Path $flag) { break }
        $phase = if ((Get-Date) -lt $next) { "przed" } elseif ((Get-Date) -lt $next.AddSeconds($t.Duration)) { "ruch" } else { "po" }
        ("{0:HH:mm:ss},{1},{2},{3},{4}" -f (Get-Date), $phase, (PortCount 11111 11199), (PortCount 12111 12199), (PortCount 13111 13199)) | Add-Content $csv
        ("{0:HH:mm:ss},{1},{2}" -f (Get-Date), $phase, (RoleStats)) | Add-Content (Join-Path $dir "memory.csv")
        Start-Sleep 5
    }
    if (Test-Path $flag) {
        Write-Host "ABORT przez watchdog"; Copy-Item $flag (Join-Path $dir "ABORT.flag"); Kill-Project; break
    }

    # wyniki z bazy
    & $mysql -uroot -t -e "SELECT service, slot_start, requests, invalid, ROUND(covered_ms/1000) AS pokrycie_s FROM sieci.traffic_slots ORDER BY slot_start, service;" 2>&1 |
        Set-Content (Join-Path $dir "traffic_slots.txt")
    Kill-Project
    Start-Sleep 5
    Write-Host "test $($t.Name) zakonczony"
}
Stop-Process -Id $wd.Id -Force -ErrorAction SilentlyContinue
Kill-Project
"KONIEC" | Set-Content (Join-Path $root "series_done.txt")
