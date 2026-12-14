Set-Location (Split-Path (Split-Path $PSScriptRoot))
. "$PSScriptRoot\common.ps1"
$root = "$(Split-Path (Split-Path $PSScriptRoot))\reports\forecaster\reaktywny"
$flag = Join-Path $root "ABORT.flag"
New-Item -ItemType Directory -Force $root | Out-Null
Remove-Item $flag -ErrorAction SilentlyContinue
$wd = Start-Process powershell -ArgumentList '-ExecutionPolicy', 'Bypass', '-File', "$PSScriptRoot\watchdog.ps1", '-Csv', "$root\watchdog.csv", '-Flag', $flag -WindowStyle Minimized -PassThru
$d = Join-Path $env:TEMP "smclients"
$accounts = (1..5 | ForEach-Object { $u = (Get-Content (Join-Path $d "in$_.txt") -TotalCount 1); "${u}:pass$_" }) -join ","

Kill-Project
Start-Sleep 3

# Slot B, od ktorego idzie ruch: najblizsza granica 3-minutowego slotu co najmniej 130 s w przod
$now = Get-Date
$B = $now.Date.AddMinutes([math]::Floor($now.TimeOfDay.TotalMinutes / 3) * 3 + 3)
while (($B - $now).TotalSeconds -lt 130) { $B = $B.AddMinutes(3) }
$offset = [int][math]::Ceiling(($B - $now).TotalMinutes)

# Historia: Login ma w szczycie ok. 1200 zadan/slot => prognoza 3 instancje (zakres 961-1440 przy pojemnosci 480)
java "-Dforecast.slotMinutes=3" -cp "out;lib/*" Forecast.TrafficSeeder 6 $offset 12000 | Out-File (Join-Path $root "seeder.txt")

Start-ManagerWindow $root "Manager - test reaktywny" 12
if (-not (Wait-System)) { "System nie wystartowal" | Set-Content (Join-Path $root "BLAD.txt"); Kill-Project; Stop-Process -Id $wd.Id -Force; exit }

$startMs = [DateTimeOffset]::new($B.ToUniversalTime()).ToUnixTimeMilliseconds()
$prefix = Join-Path $root "generator"
$gen = Start-Process java -ArgumentList '-Xmx256m', '-cp', 'out;lib/*', 'Tools.LoadGenerator', '12', '360', $accounts, $prefix, $startMs `
    -RedirectStandardOutput (Join-Path $root "generator.out") -RedirectStandardError (Join-Path $root "generator.err") -WindowStyle Hidden -PassThru
"start ruchu: {0:HH:mm:ss}, ruch 12 req/s przez 360 s; prognoza Forecastera dla Login: 3 instancje" -f $B | Set-Content (Join-Path $root "przebieg.txt")

$csv = Join-Path $root "instances.csv"
"time,phase,API,Login,Register" | Set-Content $csv
"time,phase,API(n|MB),Login,Register,Agent,Manager,Forecaster,DNS,Generator" | Set-Content (Join-Path $root "memory.csv")
$plansSaved = $false
$end = $B.AddSeconds(360 + 50)
while ((Get-Date) -lt $end) {
    if (Test-Path $flag) { break }
    $phase = if ((Get-Date) -lt $B) { "przed" } elseif ((Get-Date) -lt $B.AddSeconds(360)) { "ruch" } else { "po" }
    ("{0:HH:mm:ss},{1},{2},{3},{4}" -f (Get-Date), $phase, (PortCount 11111 11199), (PortCount 12111 12199), (PortCount 13111 13199)) | Add-Content $csv
    ("{0:HH:mm:ss},{1},{2}" -f (Get-Date), $phase, (RoleStats)) | Add-Content (Join-Path $root "memory.csv")
    if (-not $plansSaved -and (Get-Date) -ge $B.AddSeconds(-20)) {
        # plan zapisany przez Forecastera dla slotu B jeszcze przed ruchem
        Q "SELECT service, slot_start, ROUND(expected), ROUND(peak), instances, observations, created_at FROM sieci.traffic_plan WHERE slot_start = '$($B.ToString('yyyy-MM-dd HH:mm:ss'))' ORDER BY service" | Set-Content (Join-Path $root "plan_przed_ruchem.txt")
        $plansSaved = $true
    }
    Start-Sleep 5
}
if (Test-Path $flag) { Copy-Item $flag (Join-Path $root "ABORT_kopia.txt"); Kill-Project; Stop-Process -Id $wd.Id -Force -ErrorAction SilentlyContinue; exit }

& $mysql -uroot -t -e "SELECT service, slot_start, requests, invalid, ROUND(covered_ms/1000) AS pokrycie_s FROM sieci.traffic_slots WHERE slot_start >= '$($B.ToString('yyyy-MM-dd HH:mm:ss'))' ORDER BY slot_start, service;" 2>&1 | Set-Content (Join-Path $root "traffic_slots.txt")
Kill-Project
Stop-Process -Id $wd.Id -Force -ErrorAction SilentlyContinue
"KONIEC" | Set-Content (Join-Path $root "done.txt")
