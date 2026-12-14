$mysql = "C:\xampp\mysql\bin\mysql.exe"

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

function Q($sql) { & $mysql -uroot -N -B -e $sql 2>$null }

function SlotStart([datetime]$t) { $t.Date.AddHours($t.Hour).AddMinutes([math]::Floor($t.Minute / 3) * 3) }

function Start-ManagerWindow($dir, $title, $maxInstances) {
    $mlog = Join-Path $dir "manager.log"
    $runner = Join-Path $dir "run-manager.ps1"
    $l1 = '$Host.UI.RawUI.WindowTitle = "' + $title + '"'
    $l2 = "Set-Location '$((Get-Location).Path)'"
    $l3 = 'java "-Dforecast.slotMinutes=3" "-Dservice.maxInstances=' + $maxInstances + '" -Xmx128m -cp "out;lib/*" Managers.Manager 2>&1 | Tee-Object -FilePath "' + $mlog + '"'
    Set-Content -Path $runner -Value @($l1, $l2, $l3)
    Start-Process powershell -ArgumentList '-NoExit', '-ExecutionPolicy', 'Bypass', '-File', $runner
}

function Wait-System {
    for ($i = 0; $i -lt 40; $i++) {
        Start-Sleep 2
        if ((PortCount 6767 6767) -and (PortCount 5353 5353) -and (PortCount 6868 6868) -and ((PortCount 11111 11199) -ge 2) -and (PortCount 12111 12111) -and (PortCount 13111 13111)) { return $true }
    }
    return $false
}

# Niezalezne obliczenie oczekiwanego planu (ta sama zasada co SeasonalPlanner, ale policzona z surowych danych w bazie)
function Load-History($service) {
    $rows = Q "SELECT DATE_FORMAT(slot_start,'%Y-%m-%d %H:%i:%s'), requests, covered_ms FROM sieci.traffic_slots WHERE service='$service'"
    $list = New-Object System.Collections.ArrayList
    foreach ($r in $rows) {
        $p = $r -split "`t"
        if ($p.Count -lt 3) { continue }
        [void]$list.Add([pscustomobject]@{ t = [datetime]::ParseExact($p[0], 'yyyy-MM-dd HH:mm:ss', [Globalization.CultureInfo]::InvariantCulture); req = [double]$p[1]; cov = [double]$p[2] })
    }
    return , $list
}

function Expected($hist, $service, [datetime]$now, $ahead) {
    $cur = SlotStart $now
    $T = $cur.AddMinutes(3 * $ahead)
    $from = $T.AddDays(-56)
    $vals = @($hist | Where-Object { $_.t -ge $from -and $_.t -lt $cur -and $_.t.DayOfWeek -eq $T.DayOfWeek -and $_.t.TimeOfDay -eq $T.TimeOfDay -and $_.cov -ge 144000 } | ForEach-Object { $_.req })
    $n = $vals.Count
    if ($n -lt 3) { return [pscustomobject]@{ hasData = $false; n = $n; mean = 0; peak = 0; instances = 0; slot = $T } }
    $mean = ($vals | Measure-Object -Average).Average
    $sorted = @($vals | Sort-Object)
    $peak = $sorted[[math]::Max(0, [math]::Ceiling(0.95 * $n) - 1)]
    $min = if ($service -eq "API") { 2 } else { 1 }
    $inst = [math]::Max($min, [math]::Ceiling($peak / 480.0))
    return [pscustomobject]@{ hasData = $true; n = $n; mean = $mean; peak = $peak; instances = $inst; slot = $T }
}

function Plan-Query($service, $ahead) {
    $c = New-Object Net.Sockets.TcpClient("localhost", 6868)
    $c.ReceiveTimeout = 15000
    $s = $c.GetStream()
    $w = New-Object IO.StreamWriter($s); $w.AutoFlush = $true
    $r = New-Object IO.StreamReader($s)
    $w.WriteLine('{"type":"Plan_request","service":"' + $service + '","ahead":' + $ahead + '}')
    $line = $r.ReadLine()
    $c.Close()
    return ($line | ConvertFrom-Json)
}

function Round-HalfUp($x) { [math]::Floor($x + 0.5) }
