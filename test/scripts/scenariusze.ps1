param([string]$Only = "")
# Scenariusze awaryjne i skalowania S1-S9 (Manager rozkazuje, Agent wykonuje i obsluguje anomalie).
# Kazdy scenariusz startuje na swiezym systemie. Wyniki: reports\scenariusze\<id>\ (przebieg.csv, zdarzenia.txt, wynik.txt, manager.log).
Set-Location (Split-Path (Split-Path $PSScriptRoot))
. "$PSScriptRoot\common.ps1"
$base = "$(Split-Path (Split-Path $PSScriptRoot))\reports\scenariusze"
$flag = Join-Path $base "ABORT.flag"
New-Item -ItemType Directory -Force $base | Out-Null
Remove-Item $flag -ErrorAction SilentlyContinue
$wd = Start-Process powershell -ArgumentList '-ExecutionPolicy', 'Bypass', '-File', "$PSScriptRoot\watchdog.ps1", '-Csv', "$base\watchdog.csv", '-Flag', $flag -WindowStyle Minimized -PassThru
$d = Join-Path $env:TEMP "smclients"
$accounts = (1..5 | ForEach-Object { $u = (Get-Content (Join-Path $d "in$_.txt") -TotalCount 1); "${u}:pass$_" }) -join ","

Add-Type -Name Nt -Namespace W -MemberDefinition '[DllImport("ntdll.dll")] public static extern int NtSuspendProcess(IntPtr h); [DllImport("ntdll.dll")] public static extern int NtResumeProcess(IntPtr h); [DllImport("kernel32.dll")] public static extern IntPtr OpenProcess(int a, bool i, int pid);'

function Suspend-Pid($procId) { $h = [W.Nt]::OpenProcess(0x800, $false, $procId); [void][W.Nt]::NtSuspendProcess($h) }
function Resume-Pid($procId) { $h = [W.Nt]::OpenProcess(0x800, $false, $procId); [void][W.Nt]::NtResumeProcess($h) }
function Procs($pattern) { @(Get-CimInstance Win32_Process -Filter "Name='java.exe'" | Where-Object { $_.CommandLine -match $pattern }) }
function Ev($dir, $text) { ("{0:HH:mm:ss} {1}" -f (Get-Date), $text) | Add-Content (Join-Path $dir "zdarzenia.txt") }

function Sample($csv, $phase) {
    $p = @(Get-CimInstance Win32_Process -Filter "Name='java.exe'")
    $n = { param($re) @($p | Where-Object { $_.CommandLine -match $re }).Count }
    ("{0:HH:mm:ss},{1},{2},{3},{4},{5},{6},{7},{8}" -f (Get-Date), $phase, (& $n 'Nodes\.API'), (& $n 'Nodes\.Login'), (& $n 'Nodes\.Register'), (& $n 'Managers\.Agent'), (& $n 'Managers\.Manager'), (& $n 'Forecast\.Forecaster'), (& $n 'Dns\.Dns')) | Add-Content $csv
}
function Sample-For($csv, $phase, $seconds, $each) {
    $end = (Get-Date).AddSeconds($seconds)
    while ((Get-Date) -lt $end -and -not (Test-Path $flag)) {
        Sample $csv $phase
        if ($each) { & $each }
        Start-Sleep 2
    }
}

function Start-System($dir, $title, $max, $seedArgs) {
    New-Item -ItemType Directory -Force $dir | Out-Null
    Get-ChildItem $dir -File | Remove-Item -Force -ErrorAction SilentlyContinue
    Kill-Project
    Start-Sleep 3
    if ($seedArgs) {
        java "-Dforecast.slotMinutes=3" -cp "out;lib/*" Forecast.TrafficSeeder @seedArgs | Set-Content (Join-Path $dir "seeder.txt")
    } else {
        Q "TRUNCATE TABLE sieci.traffic_slots"; Q "TRUNCATE TABLE sieci.traffic_plan"
    }
    "time,phase,API,Login,Register,Agent,Manager,Forecaster,DNS" | Set-Content (Join-Path $dir "przebieg.csv")
    Start-ManagerWindow $dir $title $max
    $ok = Wait-System
    if (-not $ok) { "System nie wystartowal" | Set-Content (Join-Path $dir "BLAD.txt") }
    return $ok
}

function Gen($dir, $name, $rate, $seconds, $wait) {
    $g = Start-Process java -ArgumentList '-Xmx256m', '-cp', 'out;lib/*', 'Tools.LoadGenerator', "$rate", "$seconds", $accounts, (Join-Path $dir $name) `
        -RedirectStandardOutput (Join-Path $dir "$name.out") -RedirectStandardError (Join-Path $dir "$name.err") -WindowStyle Hidden -PassThru
    if ($wait) { $g.WaitForExit() }
    return $g
}

function Finish($dir, $name) {
    Kill-Project
    "KONIEC" | Set-Content (Join-Path $dir "done.txt")
    Start-Sleep 3
}

function Want($id) { (-not (Test-Path $flag)) -and ((-not $Only) -or ($Only -eq $id)) }

# ---------- S1: zawieszona instancja (proces zyje, brak heartbeatow) ----------
if (Want "S1") {
    $dir = Join-Path $base "S1_zawieszona"; $csv = Join-Path $dir "przebieg.csv"
    if (Start-System $dir "S1 zawieszona" 8 $null) {
        Sample-For $csv "start" 12 $null
        $old = (Procs 'Nodes\.Login Login_12111')[0].ProcessId
        Suspend-Pid $old; $t0 = Get-Date
        Ev $dir "zawieszono proces Login_12111 (pid $old)"
        $replacedAt = $null
        for ($i = 0; $i -lt 40 -and -not $replacedAt; $i++) {
            Sample $csv "po_zawieszeniu"; Start-Sleep 2
            $now = Procs 'Nodes\.Login'
            if (@($now | Where-Object { $_.ProcessId -ne $old }).Count -ge 1) { $replacedAt = (Get-Date) - $t0 }
        }
        Sample-For $csv "po_wymianie" 15 $null
        $newPid = (Procs 'Nodes\.Login')[0].ProcessId
        $g = Gen $dir "generator" 3 15 $true
        $log = (Get-Content (Join-Path $dir "manager.log") -ErrorAction SilentlyContinue) -replace '\x1b\[[0-9;]*m', ''
        @("stary pid: $old", "nowy pid: $newPid", "czas do zastapienia zawieszonej instancji: $(if ($replacedAt) { [math]::Round($replacedAt.TotalSeconds) } else { 'nie nastapilo' }) s",
          "komunikaty resetu: $(@($log | Where-Object { $_ -match 'resetuj' }).Count)") | Set-Content (Join-Path $dir "wynik.txt")
        $log | Where-Object { $_ -match 'resetuj|uruchomiono instancj' } | Set-Content (Join-Path $dir "komunikaty.txt")
    }
    Finish $dir "S1"
}

# ---------- S2: pada Agent, Manager dziala ----------
if (Want "S2") {
    $dir = Join-Path $base "S2_agent_pada"; $csv = Join-Path $dir "przebieg.csv"
    if (Start-System $dir "S2 agent pada" 8 $null) {
        Sample-For $csv "start" 12 $null
        $login = (Procs 'Nodes\.Login Login_12111')[0].ProcessId
        $agent = (Procs 'Managers\.Agent Agent_Login')[0].ProcessId
        Stop-Process -Id $agent -Force; $t0 = Get-Date
        Ev $dir "zabito Agent_Login (pid $agent), instancja Login_12111 ma pid $login"
        Sample-For $csv "po_awarii_agenta" 90 $null
        $newAgent = @(Procs 'Managers\.Agent Agent_Login')
        $loginAfter = @(Procs 'Nodes\.Login')
        $g = Gen $dir "generator" 3 20 $true
        $log = (Get-Content (Join-Path $dir "manager.log") -ErrorAction SilentlyContinue) -replace '\x1b\[[0-9;]*m', ''
        @("stary pid agenta: $agent", "nowy pid agenta: $(if ($newAgent.Count) { $newAgent[0].ProcessId } else { 'brak' })",
          "pid instancji Login przed: $login", "instancje Login po: $(($loginAfter | ForEach-Object { $_.ProcessId }) -join ',') (liczba $($loginAfter.Count))",
          "przejecia instancji (adopt): $(@($log | Where-Object { $_ -match 'przej' }).Count)",
          "restart Agenta przez Managera: $(@($log | Where-Object { $_ -match 'Agent_Login.*ponownie' }).Count)") | Set-Content (Join-Path $dir "wynik.txt")
    }
    Finish $dir "S2"
}

# ---------- S3: Manager pada na stale ----------
if (Want "S3") {
    $dir = Join-Path $base "S3_manager_pada"; $csv = Join-Path $dir "przebieg.csv"
    if (Start-System $dir "S3 manager pada" 8 $null) {
        Sample-For $csv "start" 12 $null
        $g = Gen $dir "generator" 2 170 $false
        Start-Sleep 5
        $mgr = (Procs 'Managers\.Manager')[0].ProcessId
        Stop-Process -Id $mgr -Force; $t0 = Get-Date
        Ev $dir "zabito Manager (pid $mgr)"
        $tAgents = $null; $tInst = $null
        while (((Get-Date) - $t0).TotalSeconds -lt 170 -and -not (Test-Path $flag)) {
            Sample $csv "po_awarii_managera"
            $a = (Procs 'Managers\.Agent').Count; $i = (Procs 'Nodes\.(API|Login|Register)').Count
            if ($a -eq 0 -and -not $tAgents) { $tAgents = [math]::Round(((Get-Date) - $t0).TotalSeconds) }
            if ($i -eq 0 -and -not $tInst) { $tInst = [math]::Round(((Get-Date) - $t0).TotalSeconds) }
            if ($a -eq 0 -and $i -eq 0) { break }
            Start-Sleep 3
        }
        @("Agenci wylaczyli sie po: $(if ($tAgents) { "$tAgents s" } else { 'nie wylaczyli sie' })",
          "wszystkie instancje wylaczyly sie po: $(if ($tInst) { "$tInst s" } else { 'nie wylaczyly sie' })",
          "pozostale procesy projektu: $((Procs 'Managers\.|Nodes\.|Forecast\.|Dns\.Dns').Count)") | Set-Content (Join-Path $dir "wynik.txt")
        if (-not $g.HasExited) { $g.WaitForExit(60000) | Out-Null }
    }
    Finish $dir "S3"
}

# ---------- S4: Manager pada i wraca, zanim Agenci sie poddadza ----------
if (Want "S4") {
    $dir = Join-Path $base "S4_restart_managera"; $csv = Join-Path $dir "przebieg.csv"
    if (Start-System $dir "S4 restart managera" 8 $null) {
        Sample-For $csv "start" 12 $null
        $before = @(Procs 'Nodes\.(API|Login|Register)') | ForEach-Object { $_.ProcessId }
        $mgr = (Procs 'Managers\.Manager')[0].ProcessId
        Stop-Process -Id $mgr -Force
        Ev $dir "zabito Manager (pid $mgr)"
        Sample-For $csv "bez_managera" 15 $null
        $dir2 = Join-Path $dir "manager2"; New-Item -ItemType Directory -Force $dir2 | Out-Null
        Start-ManagerWindow $dir2 "S4 manager po restarcie" 8
        Ev $dir "uruchomiono Managera ponownie"
        Sample-For $csv "po_restarcie" 90 $null
        $g = Gen $dir "generator" 3 30 $true
        Sample-For $csv "po_ruchu" 6 $null
        $after = @(Procs 'Nodes\.(API|Login|Register)') | ForEach-Object { $_.ProcessId }
        $log = (Get-Content (Join-Path $dir2 "manager.log") -ErrorAction SilentlyContinue) -replace '\x1b\[[0-9;]*m', ''
        @("instancje przed awaria (pid): $($before -join ',')", "instancje po powrocie Managera (pid): $($after -join ',')",
          "ocalale instancje: $(@($before | Where-Object { $after -contains $_ }).Count) z $($before.Count)",
          "restarty Agentow przez nowego Managera: $(@($log | Where-Object { $_ -match 'uruchamiam ponownie' }).Count)",
          "rozkazy Start_instance po restarcie: $(@($log | Where-Object { $_ -match 'Start_instance' }).Count)") | Set-Content (Join-Path $dir "wynik.txt")
    }
    Finish $dir "S4"
}

# ---------- S5: zgubiony/opozniony rozkaz (Agent nie reaguje, instancja pada) ----------
if (Want "S5") {
    $dir = Join-Path $base "S5_zgubiony_rozkaz"; $csv = Join-Path $dir "przebieg.csv"
    if (Start-System $dir "S5 zgubiony rozkaz" 8 $null) {
        Sample-For $csv "start" 12 $null
        $agent = (Procs 'Managers\.Agent Agent_Login')[0].ProcessId
        $inst = (Procs 'Nodes\.Login Login_12111')[0].ProcessId
        Suspend-Pid $agent
        Stop-Process -Id $inst -Force
        Ev $dir "zawieszono Agent_Login (pid $agent) i zabito jedyna instancje Login (pid $inst)"
        Sample-For $csv "agent_zawieszony" 50 $null
        Resume-Pid $agent
        Ev $dir "wznowiono Agent_Login"
        $max = 0
        Sample-For $csv "po_wznowieniu" 75 { $c = (Procs 'Nodes\.Login').Count; if ($c -gt $script:max) { $script:max = $c } }
        $final = (Procs 'Nodes\.Login').Count
        $log = (Get-Content (Join-Path $dir "manager.log") -ErrorAction SilentlyContinue) -replace '\x1b\[[0-9;]*m', ''
        @("maksimum instancji Login po wznowieniu: $max", "instancje Login na koncu: $final (oczekiwane 1)",
          "rozkazy Start_instance dla Login: $(@($log | Where-Object { $_ -match 'Agent_Login\]: \{"type":"Start_instance"' }).Count)",
          "rozkazy wygaszenia: $(@($log | Where-Object { $_ -match 'rozkaz wygaszenia' }).Count)") | Set-Content (Join-Path $dir "wynik.txt")
    }
    Finish $dir "S5"
}

# ---------- S6: osiagniety limit instancji (maxInstances = 3) ----------
if (Want "S6") {
    $dir = Join-Path $base "S6_limit_instancji"; $csv = Join-Path $dir "przebieg.csv"
    if (Start-System $dir "S6 limit instancji" 3 $null) {
        Sample-For $csv "start" 8 $null
        $g = Gen $dir "generator" 20 60 $false
        $mx = @{ API = 0; Login = 0; Register = 0 }
        Sample-For $csv "ruch" 70 {
            foreach ($k in 'API', 'Login', 'Register') { $c = (Procs "Nodes\.$k").Count; if ($c -gt $script:mx[$k]) { $script:mx[$k] = $c } }
        }
        Sample-For $csv "po_ruchu" 20 $null
        $log = (Get-Content (Join-Path $dir "manager.log") -ErrorAction SilentlyContinue) -replace '\x1b\[[0-9;]*m', ''
        @("limit instancji: 3", "maksimum API: $($mx.API), Login: $($mx.Login), Register: $($mx.Register)",
          "rozkazy Start_instance wyslane lacznie: $(@($log | Where-Object { $_ -match '\{"type":"Start_instance"' }).Count)",
          "rozkazy pominiete przez Agentow (limit): $(@($log | Where-Object { $_ -match 'limit [0-9]+ instancji' }).Count)") | Set-Content (Join-Path $dir "wynik.txt")
    }
    Finish $dir "S6"
}

# ---------- S7: zapowiedz Forecastera zmienia sie w trakcie (spada na granicy slotu) ----------
if (Want "S7") {
    $dir = Join-Path $base "S7_zmiana_zapowiedzi"; $csv = Join-Path $dir "przebieg.csv"
    Kill-Project; Start-Sleep 2
    $now = Get-Date
    $b = $now.Date.AddMinutes([math]::Floor($now.TimeOfDay.TotalMinutes / 3) * 3 + 3)       # najblizsza granica slotu
    while (($b - (Get-Date)).TotalSeconds -gt 0) { Start-Sleep 1 }
    Start-Sleep 2
    # szczyt konczy sie w tym slocie: plan dla biezacego slotu wysoki (Login 3), dla nastepnego niski
    if (Start-System $dir "S7 zmiana zapowiedzi" 8 @('6', '-21', '12000')) {
        Ev $dir "slot S zaczal sie o $($b.ToString('HH:mm:ss')); plan: biezacy slot wysoki, nastepny niski"
        $p0 = foreach ($s in 'API', 'Login', 'Register') { $p = Plan-Query $s 0; $p1 = Plan-Query $s 1; "$s slot S: hasData=$($p.hasData) instancje=$($p.instances); slot S+1: hasData=$($p1.hasData) instancje=$($p1.instances)" }
        $p0 | Set-Content (Join-Path $dir "zapowiedz.txt")
        Start-Sleep 3
        $g = Gen $dir "generator" 20 40 $false
        $nextSlot = $b.AddMinutes(3)
        $loginHold = $null
        while ((Get-Date) -lt $nextSlot.AddSeconds(45) -and -not (Test-Path $flag)) {
            $ph = if ((Get-Date) -lt $nextSlot) { "slot_S" } else { "slot_S+1" }
            Sample $csv $ph
            if ($ph -eq "slot_S" -and ((Get-Date) -gt $nextSlot.AddSeconds(-8))) { $loginHold = (Procs 'Nodes\.Login').Count }
            Start-Sleep 2
        }
        $loginEnd = (Procs 'Nodes\.Login').Count
        @("zapowiedz (slot S i S+1): $($p0 -join ' | ')", "instancje Login tuz przed koncem slotu S (bez ruchu, zapowiedz 3): $loginHold",
          "instancje Login 45 s po granicy slotu (zapowiedz 1): $loginEnd") | Set-Content (Join-Path $dir "wynik.txt")
    }
    Finish $dir "S7"
}

# ---------- S8: Forecaster niedostepny w trakcie wygaszania ----------
if (Want "S8") {
    $dir = Join-Path $base "S8_forecaster_pada"; $csv = Join-Path $dir "przebieg.csv"
    if (Start-System $dir "S8 forecaster pada" 8 @('6', '0', '12000')) {
        Sample-For $csv "start" 8 $null
        $g = Gen $dir "generator" 20 40 $true
        Sample-For $csv "po_ruchu_forecaster_dziala" 30 $null
        $holdLogin = (Procs 'Nodes\.Login').Count
        Ev $dir "zaczynam zabijac Forecastera (co 1 s), instancje Login przed: $holdLogin"
        $end = (Get-Date).AddSeconds(60)
        $lowAt = $null; $t0 = Get-Date
        while ((Get-Date) -lt $end -and -not (Test-Path $flag)) {
            Procs 'Forecast\.Forecaster' | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
            Sample $csv "forecaster_zabijany"
            if (-not $lowAt -and (Procs 'Nodes\.Login').Count -le 1) { $lowAt = [math]::Round(((Get-Date) - $t0).TotalSeconds) }
            Start-Sleep 1
        }
        $log = (Get-Content (Join-Path $dir "manager.log") -ErrorAction SilentlyContinue) -replace '\x1b\[[0-9;]*m', ''
        @("instancje Login zanim zabito Forecastera: $holdLogin (zapowiedz 3)", "Login zszedl do minimum po: $(if ($lowAt) { "$lowAt s" } else { 'nie zszedl' }) od poczatku zabijania Forecastera",
          "instancje Login na koncu: $((Procs 'Nodes\.Login').Count)", "restarty Forecastera przez Managera: $(@($log | Where-Object { $_ -match 'Forecaster zako' }).Count)",
          "Manager nadal dziala: $((Procs 'Managers\.Manager').Count -gt 0)") | Set-Content (Join-Path $dir "wynik.txt")
    }
    Finish $dir "S8"
}

# ---------- S9: ruch wraca w trakcie wygaszania ----------
if (Want "S9") {
    $dir = Join-Path $base "S9_ruch_wraca"; $csv = Join-Path $dir "przebieg.csv"
    if (Start-System $dir "S9 ruch wraca" 8 $null) {
        Sample-For $csv "start" 8 $null
        $g1 = Gen $dir "generator1" 20 40 $false
        Sample-For $csv "ruch1" 45 $null
        $peak1 = (Procs 'Nodes\.Login').Count
        Sample-For $csv "przerwa" 22 $null
        $mid = (Procs 'Nodes\.Login').Count
        $g2 = Gen $dir "generator2" 20 40 $false
        $peak2 = 0
        Sample-For $csv "ruch2" 45 { $c = (Procs 'Nodes\.Login').Count; if ($c -gt $script:peak2) { $script:peak2 = $c } }
        Sample-For $csv "po" 40 $null
        @("Login po pierwszej fali: $peak1", "Login po 22 s przerwy (wygaszanie w toku): $mid", "maksimum Login w drugiej fali: $peak2",
          "Login na koncu: $((Procs 'Nodes\.Login').Count)") | Set-Content (Join-Path $dir "wynik.txt")
    }
    Finish $dir "S9"
}

Kill-Project
Stop-Process -Id $wd.Id -Force -ErrorAction SilentlyContinue
"KONIEC" | Set-Content (Join-Path $base "series_done.txt")

# ---------- S10: zawieszony Agent, Manager dziala (proces zyje, brak heartbeatow) ----------
if (Want "S10") {
    $dir = Join-Path $base "S10_agent_zawieszony"; $csv = Join-Path $dir "przebieg.csv"
    if (Start-System $dir "S10 agent zawieszony" 8 $null) {
        Sample-For $csv "start" 12 $null
        $old = (Procs 'Managers\.Agent Agent_Login')[0].ProcessId
        $login = (Procs 'Nodes\.Login Login_12111')[0].ProcessId
        Suspend-Pid $old; $t0 = Get-Date
        Ev $dir "zawieszono Agent_Login (pid $old), instancja Login_12111 ma pid $login"
        $replacedAt = $null
        for ($i = 0; $i -lt 40 -and -not $replacedAt; $i++) {
            Sample $csv "po_zawieszeniu"; Start-Sleep 2
            if (@(Procs 'Managers\.Agent Agent_Login' | Where-Object { $_.ProcessId -ne $old }).Count -ge 1) { $replacedAt = (Get-Date) - $t0 }
        }
        Sample-For $csv "po_wymianie" 20 $null
        $newAgent = @(Procs 'Managers\.Agent Agent_Login' | Where-Object { $_.ProcessId -ne $old })
        $oldAlive = @(Procs 'Managers\.Agent Agent_Login' | Where-Object { $_.ProcessId -eq $old }).Count
        $g = Gen $dir "generator" 3 15 $true
        $loginAfter = @(Procs 'Nodes\.Login')
        $log = (Get-Content (Join-Path $dir "manager.log") -ErrorAction SilentlyContinue) -replace '\x1b\[[0-9;]*m', ''
        @("stary pid agenta: $old", "nowy pid agenta: $(if ($newAgent.Count) { $newAgent[0].ProcessId } else { 'brak' })",
          "czas do zastapienia zawieszonego Agenta: $(if ($replacedAt) { [math]::Round($replacedAt.TotalSeconds) } else { 'nie nastapilo' }) s",
          "stary proces nadal zyje: $oldAlive", "instancje Login po: $(($loginAfter | ForEach-Object { $_.ProcessId }) -join ',') (przed: $login)",
          "komunikaty o zawieszeniu: $(@($log | Where-Object { $_ -match 'zawieszony' }).Count)") | Set-Content (Join-Path $dir "wynik.txt")
        $log | Where-Object { $_ -match 'zawieszony|Agent_Login' } | Set-Content (Join-Path $dir "komunikaty.txt")
    }
    Finish $dir "S10"
}

# ---------- S11: zawieszony Agent po restarcie Managera (Manager nie ma uchwytu procesu) ----------
if (Want "S11") {
    $dir = Join-Path $base "S11_agent_zawieszony_po_restarcie"; $csv = Join-Path $dir "przebieg.csv"
    if (Start-System $dir "S11 przed restartem" 8 $null) {
        Sample-For $csv "start" 12 $null
        $mgr = (Procs 'Managers\.Manager')[0].ProcessId
        Stop-Process -Id $mgr -Force
        Ev $dir "zabito Manager (pid $mgr)"
        Sample-For $csv "bez_managera" 8 $null
        $dir2 = Join-Path $dir "manager2"; New-Item -ItemType Directory -Force $dir2 | Out-Null
        Start-ManagerWindow $dir2 "S11 manager po restarcie" 8
        Ev $dir "uruchomiono Managera ponownie"
        Sample-For $csv "po_restarcie" 40 $null
        $old = (Procs 'Managers\.Agent Agent_Login')[0].ProcessId
        Suspend-Pid $old; $t0 = Get-Date
        Ev $dir "zawieszono Agent_Login (pid $old) po restarcie Managera"
        $replacedAt = $null
        for ($i = 0; $i -lt 40 -and -not $replacedAt; $i++) {
            Sample $csv "po_zawieszeniu"; Start-Sleep 2
            if (@(Procs 'Managers\.Agent Agent_Login' | Where-Object { $_.ProcessId -ne $old }).Count -ge 1) { $replacedAt = (Get-Date) - $t0 }
        }
        Sample-For $csv "po_wymianie" 20 $null
        $newAgent = @(Procs 'Managers\.Agent Agent_Login' | Where-Object { $_.ProcessId -ne $old })
        $oldAlive = @(Procs 'Managers\.Agent Agent_Login' | Where-Object { $_.ProcessId -eq $old }).Count
        $g = Gen $dir "generator" 3 15 $true
        $log = (Get-Content (Join-Path $dir2 "manager.log") -ErrorAction SilentlyContinue) -replace '\x1b\[[0-9;]*m', ''
        @("stary pid agenta: $old", "nowy pid agenta: $(if ($newAgent.Count) { $newAgent[0].ProcessId } else { 'brak' })",
          "czas do zastapienia zawieszonego Agenta: $(if ($replacedAt) { [math]::Round($replacedAt.TotalSeconds) } else { 'nie nastapilo' }) s",
          "stary proces nadal zyje: $oldAlive", "przejecia po restarcie Managera: $(@($log | Where-Object { $_ -match 'przej' }).Count)",
          "komunikaty o zawieszeniu: $(@($log | Where-Object { $_ -match 'zawieszony' }).Count)") | Set-Content (Join-Path $dir "wynik.txt")
        $log | Where-Object { $_ -match 'przej|zawieszony|Agent_Login' } | Set-Content (Join-Path $dir "komunikaty.txt")
    }
    Finish $dir "S11"
}