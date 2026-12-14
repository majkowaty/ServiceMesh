Set-Location (Split-Path (Split-Path $PSScriptRoot))
. "$PSScriptRoot\common.ps1"
$root = "$(Split-Path (Split-Path $PSScriptRoot))\reports\forecaster"
$flag = Join-Path $root "ABORT.flag"
New-Item -ItemType Directory -Force $root | Out-Null
Remove-Item $flag -ErrorAction SilentlyContinue
$wd = Start-Process powershell -ArgumentList '-ExecutionPolicy', 'Bypass', '-File', "$PSScriptRoot\watchdog.ps1", '-Csv', "$root\watchdog.csv", '-Flag', $flag -WindowStyle Minimized -PassThru

Kill-Project
Start-Sleep 3

# --- Czesc A: Forecaster samodzielnie, kilka scenariuszy danych ---
$scen = @(
    @{ Name = "S1_normalny";  Weeks = 6; Offset = 6; Spike = 5500;  Opis = "6 tygodni historii, szczyt API ok. 5500/slot15 (oczekiwane: API 3, Login 2, Register 1)" },
    @{ Name = "S2_za_malo";   Weeks = 2; Offset = 6; Spike = 5500;  Opis = "tylko 2 tygodnie historii (mniej niz minimum 3 obserwacje) - oczekiwany brak danych" },
    @{ Name = "S3_duzy_szczyt"; Weeks = 6; Offset = 6; Spike = 30000; Opis = "bardzo duzy szczyt (oczekiwane: API 13, Login 7 itd., czyli ponad 10 instancji)" }
)
$fl = Join-Path $root "forecaster.log"
$fp = Start-Process java -ArgumentList '-Xmx128m', '-Xss512k', '-XX:+UseSerialGC', '-Dforecast.slotMinutes=3', '-cp', 'out;lib/*', 'Forecast.Forecaster', '6868' `
    -RedirectStandardOutput $fl -RedirectStandardError (Join-Path $root "forecaster.err") -WindowStyle Hidden -PassThru
Start-Sleep 5

$summary = New-Object System.Collections.ArrayList
foreach ($s in $scen) {
    if (Test-Path $flag) { break }
    java "-Dforecast.slotMinutes=3" -cp "out;lib/*" Forecast.TrafficSeeder $s.Weeks $s.Offset $s.Spike | Out-Null
    $services = @("API", "Login", "Register")
    $hist = @{}
    foreach ($sv in $services) { $hist[$sv] = Load-History $sv }
    $rows = New-Object System.Collections.ArrayList
    for ($try = 0; $try -lt 3; $try++) {
        $rows.Clear()
        $now0 = Get-Date
        foreach ($sv in ($services + "Nieznana")) {
            foreach ($ahead in 0..14) {
                $act = Plan-Query $sv $ahead
                if ($sv -eq "Nieznana") {
                    $exp = [pscustomobject]@{ hasData = $false; n = 0; mean = 0; peak = 0; instances = 0; slot = (SlotStart $now0).AddMinutes(3 * $ahead) }
                } else {
                    $exp = Expected $hist[$sv] $sv $now0 $ahead
                }
                $ok = ($act.hasData -eq $exp.hasData)
                if ($ok -and $exp.hasData) {
                    $ok = ([int]$act.instances -eq [int]$exp.instances) -and ([int]$act.observations -eq [int]$exp.n) `
                        -and ([math]::Abs([double]$act.peak - [double]$exp.peak) -le 1) -and ([math]::Abs([double]$act.expected - (Round-HalfUp $exp.mean)) -le 1)
                }
                [void]$rows.Add([pscustomobject]@{
                    service = $sv; ahead = $ahead; slot = $exp.slot.ToString('HH:mm')
                    exp_hasData = $exp.hasData; act_hasData = $act.hasData
                    exp_obs = $exp.n; act_obs = $act.observations
                    exp_mean = [math]::Round($exp.mean); act_mean = $act.expected
                    exp_peak = [math]::Round($exp.peak); act_peak = $act.peak
                    exp_instances = $exp.instances; act_instances = $act.instances
                    wynik = if ($ok) { "OK" } else { "BLAD" }
                })
            }
        }
        if ((SlotStart (Get-Date)) -eq (SlotStart $now0)) { break }   # slot sie nie zmienil w trakcie zapytan
    }
    $rows | Export-Csv -NoTypeInformation -Path (Join-Path $root ($s.Name + ".csv"))
    $okCount = @($rows | Where-Object { $_.wynik -eq "OK" }).Count
    $maxInst = (($rows | Where-Object { $_.act_hasData -eq $true } | Measure-Object act_instances -Maximum).Maximum)
    [void]$summary.Add([pscustomobject]@{ scenariusz = $s.Name; opis = $s.Opis; zapytan = $rows.Count; zgodnych = $okCount; maks_zalecanych_instancji = $maxInst })
    Write-Host "$($s.Name): $okCount / $($rows.Count) zgodnych"
}
$summary | Format-List | Out-String | Set-Content (Join-Path $root "podsumowanie_A.txt")
Stop-Process -Id $fp.Id -Force -ErrorAction SilentlyContinue
Start-Sleep 3

# --- Czesc B: przeplyw Forecaster -> Manager (Doradca) na danych ze scenariusza S3 ---
if (-not (Test-Path $flag)) {
    java "-Dforecast.slotMinutes=3" -cp "out;lib/*" Forecast.TrafficSeeder 6 6 30000 | Out-Null
    Start-ManagerWindow $root "Manager - test Forecastera" 12
    if (Wait-System) {
        Start-Sleep 200       # doradca pyta pierwszy raz po 30 s, potem co 60 s
        $log = Get-Content (Join-Path $root "manager.log") | ForEach-Object { ($_ -replace '\x1b\[[0-9;]*m', '') }
        $advice = @($log | Where-Object { $_ -match '^\[Doradca\] ' })
        $services = @("API", "Login", "Register")
        $hist = @{}
        foreach ($sv in $services) { $hist[$sv] = Load-History $sv }
        $out = New-Object System.Collections.ArrayList
        foreach ($line in $advice) {
            if ($line -match '^\[Doradca\] (\w+) (\S+): zalecane instancje (\d+), obecnie (\d+)') {
                $sv = $Matches[1]; $slot = [datetime]::Parse($Matches[2], [Globalization.CultureInfo]::InvariantCulture); $rec = [int]$Matches[3]
                $exp = Expected $hist[$sv] $sv ($slot.AddMinutes(-3).AddSeconds(1)) 1
                [void]$out.Add([pscustomobject]@{ service = $sv; slot = $slot.ToString('HH:mm'); doradca_zaleca = $rec; oczekiwane = $exp.instances; obecnie = [int]$Matches[4]; wynik = if ($rec -eq [int]$exp.instances) { "OK" } else { "BLAD" } })
            }
        }
        $out | Export-Csv -NoTypeInformation -Path (Join-Path $root "B_doradca.csv")
        $advice | Set-Content (Join-Path $root "B_doradca_surowe.txt")
    } else { "System nie wystartowal" | Set-Content (Join-Path $root "B_BLAD.txt") }
    Kill-Project
}
Stop-Process -Id $wd.Id -Force -ErrorAction SilentlyContinue
"KONIEC" | Set-Content (Join-Path $root "done.txt")
