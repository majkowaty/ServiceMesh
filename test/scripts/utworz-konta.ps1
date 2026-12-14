param([switch]$Force)
# Tworzy 5 kont testowych dla generatora ruchu (login userN_<czas>, haslo passN) i zapisuje pliki %TEMP%\smclients\in1..5.txt
# (jedna linia = nazwa uzytkownika; haslo to zawsze passN). Wymaga uruchomionego MySQL i skompilowanego projektu (out).
# Skrypt sam uruchamia system, rejestruje konta przez Client i na koncu zatrzymuje procesy projektu.
Set-Location (Split-Path (Split-Path $PSScriptRoot))
. "$PSScriptRoot\common.ps1"
$d = Join-Path $env:TEMP "smclients"
New-Item -ItemType Directory -Force $d | Out-Null
$existing = @(1..5 | Where-Object { Test-Path (Join-Path $d "in$_.txt") })
if ($existing.Count -eq 5 -and -not $Force) {
    "Pliki kont juz istnieja w $d - nic nie robie (uzyj -Force, aby zalozyc nowe konta)."
    return
}
$work = Join-Path (Get-Location).Path "reports\konta"
New-Item -ItemType Directory -Force $work | Out-Null
Kill-Project
Start-Sleep 3
Start-ManagerWindow $work "Zakladanie kont testowych" 8
if (-not (Wait-System)) { Kill-Project; throw "System nie wystartowal (czy MySQL dziala i czy projekt jest skompilowany?)" }
$stamp = Get-Date -Format "HHmmss"
$failed = 0
foreach ($n in 1..5) {
    $user = "user${n}_$stamp"
    $pass = "pass$n"
    $stdin = "$user`n2`n$user`n$pass`n0`n"   # Client: najpierw pyta o login klienta (klucze RSA), potem menu: 2 = rejestracja, po sukcesie 0 = wyjscie
    $out = $stdin | java -cp "out;lib/*" Client 2>&1 | Out-String
    $ok = $out -match 'Zalogowany jako'
    if (-not $ok) { $failed++ }
    $login = "$user`n1`n$user`n$pass`n0`n"
    $check = $login | java -cp "out;lib/*" Client 2>&1 | Out-String
    $logged = $check -match 'Zalogowany jako'
    "{0}: rejestracja {1}, logowanie {2}" -f $user, $(if ($ok) { 'OK' } else { 'NIEPEWNA' }), $(if ($logged) { 'OK' } else { 'BLAD' })
    if (-not $logged) { $failed++ }
    if ($ok -and $logged) { Set-Content (Join-Path $d "in$n.txt") -Value $user -Encoding ASCII }
}
Kill-Project
if ($failed) { "Uwaga: $failed operacji nie powiodlo sie - sprawdz konta recznie (Client, opcja 1)." } else { "Gotowe: 5 kont zalozonych, pliki w $d" }