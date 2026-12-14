Set-Location (Split-Path (Split-Path $PSScriptRoot))
& powershell -NoProfile -ExecutionPolicy Bypass -File test\scripts\series.ps1
& powershell -NoProfile -ExecutionPolicy Bypass -File test\scripts\ftest.ps1
& powershell -NoProfile -ExecutionPolicy Bypass -File test\scripts\reactive.ps1
"KONIEC" | Set-Content reports\komplet_done.txt
