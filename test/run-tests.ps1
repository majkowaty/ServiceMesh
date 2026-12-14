# Kompiluje projekt i testy jednostkowe, potem je uruchamia (bez MySQL i bez uruchamiania systemu).
$root = Split-Path $PSScriptRoot
Set-Location $root
javac -encoding UTF-8 -cp 'lib/*' -d out (Get-ChildItem src -Recurse -Filter *.java | % FullName)
javac -encoding UTF-8 -cp 'out;lib/*' -d out_test (Get-ChildItem test -Recurse -Filter *.java | % FullName)
java -cp 'out_test;out;lib/*' Tests.RunTests
