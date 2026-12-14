# ServiceMesh z prognozowaniem ruchu

Prosty system mikroserwisowy w Javie (JDK 25), w którym **Manager** nadzoruje **Agentów**, a Agenci uruchamiają i pilnują instancji mikroserwisów (`API`, `Login`, `Register`). Liczbę instancji dobiera Manager na podstawie bieżącego obciążenia oraz prognozy ruchu z modułu **Forecaster**. Komentarze i logi są po polsku.

## Co robi program

| Komponent | Rola |
|---|---|
| `Managers.Manager` (port 6767) | Uruchamia Agentów, DNS i Forecastera (przy restarcie przejmuje te, które już działają). Wybiera instancję dla każdego żądania, skaluje w górę (przeciążenie) i w dół (15 s bez ruchu, z dolną granicą z prognozy), wysyła Agentom rozkazy `Start_instance`/`Stop_instance`. Zabija i zastępuje zawieszonych Agentów i DNS (po PID z heartbeatów). |
| `Managers.Agent` (porty 22222–22224) | Jeden Agent na typ usługi. Wykonuje rozkazy Managera i sam obsługuje anomalie: padniętą lub zawieszoną instancję zastępuje nową. |
| `Nodes.API`, `Nodes.Login`, `Nodes.Register` | Mikroserwisy. API ma szyfrowaną sesję z klientem (RSA + AES), Login ogranicza próby logowania (3, potem 1 na minutę), Register zakłada konta w MySQL. Wszystkie dziedziczą po `BaseNode` (heartbeaty, ponowne łączenie z nadzorcą). |
| `Dns.Dns` (port 5353) | Zwraca klientowi adres najmniej obciążonej instancji API. |
| `Forecast.Forecaster` (port 6868) | Osobny proces: zapisuje ruch do MySQL i na podstawie profilu sezonowego (tydzień, sloty 15 min) wylicza zalecaną liczbę instancji. Gdy brakuje danych lub Forecaster nie działa, system skaluje się tylko reaktywnie. |
| `Client` | Klient konsolowy: pyta DNS o API, trzyma jedną sesję, po zerwaniu pyta DNS ponownie. |

Wiadomości między komponentami to JSON w jednej linii; błędy mają kody w konwencji HTTP (`Utils.Status`).

## Wymagania

- JDK 25 (`java`, `javac` w `PATH`)
- MySQL (np. XAMPP) na `localhost`, baza `sieci`; tabele ruchu tworzą się automatycznie. Baza potrzebna jest do rejestracji/logowania i do Forecastera.
- Sterownik `mysql-connector-j` w `lib/` (jest w repozytorium)
- Windows i PowerShell (skrypty testowe)

## Uruchomienie

Z katalogu głównego projektu:

```powershell
# kompilacja
javac -encoding UTF-8 -cp "lib/*" -d out (Get-ChildItem src -Recurse -Filter *.java | % FullName)

# Manager (uruchamia Agentów, DNS i Forecastera, a Agenci – instancje)
java -Dforecast.slotMinutes=3 -Dservice.maxInstances=8 -cp "out;lib/*" Managers.Manager

# klient (w osobnym oknie)
java -cp "out;lib/*" Client
```

Parametry opcjonalne:
- `-Dforecast.slotMinutes=N` – długość slotu prognozy (domyślnie 15; do testów wygodne 3),
- `-Dservice.maxInstances=N` – limit instancji na usługę.

Start jest gotowy, gdy działa API 2 / Login 1 / Register 1 instancji. Zatrzymanie: zamknij okno Managera, a następnie pozostałe procesy projektu (po utracie nadzorcy Agenci wyłączają się sami po ok. minucie, a instancje po kolejnej).

## Testy

### Testy jednostkowe (bez MySQL i bez uruchamiania systemu)

```powershell
powershell -ExecutionPolicy Bypass -File test\run-tests.ps1
```

Kompiluje `src` do `out` i `test` do `out_test`, po czym uruchamia wszystkie metody `test*` (własny runner `Tests.RunTests`, bez zewnętrznych bibliotek). Obejmuje JSON, statusy, konfigurację, planistę sezonowy, monitor heartbeatów, szyfrowanie oraz logikę Managera i Agenta (sztuczne procesy i gniazda w pętli zwrotnej).

### Testy systemowe (skrypty w `test\scripts`)

Skrypty uruchamiają prawdziwy system (Manager, Agenci, DNS, Forecaster i instancje jako osobne procesy JVM), wstrzykują awarie lub ruch i zapisują wyniki. Nie ma w nich asercji: wynik porównuje się z oczekiwaniem opisanym w raporcie (`reports/PRACA_INZYNIERSKA_ROZDZIALY.md`, rozdział 2).

**Przygotowanie (jednorazowo)**

1. Uruchom MySQL (XAMPP, baza `sieci`).
2. Skompiluj projekt do `out` (polecenie `javac` z sekcji „Uruchomienie”).
3. Zamknij wszystko, co korzysta z portów 6767, 6868, 5353, 11111–13199 i 22222–22224 (w tym ręcznie uruchomionego Managera). Skrypty same zabijają procesy projektu, rozpoznane po linii poleceń (`out;lib`), więc nie uruchamiaj ich, gdy działa coś, co ma przetrwać.
4. Załóż 5 kont testowych dla generatora ruchu skryptem:

   ```powershell
   powershell -ExecutionPolicy Bypass -File test\scripts\utworz-konta.ps1
   ```

   Skrypt sam uruchamia system, rejestruje przez `Client` użytkowników `userN_<godzina>` z hasłami `pass1`–`pass5`, sprawdza logowanie i zapisuje ich nazwy w `%TEMP%\smclients\in1.txt`–`in5.txt` (jedna linia = nazwa użytkownika; testy składają z niej `login:passN`). Na końcu zatrzymuje procesy projektu. Jeśli pliki już istnieją, nic nie robi; `-Force` zakłada nowe konta i nadpisuje pliki. Konta można też założyć ręcznie w `Client` (opcja 2) i samemu utworzyć te pliki.

**Uruchomienie**

Zawsze z katalogu głównego projektu (skrypty same przechodzą do niego, ale ścieżka `out` jest względna):

```powershell
# jeden scenariusz (S1..S11)
powershell -ExecutionPolicy Bypass -File test\scripts\scenariusze.ps1 -Only S4

# wszystkie scenariusze po kolei (ok. 30-40 min)
powershell -ExecutionPolicy Bypass -File test\scripts\scenariusze.ps1

# trzy testy obciążeniowe (lekki, średni, duży)
powershell -ExecutionPolicy Bypass -File test\scripts\series.ps1

# Forecaster na danych sztucznych
powershell -ExecutionPolicy Bypass -File test\scripts\ftest.ps1

# zaniżona zapowiedź Forecastera (system ma skalować się reaktywnie)
powershell -ExecutionPolicy Bypass -File test\scripts\reactive.ps1

# series + ftest + reactive po kolei (ok. 40-60 min)
powershell -ExecutionPolicy Bypass -File test\scripts\komplet.ps1
```

Podczas testu otwiera się osobne okno Managera (jego log trafia do pliku) oraz zminimalizowane okno watchdoga. Nie zamykaj ich ręcznie. Test można przerwać, tworząc plik `ABORT.flag` w katalogu wyników danego testu; watchdog robi to sam, gdy wolne miejsce na C: spadnie o 25 GB albo wolny RAM zejdzie poniżej 400 MB.

**Scenariusze (`scenariusze.ps1`)**

| Id | Co jest sprawdzane |
|---|---|
| S1 | zawieszona instancja (proces żyje, nie nadaje) – Agent ma ją zastąpić |
| S2 | pada Agent – Manager ma go uruchomić, a nowy Agent przejąć instancje |
| S3 | pada Manager na stałe – Agenci, a potem instancje, mają się same wyłączyć |
| S4 | Manager pada i wraca – ma przejąć działających Agentów, DNS i Forecastera |
| S5 | Agent zawieszony i jedyna instancja zabita – Manager ma wymienić Agenta |
| S6 | osiągnięty limit instancji (3) pod dużym ruchem |
| S7 | zapowiedź Forecastera spada na granicy slotu |
| S8 | Forecaster niedostępny podczas wygaszania |
| S9 | ruch wraca w trakcie wygaszania |
| S10 | zawieszony Agent, Manager działa |
| S11 | zawieszony Agent po restarcie Managera |

**Gdzie szukać wyników** (katalog `reports\`, ignorowany przez git)

- `reports\scenariusze\<scenariusz>\`: `wynik.txt` (podsumowanie liczbowe), `przebieg.csv` (liczba procesów co ok. 2 s), `zdarzenia.txt` (co i kiedy wstrzyknął test), `manager.log`, `generator_summary.txt` (żądania, odpowiedzi 200, błędy, opóźnienia). Plik `done.txt` oznacza, że scenariusz się zakończył.
- `reports\przeciazenie\`, `reports\forecaster\` (w tym `reaktywny\`): analogicznie, plus statystyki generatora na sekundę.
- Brak `wynik.txt` albo plik `BLAD.txt` oznacza, że system nie wystartował (najczęściej: MySQL wyłączony albo zajęte porty).

**Czas i zasoby.** Pojedynczy scenariusz trwa 2–4 min. Generator i system działają na jednej maszynie, więc na czas testów obciążeniowych nie uruchamiaj nic ciężkiego; przy 60 req/s klient Windows wyczerpuje porty efemeryczne (część błędów to wtedy `BindException` po stronie generatora, a nie awaria systemu). Po każdym teście procesy projektu są zatrzymywane (MySQL zostaje).

**Pozostałe pliki:** `common.ps1` (funkcje wspólne: zabijanie procesów, start Managera, oczekiwanie na gotowość, zapytania do bazy), `watchdog.ps1` (nadzór zasobów).

Generator ruchu można też uruchomić ręcznie: `java -cp "out;lib/*" Tools.LoadGenerator <req/s> <sekundy> <login:hasło,...> <prefiks_wyniku>`. Dane historyczne dla Forecastera: `Forecast.TrafficSeeder <tygodnie> <przesunięcie_min> <wysokość_szczytu>`.
Opis przebiegu prac, metodologii i wyników: `reports/PRACA_INZYNIERSKA_ROZDZIALY.md`.