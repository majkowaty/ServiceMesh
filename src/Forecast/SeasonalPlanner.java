package Forecast;

import Managers.ServiceConfig;   // konfiguracja skalowania usługi (pojemność instancji, minimum)

import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;

/**
 * Planista sezonowy. Zakłada, że ruch jest <i>tygodniowo sezonowy</i>:
 * np. poniedziałek o 9:00 wygląda podobnie jak poprzednie poniedziałki o 9:00.
 *
 * <p><b>Algorytm</b> ({@link #plan}):</p>
 * <ol>
 *   <li>czas dzielimy na sloty po 15 minut; wybieramy slot docelowy (bieżący + {@code ahead}),</li>
 *   <li>z magazynu pobieramy liczby żądań z tego samego dnia tygodnia i godziny z ostatnich 8 tygodni,</li>
 *   <li>jeśli próbek jest mniej niż {@code minObservations} - zwracamy plan "brak danych",</li>
 *   <li>w przeciwnym razie liczymy średnią (oczekiwany ruch) oraz percentyl 95 (szczyt),</li>
 *   <li>szczyt dzielimy przez pojemność jednej instancji i zaokrąglamy w górę (nie mniej niż minimum usługi).</li>
 * </ol>
 */
public class SeasonalPlanner {
    // Długość slotu czasowego w minutach
    // (domyślnie 15; do testów można skrócić parametrem JVM -Dforecast.slotMinutes=3, pojemność instancji skaluje się razem ze slotem)
    public static final int SLOT_MINUTES = Integer.getInteger("forecast.slotMinutes", 15);
    // To samo w milisekundach
    public static final long SLOT_MS = SLOT_MINUTES * 60_000L;
    // Ile tygodni wstecz brać pod uwagę
    private static final int WEEKS_BACK = 8;
    // Minimalna część slotu, którą muszą obejmować pomiary, by próbka była wiarygodna (80% = 12 z 15 minut)
    private static final double MIN_COVERAGE = 0.8;
    // Do planowania pojemności używamy percentyla 95 (szczyt), a nie średniej
    private static final double PEAK_PERCENTILE = 0.95;

    // Źródło danych historycznych
    private final TrafficStore store;
    // Minimalna liczba próbek historycznych, by wydać zalecenie
    private final int minObservations;

    /**
     * Konstruktor z domyślnym progiem obserwacji (3). Próg można zmienić parametrem JVM
     * {@code -Dforecast.minObservations=N}.
     */
    public SeasonalPlanner(TrafficStore store) {
        this(store, Integer.getInteger("forecast.minObservations", 3)); // odczytaj właściwość systemową lub użyj 3
    }

    /** @param minObservations minimalna liczba próbek historycznych wymagana do wydania prognozy */
    public SeasonalPlanner(TrafficStore store, int minObservations) {
        this.store = store;                               // zapamiętaj magazyn
        this.minObservations = minObservations;           // zapamiętaj próg
    }

    /** Zwraca skonfigurowany próg obserwacji (wykorzystywany m.in. w logach Forecastera). */
    public int getMinObservations() {
        return minObservations;
    }

    /**
     * Zaokrągla czas w dół do początku 15-minutowego slotu, zerując sekundy i nanosekundy
     * (np. 12:37:21 -> 12:30:00).
     */
    public static LocalDateTime slotStart(LocalDateTime time) {
        int minute = time.getMinute() / SLOT_MINUTES * SLOT_MINUTES; // dzielenie całkowite zaokrągla w dół: 37/15*15 = 30
        return time.withMinute(minute).withSecond(0).withNano(0);    // ustaw minutę slotu, wyzeruj resztę
    }

    /**
     * Wylicza plan dla slotu przesuniętego o {@code ahead} slotów względem bieżącego.
     *
     * <p>Przykład: środa 12:37, {@code ahead = 2} -> slot docelowy to środa 13:00; historia to środowe sloty 13:00
     * z ostatnich 8 tygodni. Przy pojemności 2400 żądań i szczycie 5000 potrzeba {@code ceil(5000/2400) = 3} instancji.</p>
     *
     * @param now   bieżący czas (parametr, by metodę dało się testować)
     * @param ahead ile slotów do przodu planujemy (0 = bieżący slot)
     * @throws SQLException gdy nie uda się odczytać historii z magazynu
     */
    public Plan plan(String service, LocalDateTime now, int ahead) throws SQLException {
        LocalDateTime current = slotStart(now);           // początek bieżącego slotu
        LocalDateTime target = current.plusMinutes((long) SLOT_MINUTES * ahead); // slot docelowy = bieżący + ahead*15 min
        // Pobierz historię; "current" jako górna granica wyklucza bieżący, niepełny slot (zaniżałby prognozę)
        List<Long> history = store.history(service, target, WEEKS_BACK, (long) (SLOT_MS * MIN_COVERAGE), current);
        if (history.size() < minObservations) {           // za mało próbek, by wnioskować
            return Plan.noData(target, history.size());   // zwróć plan "brak danych"
        }
        double expected = mean(history);                  // oczekiwana liczba żądań (średnia)
        double peak = percentile(history, PEAK_PERCENTILE); // szczyt (percentyl 95)
        ServiceConfig config = ServiceConfig.forService(service); // parametry skalowania tej usługi
        // Ile instancji potrzeba na szczyt; zaokrąglenie w górę - lepiej o jedną za dużo niż za mało
        int needed = (int) Math.ceil(peak / config.requestsPerInstancePerSlot);
        // Nie schodzimy poniżej minimalnej liczby instancji usługi
        return Plan.of(target, expected, peak, Math.max(config.minInstances, needed), history.size());
    }

    /** Średnia arytmetyczna próbek; lista nie może być pusta (gwarantuje to sprawdzenie {@code minObservations}). */
    private static double mean(List<Long> values) {
        double sum = 0;                                   // suma próbek
        for (long v : values) {                           // przejdź po wszystkich próbkach
            sum += v;                                     // dodaj do sumy
        }
        return sum / values.size();                       // suma podzielona przez liczbę próbek
    }

    /**
     * Percentyl metodą "nearest rank": po posortowaniu bierze element o indeksie {@code ceil(p * n) - 1}.
     * Zawsze zwraca wartość faktycznie obecną w danych, bez interpolacji.
     *
     * @param p percentyl w zakresie 0-1
     */
    private static double percentile(List<Long> values, double p) {
        List<Long> sorted = new java.util.ArrayList<>(values); // kopia, by nie zmieniać oryginału
        Collections.sort(sorted);                         // posortuj rosnąco
        int index = (int) Math.ceil(p * sorted.size()) - 1; // pozycja szukanego elementu (liczona od 0)
        return sorted.get(Math.max(0, index));            // zabezpieczenie przed indeksem ujemnym
    }
}
