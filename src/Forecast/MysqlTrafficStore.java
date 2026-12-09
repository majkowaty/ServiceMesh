package Forecast;

import Utils.Db;   // fabryka połączeń z bazą MySQL

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Implementacja {@link TrafficStore} oparta na MySQL.
 *
 * <p><b>Dwa poziomy zapisu:</b> {@link #addSample} tylko sumuje raporty w pamięci (bufor),
 * a {@link #flush()} zapisuje całość jednym zapytaniem wsadowym (batch).</p>
 *
 * <p><b>Tabele</b> (tworzone automatycznie, patrz {@link #ensureTables}):
 * {@code traffic_slots} - surowe statystyki, {@code traffic_plan} - wyliczone plany.</p>
 *
 * <p><b>Odporność na awarie:</b> jeśli zapis do bazy się nie powiedzie, dane wracają do bufora
 * ({@link #restore}), więc nie giną.</p>
 */
public class MysqlTrafficStore implements TrafficStore {
    /** Niezapisany jeszcze przyrost statystyk dla jednego slotu (suma raportów od ostatniego flushu). */
    private static final class Delta {
        long requests;     // suma prawidłowych żądań
        long invalid;      // suma żądań nieprawidłowych
        long coveredMs;    // suma długości okien pomiarowych
    }

    // Upsert: nowy slot jest wstawiany, a istniejący - powiększany o przyrosty (dodawanie do dotychczasowych wartości)
    private static final String UPSERT_SLOT =
            "INSERT INTO traffic_slots (service, slot_start, requests, invalid, covered_ms) VALUES (?, ?, ?, ?, ?) "
                    + "ON DUPLICATE KEY UPDATE requests = requests + VALUES(requests), "
                    + "invalid = invalid + VALUES(invalid), covered_ms = covered_ms + VALUES(covered_ms)";

    // Upsert planu: nowy plan dla slotu nadpisuje poprzedni
    private static final String UPSERT_PLAN =
            "INSERT INTO traffic_plan (service, slot_start, expected, peak, instances, observations, created_at) "
                    + "VALUES (?, ?, ?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE expected = VALUES(expected), "
                    + "peak = VALUES(peak), instances = VALUES(instances), observations = VALUES(observations), "
                    + "created_at = VALUES(created_at)";

    // Bufor: usługa -> (początek slotu -> przyrost); dostęp pod blokadą "this"
    private Map<String, Map<LocalDateTime, Delta>> buffer = new HashMap<>();
    // Czy tabele zostały już utworzone/sprawdzone
    private boolean tablesReady = false;

    /** Dodaje próbkę do bufora w pamięci. Nie dotyka bazy, więc jest szybka i nie rzuca SQLException. */
    @Override
    public synchronized void addSample(String service, LocalDateTime slotStart, long requests, long invalid, long coveredMs) {
        // Znajdź (lub utwórz) mapę slotów usługi, a w niej wpis tego slotu
        Delta d = buffer.computeIfAbsent(service, k -> new HashMap<>()).computeIfAbsent(slotStart, k -> new Delta());
        d.requests += requests;                           // dodaj żądania prawidłowe
        d.invalid += invalid;                             // dodaj żądania nieprawidłowe
        d.coveredMs += coveredMs;                         // dodaj czas pokryty pomiarem
    }

    /**
     * Zapisuje bufor do bazy jednym zapytaniem wsadowym (upsert na każdy slot).
     * Pod krótką blokadą wyjmujemy cały bufor i wstawiamy pusty, a zapis wykonujemy już bez blokady -
     * nowe próbki mogą napływać nawet podczas długiego zapisu.
     */
    @Override
    public void flush() throws SQLException {
        Map<String, Map<LocalDateTime, Delta>> pending;   // dane do zapisania w tym przebiegu
        synchronized (this) {                             // krótka blokada na czas podmiany bufora
            if (buffer.isEmpty()) {                       // nic do zapisania
                return;
            }
            pending = buffer;                             // przejmij dotychczasowy bufor
            buffer = new HashMap<>();                     // nowe próbki trafią do świeżego, pustego bufora
        }
        try (Connection db = Db.dbConnect()) {            // otwórz połączenie z bazą (zamknie się automatycznie)
            ensureTables(db);                             // upewnij się, że tabele istnieją
            try (PreparedStatement ps = db.prepareStatement(UPSERT_SLOT)) { // przygotuj zapytanie upsert
                for (Map.Entry<String, Map<LocalDateTime, Delta>> byService : pending.entrySet()) { // po usługach
                    for (Map.Entry<LocalDateTime, Delta> slot : byService.getValue().entrySet()) {   // po slotach usługi
                        Delta d = slot.getValue();        // przyrost dla tego slotu
                        ps.setString(1, byService.getKey());                  // ? #1: nazwa usługi
                        ps.setTimestamp(2, Timestamp.valueOf(slot.getKey())); // ? #2: początek slotu
                        ps.setLong(3, d.requests);                            // ? #3: żądania
                        ps.setLong(4, d.invalid);                             // ? #4: nieprawidłowe
                        ps.setLong(5, d.coveredMs);                           // ? #5: pokrycie w ms
                        ps.addBatch();                    // dodaj wiersz do paczki
                    }
                }
                ps.executeBatch();                        // wyślij całą paczkę naraz
            }
        } catch (SQLException e) {
            // Błąd bazy: zwracamy dane do bufora, by spróbować ponownie przy następnym flushu
            restore(pending);
            throw e;                                      // i poinformuj wywołującego o błędzie
        }
    }

    /**
     * Dołącza niezapisane przyrosty z powrotem do bufora (po nieudanym zapisie). Używa {@link #addSample},
     * więc dane <i>sumują się</i> z próbkami, które w międzyczasie napłynęły do nowego bufora.
     */
    private synchronized void restore(Map<String, Map<LocalDateTime, Delta>> pending) {
        for (Map.Entry<String, Map<LocalDateTime, Delta>> byService : pending.entrySet()) { // po usługach
            for (Map.Entry<LocalDateTime, Delta> slot : byService.getValue().entrySet()) {   // po slotach
                Delta d = slot.getValue();                // przyrost do odzyskania
                addSample(byService.getKey(), slot.getKey(), d.requests, d.invalid, d.coveredMs); // dodaj go z powrotem
            }
        }
    }

    /**
     * Zwraca historię potrzebną do prognozy sezonowej. SQL zawęża dane do usługi i zakresu czasu
     * [{@code target - weeksBack tygodni}, {@code before}); dopasowanie dnia tygodnia i godziny robimy w Javie.
     * Czyta wyłącznie dane z bazy - wywołujący powinien wcześniej wykonać {@link #flush()}.
     */
    @Override
    public List<Long> history(String service, LocalDateTime target, int weeksBack, long minCoveredMs, LocalDateTime before) throws SQLException {
        List<Long> values = new ArrayList<>();            // wynik: liczby żądań z pasujących slotów
        String query = "SELECT slot_start, requests, covered_ms FROM traffic_slots "
                + "WHERE service = ? AND slot_start >= ? AND slot_start < ?"; // usługa i zakres czasu
        try (Connection db = Db.dbConnect()) {            // połączenie z bazą
            ensureTables(db);                             // tabele muszą istnieć
            try (PreparedStatement ps = db.prepareStatement(query)) {
                ps.setString(1, service);                                              // ? #1: usługa
                ps.setTimestamp(2, Timestamp.valueOf(target.minusWeeks(weeksBack)));   // ? #2: początek zakresu (X tygodni wstecz)
                ps.setTimestamp(3, Timestamp.valueOf(before));                         // ? #3: koniec zakresu (wyłącznie)
                try (ResultSet rs = ps.executeQuery()) {  // wykonaj zapytanie
                    while (rs.next()) {                   // dla każdego wiersza wyniku
                        LocalDateTime start = rs.getTimestamp(1).toLocalDateTime(); // początek slotu z bazy
                        // Interesują nas tylko sloty z tym samym dniem tygodnia i godziną co slot docelowy (np. środy 13:00)
                        boolean sameSlot = start.getDayOfWeek() == target.getDayOfWeek()
                                && start.toLocalTime().equals(target.toLocalTime());
                        // Kolumna 3 to covered_ms - odrzucamy sloty obserwowane zbyt krótko, by były wiarygodne
                        if (sameSlot && rs.getLong(3) >= minCoveredMs) {
                            values.add(rs.getLong(2));    // dodaj liczbę żądań (kolumna 2) do wyniku
                        }
                    }
                }
            }
        }
        return values;
    }

    /** Zapisuje plan do tabeli traffic_plan (upsert) wraz z czasem utworzenia. */
    @Override
    public void savePlan(String service, Plan plan) throws SQLException {
        try (Connection db = Db.dbConnect()) {            // połączenie z bazą
            ensureTables(db);                             // tabele muszą istnieć
            try (PreparedStatement ps = db.prepareStatement(UPSERT_PLAN)) {
                ps.setString(1, service);                                         // ? #1: usługa
                ps.setTimestamp(2, Timestamp.valueOf(plan.slotStart));            // ? #2: slot
                ps.setDouble(3, plan.expected);                                   // ? #3: oczekiwana liczba żądań
                ps.setDouble(4, plan.peak);                                       // ? #4: szczyt
                ps.setInt(5, plan.instances);                                     // ? #5: zalecane instancje
                ps.setInt(6, plan.observations);                                  // ? #6: liczba obserwacji
                ps.setTimestamp(7, Timestamp.valueOf(LocalDateTime.now()));       // ? #7: moment utworzenia planu
                ps.executeUpdate();                       // wykonaj zapis
            }
        }
    }

    /**
     * Zwraca nazwy wszystkich znanych usług, bez duplikatów (zbiór). Uwzględnia usługi,
     * które dopiero zgłosiły pierwszy raport i są jeszcze tylko w buforze.
     */
    @Override
    public List<String> services() throws SQLException {
        // Łączymy usługi z bufora (jeszcze niezapisane) i z bazy
        Set<String> names = new HashSet<>();              // zbiór eliminuje duplikaty
        synchronized (this) {                             // bufor czytamy pod blokadą
            names.addAll(buffer.keySet());                // usługi z bufora
        }
        try (Connection db = Db.dbConnect()) {            // połączenie z bazą
            ensureTables(db);                             // tabele muszą istnieć
            try (Statement st = db.createStatement();
                 ResultSet rs = st.executeQuery("SELECT DISTINCT service FROM traffic_slots")) { // unikalne nazwy usług z bazy
                while (rs.next()) {                       // dla każdego wiersza
                    names.add(rs.getString(1));           // dodaj nazwę usługi do zbioru
                }
            }
        }
        return new ArrayList<>(names);                    // zamień zbiór na listę
    }

    /**
     * Tworzy tabele {@code traffic_slots} i {@code traffic_plan}, jeśli jeszcze nie istnieją.
     * Klucz główny (service, slot_start) umożliwia upsert. Flaga {@code tablesReady} sprawia, że sprawdzenie
     * wykonuje się tylko raz; ustawiana jest po sukcesie, więc po błędzie bazy następna próba ponowi tworzenie.
     */
    synchronized void ensureTables(Connection db) throws SQLException {
        if (tablesReady) {                                // już sprawdzone
            return;
        }
        try (Statement st = db.createStatement()) {
            // Tabela surowych statystyk ruchu per usługa i slot
            st.executeUpdate("CREATE TABLE IF NOT EXISTS traffic_slots ("
                    + "service VARCHAR(32) NOT NULL, slot_start DATETIME NOT NULL, "
                    + "requests BIGINT NOT NULL DEFAULT 0, invalid BIGINT NOT NULL DEFAULT 0, "
                    + "covered_ms BIGINT NOT NULL DEFAULT 0, PRIMARY KEY (service, slot_start))");
            // Tabela wyliczonych planów per usługa i slot
            st.executeUpdate("CREATE TABLE IF NOT EXISTS traffic_plan ("
                    + "service VARCHAR(32) NOT NULL, slot_start DATETIME NOT NULL, "
                    + "expected DOUBLE NOT NULL, peak DOUBLE NOT NULL, instances INT NOT NULL, "
                    + "observations INT NOT NULL, created_at DATETIME NOT NULL, PRIMARY KEY (service, slot_start))");
        }
        tablesReady = true;                               // zapamiętaj, że schemat jest gotowy
    }
}
