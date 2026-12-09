package Forecast;

import Utils.Db;   // fabryka połączeń z bazą MySQL

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.HashSet;
import java.util.Map;
import java.util.Random;
import java.util.Set;

/**
 * Generator sztucznej historii ruchu do testów modułu prognoz. Zapisuje do tabeli {@code traffic_slots}
 * sloty po 15 min z ostatnich {@code WEEKS_COUNT} tygodni (do bieżącego slotu), tak jakby Forecaster zbierał je naprawdę.
 *
 * <p><b>Kształt ruchu:</b> w dni robocze dzienna "górka" z maksimum około 14:00, w weekendy o połowę mniejsza,
 * do tego losowy szum. Każda usługa ma własną skalę ({@link #SERVICE_SCALE}).</p>
 *
 * <p><b>Test o dowolnej porze:</b> dane są liczone względem <i>chwili uruchomienia generatora</i>. Generator dokłada
 * wyraźny szczyt ruchu ({@code SPIKE_SLOTS} slotów, od {@code SPIKE_OFFSET_MIN} minut po teraz) w tym samym dniu tygodnia
 * i o tej samej porze we wszystkich generowanych tygodniach. Dzięki temu planista widzi szczyt "zaraz" niezależnie od tego,
 * kiedy uruchomisz test - wystarczy uruchomić generator tuż przed testem.</p>
 *
 * <p><b>Uwaga:</b> przed zapisem generator <b>usuwa wszystkie dotychczasowe sloty i plany</b> generowanych usług,
 * więc ponowne uruchomienie nie podwaja danych (ale kasuje też prawdziwe pomiary tych usług).</p>
 *
 * <p>Uruchomienie: {@code java -cp "<classpath>;lib/*" Forecast.TrafficSeeder [weeks] [spikeOffsetMin] [spikeRequests]}.</p>
 */
public class TrafficSeeder {
    // Ile tygodni historii wygenerować (można nadpisać pierwszym argumentem)
    private static final int WEEKS_COUNT = 4;
    // Za ile minut od teraz zaczyna się szczyt (można nadpisać drugim argumentem; domyślnie następny slot)
    private static final int SPIKE_OFFSET_MIN = 15;
    // Ile kolejnych slotów trwa szczyt (8 x 15 min = 2 godziny)
    private static final int SPIKE_SLOTS = 8;
    // Liczba żądań na slot w szczycie dla usługi o skali 1.0 (przy pojemności 2400 daje 3 instancje)
    private static final double SPIKE_REQUESTS = 5500;
    // Maksymalna liczba żądań na slot w zwykłej "górce" dla usługi o skali 1.0 (poniżej pojemności jednej instancji)
    private static final double DAY_PEAK_REQUESTS = 1600;
    // Minimalny ruch nocny dla usługi o skali 1.0
    private static final double NIGHT_REQUESTS = 120;
    // Skala ruchu usług względem API
    private static final Map<String, Double> SERVICE_SCALE = Map.of("API", 1.0, "Login", 0.5, "Register", 0.2);

    public static void main(String[] args) throws SQLException {
        int weeks = args.length > 0 ? Integer.parseInt(args[0]) : WEEKS_COUNT;                 // liczba tygodni
        int spikeOffsetMin = args.length > 1 ? Integer.parseInt(args[1]) : SPIKE_OFFSET_MIN;   // przesunięcie szczytu
        double spikeRequests = args.length > 2 ? Double.parseDouble(args[2]) : SPIKE_REQUESTS; // wysokość szczytu (API, na slot 15 min)
        LocalDateTime current = SeasonalPlanner.slotStart(LocalDateTime.now()); // bieżący slot (bez niego - jest niepełny)
        LocalDateTime start = current.minusWeeks(weeks);  // początek generowanego zakresu
        LocalDateTime spikeStart = SeasonalPlanner.slotStart(current.plusMinutes(spikeOffsetMin)); // pierwszy slot szczytu "dziś"

        // Sloty historyczne, w których ma wystąpić szczyt: te same dni tygodnia i godziny w poprzednich tygodniach
        Set<LocalDateTime> spikeSlots = new HashSet<>();
        for (int w = 1; w <= weeks; w++) {
            for (int k = 0; k < SPIKE_SLOTS; k++) {
                spikeSlots.add(spikeStart.plusMinutes((long) SeasonalPlanner.SLOT_MINUTES * k).minusWeeks(w));
            }
        }

        Random random = new Random();                     // szum losowy
        String insert = "INSERT INTO traffic_slots (service, slot_start, requests, invalid, covered_ms) VALUES (?, ?, ?, ?, ?)";
        int rows = 0;                                     // licznik zapisanych slotów
        try (Connection db = Db.dbConnect()) {
            new MysqlTrafficStore().ensureTables(db);     // tabele muszą istnieć
            db.setAutoCommit(false);                      // całość w jednej transakcji
            try (Statement st = db.createStatement()) {   // wyczyść stare dane generowanych usług
                for (String service : SERVICE_SCALE.keySet()) {
                    st.executeUpdate("DELETE FROM traffic_slots WHERE service = '" + service + "'");
                    st.executeUpdate("DELETE FROM traffic_plan WHERE service = '" + service + "'");
                }
            }
            try (PreparedStatement ps = db.prepareStatement(insert)) {
                for (Map.Entry<String, Double> service : SERVICE_SCALE.entrySet()) {
                    for (LocalDateTime t = start; t.isBefore(current); t = t.plusMinutes(SeasonalPlanner.SLOT_MINUTES)) {
                        double value = spikeSlots.contains(t)
                                ? spikeRequests * jitter(random, 0.08)        // szczyt testowy
                                : baseline(t) * jitter(random, 0.10);          // zwykły ruch
                        // Wartości bazowe podano na slot 15-minutowy - przeliczamy je na faktyczną długość slotu
                        long requests = Math.round(value * service.getValue() * SeasonalPlanner.SLOT_MINUTES / 15.0);
                        ps.setString(1, service.getKey());                    // usługa
                        ps.setTimestamp(2, Timestamp.valueOf(t));             // początek slotu
                        ps.setLong(3, requests);                              // żądania prawidłowe
                        ps.setLong(4, Math.round(requests * 0.02));           // ok. 2% nieprawidłowych
                        ps.setLong(5, SeasonalPlanner.SLOT_MS);               // slot w pełni pokryty pomiarem
                        ps.addBatch();
                        rows++;
                    }
                }
                ps.executeBatch();                        // wyślij paczkę
            }
            db.commit();                                  // zatwierdź
        }
        System.out.println("[Seeder]: zapisano " + rows + " slotów (" + weeks + " tyg., usługi: " + SERVICE_SCALE.keySet() + ")");
        System.out.println("[Seeder]: szczyt ruchu: " + spikeStart.getDayOfWeek() + " " + spikeStart.toLocalTime()
                + ", " + SPIKE_SLOTS + " slotów (ok. " + (int) spikeRequests + " żądań/slot 15-min dla API)");
    }

    /** Mnożnik szumu w zakresie 1 ± spread. */
    private static double jitter(Random random, double spread) {
        return 1.0 + (random.nextDouble() * 2 - 1) * spread;
    }

    /** Zwykły ruch dla usługi o skali 1.0: nocne minimum plus dzienna "górka" z maksimum ok. 14:00, w weekendy o połowę mniejsza. */
    private static double baseline(LocalDateTime t) {
        double hour = t.getHour() + t.getMinute() / 60.0;                 // godzina jako liczba rzeczywista
        double bump = Math.exp(-Math.pow(hour - 14.0, 2) / (2 * 3.5 * 3.5)); // krzywa dzwonowa 0..1
        double dayFactor = t.getDayOfWeek().getValue() >= 6 ? 0.5 : 1.0;   // sobota/niedziela
        return NIGHT_REQUESTS + (DAY_PEAK_REQUESTS - NIGHT_REQUESTS) * bump * dayFactor;
    }
}
