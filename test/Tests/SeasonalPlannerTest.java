package Tests;

import Forecast.Plan;
import Forecast.SeasonalPlanner;
import Forecast.TrafficStore;
import Managers.ServiceConfig;

import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

/**
 * Testy planisty sezonowego na sztucznym magazynie danych (bez MySQL):
 * zaokrąglanie do slotu, próg obserwacji, percentyl 95, minimum usługi i wybór slotu docelowego.
 */
public class SeasonalPlannerTest {

    /** Magazyn zwracający z góry zadaną historię i zapamiętujący, o co go zapytano. */
    private static final class FakeStore implements TrafficStore {
        final List<Long> history = new ArrayList<>();
        LocalDateTime lastTarget;
        LocalDateTime lastBefore;

        FakeStore(long... values) {
            for (long v : values) {
                history.add(v);
            }
        }

        public void addSample(String service, LocalDateTime slotStart, long requests, long invalid, long coveredMs) {
        }

        public void flush() {
        }

        public List<Long> history(String service, LocalDateTime target, int weeksBack, long minCoveredMs, LocalDateTime before) {
            lastTarget = target;
            lastBefore = before;
            return history;
        }

        public void savePlan(String service, Plan plan) {
        }

        public List<String> services() {
            return List.of();
        }
    }

    private static final LocalDateTime NOW = LocalDateTime.of(2026, 12, 9, 12, 37, 21); // środa

    public static void testSlotStartZaokragla() {
        LocalDateTime start = SeasonalPlanner.slotStart(NOW);
        int slot = SeasonalPlanner.SLOT_MINUTES;
        T.assertEquals(NOW.getMinute() / slot * slot, start.getMinute(), "minuta zaokrąglona w dół do slotu");
        T.assertEquals(0, start.getSecond(), "sekundy wyzerowane");
        T.assertEquals(0, start.getNano(), "nanosekundy wyzerowane");
        T.assertEquals(12, start.getHour(), "godzina bez zmian");
    }

    public static void testSlotStartNaGranicy() {
        LocalDateTime boundary = LocalDateTime.of(2026, 12, 9, 12, 0, 0);
        T.assertEquals(boundary, SeasonalPlanner.slotStart(boundary), "początek slotu zostaje bez zmian");
    }

    public static void testBrakDanychPonizejProgu() throws SQLException {
        SeasonalPlanner planner = new SeasonalPlanner(new FakeStore(100, 100), 3);
        Plan plan = planner.plan("Login", NOW, 0);
        T.assertFalse(plan.hasData, "2 próbki przy progu 3 -> brak danych");
        T.assertEquals(2, plan.observations, "plan pamięta liczbę dotychczasowych obserwacji");
        T.assertEquals(0, plan.instances, "brak danych nie oznacza rekomendacji");
    }

    public static void testPlanPrzyDokladnieMinimalnejLiczbieProbek() throws SQLException {
        SeasonalPlanner planner = new SeasonalPlanner(new FakeStore(10, 10, 10), 3);
        T.assertTrue(planner.plan("Login", NOW, 0).hasData, "próg osiągnięty -> jest plan");
    }

    public static void testMinimumUslugiPrzyMalymRuchu() throws SQLException {
        SeasonalPlanner planner = new SeasonalPlanner(new FakeStore(10, 10, 10), 3);
        T.assertEquals(1, planner.plan("Login", NOW, 0).instances, "Login: minimum 1");
        T.assertEquals(2, planner.plan("API", NOW, 0).instances, "API: minimum 2");
    }

    public static void testLiczbaInstancjiZaokraglaWGore() throws SQLException {
        double capacity = ServiceConfig.forService("Login").requestsPerInstancePerSlot;
        long peak = (long) (2 * capacity) + 1;            // dwie pełne instancje + 1 żądanie => potrzeba 3
        SeasonalPlanner planner = new SeasonalPlanner(new FakeStore(peak, peak, peak), 3);
        Plan plan = planner.plan("Login", NOW, 0);
        T.assertEquals(3, plan.instances, "ceil(peak / pojemność)");
        T.assertEquals((double) peak, plan.peak, "szczyt");
        T.assertEquals((double) peak, plan.expected, "średnia z identycznych próbek");
    }

    public static void testSzczytToPercentyl95NieMaksimum() throws SQLException {
        double capacity = ServiceConfig.forService("Login").requestsPerInstancePerSlot;
        long[] values = new long[20];                      // 19 niskich próbek i jeden wysoki wyskok
        for (int i = 0; i < 19; i++) {
            values[i] = 10;
        }
        values[19] = (long) (3 * capacity);
        Plan plan = new SeasonalPlanner(new FakeStore(values), 3).plan("Login", NOW, 0);
        // nearest rank: indeks ceil(0.95 * 20) - 1 = 18 -> wartość niska; pojedynczy wyskok nie wymusza dodatkowych instancji
        T.assertEquals(10.0, plan.peak, "p95 z 20 próbek pomija pojedynczy wyskok");
        T.assertTrue(plan.expected > plan.peak, "średnia podbita wyskokiem jest większa niż p95 w tym zestawie");
    }

    public static void testWybranySlotDocelowyIGornaGranicaHistorii() throws SQLException {
        FakeStore store = new FakeStore(10, 10, 10);
        new SeasonalPlanner(store, 3).plan("API", NOW, 2);
        LocalDateTime current = SeasonalPlanner.slotStart(NOW);
        T.assertEquals(current.plusMinutes(2L * SeasonalPlanner.SLOT_MINUTES), store.lastTarget, "ahead=2 -> slot za 2 sloty");
        T.assertEquals(current, store.lastBefore, "bieżący, niepełny slot jest wykluczony z historii");
    }

    public static void testPlanMaSlotDocelowy() throws SQLException {
        Plan plan = new SeasonalPlanner(new FakeStore(10, 10, 10), 3).plan("API", NOW, 0);
        T.assertEquals(SeasonalPlanner.slotStart(NOW), plan.slotStart, "slot planu = bieżący slot przy ahead=0");
    }
}