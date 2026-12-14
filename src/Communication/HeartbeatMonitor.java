package Communication;

import Utils.Json;     // parsowanie heartbeatów
import Utils.MsInfo;   // stan monitorowanego węzła

import java.io.IOException;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

import static Utils.Logger.colorMessage;   // import statyczny: wołamy colorMessage(...) bez nazwy klasy

/**
 * Monitor "bicia serca" (heartbeatów) węzłów systemu.
 *
 * <p><b>Idea:</b> każdy węzeł co {@link #HEARTBEAT_INTERVAL_MS} wysyła do nadzorcy wiadomość JSON
 * {@code {"type":"Heartbeat","name":...,"load":...,"requests":...}}. Nadzorca przekazuje ją do
 * {@link #onHeartbeat(String)}, a monitor na tej podstawie:</p>
 * <ul>
 *   <li>odświeża stan węzła ({@link MsInfo}): czas ostatniego sygnału, obciążenie, liczbę żądań, gotowość,</li>
 *   <li>wykrywa <b>przeciążenie</b> (obciążenie powyżej {@link #LOAD_THRESHOLD}) i wywołuje callback {@code onOverload},</li>
 *   <li>wykrywa <b>ciszę</b> (brak heartbeata dłużej niż {@code SILENCE_TIMEOUT_MS}) i wywołuje callback {@code onSilent}.</li>
 * </ul>
 *
 * <p>Monitor sam nie podejmuje decyzji - tylko informuje przez callbacki. Używają go Manager
 * (nadzór nad Agentami) i Agent (nadzór nad instancjami mikroserwisów).</p>
 */
public class HeartbeatMonitor {
    // Obciążenie powyżej tej wartości (skala 0.0-1.0) uznajemy za przeciążenie
    public static final double LOAD_THRESHOLD = 0.8;
    // Jak często węzły powinny wysyłać heartbeat (3 s)
    public static final int HEARTBEAT_INTERVAL_MS = 3000;
    // Brak heartbeata przez 3 interwały (9 s) = węzeł "milczy" (margines na chwilowe opóźnienia)
    private static final long SILENCE_TIMEOUT_MS = HEARTBEAT_INTERVAL_MS * 3L;
    // Minimalny odstęp między kolejnymi alertami przeciążenia tego samego węzła (10 s)
    private static final long OVERLOAD_COOLDOWN_MS = 10_000;

    // Monitorowane węzły: nazwa -> informacje (ConcurrentHashMap, bo używa go wiele wątków)
    private final Map<String, MsInfo> nodes = new ConcurrentHashMap<>();
    // Czas ostatniego alertu przeciążenia per węzeł - podstawa mechanizmu cooldown
    private final Map<String, Long> lastOverloadAlert = new ConcurrentHashMap<>();
    // Callback: (nazwa węzła, jego obciążenie) - wywoływany przy przeciążeniu
    private final BiConsumer<String, Double> onOverload;
    // Callback: (nazwa węzła) - wywoływany, gdy węzeł przestał wysyłać heartbeaty
    private final Consumer<String> onSilent;
    // Jednowątkowy planista do cyklicznej kontroli ciszy; własna fabryka wątków ustawia nazwę i tryb demona
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "heartbeat-monitor");    // nazwany wątek
        t.setDaemon(true);                                // demon - nie blokuje zamknięcia programu
        return t;
    });

    /**
     * @param onOverload wywoływany z nazwą węzła i jego obciążeniem, gdy przekroczy {@link #LOAD_THRESHOLD}
     *                   (nie częściej niż co {@code OVERLOAD_COOLDOWN_MS} dla jednego węzła)
     * @param onSilent   wywoływany z nazwą węzła, gdy nie przysłał heartbeata przez {@code SILENCE_TIMEOUT_MS};
     *                   wywoływany ponownie przy każdej kontroli, dopóki węzeł milczy lub nie zostanie usunięty
     */
    public HeartbeatMonitor(BiConsumer<String, Double> onOverload, Consumer<String> onSilent) {
        this.onOverload = onOverload;                     // zapamiętaj callback przeciążenia
        this.onSilent = onSilent;                         // zapamiętaj callback ciszy
    }

    /**
     * Dodaje węzeł do monitorowania. Heartbeaty od niezarejestrowanych węzłów są ignorowane.
     */
    public void register(String name, MsInfo info) {
        nodes.put(name, info);                            // zapisz węzeł pod jego nazwą
    }

    /** Przestaje monitorować węzeł i czyści jego historię alertów. */
    public void remove(String name) {
        nodes.remove(name);                               // usuń węzeł z listy
        lastOverloadAlert.remove(name);                   // zapomnij czas ostatniego alertu
    }

    /** Zwraca niezmienną kopię aktualnej listy węzłów (migawka bezpieczna do iterowania bez blokad). */
    public Map<String, MsInfo> snapshot() {
        return Map.copyOf(nodes);                         // niemodyfikowalna kopia mapy
    }

    /** Zwraca informacje o węźle o podanej nazwie lub {@code null}, jeśli nie jest monitorowany. */
    public MsInfo get(String name) {
        return nodes.get(name);
    }

    /**
     * Uruchamia cykliczną kontrolę ciszy. Pierwsze sprawdzenie po jednym interwale heartbeatu,
     * kolejne co pół interwału.
     */
    public void start() {
        // (zadanie, opóźnienie startu, okres, jednostka czasu)
        scheduler.scheduleAtFixedRate(this::checkSilence, HEARTBEAT_INTERVAL_MS, HEARTBEAT_INTERVAL_MS / 2, TimeUnit.MILLISECONDS);
    }

    /** Zatrzymuje kontrolę ciszy (przerywa wątek planisty). Po zatrzymaniu nie można monitora uruchomić ponownie. */
    public void stop() {
        scheduler.shutdownNow();
    }

    /**
     * Przetwarza pojedynczy heartbeat w formacie JSON: waliduje go, odświeża stan węzła
     * i ewentualnie zgłasza przeciążenie.
     *
     * @param message surowa treść heartbeata
     */
    public void onHeartbeat(String message) {
        String name;                                      // nazwa węzła z heartbeata
        double load;                                      // obciążenie 0.0-1.0
        int requests;                                     // liczba żądań w ostatnim interwale
        try {
            Map<String, Object> msg = Json.parse(message);        // zamień tekst na mapę
            name = Json.getString(msg, "name");                   // odczytaj nazwę
            // Brak pola "load" oznaczamy NaN, by odróżnić go od realnego 0.0 (węzeł bez ruchu)
            load = Json.getDouble(msg, "load", Double.NaN);
            requests = Json.getInt(msg, "requests", 0);           // brak pola = 0 żądań
        } catch (IOException e) {
            System.out.println(colorMessage("[Heartbeat] nieprawidłowa wiadomość: " + message, 196)); // czerwony log błędu
            return;                                               // uszkodzony JSON - porzuć
        }
        if (name == null || Double.isNaN(load)) {         // brakuje nazwy albo obciążenia
            System.out.println(colorMessage("[Heartbeat] brak nazwy lub obciążenia: " + message, 196));
            return;
        }

        MsInfo info = nodes.get(name);                    // znajdź zarejestrowany węzeł
        if (info == null) {                               // nieznany węzeł - nie został zarejestrowany
            System.out.println(colorMessage("[Heartbeat] nieznany węzeł: " + name, 196));
            return;
        }

        boolean wasReady = info.isReady();                // czy to pierwszy heartbeat tego węzła
        info.setLastHeartbeat(System.currentTimeMillis()); // odnów znacznik czasu - węzeł żyje
        info.setLoad(load);                               // zapisz obciążenie
        info.setRequests(requests);                       // zapisz liczbę żądań
        info.setReady(true);                              // pierwszy heartbeat = instancja wystartowała i odpowiada
        // Zwykłe heartbeaty nie są wypisywane (na konsoli zostają tylko anomalie); pokazujemy jedynie start węzła
        if (!wasReady) {
            System.out.println(colorMessage("[Heartbeat] " + name + " zgłosił gotowość", 242));
        }

        // Callback wołamy po aktualizacji stanu, więc obsługa przeciążenia widzi świeże dane
        if (load > LOAD_THRESHOLD && shouldAlert(name)) { // przeciążenie i minął cooldown
            System.out.println(colorMessage("[Alert] " + name + " przekroczył próg obciążenia: " + load, 196));
            onOverload.accept(name, load);                // powiadom właściciela monitora
        }
    }

    /**
     * Ogranicza częstotliwość alertów przeciążenia. Zwraca {@code true} (i zapamiętuje bieżący czas),
     * jeśli dla węzła nie było jeszcze alertu albo od ostatniego minął {@code OVERLOAD_COOLDOWN_MS}.
     */
    private boolean shouldAlert(String name) {
        long now = System.currentTimeMillis();            // bieżący czas
        Long last = lastOverloadAlert.get(name);          // czas poprzedniego alertu (null, jeśli nie było)
        if (last != null && now - last < OVERLOAD_COOLDOWN_MS) { // poprzedni alert był niedawno
            return false;                                 // jeszcze za wcześnie na kolejny
        }
        lastOverloadAlert.put(name, now);                 // zapamiętaj czas tego alertu
        return true;                                      // alert dozwolony
    }

    /**
     * Wywoływane cyklicznie przez planistę: dla każdego węzła, od którego ostatni heartbeat jest starszy
     * niż {@code SILENCE_TIMEOUT_MS}, uruchamia callback {@code onSilent}.
     */
    private void checkSilence() {
        long now = System.currentTimeMillis();            // bieżący czas
        for (Map.Entry<String, MsInfo> entry : nodes.entrySet()) { // sprawdź każdy węzeł
            if (now - entry.getValue().getLastHeartbeat() > SILENCE_TIMEOUT_MS) { // za długo bez sygnału
                try {
                    onSilent.accept(entry.getKey());      // powiadom o ciszy
                } catch (RuntimeException e) {
                    // wyjątek w callbacku nie może wyjść poza zadanie - scheduleAtFixedRate zatrzymałby wszystkie kolejne kontrole
                    System.out.println("[Monitor] błąd obsługi ciszy: " + e.getMessage());
                }
            }
        }
    }
}
