package Forecast;

import Communication.Channel;   // kanał tekstowy nad gniazdem
import Communication.Peer;      // rodzaj rozmówcy (do logów)
import Utils.Json;              // parsowanie i budowanie JSON-a
import Utils.Status;            // kody statusów

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Serwer prognoz ruchu - działa jako osobny proces uruchamiany i restartowany przez Managera.
 *
 * <p><b>Rola:</b> Manager przekazuje tu raporty ruchu zebrane przez Agentów, a Forecaster uczy się na ich
 * podstawie, ile żądań zwykle przychodzi do każdej usługi w danym dniu tygodnia i o danej porze, i potrafi
 * przewidzieć, ile instancji będzie potrzebnych w najbliższych slotach. System działa też bez Forecastera.</p>
 *
 * <p><b>Protokół</b> (JSON w jednej linii):</p>
 * <ul>
 *   <li>{@code Traffic_report} (service, requests, invalid, windowMs) - raport ruchu; bez odpowiedzi,</li>
 *   <li>{@code Plan_request} (service, ahead) - zapytanie o plan; odpowiedź {@code Plan_response}.</li>
 * </ul>
 *
 * <p><b>Wątki:</b> wątek główny przyjmuje połączenia (każde obsługuje osobny wątek), a dwa wątki-demony
 * pracują w tle: {@link #flushLoop()} zapisuje bufor do bazy, {@link #adviceLoop()} przelicza plany.</p>
 */
public class Forecaster {
    // Domyślny port nasłuchu
    public static final int DEFAULT_PORT = 6868;
    // Jak często zrzucać bufor próbek do bazy (zapisy hurtowe są wydajniejsze niż osobny INSERT na raport)
    private static final long FLUSH_INTERVAL_MS = 30_000;
    // Jak często sprawdzać, czy zaczął się nowy slot (częściej niż 15 min, by zmianę wychwycić szybko)
    private static final long ADVICE_CHECK_INTERVAL_MS = 30_000;
    // Na ile slotów do przodu liczyć plany w tle (4 x 15 min = 1 godzina)
    private static final int ADVICE_SLOTS_AHEAD = 4;
    // Górny limit "ahead" w zapytaniu (96 slotów po 15 min = 24 h)
    private static final int MAX_AHEAD = 96;
    // Odrzucamy raporty z oknem pomiarowym dłuższym niż minuta (to błąd lub przerwa, a nie wiarygodny pomiar)
    private static final long MAX_WINDOW_MS = 60_000;

    // Gniazdo serwera
    private final ServerSocket serverSocket;
    // Magazyn próbek i planów (wstrzykiwany - łatwy do podmiany w testach)
    private final TrafficStore store;
    // Logika prognozowania oparta na historii z magazynu
    private final SeasonalPlanner planner;
    // Usługi, od których już dostaliśmy raport (służy do jednorazowego logu "pierwszy raport")
    private final Set<String> seenServices = ConcurrentHashMap.newKeySet();
    // Flaga stanu bazy - komunikat o awarii/powrocie wypisujemy tylko przy zmianie
    private volatile boolean dbDown = false;

    /**
     * @param port  port TCP nasłuchu (rzuca wyjątek, jeśli jest zajęty)
     * @param store magazyn danych używany do zapisu próbek i planowania
     */
    public Forecaster(int port, TrafficStore store) throws IOException {
        this.serverSocket = new ServerSocket(port);       // otwórz port nasłuchu
        this.store = store;                               // zapamiętaj magazyn
        this.planner = new SeasonalPlanner(store);        // utwórz planistę korzystającego z tego magazynu
    }

    /**
     * Punkt wejścia procesu Forecastera (uruchamiany przez Managera jako osobna JVM).
     *
     * @param args opcjonalnie [0] - numer portu nasłuchu; domyślnie {@link #DEFAULT_PORT}
     */
    public static void main(String[] args) throws IOException {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : DEFAULT_PORT; // port z argumentu lub domyślny
        new Forecaster(port, new MysqlTrafficStore()).run(); // utwórz serwer z magazynem MySQL i uruchom go
    }

    /**
     * Uruchamia wątki tła (zapis bufora i planowanie), po czym w nieskończonej pętli przyjmuje połączenia.
     * Metoda nie kończy się normalnie - proces jest zatrzymywany z zewnątrz.
     */
    public void run() {
        System.out.println("[Forecaster]: nasłuchuję na porcie " + serverSocket.getLocalPort()
                + " (minimum obserwacji: " + planner.getMinObservations() + ")"); // informacja o starcie
        startDaemon(this::flushLoop, "forecaster-flush");   // wątek tła: zapis bufora do bazy
        startDaemon(this::adviceLoop, "forecaster-advice"); // wątek tła: przeliczanie planów
        while (true) {                                    // pętla przyjmowania połączeń
            try {
                Socket socket = serverSocket.accept();    // czekaj na połączenie (blokuje)
                new Thread(() -> handleConnection(socket)).start(); // obsłuż w osobnym wątku
            } catch (IOException e) {
                System.out.println("[Forecaster]: błąd akceptowania połączenia: " + e.getMessage());
            }
        }
    }

    /** Startuje zadanie w nazwanym wątku-demonie (nie blokuje zamknięcia procesu). */
    private static void startDaemon(Runnable task, String name) {
        Thread t = new Thread(task, name);                // nowy wątek z nazwą
        t.setDaemon(true);                                // oznacz jako demona
        t.start();                                        // uruchom
    }

    /**
     * Obsługuje jedno połączenie (zwykle od Managera): w pętli czyta wiadomości JSON do zamknięcia połączenia
     * i kieruje je według pola {@code type}. Niepoprawny JSON lub nieznany typ skutkuje odpowiedzią z błędem 400.
     */
    private void handleConnection(Socket socket) {
        // try-with-resources: kanał (i gniazdo) zamknie się automatycznie
        try (Channel peer = new Channel(socket, "Forecaster", Peer.MANAGER)) {
            String message;                               // surowa wiadomość
            // Odbieraj bez logowania (raporty są częste); null = rozmówca zamknął połączenie
            while ((message = peer.receive(false)) != null) {
                Map<String, Object> msg;                  // sparsowana wiadomość
                try {
                    msg = Json.parse(message);            // zamień tekst na mapę
                } catch (IOException e) {
                    peer.send(Status.error(Status.BAD_REQUEST, "Nieprawidłowy JSON")); // odpowiedz błędem 400
                    continue;                             // czekaj na następną wiadomość
                }
                String type = Json.getString(msg, "type"); // typ wiadomości
                if ("Traffic_report".equals(type)) {
                    handleTraffic(msg);                   // raport ruchu - zapisz, bez odpowiedzi
                } else if ("Plan_request".equals(type)) {
                    peer.send(handlePlanRequest(msg)); // zapytanie o plan - odeślij odpowiedź
                } else {
                    peer.send(Status.error(Status.BAD_REQUEST, "Nieznany typ wiadomości")); // nieznany typ
                }
            }
        } catch (Exception e) {
            System.out.println("[Forecaster]: połączenie zamknięte: " + e.getMessage()); // rozłączenie lub błąd
        }
    }

    /**
     * Przetwarza raport ruchu: waliduje pola i dopisuje próbkę do <i>bieżącego</i> slotu w magazynie.
     * Raport nieprawidłowy jest po cichu pomijany. Pole {@code windowMs} opisuje, jak długi fragment slotu
     * raport obejmuje - suma tych okien ("pokrycie") pozwala potem odrzucić sloty z zbyt małą liczbą pomiarów.
     */
    private void handleTraffic(Map<String, Object> msg) {
        String service = Json.getString(msg, "service");  // nazwa usługi
        long requests = Json.getInt(msg, "requests", -1); // liczba prawidłowych żądań (-1 = brak pola)
        long invalid = Json.getInt(msg, "invalid", 0);    // liczba żądań nieprawidłowych
        long windowMs = Json.getInt(msg, "windowMs", 0);  // długość okna pomiarowego
        if (service == null || requests < 0 || windowMs <= 0 || windowMs > MAX_WINDOW_MS) { // walidacja
            return;                                       // odrzuć nieprawidłowy raport
        }
        if (seenServices.add(service)) {                  // add zwraca true tylko za pierwszym razem
            System.out.println("[Forecaster]: pierwszy raport ruchu od usługi " + service);
        }
        // Zapisz próbkę do bieżącego slotu (slotStart zaokrągla "teraz" do początku 15-minutowego slotu)
        store.addSample(service, SeasonalPlanner.slotStart(LocalDateTime.now()), requests, invalid, windowMs);
    }

    /**
     * Odpowiada na {@code Plan_request}. Parametr {@code ahead} to liczba slotów do przodu (0 = bieżący).
     * Przed liczeniem zapisuje bufor do bazy, bo planista czyta z bazy. Gdy baza jest niedostępna,
     * odpowiada statusem OK z {@code hasData=false} - dla Managera to "brak rekomendacji", a nie błąd.
     */
    private String handlePlanRequest(Map<String, Object> msg) {
        String service = Json.getString(msg, "service");  // usługa, której dotyczy zapytanie
        int ahead = Json.getInt(msg, "ahead", 1);         // ile slotów do przodu (domyślnie 1)
        if (service == null || ahead < 0 || ahead > MAX_AHEAD) { // walidacja zapytania
            return Json.object("type", "Plan_response", "status", Status.BAD_REQUEST, "message", "Nieprawidłowe zapytanie");
        }
        try {
            store.flush();                                // zapisz najświeższe próbki do bazy
            Plan plan = planner.plan(service, LocalDateTime.now(), ahead); // policz plan
            return planJson(service, plan);               // zamień plan na odpowiedź JSON
        } catch (SQLException e) {
            // Baza niedostępna: odpowiedz "brak danych" zamiast błędu
            return Json.object("type", "Plan_response", "status", Status.OK, "service", service,
                    "hasData", false, "message", "baza niedostępna");
        }
    }

    /**
     * Serializuje plan do odpowiedzi {@code Plan_response}. Wartości prognozy są zaokrąglane do całych żądań;
     * {@code slot} to początek slotu w formacie ISO-8601.
     */
    private static String planJson(String service, Plan plan) {
        return Json.object("type", "Plan_response", "status", Status.OK, "service", service,
                "hasData", plan.hasData, "slot", plan.slotStart.toString(),
                "expected", Math.round(plan.expected), "peak", Math.round(plan.peak),
                "instances", plan.instances, "observations", plan.observations);
    }

    /**
     * Pętla tła: co {@code FLUSH_INTERVAL_MS} zapisuje bufor próbek do bazy i śledzi dostępność bazy.
     * Błąd zapisu nie przerywa pętli (dane wracają do bufora); kończy się tylko po przerwaniu wątku.
     */
    private void flushLoop() {
        while (true) {                                    // pętla działa przez cały czas życia procesu
            try {
                Thread.sleep(FLUSH_INTERVAL_MS);          // odczekaj do następnego zapisu
                store.flush();                            // zapisz bufor do bazy
                if (dbDown) {                             // zapis się udał, a wcześniej baza była niedostępna
                    dbDown = false;                       // baza wróciła
                    System.out.println("[Forecaster]: baza danych znowu dostępna");
                }
            } catch (InterruptedException e) {
                return;                                   // wątek przerwany - zakończ pętlę
            } catch (SQLException e) {
                reportDbDown(e);                          // zapis się nie udał - odnotuj awarię bazy
            }
        }
    }

    /** Loguje awarię bazy tylko raz - przy przejściu ze stanu "działa" do "niedostępna". */
    private void reportDbDown(SQLException e) {
        if (!dbDown) {                                    // pierwszy błąd po okresie poprawnej pracy
            dbDown = true;                                // zapamiętaj awarię (kolejne błędy nie powtórzą komunikatu)
            System.out.println("[Forecaster]: baza danych niedostępna (" + e.getMessage()
                    + "), raporty ruchu czekają w pamięci");
        }
    }

    /**
     * Pętla tła: raz na każdy nowy slot czasowy (15 min) przelicza i zapisuje plany dla wszystkich usług.
     * Slot uznajemy za obsłużony dopiero po udanym przeliczeniu - po błędzie bazy kolejna iteracja ponowi próbę.
     */
    private void adviceLoop() {
        LocalDateTime lastSlot = null;                    // ostatni obsłużony slot
        try {
            Thread.sleep(5_000);                          // 5 s zwłoki na pierwsze raporty po starcie
            while (true) {
                LocalDateTime slot = SeasonalPlanner.slotStart(LocalDateTime.now()); // bieżący slot
                if (!slot.equals(lastSlot)) {             // zaczął się nowy slot
                    try {
                        computeAdvice();                  // przelicz plany
                        lastSlot = slot;                  // oznacz slot jako obsłużony
                    } catch (SQLException e) {
                        reportDbDown(e);                  // baza zawiodła - slot nie jest obsłużony, spróbujemy ponownie
                    }
                }
                Thread.sleep(ADVICE_CHECK_INTERVAL_MS);   // odczekaj do następnego sprawdzenia
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();           // zachowaj flagę przerwania i zakończ
        }
    }

    /**
     * Dla każdej znanej usługi liczy plany na {@code ADVICE_SLOTS_AHEAD} najbliższych slotów.
     * Plany z danymi są zapisywane w bazie i logowane; gdy danych jest za mało - tylko to odnotowujemy.
     */
    private void computeAdvice() throws SQLException {
        store.flush();                                    // zapisz bufor, by plan uwzględniał najświeższe próbki
        for (String service : store.services()) {         // po wszystkich znanych usługach
            for (int ahead = 1; ahead <= ADVICE_SLOTS_AHEAD; ahead++) { // po kolejnych slotach do przodu
                Plan plan = planner.plan(service, LocalDateTime.now(), ahead); // policz plan
                if (plan.hasData) {                       // mamy rekomendację
                    store.savePlan(service, plan);        // zapisz ją w bazie
                    System.out.println("[Forecaster]: " + service + " " + plan.slotStart.toLocalTime()
                            + " prognoza " + Math.round(plan.expected) + ", szczyt " + Math.round(plan.peak)
                            + " -> zalecane instancje: " + plan.instances + " (obserwacje: " + plan.observations + ")");
                } else {                                  // za mało danych
                    System.out.println("[Forecaster]: " + service + " " + plan.slotStart.toLocalTime()
                            + " brak danych (obserwacje: " + plan.observations + "/" + planner.getMinObservations()
                            + "), system działa reaktywnie");
                }
            }
        }
    }
}
