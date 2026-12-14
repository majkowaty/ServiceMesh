package Managers;

// Kanał tekstowy nad gniazdem TCP (jedna linia = jedna wiadomość)
import Communication.Channel;
// Monitor heartbeatów - wykrywa przeciążenie i brak sygnału od węzłów
import Communication.HeartbeatMonitor;
// Rodzaje rozmówców (do kolorowania logów)
import Communication.Peer;
// Potrzebny tylko dla stałej PORT (port serwera DNS)
import Dns.Dns;
// Potrzebny tylko dla stałej DEFAULT_PORT (port Forecastera)
import Forecast.Forecaster;
// Własny parser/budowniczy JSON-a
import Utils.Json;
// Informacje o węźle (proces, adres, port, stan)
import Utils.MsInfo;
// Kody statusów (200, 404, 503 itd.)
import Utils.Status;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Główny nadzorca systemu. Uruchamia po jednym Agencie dla każdego typu usługi (oraz proces Forecastera),
 * restartuje je po awarii, monitoruje ich heartbeaty, wybiera najmniej obciążoną instancję usługi
 * na prośbę Agentów oraz przekazuje raporty ruchu do Forecastera. Okresowo pyta Forecastera o zalecaną
 * liczbę instancji (na razie tylko jako porada - bez automatycznego skalowania).
 */
public class Manager {
    // Pierwszy port, na którym nasłuchuje Agent; kolejne Agenty dostają 22223, 22224...
    private static final int FIRST_AGENT_PORT = 22222;
    // Adres, pod którym Agenci są dostępni (wszystko działa na jednej maszynie)
    private static final String AGENT_IP = "localhost";
    // Ile ms czekać przed ponownym uruchomieniem procesu, który się zakończył
    private static final long RESTART_DELAY_MS = 2_000;
    // Port, na którym nasłuchuje Forecaster (wspólna stała z klasy Forecaster)
    private static final int FORECASTER_PORT = Forecaster.DEFAULT_PORT;
    // Port, na którym nasłuchuje serwer DNS (wspólna stała z klasy Dns)
    private static final int DNS_PORT = Dns.PORT;
    // Nazwa węzła DNS w monitorze heartbeatów
    private static final String DNS_NAME = "DNS";
    // Maksymalny czas nawiązywania połączenia z Forecasterem
    private static final int FORECASTER_CONNECT_TIMEOUT_MS = 500;
    // Maksymalny czas oczekiwania na odpowiedź Forecastera
    private static final int FORECASTER_REPLY_TIMEOUT_MS = 5_000;
    // Doradca: pierwsze sprawdzenie planu po 30 s od startu...
    private static final long ADVICE_INITIAL_DELAY_S = 30;
    // ...a potem co 60 s
    private static final long ADVICE_PERIOD_S = 60;
    // Tryb doradczy: zalecenia z prognozy są tylko logowane, nie powodują zmian w instancjach
    private static final boolean ADVISORY_ONLY = true;

    /** Dane uruchomionego Agenta: typ obsługiwanej usługi, nazwa, port i jego proces systemowy. */
    static final class AgentRecord {
        // Typ usługi obsługiwanej przez Agenta (np. "Login")
        final String serviceType;
        // Nazwa Agenta, np. "Agent_Login" - używana też jako klucz w monitorze heartbeatów
        final String name;
        // Port, na którym Agent nasłuchuje
        final int port;
        // Aktualny proces Agenta; volatile, bo jest podmieniany przy restarcie z innego wątku
        volatile Process process;
        // Kanał, którym Agent połączył się z Managerem (jego kanał nadzorcy) - służy do wysyłania Agentowi rozkazów
        volatile Channel channel;
        // PID procesu Agenta (z jego heartbeatów); pozwala zabić zawieszonego Agenta, którego uchwytu Manager nie ma (przejęty)
        volatile long pid;
        // Moment uruchomienia lub przejęcia - do czasu karencji, zanim brak heartbeatów zostanie uznany za zawieszenie
        volatile long startedAt = System.currentTimeMillis();
        // Czy trwa właśnie wymiana zawieszonego Agenta (monitor zgłasza ciszę co kilka sekund - wymieniamy tylko raz)
        final java.util.concurrent.atomic.AtomicBoolean replacing = new java.util.concurrent.atomic.AtomicBoolean();

        AgentRecord(String serviceType, int port) {
            this.serviceType = serviceType;           // zapamiętaj typ usługi
            this.name = "Agent_" + serviceType;       // zbuduj nazwę z prefiksu i typu usługi
            this.port = port;                         // zapamiętaj przydzielony port
        }
    }

    /** Ostatnio zaraportowany stan instancji mikroserwisu - podstawa do wyboru instancji. */
    static final class InstanceState {
        // Obciążenie instancji w skali 0.0-1.0
        volatile double load;
        // Liczba żądań w ostatnim interwale
        volatile int requests;
        // Moment (ms od epoki) ostatniego raportu - do wykrywania nieaktualnych wpisów
        volatile long lastReport;
        // Moment ostatniego wybrania tej instancji - rozstrzyga remisy (rotacja round-robin)
        volatile long lastChosen;
        // Moment ostatniej aktywności: pojawienie się instancji, raport z żądaniami > 0 lub wybranie jej do obsługi żądania
        volatile long lastActive = System.currentTimeMillis();
    }

    // Raport instancji starszy niż 3 interwały heartbeatu uznajemy za nieaktualny
    private static final long INSTANCE_REPORT_TTL_MS = HeartbeatMonitor.HEARTBEAT_INTERVAL_MS * 3L;

    // Gniazdo serwera, na którym Manager przyjmuje połączenia od Agentów
    private final ServerSocket serverSocket;
    // usługa -> (nazwa instancji -> jej ostatni stan); ConcurrentHashMap, bo dostępna z wielu wątków
    final Map<String, Map<String, InstanceState>> instances = new ConcurrentHashMap<>();
    // typ usługi -> rekord Agenta, który ją obsługuje
    final Map<String, AgentRecord> agents = new ConcurrentHashMap<>();
    // Jak długo pamiętać odpowiedź Forecastera o dolnej granicy instancji (zapytania Agentów są częste)
    private static final long FLOOR_CACHE_MS = 10_000;
    // usługa -> {zalecana liczba instancji dla bieżącego slotu, moment odczytu}
    final Map<String, long[]> floorCache = new ConcurrentHashMap<>();
    // --- Skalowanie: Manager decyduje, Agenci wykonują rozkazy ---
    // Jak często Manager ocenia stan każdej usługi
    private static final long SCALER_PERIOD_S = 3;
    // Instancja bez ruchu przez tak długo może zostać wygaszona (o ile pula nie spadnie poniżej dolnej granicy)
    private static final long IDLE_TIMEOUT_MS = 15_000;
    // Jak długo czekamy na zgłoszenie się instancji zamówionej rozkazem Start_instance, zanim uznamy zamówienie za nieudane
    private static final long PENDING_START_TTL_MS = 30_000;
    // Jak długo ignorować raporty instancji, której kazaliśmy się zamknąć
    private static final long STOPPED_IGNORE_MS = 10_000;
    // usługa -> momenty wydania rozkazów uruchomienia, na które instancje jeszcze się nie zgłosiły
    final Map<String, Deque<Long>> pendingStarts = new ConcurrentHashMap<>();
    // usługa -> moment ostatniego rozkazu uruchomienia z powodu przeciążenia (cooldown)
    final Map<String, Long> lastScaleUp = new ConcurrentHashMap<>();
    // nazwa instancji -> moment rozkazu wygaszenia
    final Map<String, Long> stopped = new ConcurrentHashMap<>();
    // Ostatnia porada per usługa - by nie logować tej samej porady w kółko
    private final Map<String, String> lastAdvice = new ConcurrentHashMap<>();
    // Aktualny proces Forecastera (podmieniany przy restarcie)
    private volatile Process forecasterProcess;
    // Czy Forecaster jest dostępny (do logowania tylko zmian stanu)
    private volatile boolean forecasterUp = true;
    // Aktualny proces DNS (podmieniany przy restarcie); null, gdy DNS został przejęty po restarcie Managera
    private volatile Process dnsProcess;
    // PID DNS (z jego heartbeatów), moment startu/przejęcia i flaga trwającej wymiany - jak w AgentRecord
    private volatile long dnsPid;
    private volatile long dnsStartedAt = System.currentTimeMillis();
    private final java.util.concurrent.atomic.AtomicBoolean dnsReplacing = new java.util.concurrent.atomic.AtomicBoolean();
    // Po tylu ms bez heartbeatu od świeżo uruchomionego lub przejętego węzła uznajemy go za zawieszonego
    private static final long SILENT_GRACE_MS = 20_000;
    // Przejęty Agent (bez uchwytu procesu) jest "żywy", jeśli jego ostatni heartbeat jest nie starszy niż 3 interwały
    private static final long ADOPTED_ALIVE_MS = HeartbeatMonitor.HEARTBEAT_INTERVAL_MS * 3L;
    // Maksymalny czas nawiązywania połączenia przy sprawdzaniu, czy ktoś nasłuchuje na porcie
    private static final int PORT_PROBE_TIMEOUT_MS = 300;
    // Monitor heartbeatów Agentów; callbacki:
    final HeartbeatMonitor monitor = new HeartbeatMonitor(
            // przeciążenie - tylko wypisz komunikat (skalowaniem zajmują się Agenci)
            (name, load) -> System.out.println("[Manager]: " + name + " ma wysokie obciążenie: " + load),
            // cisza - wywołaj handleSilent
            this::handleSilent);

    /**
     * Startuje nasłuch na porcie, uruchamia po jednym Agencie na typ usługi, Forecastera i doradcę.
     * Krótka pauza po starcie nasłuchu daje czas, by Agenci mogli się z Managerem połączyć.
     */
    /**
     * Konstruktor wyłącznie dla testów jednostkowych (ten sam pakiet): nie otwiera portu i nie uruchamia
     * żadnych procesów ani wątków, dzięki czemu logikę skalowania można sprawdzać na samych strukturach w pamięci.
     */
    Manager() {
        serverSocket = null;
    }

    public Manager(int port) throws IOException, InterruptedException {
        serverSocket = new ServerSocket(port);            // otwórz port nasłuchu Managera
        monitor.start();                                  // uruchom cykliczne sprawdzanie ciszy heartbeatów
        new Thread(this::acceptLoop).start();             // w osobnym wątku przyjmuj przychodzące połączenia
        Thread.sleep(500);                                // krótka pauza, by nasłuch był gotowy przed startem Agentów

        int agentPort = FIRST_AGENT_PORT;                 // pierwszy port dla Agentów
        List<String> types = List.copyOf(Agent.serviceTypes()); // kopia listy typów usług (API, Login, Register)
        for (String type : types) {                       // dla każdego typu usługi...
            AgentRecord record = new AgentRecord(type, agentPort++); // ...utwórz rekord z kolejnym portem
            agents.put(type, record);                     // zapisz go w mapie, by móc go później znaleźć
            if (!adoptAgentIfRunning(record)) {           // po restarcie Managera Agent mógł przeżyć - wtedy go przejmujemy
                spawnAgent(record);                       // w przeciwnym razie uruchom proces Agenta
            }
        }
        if (isListening(FORECASTER_PORT)) {               // Forecaster przeżył poprzedniego Managera
            adoptForecaster();
        } else {
            spawnForecaster();                            // uruchom proces Forecastera
        }
        if (isListening(DNS_PORT)) {                      // DNS przeżył poprzedniego Managera
            adoptDns();
        } else {
            spawnDns();                                   // uruchom proces DNS (adresy instancji API dla klientów)
        }
        startAdvisor();                                   // uruchom cykliczne pytanie Forecastera o plany
        startScaler();                                    // uruchom cykliczne skalowanie (rozkazy dla Agentów)
    }

    /** Przyjmuje połączenia przychodzące (od Agentów i instancji); każde w osobnym wątku. */
    private void acceptLoop() {
        System.out.println("[Manager]: Nasłuchuję na porcie " + serverSocket.getLocalPort()); // informacja o starcie
        while (true) {                                    // pętla działa przez cały czas życia Managera
            try {
                Socket socket = serverSocket.accept();    // czekaj na nowe połączenie (blokuje wątek)
                new Thread(() -> handleConnection(socket)).start(); // obsłuż je w osobnym wątku, by nie blokować kolejnych
            } catch (IOException e) {
                System.out.println("[Manager]: Błąd: " + e.getMessage()); // błąd akceptowania - zaloguj i działaj dalej
            }
        }
    }

    /**
     * Obsługuje wiadomości z jednego połączenia, rozróżniając je po polu "type":
     * Heartbeat (monitor), Instance_status (stan instancji), Traffic_report (przekazanie do Forecastera),
     * Agent_request (wybór Agenta i instancji dla usługi).
     */
    private void handleConnection(Socket socket) {
        // try-with-resources: kanał (a z nim gniazdo) zamknie się automatycznie na końcu
        try (Channel peer = new Channel(socket, "Manager", Peer.AGENT)) {
            String message;                               // surowa treść odebranej wiadomości
            // Czytaj wiadomości do zamknięcia połączenia (receive zwraca null); false = nie loguj każdej (heartbeaty są częste)
            while ((message = peer.receive(false)) != null) {
                bindAgentChannel(message, peer);          // jeśli to heartbeat Agenta - zapamiętaj kanał do wysyłania rozkazów
                String type;                              // wartość pola "type" wiadomości
                Map<String, Object> msg;                  // sparsowana wiadomość
                try {
                    msg = Json.parse(message);            // zamień tekst JSON na mapę
                    type = Json.getString(msg, "type");   // odczytaj typ wiadomości
                } catch (IOException e) {
                    peer.logIncoming(message);            // niepoprawny JSON - tylko pokaż w logu
                    continue;                             // i czekaj na następną wiadomość
                }
                if ("Heartbeat".equals(type)) {
                    monitor.onHeartbeat(message);         // sygnał życia od Agenta -> odśwież jego stan w monitorze
                } else if ("Instance_status".equals(type)) {
                    recordInstanceStatus(msg);            // raport o instancji mikroserwisu -> zapamiętaj obciążenie
                } else if ("Traffic_report".equals(type)) {
                    forwardTraffic(message);              // raport ruchu -> przekaż do Forecastera
                } else if ("Agent_request".equals(type)) {
                    peer.logIncoming(message);            // zapytanie o usługę - pokaż w logu
                    peer.send(handleAgentRequest(Json.getString(msg, "service"))); // odeślij adres Agenta i wybraną instancję
                } else {
                    peer.logIncoming(message);            // nieznany typ - tylko zaloguj
                }
            }
        } catch (Exception e) {
            System.out.println("[Manager]: Połączenie zamknięte: " + e.getMessage()); // rozłączenie lub błąd - zaloguj
        }
    }

    /** Uruchamia proces Forecastera i rejestruje callback restartu na wypadek jego zakończenia. */
    private void spawnForecaster() {
        try {
            Process process = createForecasterProcess();  // uruchom nowy proces JVM z Forecasterem
            forecasterProcess = process;                  // zapamiętaj go jako aktualny
            process.onExit().thenRun(() -> onForecasterExit(process)); // gdy proces się zakończy - wywołaj obsługę restartu
        } catch (IOException e) {
            System.out.println("[Manager]: Nie udało się uruchomić Forecastera: " + e.getMessage()); // start się nie udał
        }
    }

    /** Po zakończeniu Forecastera uruchamia go ponownie po krótkim opóźnieniu (ignoruje przestarzałe procesy). */
    private void onForecasterExit(Process exited) {
        if (forecasterProcess != exited) {                // to nie jest aktualny proces (został już zastąpiony)
            return;                                       // nic nie rób
        }
        System.out.println("[Manager]: Forecaster zakończył działanie, uruchamiam ponownie");
        new Thread(() -> {                                // restart w osobnym wątku, by nie blokować callbacku procesu
            try {
                Thread.sleep(RESTART_DELAY_MS);           // odczekaj chwilę (np. aż zwolni się port)
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();       // zachowaj flagę przerwania
                return;                                   // przerwano - zrezygnuj z restartu
            }
            spawnForecaster();                            // uruchom Forecastera ponownie
        }, "forecaster-restart").start();                 // nazwa wątku ułatwia diagnostykę
    }

    /** Tworzy nowy proces JVM z klasą Forecaster (to samo classpath, wyjście przekierowane do konsoli Managera). */
    private Process createForecasterProcess() throws IOException {
        ProcessBuilder pb = new ProcessBuilder(
                "java", "-Xmx128m", "-Xms16m", "-Xss512k", "-XX:MaxMetaspaceSize=64m", "-XX:+UseSerialGC", // limity pamięci procesu potomnego
                "-Dforecast.slotMinutes=" + Integer.getInteger("forecast.slotMinutes", 15), // ta sama długość slotu co w Managerze
                "-Dforecast.minObservations=" + Integer.getInteger("forecast.minObservations", 3), // ten sam próg obserwacji
                "-cp", System.getProperty("java.class.path"), // classpath bieżącego procesu
                "Forecast.Forecaster",                    // klasa z metodą main do uruchomienia
                String.valueOf(FORECASTER_PORT)           // argument: port nasłuchu Forecastera
        );
        pb.inheritIO();                                   // wyjście procesu potomnego trafia do tej samej konsoli
        return pb.start();                                // uruchom proces i zwróć jego uchwyt
    }

    /** Uruchamia proces DNS i rejestruje callback restartu na wypadek jego zakończenia. */
    void spawnDns() {
        try {
            Process process = createDnsProcess();         // uruchom nowy proces JVM z serwerem DNS
            dnsProcess = process;                         // zapamiętaj go jako aktualny
            dnsStartedAt = System.currentTimeMillis();    // od teraz liczy się czas karencji dla ciszy heartbeatów
            monitor.register(DNS_NAME, new MsInfo(process, AGENT_IP, DNS_PORT)); // zacznij monitorować heartbeaty DNS
            process.onExit().thenRun(() -> onDnsExit(process)); // gdy proces się zakończy - wywołaj obsługę restartu
        } catch (IOException e) {
            System.out.println("[Manager]: Nie udało się uruchomić DNS: " + e.getMessage()); // start się nie udał
        }
    }

    /** Po zakończeniu DNS uruchamia go ponownie po krótkim opóźnieniu (ignoruje przestarzałe procesy). */
    private void onDnsExit(Process exited) {
        if (dnsProcess != exited) {                       // to nie jest aktualny proces (został już zastąpiony)
            return;                                       // nic nie rób
        }
        System.out.println("[Manager]: DNS zakończył działanie, uruchamiam ponownie");
        new Thread(() -> {                                // restart w osobnym wątku, by nie blokować callbacku procesu
            try {
                Thread.sleep(RESTART_DELAY_MS);           // odczekaj chwilę (np. aż zwolni się port)
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();       // zachowaj flagę przerwania
                return;                                   // przerwano - zrezygnuj z restartu
            }
            spawnDns();                                   // uruchom DNS ponownie
        }, "dns-restart").start();                        // nazwa wątku ułatwia diagnostykę
    }

    /** Tworzy nowy proces JVM z klasą Dns (to samo classpath, wyjście przekierowane do konsoli Managera). */
    private Process createDnsProcess() throws IOException {
        ProcessBuilder pb = new ProcessBuilder(
                "java", "-Xmx128m", "-Xms16m", "-Xss512k", "-XX:MaxMetaspaceSize=64m", "-XX:+UseSerialGC", // polecenie "java" z limitami pamięci
                "-cp", System.getProperty("java.class.path"), // classpath bieżącego procesu
                "Dns.Dns",                                // klasa z metodą main do uruchomienia
                DNS_NAME,                                 // arg 0: nazwa węzła
                String.valueOf(DNS_PORT),                 // arg 1: port nasłuchu DNS
                "localhost",                              // arg 2: host nadzorcy (Manager)
                String.valueOf(serverSocket.getLocalPort()) // arg 3: port nadzorcy (Manager)
        );
        pb.inheritIO();                                   // wyjście procesu potomnego trafia do tej samej konsoli
        return pb.start();                                // uruchom proces i zwróć jego uchwyt
    }

    /**
     * Wysyła wiadomość do Forecastera (nowe, krótkotrwałe połączenie z limitami czasu).
     *
     * @param expectReply czy czekać na odpowiedź; jeśli nie - zwraca null od razu po wysłaniu
     */
    private Map<String, Object> forecasterRequest(String json, boolean expectReply) throws IOException {
        Socket socket = new Socket();                     // puste gniazdo - połączymy je ręcznie z limitem czasu
        try {
            socket.connect(new InetSocketAddress("localhost", FORECASTER_PORT), FORECASTER_CONNECT_TIMEOUT_MS); // połącz (max 0,5 s)
            socket.setSoTimeout(FORECASTER_REPLY_TIMEOUT_MS); // limit oczekiwania na odpowiedź przy odczycie
        } catch (IOException e) {
            socket.close();                               // nie udało się połączyć - zwolnij gniazdo
            throw e;                                      // i przekaż błąd wyżej
        }
        try (Channel forecaster = new Channel(socket, "Manager", Peer.FORECASTER)) { // opakuj gniazdo w kanał
            forecaster.send(json);                 // wyślij wiadomość (bez logowania)
            if (!expectReply) {                           // nie oczekujemy odpowiedzi (np. raport ruchu)
                return null;                              // koniec - kanał zamknie się automatycznie
            }
            String response = forecaster.receive(false);  // czekaj na odpowiedź (max 5 s)
            if (response == null) {                       // druga strona zamknęła połączenie bez odpowiedzi
                throw new IOException("Forecaster zamknął połączenie");
            }
            return Json.parse(response);                  // zamień odpowiedź na mapę i zwróć
        }
    }

    /** Zapamiętuje dostępność Forecastera i loguje tylko zmianę stanu. System działa dalej także bez niego (reaktywnie). */
    private void markForecaster(boolean up) {
        if (forecasterUp == up) {                         // stan się nie zmienił
            return;                                       // nie loguj nic nowego
        }
        forecasterUp = up;                                // zapamiętaj nowy stan
        System.out.println(up                             // wypisz komunikat zależny od kierunku zmiany
                ? "[Manager]: Forecaster znowu dostępny"
                : "[Manager]: Forecaster niedostępny, system działa reaktywnie, ruch nie jest zapisywany");
    }

    /** Przekazuje raport ruchu od Agenta do Forecastera (bez oczekiwania na odpowiedź). */
    private void forwardTraffic(String report) {
        try {
            forecasterRequest(report, false);             // wyślij raport w niezmienionej postaci, bez czekania na odpowiedź
            markForecaster(true);                         // się udało -> Forecaster jest dostępny
        } catch (IOException e) {
            markForecaster(false);                        // błąd połączenia -> uznaj Forecastera za niedostępnego
        }
    }

    /** Uruchamia cykliczne zadanie doradcy w wątku-demonie. */
    private void startAdvisor() {
        // Jednowątkowy planista; własna fabryka wątków pozwala nadać nazwę i ustawić tryb demona
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "manager-advisor");  // nazwany wątek
            t.setDaemon(true);                            // demon - nie blokuje zamknięcia programu
            return t;
        });
        // Wywołuj adviseOnce po 30 s od startu, a potem co 60 s
        scheduler.scheduleAtFixedRate(this::adviseOnce, ADVICE_INITIAL_DELAY_S, ADVICE_PERIOD_S, TimeUnit.SECONDS);
    }

    /**
     * Jeden przebieg doradcy: dla każdej usługi pyta Forecastera o plan na kolejny slot,
     * porównuje zalecaną liczbę instancji z aktualną i zgłasza poradę tylko wtedy, gdy się zmieniła.
     */
    private void adviseOnce() {
        for (String service : Agent.serviceTypes()) {     // po kolei dla każdej usługi
            try {
                // Zapytaj o plan na następny slot (ahead = 1) i poczekaj na odpowiedź (true)
                Map<String, Object> plan = forecasterRequest(
                        Json.object("type", "Plan_request", "service", service, "ahead", 1), true);
                markForecaster(true);                     // odpowiedział -> jest dostępny
                if (!Json.getBoolean(plan, "hasData", false)) { // Forecaster nie ma dość danych na rekomendację
                    lastAdvice.remove(service);           // zapomnij starą poradę (nie jest już aktualna)
                    continue;                             // przejdź do następnej usługi
                }
                int recommended = Json.getInt(plan, "instances", 0); // zalecana liczba instancji
                int current = activeInstances(service);   // ile instancji faktycznie działa
                // Zbuduj tekst porady, np. "Login 2026-12-02T12:30: zalecane instancje 2, obecnie 1"
                String advice = service + " " + Json.getString(plan, "slot") + ": zalecane instancje " + recommended
                        + ", obecnie " + current;
                // put zwraca poprzednią poradę; jeśli różni się od nowej - zgłoś zmianę
                if (!advice.equals(lastAdvice.put(service, advice))) {
                    onPlan(service, recommended, current, advice);
                }
            } catch (IOException e) {
                markForecaster(false);                    // Forecaster niedostępny
                return;                                   // nie ma sensu pytać o kolejne usługi w tym przebiegu
            }
        }
    }

    /** Zapamiętuje kanał Agenta (z jego heartbeata), żeby Manager mógł wysyłać mu rozkazy uruchomienia i wygaszenia. */
    void bindAgentChannel(String message, Channel peer) {
        if (!message.contains("\"Heartbeat\"")) {
            return;                                       // tanie sprawdzenie przed parsowaniem - większość wiadomości to nie heartbeaty
        }
        try {
            Map<String, Object> heartbeat = Json.parse(message);
            String name = Json.getString(heartbeat, "name");
            long pid = (long) Json.getDouble(heartbeat, "pid", 0);   // PID węzła - pozwala zabić go, gdy się zawiesi
            for (AgentRecord record : agents.values()) {
                if (record.name.equals(name)) {
                    if (record.channel != peer) {
                        record.channel = peer;            // nowe połączenie (np. po restarcie Agenta) zastępuje stare
                    }
                    if (pid > 0) {
                        record.pid = pid;
                    }
                }
            }
            if (DNS_NAME.equals(name) && pid > 0) {
                dnsPid = pid;
            }
        } catch (IOException ignored) {
        }
    }

    /** Wysyła rozkaz Agentowi usługi; zwraca false, gdy Agent nie jest połączony lub zapis się nie udał. */
    boolean sendOrder(String service, String order) {
        AgentRecord record = agents.get(service);
        Channel channel = record == null ? null : record.channel;
        if (channel == null) {
            return false;
        }
        try {
            channel.send(order);
            return true;
        } catch (IOException e) {
            record.channel = null;                        // martwy kanał - nowy zostanie zapamiętany przy kolejnym heartbeacie
            return false;
        }
    }

    /** Uruchamia cykliczne zadanie skalowania w wątku-demonie. */
    private void startScaler() {
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "manager-scaler");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleAtFixedRate(() -> {
            for (String service : Agent.serviceTypes()) {
                try {
                    scaleOnce(service);
                } catch (RuntimeException e) {
                    System.out.println("[Manager]: błąd skalowania " + service + ": " + e.getMessage()); // jeden błąd nie zatrzymuje pętli
                }
            }
        }, 6, SCALER_PERIOD_S, TimeUnit.SECONDS);
    }

    /**
     * Jeden przebieg skalowania usługi. Manager decyduje, a Agent wykonuje rozkazy:
     * <ol>
     *   <li>uzupełnienie do minimum z konfiguracji (start systemu) - rozkaz {@code Start_instance},</li>
     *   <li>przeciążenie: któraś instancja ma obciążenie powyżej progu, minął cooldown i jest miejsce - {@code Start_instance},</li>
     *   <li>bezczynność: instancje bez ruchu przez {@code IDLE_TIMEOUT_MS} są wygaszane rozkazem {@code Stop_instance},
     *       ale tylko dopóki pula jest większa niż dolna granica = max(minimum z konfiguracji, zapowiedź Forecastera
     *       dla bieżącego slotu).</li>
     * </ol>
     * Do liczby instancji wliczane są też te zamówione, które jeszcze się nie zgłosiły (by nie zamawiać podwójnie).
     */
    void scaleOnce(String service) {
        ServiceConfig config = ServiceConfig.forService(service);
        long now = System.currentTimeMillis();
        Deque<Long> pending = pendingStarts.computeIfAbsent(service, k -> new java.util.concurrent.ConcurrentLinkedDeque<>());
        pending.removeIf(t -> now - t > PENDING_START_TTL_MS);   // zamówienie, na które nikt się nie zgłosił, wygasa
        Map<String, InstanceState> known = instances.computeIfAbsent(service, k -> new ConcurrentHashMap<>());
        known.values().removeIf(s -> now - s.lastReport > INSTANCE_REPORT_TTL_MS);
        stopped.values().removeIf(t -> now - t > 60_000);
        int total = known.size() + pending.size();
        // 1. Minimum z konfiguracji
        while (total < config.minInstances) {
            if (!orderStart(service, pending, now)) {
                return;                                   // Agent niedostępny - spróbujemy w następnym przebiegu
            }
            total++;
        }

        // 2. Przeciążenie -> dokładamy jedną instancję (cooldown chroni przed lawiną startów)
        boolean overloaded = known.values().stream().anyMatch(s -> s.load > HeartbeatMonitor.LOAD_THRESHOLD);
        long lastUp = lastScaleUp.getOrDefault(service, 0L);
        if (overloaded && pending.isEmpty() && total < config.maxInstances && now - lastUp >= config.scaleUpCooldownMs) {
            if (orderStart(service, pending, now)) {
                lastScaleUp.put(service, now);
                total++;
            }
            return;                                       // w tym przebiegu nie wygaszamy
        }

        // 3. Bezczynność -> wygaszanie nadwyżki ponad dolną granicę
        if (!pending.isEmpty() || total <= config.minInstances) {
            return;                                       // coś się uruchamia albo pula jest na minimum - nie ma czego wygaszać
        }
        int floor = Math.max(config.minInstances, Math.min(forecastFloor(service), config.maxInstances));
        List<Map.Entry<String, InstanceState>> idle = new java.util.ArrayList<>();
        for (Map.Entry<String, InstanceState> e : known.entrySet()) {
            if (now - e.getValue().lastActive >= IDLE_TIMEOUT_MS) {
                idle.add(e);
            }
        }
        idle.sort((a, b) -> Long.compare(a.getValue().lastActive, b.getValue().lastActive));   // najdłużej bezczynne najpierw
        for (Map.Entry<String, InstanceState> e : idle) {
            if (total <= floor) {
                break;                                    // dolna granica osiągnięta - reszta zostaje (np. zapowiedź Forecastera)
            }
            if (sendOrder(service, Json.object("type", "Stop_instance", "service", service, "name", e.getKey()))) {
                known.remove(e.getKey());                 // od teraz nie wybieramy jej do obsługi żądań
                stopped.put(e.getKey(), now);
                total--;
                System.out.println("[Manager]: rozkaz wygaszenia " + e.getKey() + " (bezczynna, pula: " + total
                        + ", dolna granica: " + floor + ")");
            }
        }
    }

    /** Wysyła Agentowi usługi rozkaz uruchomienia instancji i zapamiętuje zamówienie; false, gdy rozkazu nie udało się wysłać. */
    boolean orderStart(String service, Deque<Long> pending, long now) {
        if (!sendOrder(service, Json.object("type", "Start_instance", "service", service))) {
            return false;
        }
        pending.add(now);
        return true;
    }

    /**
     * Liczba instancji zalecana przez Forecastera dla bieżącego slotu (ahead = 0); 0, gdy brak danych lub Forecaster
     * nie odpowiada (wtedy system działa reaktywnie). Wynik jest przez chwilę pamiętany, więc zapytania Agentów
     * nie obciążają Forecastera.
     */
    private int forecastFloor(String service) {
        if (service == null) {
            return 0;
        }
        long now = System.currentTimeMillis();
        long[] cached = floorCache.get(service);          // [0] = liczba instancji, [1] = moment odczytu
        if (cached != null && now - cached[1] < FLOOR_CACHE_MS) {
            return (int) cached[0];
        }
        int floor = 0;
        try {
            Map<String, Object> plan = forecasterRequest(
                    Json.object("type", "Plan_request", "service", service, "ahead", 0), true);
            markForecaster(true);
            if (Json.getBoolean(plan, "hasData", false)) {
                floor = Json.getInt(plan, "instances", 0);
            }
        } catch (IOException e) {
            markForecaster(false);                        // brak Forecastera = brak zapowiedzi (też zapamiętane na chwilę)
        }
        floorCache.put(service, new long[]{floor, now});
        return floor;
    }

    /** Reakcja na nową poradę. W trybie doradczym tylko loguje; miejsce na przyszłe automatyczne skalowanie. */
    private void onPlan(String service, int recommended, int current, String advice) {
        if (ADVISORY_ONLY) {                              // tryb doradczy włączony
            System.out.println("[Doradca] " + advice + " (tryb doradczy, bez zmian)"); // tylko pokaż poradę
            return;                                       // nie zmieniaj liczby instancji
        }
        // (tu w przyszłości: faktyczne skalowanie do wartości "recommended")
    }

    /** Liczy instancje usługi, które zaraportowały stan w ostatnim czasie (nie przekroczyły TTL). */
    private int activeInstances(String service) {
        Map<String, InstanceState> known = instances.get(service); // znane instancje tej usługi
        if (known == null) {                              // nikt jeszcze nic nie zaraportował
            return 0;
        }
        long now = System.currentTimeMillis();            // bieżący czas do porównań
        int count = 0;                                    // licznik aktywnych instancji
        for (InstanceState state : known.values()) {      // przejrzyj wszystkie znane instancje
            if (now - state.lastReport <= INSTANCE_REPORT_TTL_MS) { // raport jest świeży
                count++;                                  // instancja jest aktywna
            }
        }
        return count;
    }

    /**
     * Odpowiada na pytanie "gdzie jest usługa X?": zwraca adres Agenta tej usługi i nazwę zalecanej instancji.
     * Błędy: 404 dla nieznanej usługi, 503 gdy proces Agenta nie działa.
     */
    String handleAgentRequest(String service) {
        AgentRecord record = service == null ? null : agents.get(service); // znajdź Agenta (null, jeśli brak nazwy lub usługi)
        if (record == null) {                             // nieznana usługa
            return Json.object("type", "Agent_response", "status", Status.NOT_FOUND, "message", "nieznana usługa");
        }
        if (!isAgentAlive(record)) {                      // Agent nie działa (np. właśnie się restartuje)
            return Json.object("type", "Agent_response", "status", Status.SERVICE_UNAVAILABLE,
                    "message", "agent usługi jest chwilowo niedostępny");
        }
        String instance = chooseInstance(service);        // wybierz najlepszą instancję usługi (może być null)
        // Odpowiedź: adres i port Agenta oraz nazwa wybranej instancji
        return Json.object("type", "Agent_response", "status", Status.OK,
                "ip", AGENT_IP, "port", record.port, "instance", instance);
    }

    /** Zapisuje najnowsze obciążenie i liczbę żądań instancji (tworzy wpis przy pierwszym raporcie). */
    void recordInstanceStatus(Map<String, Object> msg) {
        String service = Json.getString(msg, "service");  // do jakiej usługi należy instancja
        String name = Json.getString(msg, "name");        // nazwa instancji, np. "Login_12111"
        if (service == null || name == null) {            // niekompletny raport
            return;                                       // ignoruj
        }
        // Znajdź (lub utwórz) mapę instancji usługi, a w niej wpis tej instancji
        Long stoppedAt = stopped.get(name);
        if (stoppedAt != null && System.currentTimeMillis() - stoppedAt < STOPPED_IGNORE_MS) {
            return;                                       // spóźniony raport instancji, którą kazaliśmy wygasić - nie wskrzeszamy jej wpisu
        }
        Map<String, InstanceState> known = instances.computeIfAbsent(service, k -> new ConcurrentHashMap<>());
        boolean isNew = !known.containsKey(name);
        InstanceState state = known.computeIfAbsent(name, k -> new InstanceState());
        if (isNew) {
            Deque<Long> pending = pendingStarts.get(service);
            if (pending != null) {
                pending.poll();                           // jedna z zamówionych instancji właśnie się zgłosiła
            }
        }
        if (Json.getInt(msg, "requests", 0) > 0) {
            state.lastActive = System.currentTimeMillis(); // instancja obsługuje ruch - nie jest bezczynna
        }
        state.load = Json.getDouble(msg, "load", 0.0);    // zapisz obciążenie
        state.requests = Json.getInt(msg, "requests", 0); // zapisz liczbę żądań
        state.lastReport = System.currentTimeMillis();    // odśwież znacznik czasu raportu
    }

    /**
     * Wybiera instancję: usuwa nieaktualne wpisy, preferuje instancje poniżej progu obciążenia
     * (a jeśli wszystkie są przeciążone - najlepszą z wszystkich). Metoda synchronizowana,
     * by równoległe zapytania nie dostały tej samej instancji.
     */
    synchronized String chooseInstance(String service) {
        Map<String, InstanceState> known = instances.get(service); // znane instancje usługi
        if (known == null) {                              // brak raportów - nie ma z czego wybierać
            return null;
        }
        long now = System.currentTimeMillis();            // bieżący czas
        known.values().removeIf(s -> now - s.lastReport > INSTANCE_REPORT_TTL_MS); // usuń instancje, które przestały raportować
        String best = null;                               // najlepsza instancja poniżej progu obciążenia
        String bestAny = null;                            // najlepsza instancja w ogóle (awaryjnie)
        for (Map.Entry<String, InstanceState> e : known.entrySet()) { // sprawdź każdą instancję
            bestAny = better(known, bestAny, e.getKey()) ? e.getKey() : bestAny; // aktualizuj "najlepszą w ogóle"
            if (e.getValue().load <= HeartbeatMonitor.LOAD_THRESHOLD) { // instancja nie jest przeciążona
                best = better(known, best, e.getKey()) ? e.getKey() : best; // aktualizuj "najlepszą nieprzeciążoną"
            }
        }
        String chosen = best != null ? best : bestAny;    // preferuj nieprzeciążoną, a gdy jej nie ma - weź najlepszą z przeciążonych
        if (chosen != null) {
            known.get(chosen).lastChosen = now;           // zapamiętaj moment wyboru (rotacja przy remisach)
            known.get(chosen).lastActive = now;           // dostała zadanie - ruch dotrze za chwilę, więc nie jest bezczynna
        }
        return chosen;
    }

    /** Czy kandydat jest lepszy od obecnego: mniejsze obciążenie wygrywa, a przy remisie ta, która dawniej była wybrana (rotacja). */
    private static boolean better(Map<String, InstanceState> known, String current, String candidate) {
        if (current == null) {                            // nie mamy jeszcze żadnego zwycięzcy
            return true;                                  // pierwszy kandydat wygrywa automatycznie
        }
        InstanceState c = known.get(current);             // stan obecnego zwycięzcy
        InstanceState n = known.get(candidate);           // stan kandydata
        if (n.load != c.load) {                           // obciążenia się różnią
            return n.load < c.load;                       // wygrywa mniej obciążona
        }
        return n.lastChosen < c.lastChosen;               // remis: wygrywa ta, której dawno nie wybierano
    }

    /** Uruchamia proces Agenta, rejestruje go w monitorze heartbeatów i ustawia automatyczny restart po zakończeniu. */
    void spawnAgent(AgentRecord record) {
        try {
            Process process = createProcess(record);      // uruchom proces Agenta
            record.process = process;                     // zapamiętaj go w rekordzie
            record.startedAt = System.currentTimeMillis(); // od teraz liczy się czas karencji dla ciszy heartbeatów
            monitor.register(record.name, new MsInfo(process, AGENT_IP, record.port)); // zacznij monitorować heartbeaty Agenta
            process.onExit().thenRun(() -> onAgentExit(record, process)); // po zakończeniu procesu - obsłuż restart
        } catch (IOException e) {
            System.out.println("[Manager]: Nie udało się uruchomić " + record.name + ": " + e.getMessage());
        }
    }

    /** Restartuje Agenta po awarii (po krótkim opóźnieniu); pomija, jeśli proces został już zastąpiony nowym. */
    private void onAgentExit(AgentRecord record, Process exited) {
        if (record.process != exited) {                   // to już nie jest aktualny proces tego Agenta
            return;                                       // nie restartuj drugi raz
        }
        System.out.println("[Manager]: " + record.name + " zakończył działanie, uruchamiam ponownie");
        new Thread(() -> {                                // restart w osobnym wątku
            try {
                Thread.sleep(RESTART_DELAY_MS);           // chwila przerwy przed ponownym startem
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();       // zachowaj flagę przerwania
                return;                                   // przerwano - zrezygnuj z restartu
            }
            spawnAgent(record);                           // uruchom Agenta od nowa (ten sam rekord i port)
        }, record.name + "-restart").start();             // nazwa wątku ułatwia diagnostykę
    }

    /**
     * Callback monitora: węzeł przestał wysyłać heartbeaty. Agenta i DNS, które nadal działają (proces żyje albo został
     * przejęty), ale milczą, uznajemy za zawieszone: zabijamy je i uruchamiamy od nowa. Padnięcie procesu obsługuje
     * {@link #onAgentExit} / {@link #onDnsExit}, więc tu je pomijamy. Monitor zgłasza ciszę co kilka sekund, dlatego
     * wymiana jest jednorazowa (flaga {@code replacing}) i dopiero po czasie karencji od startu węzła.
     */
    void handleSilent(String name) {
        for (AgentRecord record : agents.values()) {
            if (record.name.equals(name)) {
                replaceSilentAgent(record);
                return;
            }
        }
        if (DNS_NAME.equals(name)) {
            replaceSilentDns();
            return;
        }
        System.out.println("[Monitor] brak heartbeata od: " + name);
    }

    /** Wymienia zawieszonego Agenta: zabija go (po uchwycie albo po PID z heartbeatów) i uruchamia nowego. */
    private void replaceSilentAgent(AgentRecord record) {
        if (System.currentTimeMillis() - record.startedAt < SILENT_GRACE_MS) {
            return;                                       // dopiero startuje lub został przejęty - dajemy mu czas
        }
        Process process = record.process;
        if (process != null && !process.isAlive()) {
            return;                                       // proces padł - restart zrobi onAgentExit
        }
        long pid = record.pid;
        if (process == null && pid <= 0) {
            System.out.println("[Monitor] " + record.name + " milczy, ale nie znam jego PID - nie mogę go zastąpić");
            return;
        }
        if (!record.replacing.compareAndSet(false, true)) {
            return;                                       // wymiana już trwa
        }
        System.out.println("[Monitor] " + record.name + " nie nadaje (zawieszony), zastępuję go nowym");
        new Thread(() -> {
            try {
                record.process = null;                    // najpierw odepnij stary proces, by jego koniec nie wywołał drugiego restartu
                terminate(process, pid);
                record.pid = 0;
                spawnAgent(record);
            } finally {
                record.replacing.set(false);
            }
        }, record.name + "-replace").start();
    }

    /** Wymienia zawieszony DNS tak samo jak Agenta. */
    private void replaceSilentDns() {
        if (System.currentTimeMillis() - dnsStartedAt < SILENT_GRACE_MS) {
            return;
        }
        Process process = dnsProcess;
        if (process != null && !process.isAlive()) {
            return;                                       // proces padł - restart zrobi onDnsExit
        }
        long pid = dnsPid;
        if (process == null && pid <= 0) {
            System.out.println("[Monitor] DNS milczy, ale nie znam jego PID - nie mogę go zastąpić");
            return;
        }
        if (!dnsReplacing.compareAndSet(false, true)) {
            return;
        }
        System.out.println("[Monitor] DNS nie nadaje (zawieszony), zastępuję go nowym");
        new Thread(() -> {
            try {
                dnsProcess = null;
                terminate(process, pid);
                dnsPid = 0;
                spawnDns();
            } finally {
                dnsReplacing.set(false);
            }
        }, "dns-replace").start();
    }

    /**
     * Zabija proces i czeka (do 5 s) na zwolnienie portu: własny po uchwycie, a przejęty po PID. Pakietowa, by testy
     * mogły ją podmienić na wersję, która nie zabija prawdziwych procesów.
     */
    void terminate(Process process, long pid) {
        try {
            if (process != null) {
                process.destroyForcibly();
                process.waitFor(5, TimeUnit.SECONDS);
            } else if (pid > 0) {
                ProcessHandle handle = ProcessHandle.of(pid).orElse(null);
                if (handle != null) {
                    handle.destroyForcibly();
                    handle.onExit().get(5, TimeUnit.SECONDS);
                }
            }
        } catch (Exception e) {
            System.out.println("[Monitor] nie udało się zakończyć procesu: " + e.getMessage());
        }
    }

    /** Czy ktoś nasłuchuje na porcie lokalnym (krótka próba połączenia). */
    boolean isListening(int port) {
        try (Socket probe = new Socket()) {
            probe.connect(new InetSocketAddress(AGENT_IP, port), PORT_PROBE_TIMEOUT_MS);
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    /**
     * Po restarcie Managera Agent poprzedniego Managera może jeszcze działać (trzyma port). Zamiast uruchamiać drugiego
     * (który padłby na zajętym porcie) rejestrujemy go w monitorze bez uchwytu procesu; Agent sam połączy się z nowym
     * Managerem i jego heartbeaty (z PID) zastąpią uchwyt. Zwraca true, gdy Agenta przejęto.
     */
    boolean adoptAgentIfRunning(AgentRecord record) {
        if (!isListening(record.port)) {
            return false;
        }
        record.process = null;
        record.startedAt = System.currentTimeMillis();
        monitor.register(record.name, new MsInfo(AGENT_IP, record.port));
        System.out.println("[Manager]: przejęto działającego " + record.name + " (port " + record.port + ")");
        return true;
    }

    /** Przejmuje działający DNS (patrz {@link #adoptAgentIfRunning}). */
    void adoptDns() {
        dnsProcess = null;
        dnsStartedAt = System.currentTimeMillis();
        monitor.register(DNS_NAME, new MsInfo(AGENT_IP, DNS_PORT));
        System.out.println("[Manager]: przejęto działający DNS (port " + DNS_PORT + ")");
    }

    /**
     * Przejmuje działającego Forecastera. Nie ma on połączenia z nadzorcą (brak heartbeatów), więc o jego padnięciu
     * świadczy tylko brak nasłuchu na porcie - pilnuje tego wątek w tle, który po dwóch nieudanych sprawdzeniach
     * uruchamia nowego Forecastera.
     */
    void adoptForecaster() {
        forecasterProcess = null;
        System.out.println("[Manager]: przejęto działającego Forecastera (port " + FORECASTER_PORT + ")");
        Thread watcher = new Thread(() -> {
            int misses = 0;
            while (misses < 2) {
                try {
                    Thread.sleep(5_000);
                } catch (InterruptedException e) {
                    return;
                }
                misses = isListening(FORECASTER_PORT) ? 0 : misses + 1;
            }
            System.out.println("[Manager]: przejęty Forecaster przestał nasłuchiwać, uruchamiam nowego");
            spawnForecaster();
        }, "forecaster-watch");
        watcher.setDaemon(true);
        watcher.start();
    }

    /** Czy Agent żyje: własny - po procesie, przejęty (bez uchwytu) - po świeżości ostatniego heartbeatu. */
    boolean isAgentAlive(AgentRecord record) {
        Process process = record.process;
        if (process != null) {
            return process.isAlive();
        }
        MsInfo info = monitor.get(record.name);
        return info != null && System.currentTimeMillis() - info.getLastHeartbeat() < ADOPTED_ALIVE_MS;
    }

    /**
     * Tworzy proces Agenta (klasa Managers.Agent) z argumentami: nazwa, port własny, host i port Managera
     * (jako nadzorcy), host i port Managera (do zapytań o routing) oraz typ usługi.
     */
    private Process createProcess(AgentRecord record) throws IOException {
        String classPath = System.getProperty("java.class.path"); // classpath bieżącego procesu - przekazujemy go potomnemu
        ProcessBuilder pb = new ProcessBuilder(
                "java", "-Xmx128m", "-Xms16m", "-Xss512k", "-XX:MaxMetaspaceSize=64m", "-XX:+UseSerialGC", // polecenie uruchomienia JVM z limitami pamięci
                "-Dservice.maxInstances=" + Integer.getInteger("service.maxInstances", 3), // ten sam limit instancji co w Managerze
                "-cp", classPath,
                "Managers.Agent",                         // klasa z metodą main
                record.name,                              // arg 0: nazwa Agenta
                String.valueOf(record.port),              // arg 1: port nasłuchu Agenta
                "localhost",                              // arg 2: host nadzorcy (Manager)
                String.valueOf(serverSocket.getLocalPort()), // arg 3: port nadzorcy (Manager)
                "localhost",                              // arg 4: host Managera do zapytań o routing
                String.valueOf(serverSocket.getLocalPort()), // arg 5: port Managera do zapytań o routing
                record.serviceType                        // arg 6: typ obsługiwanej usługi
        );
        pb.inheritIO();                                   // logi Agenta widoczne w konsoli Managera
        return pb.start();                                // uruchom proces
    }

    /** Punkt wejścia całego systemu: startuje Managera na porcie 6767. */
    public static void main(String[] args) throws IOException, InterruptedException {
        new Manager(6767);
    }
}
