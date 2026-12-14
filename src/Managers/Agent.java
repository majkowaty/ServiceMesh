package Managers;

import Communication.Channel;
import Communication.HeartbeatMonitor;
import Communication.Peer;
import Dns.Dns;
import Nodes.BaseNode;
import Utils.Json;
import Utils.MsInfo;
import Utils.Status;

import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
/**
 * Agent zarządza pulą instancji jednego typu mikroserwisu (API, Login lub Register):
 * uruchamia je jako osobne procesy i je "podtrzymuje" (monitoruje heartbeaty, resetuje instancje, które padły
 * lub się zawiesiły), a o liczbie instancji nie decyduje - uruchamia i wygasza je na rozkaz Managera
 * ({@code Start_instance}, {@code Stop_instance}). Raportuje stan i ruch do Managera oraz
 * wskazuje (lokalnie lub przez Managera - innego Agenta) instancję, do której ma trafić żądanie.
 */
public class Agent extends BaseNode {
    // Typ usługi -> początek zakresu portów jej instancji
    private static final Map<String, Integer> PORT_BASES = new LinkedHashMap<>();

    static {
        PORT_BASES.put("API", 11111);
        PORT_BASES.put("Login", 12111);
        PORT_BASES.put("Register", 13111);
    }

    // Ile kolejnych portów przypada na jedną usługę
    private static final int PORT_RANGE = 1000;
    private static final String MS_IP = "localhost";
    // Maks. czas nawiązywania połączenia z DNS
    private static final int DNS_CONNECT_TIMEOUT_MS = 500;
    // Maks. czas oczekiwania, aż nowa instancja zgłosi gotowość
    private static final long START_TIMEOUT_MS = 30_000;
    // Instancja bez własnego procesu uznawana jest za martwą, gdy milczy dłużej niż 3 interwały
    private static final long SILENCE_TIMEOUT_MS = HeartbeatMonitor.HEARTBEAT_INTERVAL_MS * 3L;

    // Limity czasu zapytań do Managera i do zdalnego Agenta
    private static final int MANAGER_TIMEOUT_MS = 5_000;
    private static final int REMOTE_AGENT_TIMEOUT_MS = 35_000;

    private final String serviceType;
    private final ServiceConfig config;
    private final String managerHost;
    private final int managerPort;
    private final int portBase;
    // Monitor heartbeatów instancji tej usługi (zarazem rejestr puli)
    final HeartbeatMonitor monitor;
    // Blokada chroniąca tworzenie instancji przed wyścigami (np. dwie naraz przy jednym żądaniu)
    private final Object spawnLock = new Object();
    // Zsumowane liczniki ruchu od ostatniego raportu do Managera
    private final AtomicLong rawRequests = new AtomicLong();
    private final AtomicLong invalidRequests = new AtomicLong();
    private long lastTrafficReport = System.currentTimeMillis();
    // Nazwy instancji wygaszonych przez skalowanie w dół -> moment wygaszenia (ich spóźnione heartbeaty są ignorowane)
    final Map<String, Long> retired = new java.util.concurrent.ConcurrentHashMap<>();
    // Kanały długo żyjących połączeń instancji (z ostatniego heartbeata) - służą do wysłania im StopWorking przy wygaszaniu
    final Map<String, Channel> channels = new java.util.concurrent.ConcurrentHashMap<>();
    // Porty instancji API zarejestrowanych w DNS w ostatnim przebiegu (używane tylko w wątku reportLoop)
    private Set<Integer> dnsRegistered = new HashSet<>();
    // Porty instancji, które trzeba jeszcze wyrejestrować w DNS (ponawiane do skutku)
    private final Set<Integer> dnsPendingRemoval = new HashSet<>();
    // Czy DNS jest dostępny (do logowania tylko zmian stanu)
    private volatile boolean dnsUp = true;

    /**
     * Argumenty: [0-3] jak w {@link BaseNode}, [4] host Managera, [5] port Managera, [6] typ usługi.
     * Startuje monitor, wątki węzła oraz wątki dopełniania puli i raportowania.
     */
    public Agent(String[] initArgs) throws IOException {
        super(initArgs);
        this.managerHost = initArgs[4];
        this.managerPort = Integer.parseInt(initArgs[5]);
        this.serviceType = initArgs[6];
        Integer base = PORT_BASES.get(serviceType);
        if (base == null) {
            throw new IllegalArgumentException("Nieznany typ usługi: " + serviceType);
        }
        this.portBase = base;
        this.config = ServiceConfig.forService(serviceType);
        this.monitor = new HeartbeatMonitor((name, load) -> { }, this::handleSilent);
        monitor.start();
        start();
        new Thread(this::reportLoop, msName + "-report").start();
    }

    public static void main(String[] args) throws IOException {
        new Agent(args);
    }

    /** Lista obsługiwanych typów usług (tylko do odczytu). */
    public static Set<String> serviceTypes() {
        return Collections.unmodifiableSet(PORT_BASES.keySet());
    }

    @Override
    protected Peer supervisorPeer() {
        return Peer.MANAGER;
    }

    /**
     * Obsługuje połączenie od instancji lub innego komponentu. Rozpoznawane wiadomości:
     * Heartbeat (od instancji), Microservice_request (od API - wybierz instancję przez Managera),
     * Instance_request (od innego Agenta - zwróć instancję lokalną).
     */
    @Override
    protected void handleTask(Socket socket) {
        try (Channel peer = new Channel(socket, getMsName(), Peer.MICROSERVICE)) {
            String message;
            // receive(false) = nie loguj automatycznie: heartbeaty przychodzą co 3 s od każdej instancji i zaśmiecałyby
            // konsolę, więc logujemy ręcznie (logIncoming) tylko wiadomości, które nie są heartbeatami.
            while ((message = peer.receive(false)) != null) {
                Map<String, Object> msg;
                try {
                    msg = Json.parse(message);
                } catch (IOException e) {
                    peer.logIncoming(message);
                    peer.send(Json.object("type", "Microservice_response", "status", Status.BAD_REQUEST, "message", "Nieprawidłowy JSON"));
                    continue;
                }
                String type = Json.getString(msg, "type");
                if ("Heartbeat".equals(type)) {
                    if (isRetired(Json.getString(msg, "name"))) {
                        continue;                         // instancja już wygaszona - jej resztkowy heartbeat pomijamy
                    }
                    // Kolejność ma znaczenie: najpierw ewentualne przejęcie nieznanej instancji, potem zliczenie
                    // jej ruchu (accumulateTraffic ignoruje instancje spoza puli), na końcu odświeżenie stanu w monitorze
                    adoptIfUnknown(msg);
                    if (Json.getString(msg, "name") != null) {
                        channels.put(Json.getString(msg, "name"), peer);   // zapamiętaj kanał instancji (do ewentualnego StopWorking)
                    }
                    accumulateTraffic(msg);
                    monitor.onHeartbeat(message);
                } else if ("Microservice_request".equals(type)) {
                    // Zapytanie od API: "gdzie wysłać żądanie do usługi X?" - decyzję podejmuje Manager (widzi wszystkie Agenty)
                    peer.logIncoming(message);
                    peer.send(routeViaManager(Json.getString(msg, "service")));
                } else if ("Instance_request".equals(type)) {
                    // Zapytanie od innego Agenta (wskazanego przez Managera): oddaj adres jednej z naszych instancji.
                    // Zmieniamy etykietę rozmówcy tylko po to, by log pokazywał prawdziwego nadawcę.
                    peer.logIncoming(message);
                    peer.send(handleInstanceRequest(Json.getString(msg, "service"), Json.getString(msg, "instance")));
                } else {
                    peer.logIncoming(message);
                }
            }
        } catch (Exception e) {
            System.out.println("[Agent]: Klient zamknął połączenie: " + e.getMessage());
        }
    }

    /**
     * Ustala, gdzie wysłać żądanie do usługi: pyta Managera, który Agent i która instancja są najlepsze,
     * a następnie prosi ten Agent o adres instancji. Jeśli Manager zawiedzie, a usługa jest własna -
     * obsługuje żądanie lokalnie (degradacja bez Managera).
     */
    private String routeViaManager(String service) {
        if (service == null) {
            return Json.object("type", "Microservice_response", "status", Status.BAD_REQUEST,
                    "message", "brak nazwy usługi");
        }
        try {
            // Krok 1: Manager wybiera Agenta (i instancję) o najmniejszym obciążeniu dla tej usługi
            Map<String, Object> choice = request(managerHost, managerPort, Peer.MANAGER, MANAGER_TIMEOUT_MS,
                    Json.object("type", "Agent_request", "service", service));
            int status = Json.getInt(choice, "status", Status.INTERNAL_ERROR);
            if (status == Status.NOT_FOUND) {
                return Json.object("type", "Microservice_response", "status", Status.NOT_FOUND,
                        "message", "nieznany mikroserwis");
            }
            String agentIp = Json.getString(choice, "ip");
            int agentPort = Json.getInt(choice, "port", -1);
            if (status != Status.OK || agentIp == null || agentPort < 0) {
                throw new IOException("Manager odmówił: " + Json.getString(choice, "message"));
            }
            // Krok 2: pytamy wskazanego Agenta o konkretny adres instancji (timeout długi - może ją dopiero uruchamiać)
            Map<String, Object> reply = request(agentIp, agentPort, Peer.AGENT, REMOTE_AGENT_TIMEOUT_MS,
                    Json.object("type", "Instance_request", "service", service,
                            "instance", Json.getString(choice, "instance")));
            return relay(reply);
        } catch (IOException e) {
            System.out.println("[Agent]: nie udało się uzyskać instancji " + service + " przez Managera: " + e.getMessage());
            // Degradacja: bez Managera obsłużymy tylko własną usługę (z lokalnej puli); cudzej nie znamy
            if (serviceType.equals(service)) {
                return handleInstanceRequest(service, null);
            }
            return Json.object("type", "Microservice_response", "status", Status.SERVICE_UNAVAILABLE,
                    "message", "usługa chwilowo niedostępna");
        }
    }

    /** Przepisuje odpowiedź zdalnego Agenta do formatu odpowiedzi dla API (status + ip/port albo komunikat błędu). */
    private String relay(Map<String, Object> reply) {
        int status = Json.getInt(reply, "status", Status.INTERNAL_ERROR);
        if (status != Status.OK) {
            return Json.object("type", "Microservice_response", "status", status,
                    "message", Json.getString(reply, "message"));
        }
        return Json.object("type", "Microservice_response", "status", Status.OK,
                "ip", Json.getString(reply, "ip"), "port", Json.getInt(reply, "port", -1));
    }

    /**
     * Zwraca adres instancji własnej usługi: preferowana jest wskazana nazwą (jeśli gotowa i żywa),
     * w przeciwnym razie wybierana jest najmniej obciążona lub uruchamiana nowa.
     */
    private String handleInstanceRequest(String service, String instanceName) {
        if (!serviceType.equals(service)) {
            return Json.object("type", "Microservice_response", "status", Status.NOT_FOUND,
                    "message", "ten agent nie obsługuje usługi " + service);
        }
        try {
            // Preferujemy instancję wskazaną przez Managera; jeśli zniknęła lub nie jest gotowa, wybieramy sami
            MsInfo ms = instanceName == null ? null : monitor.get(instanceName);
            if (ms == null || !ms.isReady() || !isAlive(ms)) {
                ms = acquireInstance();
            }
            return Json.object("type", "Microservice_response", "status", Status.OK,
                    "ip", ms.getIp(), "port", ms.getPort());
        } catch (IOException e) {
            System.out.println("[Agent]: nie udało się uzyskać instancji " + serviceType + ": " + e.getMessage());
            return Json.object("type", "Microservice_response", "status", Status.SERVICE_UNAVAILABLE,
                    "message", "nie udało się uruchomić mikroserwisu");
        }
    }

    /** Wysyła żądanie JSON do podanego hosta/portu, czeka na odpowiedź (z limitem czasu) i parsuje ją. */
    private Map<String, Object> request(String host, int port, Peer peer, int timeoutMs, String json) throws IOException {
        try (Channel channel = new Channel(new Socket(host, port), getMsName(), peer)) {
            channel.getSocket().setSoTimeout(timeoutMs);
            channel.send(json);
            String response = channel.receive();
            if (response == null) {
                throw new IOException("druga strona zamknęła połączenie");
            }
            return Json.parse(response);
        }
    }

    /** Dodaje liczniki żądań z heartbeata znanej instancji do sum oczekujących na raport dla Managera. */
    private void accumulateTraffic(Map<String, Object> heartbeat) {
        String name = Json.getString(heartbeat, "name");
        if (name == null || monitor.get(name) == null) {
            return;
        }
        rawRequests.addAndGet(Json.getInt(heartbeat, "requests", 0));
        invalidRequests.addAndGet(Json.getInt(heartbeat, "invalid", 0));
    }

    /** Wysyła Managerowi zagregowany raport ruchu z minionego okna (żądania ważne = wszystkie - nieprawidłowe) i zeruje liczniki. */
    private void reportTraffic() throws IOException {
        long now = System.currentTimeMillis();
        long windowMs = now - lastTrafficReport;
        lastTrafficReport = now;
        long raw = rawRequests.getAndSet(0);
        long invalid = invalidRequests.getAndSet(0);
        long valid = Math.max(0, raw - invalid);
        supervisor.send(Json.object("type", "Traffic_report", "service", serviceType,
                "requests", valid, "invalid", invalid, "windowMs", windowMs));
    }

    /** Co interwał raportuje Managerowi stan każdej żywej i gotowej instancji oraz zagregowany ruch. */
    private void reportLoop() {
        while (working) {
            try {
                Thread.sleep(HeartbeatMonitor.HEARTBEAT_INTERVAL_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            for (Map.Entry<String, MsInfo> entry : monitor.snapshot().entrySet()) {
                MsInfo ms = entry.getValue();
                if (!ms.isReady() || !isAlive(ms)) {
                    continue;
                }
                try {
                    supervisor.send(Json.object("type", "Instance_status", "service", serviceType,
                            "name", entry.getKey(), "port", ms.getPort(),
                            "load", ms.getLoad(), "requests", ms.getRequests()));
                } catch (IOException e) {
                    System.out.println("[Agent]: nie udało się wysłać raportu do Managera: " + e.getMessage());
                    break;
                }
            }
            try {
                reportTraffic();
            } catch (IOException e) {
                System.out.println("[Agent]: nie udało się wysłać raportu ruchu do Managera: " + e.getMessage());
            }
            syncDns();                                    // aktualizacja wpisów w DNS (tylko Agent API)
        }
    }

    /**
     * Rozkazy od Managera (przychodzą kanałem nadzorcy). Agent nie decyduje o liczbie instancji - wykonuje:
     * {@code Start_instance} (uruchom nową instancję) i {@code Stop_instance} (wygaś wskazaną instancję).
     * Samodzielnie reaguje tylko na anomalie (patrz {@link #handleSilent}).
     */
    @Override
    protected void onSupervisorMessage(String message) {
        try {
            Map<String, Object> msg = Json.parse(message);
            String type = Json.getString(msg, "type");
            if ("Start_instance".equals(type)) {
                startOrdered();
            } else if ("Stop_instance".equals(type)) {
                stopOrdered(Json.getString(msg, "name"));
            }
        } catch (IOException e) {
            System.out.println("[Agent]: nieprawidłowy rozkaz od Managera: " + e.getMessage());
        }
    }

    /** Wykonuje rozkaz uruchomienia instancji (z twardym limitem {@code maxInstances} jako zabezpieczeniem zasobów). */
    void startOrdered() {
        synchronized (spawnLock) {
            if (monitor.snapshot().size() >= config.maxInstances) {
                System.out.println("[Agent]: rozkaz uruchomienia pominięty - limit " + config.maxInstances + " instancji");
                return;
            }
            try {
                spawnInstance();
            } catch (IOException e) {
                System.out.println("[Agent]: nie udało się wykonać rozkazu uruchomienia: " + e.getMessage());
            }
        }
    }

    /**
     * Wykonuje rozkaz wygaszenia instancji: usuwa ją z puli (żeby monitor nie uznał tego za awarię i jej nie odtwarzał),
     * prosi ją o zamknięcie (StopWorking), a proces dodatkowo zatrzymuje, jeśli go zna. Następnie od razu aktualizuje DNS.
     */
    void stopOrdered(String name) {
        if (name == null) {
            return;
        }
        MsInfo ms;
        synchronized (spawnLock) {
            ms = monitor.get(name);
            if (ms == null) {
                return;
            }
            retired.put(name, System.currentTimeMillis());   // jej ostatnie heartbeaty mają być ignorowane
            monitor.remove(name);
        }
        Channel channel = channels.remove(name);
        if (channel != null) {
            try {
                channel.send("StopWorking");
            } catch (IOException ignored) {
            }
        }
        if (ms.getProcess() != null) {
            ms.getProcess().destroy();
        }
        System.out.println("[Agent]: wygaszono instancję " + name + " na rozkaz Managera");
        syncDns();                                        // wpis w DNS ma zniknąć od razu, nie dopiero w następnym cyklu
    }
    /** Czy instancja została niedawno wygaszona (wpisy starsze niż minuta są czyszczone; port bywa potem użyty ponownie). */
    private boolean isRetired(String name) {
        if (name == null) {
            return false;
        }
        long now = System.currentTimeMillis();
        retired.values().removeIf(t -> now - t > 60_000);
        Long at = retired.get(name);
        return at != null && now - at < 10_000;           // ignorujemy tylko krótko - nowa instancja na tym porcie ma działać normalnie
    }

    /**
     * Tylko dla Agenta API: rejestruje w DNS każdą gotową i żywą instancję (z jej obciążeniem), a instancje,
     * które zniknęły z puli od poprzedniego przebiegu, wyrejestrowuje. Awaria DNS jest tylko logowana
     * (przy zmianie stanu) i nie wpływa na pracę Agenta - niewysłane wyrejestrowania ponawiamy przy kolejnym przebiegu,
     * a wpisy nieodświeżane i tak wygasają w DNS same.
     */
    private synchronized void syncDns() {
        if (!"API".equals(serviceType)) {
            return;                                       // pozostałe usługi nie korzystają z DNS
        }
        Set<Integer> current = new HashSet<>();           // porty instancji, które są teraz gotowe i żywe
        List<String> messages = new ArrayList<>();        // wiadomości do wysłania w jednym połączeniu
        for (MsInfo ms : monitor.snapshot().values()) {
            if (ms.isReady() && isAlive(ms)) {
                current.add(ms.getPort());
                messages.add(Json.object("type", "Dns_register", "ip", ms.getIp(),
                        "port", ms.getPort(), "load", ms.getLoad()));
            }
        }
        for (Integer port : dnsRegistered) {              // instancje zarejestrowane wcześniej, a już niegotowe/usunięte
            if (!current.contains(port)) {
                dnsPendingRemoval.add(port);
            }
        }
        dnsPendingRemoval.removeAll(current);             // instancja, która wróciła, nie wymaga wyrejestrowania
        for (Integer port : dnsPendingRemoval) {
            messages.add(Json.object("type", "Dns_deregister", "ip", MS_IP, "port", port));
        }
        dnsRegistered = current;                          // zapamiętaj stan na kolejny przebieg
        if (messages.isEmpty()) {
            return;
        }
        try (Channel dns = new Channel(connectToDns(), getMsName(), Peer.DNS)) {
            for (String message : messages) {
                dns.send(message);                 // bez odpowiedzi i bez logowania (wysyłane co interwał)
            }
            dnsPendingRemoval.clear();                    // wyrejestrowania dostarczone
            markDns(true);
        } catch (IOException e) {
            markDns(false);                               // DNS niedostępny - Agent działa dalej
        }
    }

    /** Otwiera krótkie połączenie z DNS (z limitem czasu nawiązania). */
    private static Socket connectToDns() throws IOException {
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress("localhost", Dns.PORT), DNS_CONNECT_TIMEOUT_MS);
            return socket;
        } catch (IOException e) {
            socket.close();
            throw e;
        }
    }

    /** Zapamiętuje dostępność DNS i loguje tylko zmianę stanu. */
    private void markDns(boolean up) {
        if (dnsUp == up) {
            return;
        }
        dnsUp = up;
        System.out.println(up
                ? "[Agent]: DNS znowu dostępny"
                : "[Agent]: DNS niedostępny, instancje API nie są rejestrowane (Agent działa dalej)");
    }

    /**
     * "Przejmuje" instancję, która wysłała heartbeat, ale nie jest w puli (np. po restarcie Agenta):
     * rejestruje ją, jeśli nazwa i port pasują do tej usługi.
     */
    private void adoptIfUnknown(Map<String, Object> heartbeat) {
        String name = Json.getString(heartbeat, "name");
        int port = Json.getInt(heartbeat, "port", -1);
        if (name == null || !name.startsWith(serviceType + "_")
                || port < portBase || port >= portBase + PORT_RANGE
                || monitor.get(name) != null) {
            return;
        }
        monitor.register(name, new MsInfo(null, MS_IP, port));
        System.out.println("[Agent]: przejęto instancję " + name);
    }

    /**
     * Zdobywa gotową instancję: bierze najmniej obciążoną, a gdy żadnej nie ma - czeka na startującą
     * lub uruchamia nową. Wybór/start jest pod blokadą, samo oczekiwanie na gotowość już poza nią.
     */
    private MsInfo acquireInstance() throws IOException {
        MsInfo target;
        // Blokada obejmuje decyzję "wybierz/uruchom", żeby dwa równoległe żądania nie wystartowały dwóch instancji naraz
        synchronized (spawnLock) {
            MsInfo best = pickReady();
            if (best != null) {
                return best;                      // najczęstszy przypadek: jest gotowa instancja
            }
            target = findStarting();              // jeśli któraś już startuje, dołączamy do czekania zamiast tworzyć kolejną
            if (target == null) {
                target = spawnInstance();
            }
        }
        // Czekanie poza blokadą - start JVM trwa sekundy i nie może blokować innych żądań
        awaitReady(target);
        return target;
    }

    /** Zwraca gotową i żywą instancję o najmniejszym obciążeniu (lub null). */
    private MsInfo pickReady() {
        MsInfo best = null;
        for (MsInfo ms : monitor.snapshot().values()) {
            if (ms.isReady() && isAlive(ms) && (best == null || ms.getLoad() < best.getLoad())) {
                best = ms;
            }
        }
        return best;
    }

    /** Szuka instancji, która jest już uruchomiona, ale jeszcze nie zgłosiła gotowości (żeby nie startować kolejnej niepotrzebnie). */
    private MsInfo findStarting() {
        for (MsInfo ms : monitor.snapshot().values()) {
            if (!ms.isReady() && ms.getProcess() != null && ms.getProcess().isAlive()) {
                return ms;
            }
        }
        return null;
    }

    /** Czeka (odpytując co 200 ms), aż instancja będzie gotowa; rzuca wyjątek, gdy padnie lub upłynie limit czasu. */
    private void awaitReady(MsInfo ms) throws IOException {
        long deadline = System.currentTimeMillis() + START_TIMEOUT_MS;
        while (!ms.isReady()) {
            if (!isAlive(ms) || System.currentTimeMillis() > deadline) {
                throw new IOException("Mikroserwis " + serviceType + " nie wystartował");
            }
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Przerwano oczekiwanie na " + serviceType);
            }
        }
    }

    /** Uruchamia nową instancję na wolnym porcie (nazwa: typ_port) i dodaje ją do puli jako jeszcze niegotową. */
    private MsInfo spawnInstance() throws IOException {
        int port = allocatePort();
        String name = serviceType + "_" + port;
        Process process = createProcess(name, port);
        MsInfo ms = new MsInfo(process, MS_IP, port);
        retired.remove(name);                             // port może być użyty ponownie po wygaszeniu - nowa instancja ma być słuchana
        monitor.register(name, ms);
        System.out.println("[Agent]: uruchomiono instancję " + name);
        return ms;
    }

    /** Znajduje pierwszy port z zakresu usługi, który nie jest w puli i na którym nikt nie nasłuchuje. */
    private int allocatePort() throws IOException {
        for (int port = portBase; port < portBase + PORT_RANGE; port++) {
            if (!isPortUsedInPool(port) && !isPortReady(MS_IP, port)) {
                return port;
            }
        }
        throw new IOException("Brak wolnych portów dla " + serviceType);
    }

    /** Czy któraś instancja z puli już używa tego portu. */
    private boolean isPortUsedInPool(int port) {
        for (MsInfo ms : monitor.snapshot().values()) {
            if (ms.getPort() == port) {
                return true;
            }
        }
        return false;
    }

    /** Czy instancja żyje: dla własnych - po stanie procesu, dla przejętych - po świeżości ostatniego heartbeata. */
    private boolean isAlive(MsInfo ms) {
        if (ms.getProcess() != null) {
            return ms.getProcess().isAlive();
        }
        return System.currentTimeMillis() - ms.getLastHeartbeat() < SILENCE_TIMEOUT_MS;
    }

    /** Sprawdza, czy ktoś nasłuchuje na danym porcie (próba nawiązania połączenia). */
    private boolean isPortReady(String ip, int port) {
        try (Socket testSocket = new Socket(ip, port)) {
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    /** Tworzy proces mikroserwisu (klasa Nodes.&lt;typ&gt;), podając mu nazwę, port i adres tego Agenta jako nadzorcy. */
    Process createProcess(String name, int port) throws IOException {
        String classPath = System.getProperty("java.class.path");
        ProcessBuilder pb = new ProcessBuilder(
                "java", "-Xmx96m", "-Xms16m", "-Xss512k", "-XX:MaxMetaspaceSize=64m", "-XX:+UseSerialGC", // limity pamięci instancji
                "-cp", classPath,
                "Nodes." + serviceType,
                name,
                String.valueOf(port),
                "localhost",
                String.valueOf(myPort),
                "localhost",
                String.valueOf(myPort)
        );
        pb.directory(new File(System.getProperty("user.dir")));
        pb.inheritIO();
        return pb.start();
    }

    /**
     * Anomalie obsługiwane samodzielnie przez Agenta ("podtrzymywanie"): instancja, której proces padł albo która
     * zawiesiła się (proces żyje, ale od dawna nie wysyła heartbeatów), jest usuwana z puli i zastępowana nową.
     * Instancja, która dopiero startuje, dostaje na uruchomienie {@code START_TIMEOUT_MS}.
     */
    void handleSilent(String name) {
        MsInfo info = monitor.get(name);
        if (info == null) {
            return;
        }
        Process process = info.getProcess();
        boolean dead = process == null || !process.isAlive();
        boolean hung = !dead && (info.isReady()
                || System.currentTimeMillis() - info.getLastHeartbeat() > START_TIMEOUT_MS);
        if (!dead && !hung) {
            return;                                       // jeszcze startuje - dajemy jej czas
        }
        synchronized (spawnLock) {
            if (monitor.get(name) != info) {
                return;                                   // w międzyczasie już obsłużona (np. wygaszona rozkazem)
            }
            System.out.println("[Monitor] instancja " + name + (dead ? " nie żyje" : " zawiesiła się") + ", resetuję");
            retired.put(name, System.currentTimeMillis());
            monitor.remove(name);
            channels.remove(name);
            if (hung) {
                process.destroyForcibly();                // zawieszony proces trzeba zabić, zanim uruchomimy zastępcę
            }
            try {
                spawnInstance();                          // reset: w miejsce padniętej wchodzi nowa (liczba instancji bez zmian)
            } catch (IOException e) {
                System.out.println("[Agent]: nie udało się zastąpić instancji " + name + ": " + e.getMessage());
            }
        }
        syncDns();
    }}
