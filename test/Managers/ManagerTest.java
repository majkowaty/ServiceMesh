package Managers;

import Communication.Channel;
import Communication.Peer;
import Utils.Json;
import Utils.Status;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedDeque;

import Tests.T;

/**
 * Testy logiki Managera na samych strukturach w pamięci (konstruktor testowy nie otwiera portów ani nie startuje procesów).
 * Kanał do "Agenta" to prawdziwa para gniazd na loopbacku, więc można sprawdzić, jakie rozkazy faktycznie wysłano.
 */
public class ManagerTest {

    /** Para połączonych kanałów: Manager pisze do {@code managerSide}, a test czyta rozkazy z {@code agentSide}. */
    private static final class Pipe {
        final Channel managerSide;
        final Channel agentSide;

        Pipe() throws IOException {
            try (ServerSocket server = new ServerSocket(0)) {
                Socket client = new Socket("localhost", server.getLocalPort());
                Socket accepted = server.accept();
                accepted.setSoTimeout(150);
                managerSide = new Channel(client, "Manager", Peer.AGENT);
                agentSide = new Channel(accepted, "Agent", Peer.MANAGER);
            }
        }

        /** Zwraca wszystkie rozkazy, które dotarły do Agenta (czeka krótko na ewentualne kolejne). */
        List<Map<String, Object>> orders() throws IOException {
            List<Map<String, Object>> result = new ArrayList<>();
            try {
                String line;
                while ((line = agentSide.receive(false)) != null) {
                    result.add(Json.parse(line));
                }
            } catch (SocketTimeoutException ignored) {
            }
            return result;
        }
    }

    /** Manager z jednym Agentem danej usługi, połączonym kanałem testowym. */
    private static final class Rig {
        final Manager manager = new Manager();
        final Pipe pipe;
        final String service;

        Rig(String service) throws IOException {
            this.service = service;
            this.pipe = new Pipe();
            Manager.AgentRecord record = new Manager.AgentRecord(service, 22222);
            record.channel = pipe.managerSide;
            manager.agents.put(service, record);
        }

        /** Dodaje do Managera instancję, która właśnie się zaraportowała, z podanym obciążeniem i czasem bezczynności. */
        void addInstance(String name, double load, long idleMs) throws IOException {
            manager.recordInstanceStatus(Json.parse(Json.object("type", "Instance_status", "service", service,
                    "name", name, "port", 1, "load", load, "requests", 0)));
            Manager.InstanceState state = manager.instances.get(service).get(name);
            state.lastActive = System.currentTimeMillis() - idleMs;
        }

        void setFloor(int floor) {
            manager.floorCache.put(service, new long[]{floor, System.currentTimeMillis()});
        }

        int count(List<Map<String, Object>> orders, String type) {
            int n = 0;
            for (Map<String, Object> o : orders) {
                if (type.equals(Json.getString(o, "type"))) {
                    n++;
                }
            }
            return n;
        }
    }

    // ---------- uzupełnianie do minimum ----------

    public static void testApiUzupelniaDoDwochInstancji() throws Exception {
        Rig rig = new Rig("API");
        rig.manager.scaleOnce("API");
        List<Map<String, Object>> orders = rig.pipe.orders();
        T.assertEquals(2, rig.count(orders, "Start_instance"), "API: dwa rozkazy startu do minimum");
        T.assertEquals("API", Json.getString(orders.get(0), "service"), "rozkaz dotyczy właściwej usługi");
        T.assertEquals(2, rig.manager.pendingStarts.get("API").size(), "zamówienia zapamiętane jako oczekujące");
    }

    public static void testLoginUzupelniaDoJednejInstancji() throws Exception {
        Rig rig = new Rig("Login");
        rig.manager.scaleOnce("Login");
        T.assertEquals(1, rig.count(rig.pipe.orders(), "Start_instance"), "Login: jeden rozkaz startu");
    }

    public static void testOczekujaceZamowieniaNiePowodujaDublowania() throws Exception {
        Rig rig = new Rig("API");
        rig.manager.scaleOnce("API");
        rig.pipe.orders();
        rig.manager.scaleOnce("API");                      // instancje jeszcze się nie zgłosiły, ale są zamówione
        rig.manager.scaleOnce("API");
        T.assertEquals(0, rig.pipe.orders().size(), "kolejne przebiegi nie zamawiają ponownie");
    }

    public static void testZgloszenieInstancjiZdejmujeZamowienie() throws Exception {
        Rig rig = new Rig("API");
        rig.manager.scaleOnce("API");
        rig.pipe.orders();
        rig.addInstance("API_11111", 0.0, 0);
        T.assertEquals(1, rig.manager.pendingStarts.get("API").size(), "jedno zamówienie zrealizowane");
        rig.addInstance("API_11112", 0.0, 0);
        T.assertEquals(0, rig.manager.pendingStarts.get("API").size(), "oba zamówienia zrealizowane");
        rig.addInstance("API_11112", 0.0, 0);              // kolejny raport tej samej instancji nic nie zmienia
        T.assertEquals(0, rig.manager.pendingStarts.get("API").size(), "powtórny raport nie zdejmuje zamówień");
        rig.manager.scaleOnce("API");
        T.assertEquals(0, rig.pipe.orders().size(), "pula pełna - brak rozkazów");
    }

    public static void testNieudanyStartWygasaIJestZamawianyPonownie() throws Exception {
        Rig rig = new Rig("Login");
        Deque<Long> old = new ConcurrentLinkedDeque<>();
        old.add(System.currentTimeMillis() - 60_000);      // zamówienie sprzed minuty, na które nikt się nie zgłosił
        rig.manager.pendingStarts.put("Login", old);
        rig.manager.scaleOnce("Login");
        T.assertEquals(1, rig.count(rig.pipe.orders(), "Start_instance"), "po wygaśnięciu zamówienia Manager zamawia ponownie");
        T.assertEquals(1, rig.manager.pendingStarts.get("Login").size(), "zostaje tylko nowe zamówienie");
    }

    public static void testBrakKanaluAgentaNicNieZamawia() throws Exception {
        Manager manager = new Manager();
        manager.agents.put("Login", new Manager.AgentRecord("Login", 22222));   // Agent bez połączenia
        manager.scaleOnce("Login");
        T.assertTrue(manager.pendingStarts.get("Login").isEmpty(), "nieudany rozkaz nie zostaje jako oczekujący");
        T.assertFalse(manager.sendOrder("Login", "{}"), "sendOrder zwraca false bez kanału");
        T.assertFalse(manager.sendOrder("Nieznana", "{}"), "sendOrder zwraca false dla nieznanej usługi");
    }

    public static void testNieaktualneRaportyWypadajaZPuli() throws Exception {
        Rig rig = new Rig("Login");
        rig.addInstance("Login_12111", 0.0, 0);
        rig.manager.instances.get("Login").get("Login_12111").lastReport = System.currentTimeMillis() - 60_000; // dawno bez raportu
        rig.manager.scaleOnce("Login");
        T.assertEquals(1, rig.count(rig.pipe.orders(), "Start_instance"), "instancja przestała raportować - uzupełnienie puli");
        T.assertTrue(rig.manager.instances.get("Login").isEmpty(), "wpis nieaktualnej instancji usunięty");
    }

    // ---------- przeciążenie ----------

    public static void testPrzeciazenieDokladaInstancje() throws Exception {
        Rig rig = new Rig("Login");
        rig.addInstance("Login_12111", 0.95, 0);
        rig.manager.scaleOnce("Login");
        T.assertEquals(1, rig.count(rig.pipe.orders(), "Start_instance"), "przeciążona instancja -> rozkaz startu");
    }

    public static void testCooldownMiedzyKolejnymiStartami() throws Exception {
        Rig rig = new Rig("Login");
        rig.addInstance("Login_12111", 0.95, 0);
        rig.manager.scaleOnce("Login");
        rig.pipe.orders();
        rig.manager.pendingStarts.get("Login").clear();    // zamówiona instancja już się zgłosiła...
        rig.addInstance("Login_12112", 0.95, 0);           // ...ale cały czas jest przeciążenie
        rig.manager.pendingStarts.get("Login").clear();
        rig.manager.scaleOnce("Login");
        T.assertEquals(0, rig.pipe.orders().size(), "cooldown blokuje kolejny start tuż po poprzednim");
    }

    public static void testOczekujacyStartBlokujeKolejnePrzeciazenie() throws Exception {
        Rig rig = new Rig("Login");
        rig.addInstance("Login_12111", 0.95, 0);
        rig.manager.pendingStarts.computeIfAbsent("Login", k -> new ConcurrentLinkedDeque<>()).add(System.currentTimeMillis());
        rig.manager.scaleOnce("Login");
        T.assertEquals(0, rig.pipe.orders().size(), "dopóki coś się uruchamia, nie dokładamy kolejnej");
    }

    public static void testLimitMaksymalnejLiczbyInstancji() throws Exception {
        Rig rig = new Rig("Login");
        int max = ServiceConfig.forService("Login").maxInstances;
        for (int i = 0; i < max; i++) {
            rig.addInstance("Login_" + (12111 + i), 0.95, 0);
        }
        rig.manager.scaleOnce("Login");
        T.assertEquals(0, rig.pipe.orders().size(), "przy limicie instancji nie zamawiamy kolejnych");
    }

    public static void testObciazenieNaProgu_NieSkaluje() throws Exception {
        Rig rig = new Rig("Login");
        rig.addInstance("Login_12111", 0.8, 0);
        rig.manager.scaleOnce("Login");
        T.assertEquals(0, rig.pipe.orders().size(), "obciążenie równe progowi to jeszcze nie przeciążenie");
    }

    // ---------- skalowanie w dół ----------

    public static void testBezczynneInstancjeSaWygaszaneDoMinimum() throws Exception {
        Rig rig = new Rig("Login");
        rig.setFloor(0);                                   // Forecaster nic nie zapowiada
        rig.addInstance("Login_12111", 0.0, 30_000);
        rig.addInstance("Login_12112", 0.0, 40_000);
        rig.addInstance("Login_12113", 0.0, 20_000);
        rig.manager.scaleOnce("Login");
        List<Map<String, Object>> orders = rig.pipe.orders();
        T.assertEquals(2, rig.count(orders, "Stop_instance"), "wygaszamy nadwyżkę ponad minimum (3 -> 1)");
        T.assertEquals("Login_12112", Json.getString(orders.get(0), "name"), "najdłużej bezczynna pierwsza");
        T.assertEquals("Login_12111", Json.getString(orders.get(1), "name"), "potem druga w kolejności bezczynności");
        T.assertEquals(1, rig.manager.instances.get("Login").size(), "zostaje jedna instancja");
        T.assertTrue(rig.manager.stopped.containsKey("Login_12112"), "wygaszona instancja zapamiętana w stopped");
    }

    public static void testInstancjaZRuchemNieJestWygaszana() throws Exception {
        Rig rig = new Rig("Login");
        rig.setFloor(0);
        rig.addInstance("Login_12111", 0.0, 5_000);        // niedawno miała ruch
        rig.addInstance("Login_12112", 0.0, 1_000);
        rig.manager.scaleOnce("Login");
        T.assertEquals(0, rig.pipe.orders().size(), "instancje aktywne krócej niż 15 s zostają");
    }

    public static void testZapowiedzForecasteraPodtrzymujeInstancje() throws Exception {
        Rig rig = new Rig("Login");
        rig.setFloor(3);                                   // Forecaster zapowiada 3 instancje
        for (int i = 0; i < 3; i++) {
            rig.addInstance("Login_" + (12111 + i), 0.0, 60_000);
        }
        rig.manager.scaleOnce("Login");
        T.assertEquals(0, rig.pipe.orders().size(), "zapowiedź 3 = nic nie wygaszamy mimo braku ruchu");
    }

    public static void testZapowiedzCzesciowoOgraniczaWygaszanie() throws Exception {
        Rig rig = new Rig("Login");
        rig.setFloor(2);
        for (int i = 0; i < 3; i++) {
            rig.addInstance("Login_" + (12111 + i), 0.0, 60_000);
        }
        rig.manager.scaleOnce("Login");
        T.assertEquals(1, rig.count(rig.pipe.orders(), "Stop_instance"), "z trzech wygaszamy tylko jedną (granica 2)");
    }

    public static void testZapowiedzPonizejMinimumNieObnizaMinimum() throws Exception {
        Rig rig = new Rig("API");
        rig.setFloor(1);                                   // zapowiedź mniejsza niż minimum API (2)
        rig.addInstance("API_11111", 0.0, 60_000);
        rig.addInstance("API_11112", 0.0, 60_000);
        rig.manager.scaleOnce("API");
        T.assertEquals(0, rig.pipe.orders().size(), "API nigdy poniżej 2 instancji");
    }

    public static void testZapowiedzPonadLimitJestObcinana() throws Exception {
        Rig rig = new Rig("Login");
        rig.setFloor(100);                                 // absurdalnie duża zapowiedź
        int max = ServiceConfig.forService("Login").maxInstances;
        for (int i = 0; i < max; i++) {
            rig.addInstance("Login_" + (12111 + i), 0.0, 60_000);
        }
        rig.manager.scaleOnce("Login");
        T.assertEquals(0, rig.pipe.orders().size(), "granica obcięta do maxInstances, więc nie wygaszamy poniżej niej");
    }

    public static void testOczekujacyStartBlokujeWygaszanie() throws Exception {
        Rig rig = new Rig("Login");
        rig.setFloor(0);
        rig.addInstance("Login_12111", 0.0, 60_000);
        rig.addInstance("Login_12112", 0.0, 60_000);
        rig.manager.pendingStarts.computeIfAbsent("Login", k -> new ConcurrentLinkedDeque<>()).add(System.currentTimeMillis());
        rig.manager.scaleOnce("Login");
        T.assertEquals(0, rig.pipe.orders().size(), "gdy coś się uruchamia, nie wygaszamy");
    }

    public static void testWygaszonaInstancjaNieWracaPrzezSpoznionyRaport() throws Exception {
        Rig rig = new Rig("Login");
        rig.setFloor(0);
        rig.addInstance("Login_12111", 0.0, 60_000);
        rig.addInstance("Login_12112", 0.0, 60_000);
        rig.manager.scaleOnce("Login");
        List<Map<String, Object>> orders = rig.pipe.orders();
        String stoppedName = Json.getString(orders.get(0), "name");
        rig.manager.recordInstanceStatus(Json.parse(Json.object("type", "Instance_status", "service", "Login",
                "name", stoppedName, "port", 1, "load", 0.0, "requests", 0))); // spóźniony raport wygaszonej instancji
        T.assertFalse(rig.manager.instances.get("Login").containsKey(stoppedName), "wygaszona instancja nie odżywa po raporcie");
    }

    public static void testRozkazWygaszeniaMaPoprawnaPostac() throws Exception {
        Rig rig = new Rig("Login");
        rig.setFloor(0);
        rig.addInstance("Login_12111", 0.0, 60_000);
        rig.addInstance("Login_12112", 0.0, 50_000);
        rig.manager.scaleOnce("Login");
        Map<String, Object> order = rig.pipe.orders().get(0);
        T.assertEquals("Stop_instance", Json.getString(order, "type"), "typ rozkazu");
        T.assertEquals("Login", Json.getString(order, "service"), "usługa");
        T.assertEquals("Login_12111", Json.getString(order, "name"), "nazwa instancji do wygaszenia");
    }

    // ---------- raporty instancji ----------

    public static void testRaportBezNazwyLubUslugiJestIgnorowany() throws Exception {
        Manager manager = new Manager();
        manager.recordInstanceStatus(Json.parse(Json.object("type", "Instance_status", "name", "X_1")));
        manager.recordInstanceStatus(Json.parse(Json.object("type", "Instance_status", "service", "Login")));
        T.assertTrue(manager.instances.isEmpty(), "niekompletne raporty nie tworzą wpisów");
    }

    public static void testRaportZRuchemOdswiezaAktywnosc() throws Exception {
        Rig rig = new Rig("Login");
        rig.addInstance("Login_12111", 0.1, 60_000);
        long before = rig.manager.instances.get("Login").get("Login_12111").lastActive;
        rig.manager.recordInstanceStatus(Json.parse(Json.object("type", "Instance_status", "service", "Login",
                "name", "Login_12111", "port", 1, "load", 0.4, "requests", 5)));
        Manager.InstanceState state = rig.manager.instances.get("Login").get("Login_12111");
        T.assertTrue(state.lastActive > before, "raport z żądaniami > 0 odświeża aktywność");
        T.assertEquals(0.4, state.load, "obciążenie zapisane");
        T.assertEquals(5, state.requests, "liczba żądań zapisana");
    }

    public static void testRaportBezRuchuNieOdswiezaAktywnosci() throws Exception {
        Rig rig = new Rig("Login");
        rig.addInstance("Login_12111", 0.0, 60_000);
        long before = rig.manager.instances.get("Login").get("Login_12111").lastActive;
        rig.manager.recordInstanceStatus(Json.parse(Json.object("type", "Instance_status", "service", "Login",
                "name", "Login_12111", "port", 1, "load", 0.0, "requests", 0)));
        T.assertEquals(before, rig.manager.instances.get("Login").get("Login_12111").lastActive, "bez ruchu aktywność bez zmian");
    }

    // ---------- wybór instancji ----------

    public static void testWyborPreferujeMniejszeObciazenie() throws Exception {
        Rig rig = new Rig("Login");
        rig.addInstance("Login_12111", 0.7, 0);
        rig.addInstance("Login_12112", 0.2, 0);
        rig.addInstance("Login_12113", 0.5, 0);
        T.assertEquals("Login_12112", rig.manager.chooseInstance("Login"), "wygrywa najmniej obciążona");
    }

    public static void testWyborOmijaPrzeciazoneGdyJestAlternatywa() throws Exception {
        Rig rig = new Rig("Login");
        rig.addInstance("Login_12111", 0.95, 0);
        rig.addInstance("Login_12112", 0.8, 0);
        T.assertEquals("Login_12112", rig.manager.chooseInstance("Login"), "instancja na progu nie jest przeciążona");
    }

    public static void testWyborGdyWszystkiePrzeciazoneBierzeNajlepsza() throws Exception {
        Rig rig = new Rig("Login");
        rig.addInstance("Login_12111", 0.99, 0);
        rig.addInstance("Login_12112", 0.9, 0);
        T.assertEquals("Login_12112", rig.manager.chooseInstance("Login"), "awaryjnie najmniej przeciążona");
    }

    public static void testWyborRotujePrzyRemisie() throws Exception {
        Rig rig = new Rig("Login");
        rig.addInstance("Login_12111", 0.0, 0);
        rig.addInstance("Login_12112", 0.0, 0);
        String first = rig.manager.chooseInstance("Login");
        Thread.sleep(5);
        String second = rig.manager.chooseInstance("Login");
        T.assertTrue(!first.equals(second), "przy remisie kolejne wybory rotują instancje");
    }

    public static void testWyborNieznanejUslugiZwracaNull() {
        T.assertNull(new Manager().chooseInstance("Nieznana"), "brak raportów -> null");
    }

    public static void testWyborOdswiezaAktywnoscWybranej() throws Exception {
        Rig rig = new Rig("Login");
        rig.addInstance("Login_12111", 0.0, 60_000);
        rig.manager.chooseInstance("Login");
        long idle = System.currentTimeMillis() - rig.manager.instances.get("Login").get("Login_12111").lastActive;
        T.assertTrue(idle < 5_000, "wybrana instancja dostaje zadanie, więc nie jest bezczynna");
    }

    public static void testWyborPomijaInstancjeKtorePrzestalyRaportowac() throws Exception {
        Rig rig = new Rig("Login");
        rig.addInstance("Login_12111", 0.0, 0);
        rig.addInstance("Login_12112", 0.5, 0);
        rig.manager.instances.get("Login").get("Login_12111").lastReport = System.currentTimeMillis() - 60_000;
        T.assertEquals("Login_12112", rig.manager.chooseInstance("Login"), "nieaktualna instancja nie jest wybierana");
    }

    // ---------- odpowiedź dla Agentów / kanały ----------

    public static void testOdpowiedzDlaNieznanejUslugi() throws Exception {
        Manager manager = new Manager();
        T.assertEquals(Status.NOT_FOUND, Json.getInt(Json.parse(manager.handleAgentRequest("Nieznana")), "status", -1), "404");
        T.assertEquals(Status.NOT_FOUND, Json.getInt(Json.parse(manager.handleAgentRequest(null)), "status", -1), "null -> 404");
    }

    public static void testOdpowiedzGdyAgentNieDziala() throws Exception {
        Rig rig = new Rig("Login");
        rig.manager.agents.get("Login").process = null;
        T.assertEquals(Status.SERVICE_UNAVAILABLE, Json.getInt(Json.parse(rig.manager.handleAgentRequest("Login")), "status", -1),
                "brak procesu Agenta -> 503");
        FakeProcess dead = new FakeProcess();
        dead.crash();
        rig.manager.agents.get("Login").process = dead;
        T.assertEquals(Status.SERVICE_UNAVAILABLE, Json.getInt(Json.parse(rig.manager.handleAgentRequest("Login")), "status", -1),
                "martwy proces Agenta -> 503");
    }

    public static void testOdpowiedzZAdresemAgentaIInstancja() throws Exception {
        Rig rig = new Rig("Login");
        rig.manager.agents.get("Login").process = new FakeProcess();
        rig.addInstance("Login_12111", 0.1, 0);
        Map<String, Object> response = Json.parse(rig.manager.handleAgentRequest("Login"));
        T.assertEquals(Status.OK, Json.getInt(response, "status", -1), "200");
        T.assertEquals(22222, Json.getInt(response, "port", -1), "port Agenta");
        T.assertEquals("Login_12111", Json.getString(response, "instance"), "wskazana instancja");
    }

    public static void testPowiazanieKanaluZHeartbeatuAgenta() throws Exception {
        Manager manager = new Manager();
        Manager.AgentRecord record = new Manager.AgentRecord("Login", 22222);
        manager.agents.put("Login", record);
        Pipe pipe = new Pipe();
        manager.bindAgentChannel(Json.object("type", "Instance_status", "name", "Agent_Login"), pipe.managerSide);
        T.assertNull(record.channel, "wiadomość inna niż heartbeat nie wiąże kanału");
        manager.bindAgentChannel(Json.object("type", "Heartbeat", "name", "Login_12111"), pipe.managerSide);
        T.assertNull(record.channel, "heartbeat instancji (nie Agenta) nie wiąże kanału");
        manager.bindAgentChannel(Json.object("type", "Heartbeat", "name", "Agent_Login", "load", 0.0), pipe.managerSide);
        T.assertTrue(record.channel == pipe.managerSide, "heartbeat Agenta wiąże kanał");
        Pipe second = new Pipe();                          // Agent zrestartował się i połączył ponownie
        manager.bindAgentChannel(Json.object("type", "Heartbeat", "name", "Agent_Login", "load", 0.0), second.managerSide);
        T.assertTrue(record.channel == second.managerSide, "nowe połączenie zastępuje stare");
    }

    // ---------- przejmowanie procesów po restarcie Managera i zawieszeni Agenci ----------

    /** Manager, który zamiast zabijać i uruchamiać prawdziwe procesy tylko zlicza wywołania. */
    private static final class TestManager extends Manager {
        final java.util.concurrent.atomic.AtomicInteger terminated = new java.util.concurrent.atomic.AtomicInteger();
        final java.util.concurrent.atomic.AtomicInteger spawned = new java.util.concurrent.atomic.AtomicInteger();
        volatile Process lastTerminatedProcess;
        volatile long lastTerminatedPid;

        @Override
        void terminate(Process process, long pid) {
            lastTerminatedProcess = process;
            lastTerminatedPid = pid;
            terminated.incrementAndGet();
        }

        @Override
        void spawnAgent(AgentRecord record) {
            spawned.incrementAndGet();
        }
    }

    private static void waitFor(java.util.function.BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 3_000;
        while (!condition.getAsBoolean() && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
    }

    /** Agent przejęty po restarcie Managera: rekord bez procesu, zarejestrowany w monitorze. */
    private static Manager.AgentRecord adopted(TestManager manager, long startedAgoMs, long pid) throws Exception {
        try (ServerSocket listening = new ServerSocket(0)) {
            Manager.AgentRecord record = new Manager.AgentRecord("Login", listening.getLocalPort());
            manager.agents.put("Login", record);
            T.assertTrue(manager.adoptAgentIfRunning(record), "nasłuchujący Agent zostaje przejęty");
            record.startedAt = System.currentTimeMillis() - startedAgoMs;
            record.pid = pid;
            return record;
        }
    }

    public static void testPrzejecieDzialajacegoAgenta() throws Exception {
        TestManager manager = new TestManager();
        Manager.AgentRecord record = adopted(manager, 0, 0);
        T.assertNull(record.process, "przejęty Agent nie ma uchwytu procesu");
        T.assertTrue(manager.monitor.get("Agent_Login") != null, "jest zarejestrowany w monitorze");
        T.assertEquals(0, manager.spawned.get(), "nie uruchomiono drugiej kopii");
    }

    public static void testNieNasluchujacyAgentNieJestPrzejmowany() throws Exception {
        TestManager manager = new TestManager();
        int freePort;
        try (ServerSocket probe = new ServerSocket(0)) {
            freePort = probe.getLocalPort();
        }
        T.assertFalse(manager.adoptAgentIfRunning(new Manager.AgentRecord("Login", freePort)), "pusty port -> trzeba uruchomić Agenta");
        T.assertFalse(manager.isListening(freePort), "isListening na wolnym porcie");
    }

    public static void testPrzejetyAgentZyjePoSwiezymHeartbeacie() throws Exception {
        TestManager manager = new TestManager();
        Manager.AgentRecord record = adopted(manager, 0, 0);
        T.assertTrue(manager.isAgentAlive(record), "świeży heartbeat -> żyje");
        manager.monitor.get("Agent_Login").setLastHeartbeat(System.currentTimeMillis() - 60_000);
        T.assertFalse(manager.isAgentAlive(record), "stary heartbeat -> uznany za niedziałającego");
    }

    public static void testWlasnyAgentOcenianyPoProcesie() throws Exception {
        TestManager manager = new TestManager();
        Manager.AgentRecord record = new Manager.AgentRecord("Login", 22222);
        FakeProcess process = new FakeProcess();
        record.process = process;
        T.assertTrue(manager.isAgentAlive(record), "proces żyje");
        process.crash();
        T.assertFalse(manager.isAgentAlive(record), "proces padł");
    }

    public static void testOdpowiedzDlaPrzejetegoAgenta() throws Exception {
        TestManager manager = new TestManager();
        Manager.AgentRecord record = adopted(manager, 0, 0);
        T.assertEquals(Status.OK, Json.getInt(Json.parse(manager.handleAgentRequest("Login")), "status", -1),
                "przejęty Agent z świeżym heartbeatem obsługuje zapytania");
        manager.monitor.get("Agent_Login").setLastHeartbeat(System.currentTimeMillis() - 60_000);
        T.assertEquals(Status.SERVICE_UNAVAILABLE, Json.getInt(Json.parse(manager.handleAgentRequest("Login")), "status", -1),
                "przejęty Agent, który zamilkł -> 503");
    }

    public static void testHeartbeatZapisujePidAgenta() throws Exception {
        Manager manager = new Manager();
        Manager.AgentRecord record = new Manager.AgentRecord("Login", 22222);
        manager.agents.put("Login", record);
        Pipe pipe = new Pipe();
        manager.bindAgentChannel(Json.object("type", "Heartbeat", "name", "Agent_Login", "pid", 4321, "load", 0.0), pipe.managerSide);
        T.assertEquals(4321L, record.pid, "PID z heartbeatu zapamiętany w rekordzie");
        manager.bindAgentChannel(Json.object("type", "Heartbeat", "name", "Agent_Login", "load", 0.0), pipe.managerSide);
        T.assertEquals(4321L, record.pid, "heartbeat bez PID nie kasuje zapamiętanego");
        manager.bindAgentChannel(Json.object("type", "Heartbeat", "name", "Login_12111", "pid", 777, "load", 0.0), pipe.managerSide);
        T.assertEquals(4321L, record.pid, "PID instancji nie trafia do rekordu Agenta");
    }

    public static void testZawieszonyPrzejetyAgentJestZabijanyPoPidIWymieniany() throws Exception {
        TestManager manager = new TestManager();
        adopted(manager, 60_000, 4321);
        manager.handleSilent("Agent_Login");
        waitFor(() -> manager.spawned.get() >= 1);
        T.assertEquals(1, manager.terminated.get(), "zabito zawieszony proces");
        T.assertEquals(4321L, manager.lastTerminatedPid, "po PID z heartbeatów");
        T.assertNull(manager.lastTerminatedProcess, "przejęty Agent nie ma uchwytu");
        T.assertEquals(1, manager.spawned.get(), "uruchomiono zastępcę");
    }

    public static void testCiszaJestObslugiwanaTylkoRaz() throws Exception {
        TestManager manager = new TestManager();
        Manager.AgentRecord record = adopted(manager, 60_000, 4321);
        for (int i = 0; i < 5; i++) {                      // monitor zgłasza ciszę co kilka sekund, dopóki węzeł milczy
            manager.handleSilent("Agent_Login");
        }
        waitFor(() -> manager.spawned.get() >= 1 && !record.replacing.get());
        T.assertEquals(1, manager.spawned.get(), "tylko jedna wymiana mimo wielu zgłoszeń");
        T.assertEquals(1, manager.terminated.get(), "tylko jedno zabicie");
    }

    public static void testKarencjaPoStarcieAgenta() throws Exception {
        TestManager manager = new TestManager();
        adopted(manager, 1_000, 4321);                     // przejęty sekundę temu - może jeszcze nie zdążył się połączyć
        manager.handleSilent("Agent_Login");
        Thread.sleep(200);
        T.assertEquals(0, manager.terminated.get(), "w czasie karencji nic się nie dzieje");
        T.assertEquals(0, manager.spawned.get(), "nie uruchamiamy zastępcy");
    }

    public static void testPrzejetyAgentBezPidNieJestZabijany() throws Exception {
        TestManager manager = new TestManager();
        adopted(manager, 60_000, 0);
        manager.handleSilent("Agent_Login");
        Thread.sleep(200);
        T.assertEquals(0, manager.terminated.get(), "bez PID nie ma czego zabijać");
        T.assertEquals(0, manager.spawned.get(), "i nie uruchamiamy drugiej kopii na zajętym porcie");
    }

    public static void testPadnietyAgentNieJestWymieniany_RestartRobiOnExit() throws Exception {
        TestManager manager = new TestManager();
        Manager.AgentRecord record = new Manager.AgentRecord("Login", 22222);
        FakeProcess process = new FakeProcess();
        process.crash();
        record.process = process;
        record.startedAt = System.currentTimeMillis() - 60_000;
        manager.agents.put("Login", record);
        manager.handleSilent("Agent_Login");
        Thread.sleep(200);
        T.assertEquals(0, manager.spawned.get(), "padnięcie obsługuje onAgentExit, nie monitor ciszy");
    }

    public static void testZawieszonyWlasnyAgentJestZabijanyPoUchwycie() throws Exception {
        TestManager manager = new TestManager();
        Manager.AgentRecord record = new Manager.AgentRecord("Login", 22222);
        FakeProcess process = new FakeProcess();             // żyje, ale nie nadaje
        record.process = process;
        record.startedAt = System.currentTimeMillis() - 60_000;
        manager.agents.put("Login", record);
        manager.handleSilent("Agent_Login");
        waitFor(() -> manager.spawned.get() >= 1);
        T.assertTrue(manager.lastTerminatedProcess == process, "zabito proces po uchwycie");
        T.assertEquals(1, manager.spawned.get(), "uruchomiono zastępcę");
        T.assertNull(record.process, "stary proces odpięty od rekordu (jego koniec nie wywoła drugiego restartu)");
    }

    public static void testCiszaNieznanegoWezlaNicNieRobi() throws Exception {
        TestManager manager = new TestManager();
        manager.handleSilent("Cos_Innego");
        Thread.sleep(100);
        T.assertEquals(0, manager.terminated.get() + manager.spawned.get(), "nieznany węzeł ignorowany");
    }

    public static void testMartwyKanalJestCzyszczonyPrzyBleduWysylki() throws Exception {
        Rig rig = new Rig("Login");
        rig.pipe.managerSide.close();                      // kanał zamknięty - zapis musi się nie udać
        T.assertFalse(rig.manager.sendOrder("Login", "{}"), "zapis do martwego kanału zwraca false");
        T.assertNull(rig.manager.agents.get("Login").channel, "martwy kanał zapomniany do następnego heartbeata");
    }
}