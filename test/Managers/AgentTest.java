package Managers;

import Communication.Channel;
import Communication.Peer;
import Utils.Json;
import Utils.MsInfo;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import Tests.T;

/**
 * Testy Agenta usługi Login w tym samym procesie: Manager to sztuczny serwer, a procesy instancji są podstawione
 * ({@link FakeProcess}), więc sprawdzamy wyłącznie logikę - wykonywanie rozkazów i obsługę anomalii.
 */
public class AgentTest {

    /** Agent, który zamiast prawdziwych procesów JVM tworzy sztuczne i zapamiętuje je w liście. */
    private static final class TestAgent extends Agent {
        final List<FakeProcess> spawned = new CopyOnWriteArrayList<>();

        TestAgent(String[] args) throws IOException {
            super(args);
        }

        @Override
        Process createProcess(String name, int port) {
            FakeProcess process = new FakeProcess();
            spawned.add(process);
            return process;
        }
    }

    /** Środowisko testu: sztuczny Manager (nasłuch) i Agent usługi Login podłączony do niego. */
    private static final class Rig {
        final ServerSocket fakeManager;
        final TestAgent agent;

        Rig() throws IOException {
            fakeManager = new ServerSocket(0);
            int agentPort;
            try (ServerSocket probe = new ServerSocket(0)) {
                agentPort = probe.getLocalPort();
            }
            String mgr = String.valueOf(fakeManager.getLocalPort());
            agent = new TestAgent(new String[]{"Agent_Login", String.valueOf(agentPort), "localhost", mgr, "localhost", mgr, "Login"});
        }

        void order(String json) {
            agent.onSupervisorMessage(json);
        }

        void start() {
            order(Json.object("type", "Start_instance", "service", "Login"));
        }

        void stop(String name) {
            order(Json.object("type", "Stop_instance", "service", "Login", "name", name));
        }

        MsInfo instance(String name) {
            return agent.monitor.get(name);
        }

        int poolSize() {
            return agent.monitor.snapshot().size();
        }
    }

    // ---------- wykonywanie rozkazów ----------

    public static void testRozkazStartUruchamiaInstancje() throws Exception {
        Rig rig = new Rig();
        rig.start();
        T.assertEquals(1, rig.poolSize(), "jedna instancja w puli");
        T.assertEquals(1, rig.agent.spawned.size(), "uruchomiono jeden proces");
        MsInfo info = rig.instance("Login_12111");
        T.assertTrue(info != null, "pierwsza instancja dostaje pierwszy port zakresu Login");
        T.assertFalse(info.isReady(), "świeża instancja nie jest jeszcze gotowa");
    }

    public static void testKolejneRozkazyDajaRozneInstancje() throws Exception {
        Rig rig = new Rig();
        rig.start();
        rig.start();
        T.assertTrue(rig.instance("Login_12111") != null && rig.instance("Login_12112") != null, "dwa różne porty");
        T.assertEquals(2, rig.agent.spawned.size(), "dwa procesy");
    }

    public static void testAgentRespektujeLimitInstancji() throws Exception {
        Rig rig = new Rig();
        int max = ServiceConfig.forService("Login").maxInstances;
        for (int i = 0; i < max + 3; i++) {
            rig.start();
        }
        T.assertEquals(max, rig.poolSize(), "rozkazy ponad limit są pomijane");
        T.assertEquals(max, rig.agent.spawned.size(), "nie uruchomiono więcej procesów niż limit");
    }

    public static void testRozkazStopWygaszaWskazanaInstancje() throws Exception {
        Rig rig = new Rig();
        rig.start();
        rig.start();
        FakeProcess victim = rig.agent.spawned.get(0);
        rig.stop("Login_12111");
        T.assertEquals(1, rig.poolSize(), "jedna instancja mniej");
        T.assertTrue(rig.instance("Login_12111") == null, "wskazana instancja usunięta z puli");
        T.assertTrue(rig.instance("Login_12112") != null, "druga zostaje");
        T.assertFalse(victim.isAlive(), "proces wygaszonej instancji zatrzymany");
        T.assertTrue(rig.agent.retired.containsKey("Login_12111"), "jej spóźnione heartbeaty będą ignorowane");
    }

    public static void testWygaszenieNieUruchamiaZastepcy() throws Exception {
        Rig rig = new Rig();
        rig.start();
        rig.stop("Login_12111");
        rig.agent.handleSilent("Login_12111");             // monitor mógłby jeszcze zgłosić ciszę
        T.assertEquals(0, rig.poolSize(), "wygaszona rozkazem instancja nie jest odtwarzana");
        T.assertEquals(1, rig.agent.spawned.size(), "żaden nowy proces nie powstał");
    }

    public static void testRozkazStopDlaNieznanejInstancjiIgnorowany() throws Exception {
        Rig rig = new Rig();
        rig.start();
        rig.stop("Login_19999");
        rig.order(Json.object("type", "Stop_instance", "service", "Login"));   // brak nazwy
        T.assertEquals(1, rig.poolSize(), "pula bez zmian");
        T.assertTrue(rig.agent.spawned.get(0).isAlive(), "istniejąca instancja nietknięta");
    }

    public static void testNieznaneIUszkodzoneRozkazyNicNieRobia() throws Exception {
        Rig rig = new Rig();
        rig.order(Json.object("type", "Cos_innego"));
        rig.order("to nie jest json");
        rig.order(Json.object("type", "Heartbeat", "name", "Manager"));
        T.assertEquals(0, rig.poolSize(), "żadna instancja nie powstała");
    }

    public static void testRozkazDochodziKanalemNadzorcy() throws Exception {
        Rig rig = new Rig();
        try (Socket accepted = rig.fakeManager.accept()) {
            Channel manager = new Channel(accepted, "Manager", Peer.AGENT);
            manager.send(Json.object("type", "Start_instance", "service", "Login"));
            long deadline = System.currentTimeMillis() + 5_000;
            while (rig.poolSize() == 0 && System.currentTimeMillis() < deadline) {
                Thread.sleep(50);
            }
            T.assertEquals(1, rig.poolSize(), "rozkaz wysłany przez prawdziwe gniazdo został wykonany");
        }
    }

    // ---------- anomalie obsługiwane samodzielnie przez Agenta ----------

    public static void testMartwaInstancjaJestZastepowanaNowa() throws Exception {
        Rig rig = new Rig();
        rig.start();
        MsInfo old = rig.instance("Login_12111");
        rig.agent.spawned.get(0).crash();                  // proces padł
        rig.agent.handleSilent("Login_12111");
        T.assertEquals(1, rig.poolSize(), "liczba instancji bez zmian");
        T.assertEquals(2, rig.agent.spawned.size(), "powstał proces zastępczy");
        MsInfo replacement = rig.instance("Login_12111");
        T.assertTrue(replacement != null && replacement != old, "w miejsce starej wchodzi nowa instancja");
        T.assertTrue(rig.agent.spawned.get(1).isAlive(), "zastępca żyje");
    }

    public static void testZawieszonaInstancjaJestZabijanaIZastepowana() throws Exception {
        Rig rig = new Rig();
        rig.start();
        MsInfo hung = rig.instance("Login_12111");
        hung.setReady(true);                               // była gotowa, a potem zamilkła, choć proces żyje
        hung.setLastHeartbeat(System.currentTimeMillis() - 60_000);
        FakeProcess process = rig.agent.spawned.get(0);
        rig.agent.handleSilent("Login_12111");
        T.assertFalse(process.isAlive(), "zawieszony proces zabity");
        T.assertEquals(2, rig.agent.spawned.size(), "uruchomiono zastępcę");
        T.assertEquals(1, rig.poolSize(), "pula tej samej wielkości");
    }

    public static void testInstancjaKtoraDopieroStartujeDostajeCzas() throws Exception {
        Rig rig = new Rig();
        rig.start();
        MsInfo starting = rig.instance("Login_12111");     // nie jest gotowa, heartbeat "z chwili uruchomienia"
        rig.agent.handleSilent("Login_12111");
        T.assertTrue(rig.instance("Login_12111") == starting, "startująca instancja nie jest resetowana");
        T.assertEquals(1, rig.agent.spawned.size(), "żaden nowy proces");
        T.assertTrue(rig.agent.spawned.get(0).isAlive(), "proces nietknięty");
    }

    public static void testInstancjaKtoraNieWystartowalaWCzasieJestResetowana() throws Exception {
        Rig rig = new Rig();
        rig.start();
        rig.instance("Login_12111").setLastHeartbeat(System.currentTimeMillis() - 60_000); // nigdy nie zgłosiła gotowości
        rig.agent.handleSilent("Login_12111");
        T.assertEquals(2, rig.agent.spawned.size(), "po przekroczeniu czasu startu powstaje zastępca");
        T.assertFalse(rig.agent.spawned.get(0).isAlive(), "zawieszony start zabity");
    }

    public static void testCiszaDlaNieznanejInstancjiNicNieRobi() throws Exception {
        Rig rig = new Rig();
        rig.agent.handleSilent("Login_12111");
        T.assertEquals(0, rig.poolSize(), "nic nie powstało");
        T.assertEquals(0, rig.agent.spawned.size(), "żaden proces nie powstał");
    }

    public static void testPoResecieReplacementMoznaWygasicRozkazem() throws Exception {
        Rig rig = new Rig();
        rig.start();
        rig.agent.spawned.get(0).crash();
        rig.agent.handleSilent("Login_12111");
        rig.stop("Login_12111");                           // Manager wygasza już zastępcę
        T.assertEquals(0, rig.poolSize(), "zastępca wygaszony");
        T.assertFalse(rig.agent.spawned.get(1).isAlive(), "jego proces zatrzymany");
    }

    public static void testTypyUslug() {
        T.assertTrue(Agent.serviceTypes().contains("API") && Agent.serviceTypes().contains("Login")
                && Agent.serviceTypes().contains("Register"), "Agent zna trzy typy usług");
        T.assertThrows(UnsupportedOperationException.class, () -> Agent.serviceTypes().add("X"), "lista typów tylko do odczytu");
    }
}