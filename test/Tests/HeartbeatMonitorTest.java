package Tests;

import Communication.HeartbeatMonitor;
import Utils.Json;
import Utils.MsInfo;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Testy monitora heartbeatów: gotowość węzła, wykrywanie przeciążenia (z cooldownem),
 * odporność na złe dane oraz wykrywanie ciszy (węzeł, który przestał nadawać).
 */
public class HeartbeatMonitorTest {

    private static String heartbeat(String name, double load, int requests) {
        return Json.object("type", "Heartbeat", "name", name, "port", 1, "load", load, "requests", requests);
    }

    public static void testPierwszyHeartbeatOznaczaGotowoscIZapisujeStan() {
        HeartbeatMonitor monitor = new HeartbeatMonitor((n, l) -> { }, n -> { });
        MsInfo info = new MsInfo("localhost", 1);
        monitor.register("A", info);
        T.assertFalse(info.isReady(), "przed heartbeatem węzeł nie jest gotowy");
        monitor.onHeartbeat(heartbeat("A", 0.25, 12));
        T.assertTrue(info.isReady(), "po heartbeacie węzeł jest gotowy");
        T.assertEquals(0.25, info.getLoad(), "obciążenie zapisane");
        T.assertEquals(12, info.getRequests(), "liczba żądań zapisana");
        T.assertTrue(info.getLastHeartbeat() > 0, "znacznik czasu odświeżony");
    }

    public static void testPrzeciazenieWywolujeCallbackZCooldownem() {
        List<String> alerts = Collections.synchronizedList(new ArrayList<>());
        HeartbeatMonitor monitor = new HeartbeatMonitor((n, l) -> alerts.add(n), n -> { });
        monitor.register("A", new MsInfo("localhost", 1));
        monitor.onHeartbeat(heartbeat("A", 0.9, 5));
        monitor.onHeartbeat(heartbeat("A", 0.95, 5));      // tuż po pierwszym - cooldown go tłumi
        T.assertEquals(1, alerts.size(), "drugi alert w cooldownie jest pominięty");
        T.assertEquals("A", alerts.get(0), "alert dotyczy właściwego węzła");
    }

    public static void testCooldownJestOsobnyDlaKazdegoWezla() {
        List<String> alerts = Collections.synchronizedList(new ArrayList<>());
        HeartbeatMonitor monitor = new HeartbeatMonitor((n, l) -> alerts.add(n), n -> { });
        monitor.register("A", new MsInfo("localhost", 1));
        monitor.register("B", new MsInfo("localhost", 2));
        monitor.onHeartbeat(heartbeat("A", 0.9, 5));
        monitor.onHeartbeat(heartbeat("B", 0.9, 5));
        T.assertEquals(2, alerts.size(), "oba węzły alarmują niezależnie");
    }

    public static void testObciazenieNaProgu_BezAlarmu() {
        List<String> alerts = new ArrayList<>();
        HeartbeatMonitor monitor = new HeartbeatMonitor((n, l) -> alerts.add(n), n -> { });
        monitor.register("A", new MsInfo("localhost", 1));
        monitor.onHeartbeat(heartbeat("A", HeartbeatMonitor.LOAD_THRESHOLD, 5)); // równe progowi nie przekracza go
        monitor.onHeartbeat(heartbeat("A", 0.5, 5));
        T.assertTrue(alerts.isEmpty(), "obciążenie <= 0.8 nie jest przeciążeniem");
    }

    public static void testUsunieciePozwalaAlarmowacPonownie() {
        List<String> alerts = new ArrayList<>();
        HeartbeatMonitor monitor = new HeartbeatMonitor((n, l) -> alerts.add(n), n -> { });
        monitor.register("A", new MsInfo("localhost", 1));
        monitor.onHeartbeat(heartbeat("A", 0.9, 5));
        monitor.remove("A");
        monitor.register("A", new MsInfo("localhost", 1));  // nowa instancja o tej samej nazwie (np. po resecie)
        monitor.onHeartbeat(heartbeat("A", 0.9, 5));
        T.assertEquals(2, alerts.size(), "remove czyści historię alertów");
    }

    public static void testZleDaneNieZmieniajaStanuINieRzucaja() {
        List<String> alerts = new ArrayList<>();
        HeartbeatMonitor monitor = new HeartbeatMonitor((n, l) -> alerts.add(n), n -> { });
        MsInfo info = new MsInfo("localhost", 1);
        monitor.register("A", info);
        monitor.onHeartbeat("to nie jest json");
        monitor.onHeartbeat(Json.object("type", "Heartbeat", "load", 0.9));            // brak nazwy
        monitor.onHeartbeat(Json.object("type", "Heartbeat", "name", "A"));            // brak obciążenia
        monitor.onHeartbeat(heartbeat("NIEZNANY", 0.9, 5));                            // niezarejestrowany węzeł
        T.assertFalse(info.isReady(), "uszkodzone heartbeaty nie zmieniają stanu węzła");
        T.assertTrue(alerts.isEmpty(), "uszkodzone heartbeaty nie wywołują alertów");
        T.assertNull(monitor.get("NIEZNANY"), "nieznany węzeł nie zostaje dodany");
    }

    public static void testSnapshotIGet() {
        HeartbeatMonitor monitor = new HeartbeatMonitor((n, l) -> { }, n -> { });
        MsInfo info = new MsInfo("localhost", 1);
        monitor.register("A", info);
        T.assertTrue(monitor.get("A") == info, "get zwraca zarejestrowany obiekt");
        T.assertEquals(1, monitor.snapshot().size(), "snapshot widzi węzeł");
        T.assertThrows(UnsupportedOperationException.class, () -> monitor.snapshot().clear(), "snapshot jest niemodyfikowalny");
        monitor.remove("A");
        T.assertNull(monitor.get("A"), "po remove węzła nie ma");
    }

    /** Węzeł z dawnym heartbeatem powinien zostać zgłoszony jako milczący (pierwsza kontrola po ok. 3 s), a żywy - nie. */
    public static void testWykrywanieCiszy() throws Exception {
        List<String> silent = Collections.synchronizedList(new ArrayList<>());
        HeartbeatMonitor monitor = new HeartbeatMonitor((n, l) -> { }, silent::add);
        MsInfo dead = new MsInfo("localhost", 1);
        dead.setLastHeartbeat(System.currentTimeMillis() - 60_000);
        MsInfo alive = new MsInfo("localhost", 2);
        monitor.register("martwy", dead);
        monitor.register("zywy", alive);
        monitor.start();
        try {
            for (int i = 0; i < 20; i++) {                  // czekamy maksymalnie ok. 5 s
                alive.setLastHeartbeat(System.currentTimeMillis());
                if (silent.contains("martwy")) {
                    break;
                }
                Thread.sleep(250);
            }
        } finally {
            monitor.stop();
        }
        T.assertTrue(silent.contains("martwy"), "węzeł bez heartbeatów zgłoszony jako milczący");
        T.assertFalse(silent.contains("zywy"), "węzeł z aktualnym heartbeatem nie jest milczący");
    }

    public static void testWyjatekWCallbackuCiszyNieZatrzymujeKontroli() throws Exception {
        List<String> seen = Collections.synchronizedList(new ArrayList<>());
        HeartbeatMonitor monitor = new HeartbeatMonitor((n, l) -> { }, n -> {
            seen.add(n);
            throw new RuntimeException("błąd w callbacku");
        });
        MsInfo dead = new MsInfo("localhost", 1);
        dead.setLastHeartbeat(System.currentTimeMillis() - 60_000);
        monitor.register("A", dead);
        monitor.start();
        try {
            for (int i = 0; i < 30 && seen.size() < 2; i++) { // dwie kolejne kontrole = pierwsza po 3 s, druga po ok. 1,5 s
                Thread.sleep(250);
            }
        } finally {
            monitor.stop();
        }
        T.assertTrue(seen.size() >= 2, "kontrola ciszy działa dalej mimo wyjątku w callbacku");
    }
}