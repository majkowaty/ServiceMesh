package Dns;

import Communication.Channel;            // kanał tekstowy nad gniazdem
import Communication.HeartbeatMonitor;   // stała długości interwału heartbeatu (do wyliczenia czasu życia wpisu)
import Communication.Peer;               // rodzaj rozmówcy (do logów)
import Nodes.BaseNode;                   // wspólny szablon węzła (serwer TCP, heartbeaty, połączenie z nadzorcą)
import Utils.Json;                       // parsowanie i budowanie JSON-a
import Utils.Status;                     // kody statusów

import java.io.IOException;
import java.net.Socket;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Prosty serwer DNS wyłącznie dla API - węzeł oparty na {@link BaseNode}, działający jako osobny proces
 * uruchamiany i restartowany przez Managera (który jest jego nadzorcą i odbiera jego heartbeaty).
 *
 * <p><b>Rola:</b> klient pyta o nazwę "api" i dostaje adres (ip + port) jednej z działających instancji API,
 * po czym rozłącza się z DNS i łączy bezpośrednio z API. Agent typu API na bieżąco rejestruje tu swoje gotowe
 * instancje razem z obciążeniem i wyrejestrowuje te, które zniknęły z puli.</p>
 *
 * <p><b>Protokół</b> (JSON w jednej linii):</p>
 * <ul>
 *   <li>{@code Dns_register} (ip, port, load) - rejestracja lub odświeżenie wpisu; bez odpowiedzi,</li>
 *   <li>{@code Dns_deregister} (ip, port) - usunięcie wpisu; bez odpowiedzi,</li>
 *   <li>{@code Dns_query} (name) - zapytanie o adres; odpowiedź {@code Dns_response} (status, ip, port).</li>
 * </ul>
 *
 * <p><b>Wybór instancji:</b> najmniej obciążona, a przy remisie ta, której najdawniej nie zwrócono (rotacja).
 * Wpis, który nie był odświeżony przez kilka interwałów heartbeatu, wygasa.</p>
 */
public class Dns extends BaseNode {
    // Stały port nasłuchu serwera DNS
    public static final int PORT = 5353;
    // Jedyna obsługiwana nazwa
    private static final String API_NAME = "api";
    // Wpis bez odświeżenia przez 3 interwały heartbeatu uznajemy za nieaktualny
    private static final long ENTRY_TTL_MS = HeartbeatMonitor.HEARTBEAT_INTERVAL_MS * 3L;
    // Co ile przeglądać wpisy w poszukiwaniu wygasłych (poza sprawdzaniem przy każdym zapytaniu)
    private static final long SWEEP_INTERVAL_MS = HeartbeatMonitor.HEARTBEAT_INTERVAL_MS;

    /** Wpis o jednej instancji API: adres, ostatnio zgłoszone obciążenie i znaczniki czasu. */
    private static final class Entry {
        // Adres i port instancji API
        final String ip;
        final int port;
        // Obciążenie 0.0-1.0 z ostatniej rejestracji
        volatile double load;
        // Moment ostatniego odświeżenia - do wygaszania wpisów
        volatile long lastRefresh;
        // Moment ostatniego zwrócenia klientowi - rozstrzyga remisy (rotacja)
        volatile long lastChosen;

        Entry(String ip, int port) {
            this.ip = ip;                                 // zapamiętaj adres
            this.port = port;                             // zapamiętaj port
        }
    }

    // Klucz "ip:port" -> wpis; ConcurrentHashMap, bo mapa jest używana z wielu wątków
    private final Map<String, Entry> entries = new ConcurrentHashMap<>();

    /**
     * Argumenty jak w {@link BaseNode}: [0] nazwa, [1] port własny (zwykle {@link #PORT}), [2] host nadzorcy,
     * [3] port nadzorcy (Manager). Otwiera port, łączy się z Managerem i startuje wątki węzła oraz wygaszania wpisów.
     */
    public Dns(String[] initArgs) throws IOException {
        super(initArgs);
        Thread sweeper = new Thread(this::sweepLoop, getMsName() + "-sweep"); // wątek tła czyszczący wygasłe wpisy
        sweeper.setDaemon(true);                          // demon - nie blokuje zamknięcia procesu
        sweeper.start();
        start();                                          // wątki BaseNode: nadzorca, heartbeaty, przyjmowanie połączeń
    }

    /** Punkt wejścia procesu DNS (uruchamiany przez Managera jako osobna JVM). */
    public static void main(String[] args) throws IOException {
        new Dns(args);
    }

    /** Nadzorcą DNS jest bezpośrednio Manager (jak w Agencie). */
    @Override
    protected Peer supervisorPeer() {
        return Peer.MANAGER;
    }

    /** Zapytania i rejestracje nie są "żądaniami" do skalowania - DNS nie jest skalowany, więc nie liczymy ich w obciążeniu. */
    @Override
    protected boolean countsConnectionsAsRequests() {
        return false;
    }

    /**
     * Obsługuje jedno połączenie (od Agenta API lub klienta): czyta wiadomości JSON do zamknięcia połączenia
     * i kieruje je według pola {@code type}. Rejestracje i wyrejestrowania nie mają odpowiedzi,
     * na zapytanie odpowiada {@code Dns_response}.
     */
    @Override
    protected void handleTask(Socket socket) {
        // try-with-resources: kanał (i gniazdo) zamknie się automatycznie
        try (Channel peer = new Channel(socket, getMsName(), Peer.CLIENT)) {
            String message;                               // surowa treść odebranej wiadomości
            while ((message = peer.receive(false)) != null) { // false = nie loguj automatycznie (rejestracje są częste)
                Map<String, Object> msg;                  // sparsowana wiadomość
                try {
                    msg = Json.parse(message);            // zamień tekst JSON na mapę
                } catch (IOException e) {
                    peer.send(Status.error(Status.BAD_REQUEST, "Nieprawidłowy JSON"));
                    continue;                             // czekaj na następną wiadomość
                }
                String type = Json.getString(msg, "type"); // typ wiadomości
                if ("Dns_register".equals(type)) {
                    peer.setPeer(Peer.AGENT);             // rejestruje Agent - tak oznacz go w logach
                    register(msg);
                } else if ("Dns_deregister".equals(type)) {
                    peer.setPeer(Peer.AGENT);
                    deregister(msg);
                } else if ("Dns_query".equals(type)) {
                    peer.logIncoming(message);            // zapytania są rzadkie - warto je pokazać w logu
                    peer.send(handleQuery(msg));          // odeślij adres instancji (lub błąd)
                } else {
                    peer.send(Status.error(Status.BAD_REQUEST, "Nieznany typ wiadomości"));
                }
            }
        } catch (Exception e) {
            System.out.println("[DNS]: połączenie zamknięte: " + e.getMessage());
        }
    }

    /** Dodaje wpis instancji API albo odświeża jego obciążenie i czas ważności. */
    private void register(Map<String, Object> msg) {
        String ip = Json.getString(msg, "ip");            // adres instancji
        int port = Json.getInt(msg, "port", -1);          // port instancji
        if (ip == null || port < 1 || port > 65535) {     // niepoprawny adres - zignoruj
            return;
        }
        Entry entry = entries.get(key(ip, port));         // czy już ją znamy?
        if (entry == null) {                              // nowa instancja
            entry = new Entry(ip, port);
            entries.put(key(ip, port), entry);
            System.out.println("[DNS]: zarejestrowano API " + key(ip, port));
        }
        entry.load = Json.getDouble(msg, "load", 0.0);    // zapisz aktualne obciążenie
        entry.lastRefresh = System.currentTimeMillis();   // odśwież czas ważności
    }

    /** Usuwa wpis instancji API (np. gdy zniknęła z puli Agenta). */
    private void deregister(Map<String, Object> msg) {
        String ip = Json.getString(msg, "ip");            // adres instancji
        int port = Json.getInt(msg, "port", -1);          // port instancji
        if (ip != null && entries.remove(key(ip, port)) != null) {
            System.out.println("[DNS]: wyrejestrowano API " + key(ip, port));
        }
    }

    /** Odpowiada na {@code Dns_query}: dla nazwy "api" zwraca adres wybranej instancji, w innych przypadkach błąd. */
    private String handleQuery(Map<String, Object> msg) {
        String name = Json.getString(msg, "name");        // o co pyta klient
        if (name == null || !API_NAME.equalsIgnoreCase(name)) {
            return Json.object("type", "Dns_response", "status", Status.NOT_FOUND, "message", "nieznana nazwa");
        }
        Entry chosen = chooseApi();                       // wybierz instancję API
        if (chosen == null) {                             // żadna nie jest zarejestrowana lub wszystkie wygasły
            return Json.object("type", "Dns_response", "status", Status.SERVICE_UNAVAILABLE,
                    "message", "brak dostępnych instancji API");
        }
        return Json.object("type", "Dns_response", "status", Status.OK,
                "ip", chosen.ip, "port", chosen.port);
    }

    /**
     * Wybiera instancję: usuwa wygasłe wpisy, a z pozostałych bierze najmniej obciążoną; przy remisie tę,
     * której najdawniej nie zwrócono. Synchronizowana, by równoległe zapytania nie dostały tej samej instancji.
     */
    private synchronized Entry chooseApi() {
        long now = System.currentTimeMillis();            // bieżący czas
        entries.values().removeIf(e -> now - e.lastRefresh > ENTRY_TTL_MS); // usuń nieodświeżane wpisy
        Entry best = null;                                // dotychczasowy zwycięzca
        for (Entry e : entries.values()) {                // sprawdź każdą instancję
            if (best == null || e.load < best.load
                    || (e.load == best.load && e.lastChosen < best.lastChosen)) { // mniejsze obciążenie, a przy remisie rotacja
                best = e;
            }
        }
        if (best != null) {
            best.lastChosen = now;                        // zapamiętaj moment wyboru (rotacja przy remisach)
        }
        return best;
    }

    /** Cyklicznie usuwa wygasłe wpisy i zgłasza to w logu (zapytania i tak pomijają wygasłe wpisy). */
    private void sweepLoop() {
        while (true) {
            try {
                Thread.sleep(SWEEP_INTERVAL_MS);          // odczekaj interwał
            } catch (InterruptedException e) {
                return;                                   // przerwano - zakończ wątek
            }
            long now = System.currentTimeMillis();
            for (Map.Entry<String, Entry> e : entries.entrySet()) {
                if (now - e.getValue().lastRefresh > ENTRY_TTL_MS && entries.remove(e.getKey(), e.getValue())) {
                    System.out.println("[DNS]: wpis API " + e.getKey() + " wygasł (brak odświeżenia)");
                }
            }
        }
    }

    /** Klucz wpisu w mapie. */
    private static String key(String ip, int port) {
        return ip + ":" + port;
    }
}
